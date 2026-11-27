# ==================================================
# 1. Imports and configuration
# ==================================================
"""Binance stream pipeline: websocket -> Kafka -> Spark Structured Streaming -> S3 + Postgres.

Producer  (run_producer.py):  one combined websocket for aggTrade + kline_1m, every message
                              wrapped with its receive time and sent to Kafka, keyed by symbol.
Processor (run_processor.py): four Spark streaming queries
    bronze   both topics, raw, to S3 Parquet every minute (replayable, Athena-queryable)
    candles  valid trades -> 1-minute candles (event time, 2-minute watermark) -> Postgres
    klines   Binance's own 1-minute klines -> Postgres (for reconciliation)
    dlq      invalid messages -> Kafka DLQ topic + stream.dead_letters
"""
import asyncio
import io
import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# PySpark turns timestamps into "naive" Python datetimes in the PROCESS's local timezone.
# On a UTC+7 machine that silently shifts every candle by 7 hours on its way to Postgres.
# Pin this process to UTC (and the Postgres session below), so the machine's zone never matters.
os.environ["TZ"] = "UTC"
time.tzset()

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)
# py4j logs every Spark -> Python callback at INFO (several lines every 10 seconds): keep it quiet
logging.getLogger("py4j").setLevel(logging.WARNING)

# ---------- Kafka ----------
# From WSL: localhost:9094 (the EXTERNAL listener). Inside docker compose: kafka:9092.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC_TRADES = os.getenv("TOPIC_TRADES", "binance.trades.raw")
TOPIC_KLINES = os.getenv("TOPIC_KLINES", "binance.klines.raw")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "binance.dlq")
TOPIC_SHORT_NAMES = {TOPIC_TRADES: "trades", TOPIC_KLINES: "klines"}   # folder names in S3

# ---------- Binance ----------
BINANCE_WS_BASE = os.getenv("BINANCE_WS_API_KEY") or "wss://stream.binance.com:9443"
STREAM_SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
                  "SOLUSDT", "DOGEUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT",
                  "AVAXUSDT", "SHIBUSDT", "UNIUSDT", "LINKUSDT", "ATOMUSDT"]
STREAM_TYPES = ["aggTrade", "kline_1m"]

# ---------- Postgres (same database as batch, schema "stream") ----------
POSTGRES = dict(host=os.getenv("POSTGRES_HOST", "localhost"), port=os.getenv("POSTGRES_PORT", "5432"),
                dbname=os.getenv("POSTGRES_DB"), user=os.getenv("POSTGRES_USER"),
                password=os.getenv("POSTGRES_PASSWORD"))

# ---------- Lake ----------
DATA_DIR = Path(os.getenv("PIPELINE_DATA_DIR", "data"))
STREAM_DIR = DATA_DIR / "stream"
CHECKPOINT_DIR = Path(os.getenv("STREAM_CHECKPOINT_DIR", str(STREAM_DIR / "checkpoints")))
S3_BUCKET = os.getenv("S3_BUCKET")                   # unset = bronze stays on local disk
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "ap-southeast-1")
ATHENA_STREAM_DATABASE = os.getenv("ATHENA_STREAM_DATABASE", "binance_stream")
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "primary")

# ---------- Spark ----------
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[2]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "1g")
WATERMARK = os.getenv("STREAM_WATERMARK", "2 minutes")       # how late a trade may arrive and still count
CANDLE_TRIGGER = os.getenv("STREAM_CANDLE_TRIGGER", "10 seconds")
BRONZE_TRIGGER = os.getenv("STREAM_BRONZE_TRIGGER", "1 minute")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER", "200000"))


def now_ms():
    return int(time.time() * 1000)


@contextmanager
def get_connection():
    import psycopg2
    connection = psycopg2.connect(connect_timeout=10, options="-c timezone=UTC", **POSTGRES)
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


# ==================================================
# 2. Producer: Binance websocket -> Kafka
# ==================================================

class BinanceStreamProducer:
    """One combined websocket for every symbol, each message sent to Kafka as it arrives.

    - Kafka key = symbol, so each symbol's events stay in order inside one partition.
    - Value = {"stream", "received_at", "data"}: exactly what Binance sent, plus when we got it.
    - Idempotent producer with acks=all: a network retry never writes a message twice.
    - Binance closes every connection after 24h, so we rotate after 23h ourselves and
      reconnect with exponential backoff (1s -> 60s) after any failure.
    """

    ROUTES = {"aggTrade": TOPIC_TRADES, "kline": TOPIC_KLINES}

    def __init__(self, symbols=None, ws_base=BINANCE_WS_BASE, producer=None, connect=None,
                 max_session_seconds=23 * 3600, stats_every_seconds=60):
        symbols = symbols or STREAM_SYMBOLS
        streams = "/".join(f"{s.lower()}@{kind}" for s in symbols for kind in STREAM_TYPES)
        self.url = f"{ws_base.rstrip('/')}/stream?streams={streams}"
        self.producer = producer if producer is not None else self.kafka_producer()
        if connect is None:
            import websockets
            connect = websockets.connect
        self.connect = connect
        self.max_session_seconds = max_session_seconds
        self.stats_every_seconds = stats_every_seconds
        self.sent = {TOPIC_TRADES: 0, TOPIC_KLINES: 0}
        self.skipped = 0
        self.failed_deliveries = 0
        self.sessions = 0
        self._stopping = False
        self.logger = logging.getLogger(__name__)

    @staticmethod
    def kafka_producer():
        from confluent_kafka import Producer
        return Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "binance-ws-producer",
            "enable.idempotence": True,     # implies acks=all and safe retries
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 50,                # batch messages for up to 50 ms
        })

    def stop(self):
        self._stopping = True

    def route(self, raw):
        """Websocket text -> (topic, key, value) or None for anything that isn't a trade or kline."""
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if not isinstance(message, dict):
            return None
        # Combined endpoint (/stream?streams=...) wraps events as {"stream": ..., "data": {...}};
        # the raw endpoint (/ws/<stream>) sends the event itself. Accept both.
        if isinstance(message.get("data"), dict):
            data, stream = message["data"], message.get("stream")
        elif "e" in message:
            data = message
            kind = "kline_1m" if message.get("e") == "kline" else message.get("e")
            stream = f"{str(message.get('s', '')).lower()}@{kind}"
        else:
            return None                      # e.g. subscription acks {"result": null, "id": 1}
        topic = self.ROUTES.get(data.get("e"))
        if topic is None:
            return None
        envelope = {"stream": stream, "received_at": now_ms(), "data": data}
        return topic, str(data.get("s", "")), json.dumps(envelope, separators=(",", ":"))

    def _delivered(self, error, message):
        if error is not None:
            self.failed_deliveries += 1
            self.logger.error(f"Kafka delivery failed: {error}")

    def _produce(self, topic, key, value):
        while True:
            try:
                self.producer.produce(topic, key=key.encode(), value=value.encode(),
                                      on_delivery=self._delivered)
                break
            except BufferError:
                self.producer.poll(1)        # local queue full: let it drain, then retry
        self.producer.poll(0)                # fire delivery callbacks
        self.sent[topic] += 1

    def _log_stats(self, since):
        elapsed = max(time.monotonic() - since, 1e-9)
        total = sum(self.sent.values())
        self.logger.info(f"Producer: trades={self.sent[TOPIC_TRADES]} klines={self.sent[TOPIC_KLINES]} "
                         f"skipped={self.skipped} failed={self.failed_deliveries} "
                         f"({total / elapsed:.0f} msg/s since start)")

    async def _session(self, started, max_messages):
        """One websocket connection. Returns "stop", "rotate" (planned) or "closed" (by the server)."""
        async with self.connect(self.url, open_timeout=15, ping_interval=20, ping_timeout=20,
                                max_size=2 ** 20) as websocket:
            self.sessions += 1
            opened = time.monotonic()
            last_stats = opened
            self.logger.info(f"Websocket connected (session {self.sessions})")
            async for raw in websocket:
                routed = self.route(raw)
                if routed is None:
                    self.skipped += 1
                else:
                    self._produce(*routed)
                now = time.monotonic()
                if now - last_stats >= self.stats_every_seconds:
                    self._log_stats(started)
                    last_stats = now
                if self._stopping or (max_messages and sum(self.sent.values()) >= max_messages):
                    return "stop"
                if now - opened >= self.max_session_seconds:
                    self.logger.info("Rotating websocket before Binance's 24h cut-off")
                    return "rotate"
        return "stop" if self._stopping else "closed"   # the server ended the connection

    async def run(self, max_messages=None, max_backoff=60):
        """Stream until stop() (or max_messages, for tests). Reconnects on any connection error."""
        import websockets

        started, backoff = time.monotonic(), 1
        try:
            while not self._stopping:
                try:
                    outcome = await self._session(started, max_messages)
                except (OSError, asyncio.TimeoutError, websockets.exceptions.WebSocketException) as e:
                    outcome, reason = "closed", f"{e.__class__.__name__}: {e}"
                else:
                    reason = "server closed the connection"
                if outcome == "stop":
                    break
                if outcome == "rotate":
                    backoff = 1
                    continue                     # planned: reconnect straight away
                self.logger.warning(f"Websocket dropped ({reason}); reconnecting in {backoff}s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)
        finally:
            remaining = self.producer.flush(10)
            if remaining:
                self.logger.error(f"{remaining} messages still unsent after flush")
            self._log_stats(started)


# ==================================================
# 3. Processor: Spark session, sources, parsing
# ==================================================

def kafka_package():
    """The Spark-Kafka connector, always matching the installed Spark version."""
    import pyspark
    return f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


def build_spark(with_kafka=True, app_name="binance_stream_processor"):
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.appName(app_name).master(SPARK_MASTER)
               .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "3")           # small data: 3, not 200
               # Binance payloads use e/E, t/T, v/V, q/Q as DIFFERENT fields: Spark must not
               # treat names case-insensitively, or it calls them ambiguous
               .config("spark.sql.caseSensitive", "true")
               .config("spark.sql.streaming.stateStore.providerClass",
                       "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"))
    if with_kafka:
        builder = builder.config("spark.jars.packages", kafka_package())
    return builder.getOrCreate()


# Every source the processor reads has these columns, whether it's Kafka or a test fixture.
SOURCE_COLUMNS = ["topic", "partition", "offset", "kafka_timestamp", "key", "raw_value"]


def read_kafka(spark, topics):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", "earliest")              # first start: everything Kafka still keeps
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)  # catch up in bounded steps
            .option("failOnDataLoss", "false")                  # retention expired = skip ahead, don't crash
            .load()
            .selectExpr("topic", "partition", "offset", "timestamp AS kafka_timestamp",
                        "CAST(key AS STRING) AS key", "CAST(value AS STRING) AS raw_value"))


def _schemas():
    from pyspark.sql import types as T
    trade = T.StructType([
        T.StructField("stream", T.StringType()),
        T.StructField("received_at", T.LongType()),
        T.StructField("data", T.StructType([
            T.StructField("e", T.StringType()), T.StructField("E", T.LongType()),
            T.StructField("s", T.StringType()), T.StructField("a", T.LongType()),
            T.StructField("p", T.StringType()), T.StructField("q", T.StringType()),
            T.StructField("f", T.LongType()), T.StructField("l", T.LongType()),
            T.StructField("T", T.LongType()), T.StructField("m", T.BooleanType()),
        ])),
    ])
    kline = T.StructType([
        T.StructField("stream", T.StringType()),
        T.StructField("received_at", T.LongType()),
        T.StructField("data", T.StructType([
            T.StructField("e", T.StringType()), T.StructField("E", T.LongType()),
            T.StructField("s", T.StringType()),
            T.StructField("k", T.StructType([
                T.StructField("t", T.LongType()), T.StructField("T", T.LongType()),
                T.StructField("s", T.StringType()), T.StructField("i", T.StringType()),
                T.StructField("o", T.StringType()), T.StructField("c", T.StringType()),
                T.StructField("h", T.StringType()), T.StructField("l", T.StringType()),
                T.StructField("v", T.StringType()), T.StructField("n", T.LongType()),
                T.StructField("x", T.BooleanType()), T.StructField("q", T.StringType()),
                T.StructField("V", T.StringType()), T.StructField("Q", T.StringType()),
            ])),
        ])),
    ])
    return trade, kline


def _decimal(column):
    from pyspark.sql import functions as F
    return F.expr(f"try_cast({column} AS DECIMAL(38,9))")     # bad text -> NULL, never a crash


def _first_error(*checks):
    """First failing rule wins, same as the batch validator. NULL = the row is valid."""
    from pyspark.sql import functions as F
    return F.coalesce(*[F.when(condition, F.lit(message)) for condition, message in checks])


def parse_trades(source):
    """Kafka rows of the trades topic -> typed trades + error_message (NULL when valid)."""
    from pyspark.sql import functions as F
    trade_schema, _ = _schemas()
    j = F.col("j")
    parsed = (source.filter(F.col("topic") == TOPIC_TRADES)
              .withColumn("j", F.from_json("raw_value", trade_schema))
              .select(
                  "topic", "partition", "offset", "raw_value",
                  j["data"]["s"].alias("symbol"),
                  j["data"]["a"].alias("agg_trade_id"),
                  _decimal("j.data.p").alias("price"),
                  _decimal("j.data.q").alias("quantity"),
                  j["data"]["f"].alias("first_trade_id"),
                  j["data"]["l"].alias("last_trade_id"),
                  F.timestamp_millis(j["data"]["T"]).alias("trade_time"),
                  F.timestamp_millis(j["data"]["E"]).alias("event_time"),
                  F.timestamp_millis(j["received_at"]).alias("received_at"),
                  j["data"]["m"].alias("is_buyer_maker"),
              ))
    required = ["symbol", "agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id",
                "trade_time", "received_at"]
    missing = F.concat_ws(", ", *[F.when(F.col(c).isNull(), F.lit(c)) for c in required])
    return parsed.withColumn("error_message", _first_error(
        (missing != "", F.concat(F.lit("null or unparseable: "), missing)),
        (F.col("price") <= 0, "non-positive price"),
        (F.col("quantity") <= 0, "non-positive quantity"),
        (F.col("last_trade_id") < F.col("first_trade_id"), "trade id range reversed"),
        (F.col("trade_time") > F.col("received_at") + F.expr("INTERVAL 5 MINUTES"),
         "trade time more than 5 minutes in the future"),
    ))


def parse_klines(source):
    """Kafka rows of the klines topic -> typed klines + error_message (NULL when valid)."""
    from pyspark.sql import functions as F
    _, kline_schema = _schemas()
    k = F.col("j")["data"]["k"]
    parsed = (source.filter(F.col("topic") == TOPIC_KLINES)
              .withColumn("j", F.from_json("raw_value", kline_schema))
              .select(
                  "topic", "partition", "offset", "raw_value",
                  F.col("j")["data"]["s"].alias("symbol"),
                  F.timestamp_millis(k["t"]).alias("open_time"),
                  F.timestamp_millis(k["T"]).alias("close_time"),
                  _decimal("j.data.k.o").alias("open"),
                  _decimal("j.data.k.h").alias("high"),
                  _decimal("j.data.k.l").alias("low"),
                  _decimal("j.data.k.c").alias("close"),
                  _decimal("j.data.k.v").alias("volume"),
                  _decimal("j.data.k.q").alias("quote_volume"),
                  k["n"].alias("trade_count"),
                  _decimal("j.data.k.V").alias("taker_buy_base_volume"),
                  _decimal("j.data.k.Q").alias("taker_buy_quote_volume"),
                  k["x"].alias("is_closed"),
                  F.timestamp_millis(F.col("j")["data"]["E"]).alias("event_time"),
              ))
    required = ["symbol", "open_time", "close_time", "open", "high", "low", "close", "volume",
                "quote_volume", "trade_count", "is_closed", "event_time"]
    missing = F.concat_ws(", ", *[F.when(F.col(c).isNull(), F.lit(c)) for c in required])
    o, h, lo, c = F.col("open"), F.col("high"), F.col("low"), F.col("close")
    return parsed.withColumn("error_message", _first_error(
        (missing != "", F.concat(F.lit("null or unparseable: "), missing)),
        (F.col("close_time") <= F.col("open_time"), "close_time is not after open_time"),
        (F.least(o, h, lo, c) <= 0, "non-positive price"),
        (h < lo, "high below low"),
        (~((lo <= o) & (o <= h) & (lo <= c) & (c <= h)), "open/close outside low/high range"),
        ((F.col("volume") < 0) | (F.col("trade_count") < 0), "negative volume or trade count"),
    ))


def build_candles(trades):
    """Valid trades -> 1-minute candles on EVENT time (when the trade happened, not when it arrived).

    The watermark lets a trade arrive up to WATERMARK late and still land in its minute; after
    that the minute's state is dropped. dropDuplicatesWithinWatermark removes an aggTrade that
    reaches us twice, so a replay can never double-count volume.
    """
    from pyspark.sql import functions as F
    valid = (trades.filter(F.col("error_message").isNull())
             .withWatermark("trade_time", WATERMARK)
             .dropDuplicatesWithinWatermark(["symbol", "agg_trade_id"]))
    return (valid
            .groupBy(F.window("trade_time", "1 minute"), "symbol")
            .agg(
                F.min_by("price", "agg_trade_id").alias("open"),   # first trade of the minute
                F.max("price").alias("high"),
                F.min("price").alias("low"),
                F.max_by("price", "agg_trade_id").alias("close"),  # last trade of the minute
                F.sum("quantity").alias("volume"),
                F.sum(F.col("price") * F.col("quantity")).alias("quote_volume"),
                # one aggTrade can bundle several trades: count them like Binance's kline does
                F.sum(F.col("last_trade_id") - F.col("first_trade_id") + 1).alias("trade_count"),
                F.count(F.lit(1)).alias("agg_trade_count"),
                F.min("agg_trade_id").alias("first_agg_id"),
                F.max("agg_trade_id").alias("last_agg_id"),
            )
            .select(
                "symbol",
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "open", "high", "low", "close",
                F.col("volume").cast("decimal(38,9)").alias("volume"),
                F.col("quote_volume").cast("decimal(38,9)").alias("quote_volume"),
                (F.col("quote_volume") / F.col("volume")).cast("decimal(38,9)").alias("vwap"),
                "trade_count", "agg_trade_count", "first_agg_id", "last_agg_id",
            ))


def bad_messages(source):
    """Invalid trades and klines in one shape, for the dead-letter sinks."""
    from pyspark.sql import functions as F
    columns = ["topic", "partition", "offset", "raw_value", "error_message"]
    return (parse_trades(source).select(*columns)
            .unionByName(parse_klines(source).select(*columns))
            .filter(F.col("error_message").isNotNull()))


# ==================================================
# 4. Sinks (foreachBatch writers)
# ==================================================

def record_batch(query_name, batch_id, rows_in, rows_written, rows_bad, started):
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO stream.processor_batches (query_name, batch_id, rows_in, rows_written, rows_bad, duration_ms) "
            "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (query_name, batch_id) DO UPDATE SET "
            "rows_in = EXCLUDED.rows_in, rows_written = EXCLUDED.rows_written, rows_bad = EXCLUDED.rows_bad, "
            "duration_ms = EXCLUDED.duration_ms, finished_at = now()",
            (query_name, batch_id, rows_in, rows_written, rows_bad, int((time.monotonic() - started) * 1000)),
        )


class BronzeWriter:
    """Raw messages -> Parquet, one file per (topic, day) per micro-batch.

    Files are named after the batch id, so if Spark replays a batch after a crash it
    overwrites the same file instead of adding a duplicate: exactly-once in the lake.
    Destination: s3://<bucket>/stream/bronze/topic=<trades|klines>/dt=<day>/ or local disk.
    """

    def __init__(self, bucket=S3_BUCKET, local_dir=STREAM_DIR / "bronze", region=AWS_REGION):
        self.bucket, self.local_dir = bucket, Path(local_dir)
        self.s3 = None
        if bucket:
            import boto3
            self.s3 = boto3.client("s3", region_name=region)

    def __call__(self, batch_df, batch_id):
        import pyarrow.parquet as pq
        from pyspark.sql import functions as F

        started = time.monotonic()
        table = (batch_df.withColumn("dt", F.date_format("kafka_timestamp", "yyyy-MM-dd"))
                 .toArrow())
        rows = table.num_rows
        if rows:
            topics = table.column("topic").to_pylist()
            days = table.column("dt").to_pylist()
            for topic, day in sorted(set(zip(topics, days))):
                mask = [t == topic and d == day for t, d in zip(topics, days)]
                part = table.filter(mask).drop_columns(["topic", "dt"])   # both live in the path
                key = (f"stream/bronze/topic={TOPIC_SHORT_NAMES.get(topic, topic)}/dt={day}/"
                       f"batch-{batch_id:010d}.parquet")
                if self.s3:
                    buffer = io.BytesIO()
                    pq.write_table(part, buffer, compression="snappy")
                    self.s3.put_object(Bucket=self.bucket, Key=key, Body=buffer.getvalue())
                else:
                    path = self.local_dir.parent.parent / key
                    path.parent.mkdir(parents=True, exist_ok=True)
                    pq.write_table(part, path, compression="snappy")
        record_batch("bronze", batch_id, rows, rows, 0, started)


def candles_writer(batch_df, batch_id):
    """Upsert updated minutes. In update mode Spark sends each changed minute's FULL values."""
    from psycopg2.extras import execute_values

    started = time.monotonic()
    columns = ["symbol", "window_start", "window_end", "open", "high", "low", "close", "volume",
               "quote_volume", "vwap", "trade_count", "agg_trade_count", "first_agg_id", "last_agg_id"]
    rows = [tuple(r[c] for c in columns) for r in batch_df.select(*columns).collect()]
    if rows:
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns[2:])
        with get_connection() as connection, connection.cursor() as cursor:
            execute_values(cursor,
                           f"INSERT INTO stream.live_candles_1m ({', '.join(columns)}) VALUES %s "
                           f"ON CONFLICT (symbol, window_start) DO UPDATE SET {updates}, updated_at = now()",
                           rows)
    record_batch("candles", batch_id, len(rows), len(rows), 0, started)


def klines_writer(batch_df, batch_id):
    """Upsert Binance klines. An older update can never overwrite a newer one (event_time guard)."""
    from psycopg2.extras import execute_values
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    started = time.monotonic()
    columns = ["symbol", "open_time", "close_time", "open", "high", "low", "close", "volume",
               "quote_volume", "trade_count", "taker_buy_base_volume", "taker_buy_quote_volume",
               "is_closed", "event_time"]
    valid = batch_df.filter(F.col("error_message").isNull())
    latest = (valid.withColumn("rank", F.row_number().over(
                  Window.partitionBy("symbol", "open_time").orderBy(F.col("event_time").desc())))
              .filter("rank = 1").select(*columns))
    rows = [tuple(r[c] for c in columns) for r in latest.collect()]
    if rows:
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns[2:])
        with get_connection() as connection, connection.cursor() as cursor:
            execute_values(cursor,
                           f"INSERT INTO stream.binance_klines_1m ({', '.join(columns)}) VALUES %s "
                           f"ON CONFLICT (symbol, open_time) DO UPDATE SET {updates}, updated_at = now() "
                           f"WHERE EXCLUDED.event_time >= stream.binance_klines_1m.event_time",
                           rows)
    record_batch("klines", batch_id, batch_df.count(), len(rows), 0, started)


class DeadLetterWriter:
    """Invalid messages -> Kafka DLQ topic (for replay) and stream.dead_letters (to query)."""

    def __init__(self, send_to_kafka=True):
        self.send_to_kafka = send_to_kafka

    def __call__(self, batch_df, batch_id):
        from psycopg2.extras import execute_values

        started = time.monotonic()
        rows = [(r.topic, r.partition, r.offset, r.raw_value, r.error_message)
                for r in batch_df.collect()]
        if rows:
            with get_connection() as connection, connection.cursor() as cursor:
                execute_values(cursor,
                               "INSERT INTO stream.dead_letters (topic, kafka_partition, kafka_offset, raw_value, error_message) "
                               "VALUES %s ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING", rows)
            if self.send_to_kafka:
                (batch_df.selectExpr("CAST(topic AS STRING) AS key",
                                     "to_json(struct(topic, partition, offset, raw_value, error_message)) AS value")
                 .write.format("kafka")
                 .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
                 .option("topic", TOPIC_DLQ)
                 .save())
        record_batch("dlq", batch_id, len(rows), len(rows), len(rows), started)


# ==================================================
# 5. Athena table over the bronze files
# ==================================================

def ensure_athena_bronze_table(bucket=S3_BUCKET, region=AWS_REGION, database=ATHENA_STREAM_DATABASE,
                               workgroup=ATHENA_WORKGROUP, timeout=120):
    """External table with partition projection: new topic/day folders are queryable at once,
    no MSCK REPAIR or crawler needed. DDL scans no data, so it costs nothing."""
    if not bucket:
        logger.info("S3_BUCKET not set: bronze stays local, no Athena table")
        return
    import boto3
    athena = boto3.client("athena", region_name=region)
    location = f"s3://{bucket}/stream/bronze/"
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    statements = [
        f"CREATE DATABASE IF NOT EXISTS `{database}`",
        f"""CREATE EXTERNAL TABLE IF NOT EXISTS `{database}`.`bronze_events` (
  `partition` int,
  `offset` bigint,
  `kafka_timestamp` timestamp,
  `key` string,
  `raw_value` string
)
PARTITIONED BY (`topic` string, `dt` string)
STORED AS PARQUET
LOCATION '{location}'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.topic.type' = 'enum',
  'projection.topic.values' = 'trades,klines',
  'projection.dt.type' = 'date',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.range' = '{today},NOW',
  'storage.location.template' = '{location}topic=${{topic}}/dt=${{dt}}/'
)""",
    ]
    for sql in statements:
        execution = athena.start_query_execution(
            QueryString=sql, WorkGroup=workgroup,
            ResultConfiguration={"OutputLocation": f"s3://{bucket}/athena-results/"})["QueryExecutionId"]
        deadline = time.time() + timeout
        while True:
            status = athena.get_query_execution(QueryExecutionId=execution)["QueryExecution"]["Status"]
            if status["State"] == "SUCCEEDED":
                break
            if status["State"] in ("FAILED", "CANCELLED") or time.time() > deadline:
                raise RuntimeError(f"Athena DDL failed: {status.get('StateChangeReason')}\n{sql}")
            time.sleep(1)
    logger.info(f"Athena table {database}.bronze_events ready over {location}")


# ==================================================
# 6. Wiring: the four streaming queries
# ==================================================

def start_queries(spark, source=None, checkpoint_dir=CHECKPOINT_DIR, bronze_writer=None,
                  dead_letter_writer=None, available_now=False):
    """Start every query and return them. `source` defaults to Kafka; tests pass a file stream.

    available_now=True processes what's there and stops (tests, catch-up runs).
    """
    source = source if source is not None else read_kafka(spark, [TOPIC_TRADES, TOPIC_KLINES])
    bronze_writer = bronze_writer or BronzeWriter()
    dead_letter_writer = dead_letter_writer or DeadLetterWriter()
    checkpoint_dir = Path(checkpoint_dir)

    def trigger(writer, interval):
        return writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime=interval)

    def start(name, frame, sink, interval, output_mode="append"):
        writer = (frame.writeStream.queryName(name).outputMode(output_mode).foreachBatch(sink)
                  .option("checkpointLocation", str(checkpoint_dir / name)))
        return trigger(writer, interval).start()

    trades = parse_trades(source)
    return [
        start("bronze", source.select(*SOURCE_COLUMNS), bronze_writer, BRONZE_TRIGGER),
        start("candles", build_candles(trades), candles_writer, CANDLE_TRIGGER, output_mode="update"),
        start("klines", parse_klines(source), klines_writer, CANDLE_TRIGGER),
        start("dlq", bad_messages(source), dead_letter_writer, CANDLE_TRIGGER),
    ]