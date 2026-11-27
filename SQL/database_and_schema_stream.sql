-- Stream pipeline tables. Raw events never land here (tens of millions of trades a day):
-- they go to S3 (bronze). Postgres only holds small, query-ready live tables.

CREATE SCHEMA IF NOT EXISTS stream;

-- 1-minute candles built by Spark from raw trades (aggTrade). Spark re-emits a minute
-- every time a late trade changes it, so rows are upserted until the watermark closes it.
CREATE TABLE IF NOT EXISTS stream.live_candles_1m (
    symbol          TEXT          NOT NULL,
    window_start    TIMESTAMPTZ   NOT NULL,
    window_end      TIMESTAMPTZ   NOT NULL,
    open            NUMERIC(38,9) NOT NULL,
    high            NUMERIC(38,9) NOT NULL,
    low             NUMERIC(38,9) NOT NULL,
    close           NUMERIC(38,9) NOT NULL,
    volume          NUMERIC(38,9) NOT NULL,
    quote_volume    NUMERIC(38,9) NOT NULL,
    vwap            NUMERIC(38,9),
    trade_count     BIGINT        NOT NULL,     -- individual trades, comparable with kline n
    agg_trade_count BIGINT        NOT NULL,     -- aggTrade messages
    first_agg_id    BIGINT,
    last_agg_id     BIGINT,
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, window_start),
    CONSTRAINT live_candle_prices CHECK (low > 0 AND low <= open AND low <= close AND high >= open AND high >= close)
);

-- Binance's own 1-minute klines from the kline_1m stream. The open minute is upserted
-- every couple of seconds; is_closed flips to true when the minute ends.
CREATE TABLE IF NOT EXISTS stream.binance_klines_1m (
    symbol                  TEXT          NOT NULL,
    open_time               TIMESTAMPTZ   NOT NULL,
    close_time              TIMESTAMPTZ   NOT NULL,
    open                    NUMERIC(38,9) NOT NULL,
    high                    NUMERIC(38,9) NOT NULL,
    low                     NUMERIC(38,9) NOT NULL,
    close                   NUMERIC(38,9) NOT NULL,
    volume                  NUMERIC(38,9) NOT NULL,
    quote_volume            NUMERIC(38,9) NOT NULL,
    trade_count             BIGINT        NOT NULL,
    taker_buy_base_volume   NUMERIC(38,9),
    taker_buy_quote_volume  NUMERIC(38,9),
    is_closed               BOOLEAN       NOT NULL,
    event_time              TIMESTAMPTZ   NOT NULL,   -- Binance's timestamp of the latest update
    updated_at              TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, open_time)
);

-- Messages that failed validation (also sent to the Kafka DLQ topic). Same idea as
-- quarantine.rejected_records in batch.
CREATE TABLE IF NOT EXISTS stream.dead_letters (
    dead_letter_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic            TEXT        NOT NULL,
    kafka_partition  INTEGER,
    kafka_offset     BIGINT,
    raw_value        TEXT,
    error_message    TEXT        NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, kafka_partition, kafka_offset)          -- a replayed batch can't double-insert
);

-- One row per Spark micro-batch per query: the stream's heartbeat and throughput log.
CREATE TABLE IF NOT EXISTS stream.processor_batches (
    query_name    TEXT        NOT NULL,
    batch_id      BIGINT      NOT NULL,
    rows_in       BIGINT      NOT NULL,
    rows_written  BIGINT      NOT NULL,
    rows_bad      BIGINT      NOT NULL DEFAULT 0,
    duration_ms   BIGINT      NOT NULL,
    finished_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (query_name, batch_id)
);

-- Stream vs Binance: does the candle we built from raw trades match Binance's official one?
-- Only closed minutes the watermark has finished with (older than 3 minutes) are judged.
CREATE OR REPLACE VIEW stream.v_candle_reconciliation AS
SELECT
    COALESCE(l.symbol, k.symbol)                                   AS symbol,
    COALESCE(l.window_start, k.open_time)                          AS minute,
    l.close                                                        AS stream_close,
    k.close                                                        AS binance_close,
    l.volume                                                       AS stream_volume,
    k.volume                                                       AS binance_volume,
    l.trade_count                                                  AS stream_trades,
    k.trade_count                                                  AS binance_trades,
    CASE WHEN k.volume > 0 THEN (l.volume - k.volume) / k.volume END AS volume_diff_pct,
    CASE
        WHEN l.symbol IS NULL THEN 'missing_in_stream'
        WHEN k.symbol IS NULL THEN 'missing_in_binance'
        -- same last price, same number of trades AND same volume: we saw exactly what Binance saw
        WHEN l.close = k.close AND l.trade_count = k.trade_count AND l.volume = k.volume THEN 'match'
        -- within 0.1% volume: a few trades lost, e.g. during a websocket reconnect
        WHEN abs(l.volume - k.volume) <= 0.001 * k.volume THEN 'near_match'
        ELSE 'mismatch'
    END                                                            AS status
FROM stream.live_candles_1m l
FULL OUTER JOIN stream.binance_klines_1m k
    ON k.symbol = l.symbol AND k.open_time = l.window_start
WHERE COALESCE(l.window_start, k.open_time) < now() - interval '3 minutes'
  AND (k.symbol IS NULL OR k.is_closed);

-- Volume spikes: a minute trading at 3x or more its trailing 30-minute average.
CREATE OR REPLACE VIEW stream.v_volume_spikes AS
WITH with_history AS (
    SELECT
        symbol,
        window_start,
        close,
        quote_volume,
        avg(quote_volume) OVER (
            PARTITION BY symbol ORDER BY window_start
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING)             AS avg_quote_volume_30m,
        count(*) OVER (
            PARTITION BY symbol ORDER BY window_start
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING)             AS minutes_in_window
    FROM stream.live_candles_1m
)
SELECT
    symbol,
    window_start,
    close,
    quote_volume,
    avg_quote_volume_30m,
    quote_volume / NULLIF(avg_quote_volume_30m, 0)                 AS volume_ratio,
    quote_volume >= 3 * avg_quote_volume_30m                       AS is_spike
FROM with_history
WHERE minutes_in_window = 30;                                      -- only judge with a full 30-minute history
