# ==================================================
# 1. Imports and basic configuration
# ==================================================

import hashlib
import io
import json
import logging
import os
import shutil
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import Json, execute_values
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Spark and pyarrow are imported inside the backfill code only, so the daily run
# does not need a JVM

# Reads .env (searches upward from this file). Real environment variables win over .env.
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Public Binance endpoints hold no secrets, so defaults are safe if .env is missing
BINANCE_API_KLINES_URL = (
    os.getenv("BINANCE_REST_API_KEY") or "https://data-api.binance.vision/api/v3/klines"
)
BINANCE_EXCHANGE_INFO_URL = (
    os.getenv("BINANCE_EXCHANGE_INFO_KEY") or "https://api.binance.com/api/v3/exchangeInfo"
)
BINANCE_FUNDING_RATE_URL = (
    os.getenv("BINANCE_FUNDING_RATE_KEY") or "https://fapi.binance.com/fapi/v1/fundingRate"
)
# Bulk monthly kline dumps (zipped CSVs), used by the Spark backfill
BINANCE_VISION_KLINES_URL = (
    os.getenv("BINANCE_VISION_KLINES_URL") or "https://data.binance.vision/data/spot/monthly/klines"
)

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# Local "lake" folders for the backfill. Add data/ to .gitignore.
DATA_DIR = Path(os.getenv("PIPELINE_DATA_DIR", "data"))
LANDING_DIR = DATA_DIR / "landing" / "binance_vision"   # bronze: CSVs exactly as downloaded
LAKE_DIR = DATA_DIR / "lake"                             # silver: cleaned Parquet from Spark

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")

# Export to the AWS lake. Credentials (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
# AWS_DEFAULT_REGION) are read by boto3 itself from the environment / .env.
S3_BUCKET = os.getenv("S3_BUCKET")
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "ap-southeast-1")
ATHENA_STAGING_DATABASE = os.getenv("ATHENA_STAGING_DATABASE", "binance_staging")
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "primary")
EXPORT_DIR = DATA_DIR / "export"     # Parquet is written here first, deleted after the load


# ==================================================
# 2. Constants
# ==================================================

SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
           "SOLUSDT", "DOGEUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT",
           "AVAXUSDT", "SHIBUSDT", "UNIUSDT", "LINKUSDT", "ATOMUSDT"]

# Futures can name symbols differently from spot (SHIB is listed as 1000SHIBUSDT)
FUTURES_SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
                   "SOLUSDT", "DOGEUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT",
                   "AVAXUSDT", "1000SHIBUSDT", "UNIUSDT", "LINKUSDT", "ATOMUSDT"]
SPOT_TO_FUTURES = dict(zip(SYMBOLS, FUTURES_SYMBOLS))

KLINE_INTERVALS = ["1m", "30m", "1h", "1d", "1w", "1M"]

# Pagination: Binance returns at most 1000 rows per call. 100 pages = 100k rows per
# symbol/interval per run, then the rest comes on the next run.
PAGE_LIMIT = 1000
MAX_PAGES = 100

# ---------- backfill (how far back) ----------
# Big intervals: bulk monthly files + Spark. Value = months of history.
#   1m:  24 months  -> about 1M rows per symbol, 15.8M total. Older 1m data is rarely used.
#   30m/1h: 72 months (6 years) -> covers the 2021 bull run, the 2022 crash, the 2024 halving.
SPARK_BACKFILL_MONTHS = {"1m": 24, "30m": 72, "1h": 72}
# Small intervals: full history, few enough rows to page through the REST API.
API_BACKFILL_INTERVALS = ["1d", "1w", "1M"]
API_BACKFILL_START = "2017-08-01"       # Binance spot history starts mid-2017
FUNDING_BACKFILL_START = "2019-09-01"   # USDT-M perpetual funding starts Sep 2019

# Binance kline arrays come in this order (REST and the bulk CSVs alike)
KLINE_COLUMNS = ["open_time", "open", "high", "low", "close", "volume", "close_time",
                 "quote_volume", "trade_count", "taker_buy_base_volume",
                 "taker_buy_quote_volume", "ignore"]

# staging.funding_rates.rate_type is NOT NULL. Used only when the API response has no rateType.
DEFAULT_RATE_TYPE = "FUNDING"

# Column lists in the same spelling as the DDL (raw keeps Binance's camelCase)
RAW_KLINES_COLUMNS = ["market", "open_time", "open", "high", "low", "close", "volume",
                      "close_time", "quote_volume", "trade_count", "taker_buy_base_volume",
                      "taker_buy_quote_volume", "ignore", "symbol", "interval", "run_id"]

RAW_FUNDING_COLUMNS = ["market", "symbol", "fundingTime", "fundingRate", "markPrice",
                       "rateType", "run_id"]

RAW_EXCHANGE_COLUMNS = ["market", "symbol", "status", "baseAsset", "baseAssetPrecision",
                        "quoteAsset", "quotePrecision", "quoteAssetPrecision",
                        "baseCommissionPrecision", "quoteCommissionPrecision", "orderTypes",
                        "icebergAllowed", "ocoAllowed", "otoAllowed", "opoAllowed",
                        "quoteOrderQtyMarketAllowed", "allowTrailingStop",
                        "cancelReplaceAllowed", "amendAllowed", "pegInstructionsAllowed",
                        "isSpotTradingAllowed", "isMarginTradingAllowed", "filters",
                        "permissions", "permissionSets", "defaultSelfTradePreventionMode",
                        "allowedSelfTradePreventionModes", "run_id"]

RAW_EXCHANGE_JSON_COLUMNS = ("orderTypes", "filters", "permissions", "permissionSets",
                             "allowedSelfTradePreventionModes")

STAGING_KLINES_COLUMNS = ["symbol", "market", "interval", "open_time", "close_time", "open",
                          "high", "low", "close", "volume", "quote_volume", "trade_count",
                          "taker_buy_base_volume", "taker_buy_quote_volume", "run_id"]
KLINES_KEY = ["symbol", "interval", "open_time", "market"]

STAGING_FUNDING_COLUMNS = ["symbol", "market", "funding_time", "funding_rate", "mark_price",
                           "rate_type", "run_id"]
FUNDING_KEY = ["symbol", "funding_time", "rate_type", "market"]

STAGING_EXCHANGE_COLUMNS = ["symbol", "observed_at", "market", "status", "base_asset",
                            "quote_asset", "base_asset_precision", "quote_asset_precision",
                            "base_commission_precision", "quote_commission_precision",
                            "order_types", "allowed_self_trade_prevention_modes",
                            "default_self_trade_prevention_mode", "iceberg_allowed",
                            "oco_allowed", "oto_allowed", "opo_allowed",
                            "quote_order_qty_market_allowed", "allow_trailing_stop",
                            "cancel_replace_allowed", "amend_allowed",
                            "peg_instructions_allowed", "is_spot_trading_allowed",
                            "is_margin_trading_allowed", "tick_size", "step_size",
                            "min_notional", "row_hash", "run_id"]

# Only business columns go into the hash (no ids, no timestamps), so a new row_hash means
# the symbol's configuration really changed
EXCHANGE_HASH_COLUMNS = [c for c in STAGING_EXCHANGE_COLUMNS
                         if c not in ("symbol", "observed_at", "market", "row_hash", "run_id")]

# Bulk files name the monthly interval "1mo" instead of "1M"
VISION_INTERVAL_NAMES = {"1M": "1mo"}

# Spark quarantines at most this many bad rows into Postgres (all of them still go to Parquet)
MAX_QUARANTINE_ROWS = 10_000


# ==================================================
# 3. Small helpers
# ==================================================

def _is_null(value):
    """True for None, NaN, NaT and pd.NA (scalars only, lists and dicts are not null)."""
    if value is None or value is pd.NaT or value is pd.NA:
        return True
    return isinstance(value, float) and value != value


def _py(value):
    """Turn pandas/numpy scalars into plain Python so psycopg2 can adapt them."""
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, np.generic):
        return value.item()
    return value


def _to_decimal(value):
    """'73256.00000000' -> Decimal. Empty or unparseable -> None. Decimal avoids float rounding."""
    if _is_null(value):
        return None
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _to_utc(series):
    """Binance millisecond epoch -> timezone-aware UTC timestamps (bad values become NaT)."""
    return pd.to_datetime(pd.to_numeric(series, errors="coerce"), unit="ms", utc=True)


def _filter_value(filters, filter_types, key):
    """Pick one value out of exchangeInfo's filters list, matching on filterType (never on position)."""
    if not isinstance(filters, list):
        return None
    for wanted in filter_types:
        for item in filters:
            if isinstance(item, dict) and item.get("filterType") == wanted and key in item:
                return _to_decimal(item[key])
    return None


def _json_dumps(obj):
    return json.dumps(obj, default=str, sort_keys=True)


def now_ms():
    return int(time.time() * 1000)


def date_to_ms(day):
    """'2017-08-01' -> epoch ms at 00:00 UTC."""
    return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)


def current_month_start_ms():
    """00:00 UTC on the 1st of this month = where the monthly bulk files stop."""
    today = datetime.now(timezone.utc)
    return int(datetime(today.year, today.month, 1, tzinfo=timezone.utc).timestamp() * 1000)


def last_complete_months(count):
    """The last `count` finished months, oldest first, as 'YYYY-MM'."""
    today = datetime.now(timezone.utc)
    year, month = today.year, today.month
    months = []
    for _ in range(count):
        month -= 1
        if month == 0:
            year, month = year - 1, 12
        months.append(f"{year:04d}-{month:02d}")
    return months[::-1]


def make_session():
    """requests Session that retries 429 and 5xx with backoff."""
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


@contextmanager
def get_connection():
    """Open a connection, commit on success, roll back on error, always close."""
    connection = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=10,
    )
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


# ==================================================
# 4. Audit Layer
# ==================================================

class PipelineAudit:
    """One row in audit.pipeline_runs per run.

    Each dataset task adds its own counts with add_counts(), so separate Airflow tasks can
    share one run_id. extracted = loaded + rejected + skipped always holds (see the DDL check).
    """

    def start_run(self, pipeline_name):
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO audit.pipeline_runs (pipeline_name, status) "
                "VALUES (%s, 'running') RETURNING run_id",
                (pipeline_name,),
            )
            run_id = cursor.fetchone()[0]
        logger.info(f"Pipeline run started: {run_id} ({pipeline_name})")
        return str(run_id)

    def add_counts(self, run_id, extracted=0, loaded=0, rejected=0, skipped=0, note=None):
        """Atomic increments, so tasks running at the same time cannot overwrite each other."""
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE audit.pipeline_runs SET "
                "records_extracted = records_extracted + %s, "
                "records_loaded = records_loaded + %s, "
                "records_rejected = records_rejected + %s, "
                "records_skipped = records_skipped + %s, "
                "error_message = NULLIF(concat_ws('; ', error_message, %s), '') "
                "WHERE run_id = %s",
                (extracted, loaded, rejected, skipped, note, run_id),
            )

    def add_note(self, run_id, note):
        self.add_counts(run_id, note=note)

    def finish_run(self, run_id, status, error_message=None):
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE audit.pipeline_runs SET status = %s, finished_at = now(), "
                "error_message = NULLIF(concat_ws('; ', error_message, %s), '') "
                "WHERE run_id = %s",
                (status, error_message, run_id),
            )
        logger.info(f"Pipeline run {run_id} finished: {status}")


# ==================================================
# 5. Extract Layer (REST API)
# ==================================================

class BinanceExtractor:
    def __init__(self,
                 klines_url=BINANCE_API_KLINES_URL,
                 exchange_info_url=BINANCE_EXCHANGE_INFO_URL,
                 funding_rate_url=BINANCE_FUNDING_RATE_URL,
                 timeout=10,
                 max_pages=MAX_PAGES,
                 page_pause=0.1):
        self.klines_url = klines_url
        self.exchange_info_url = exchange_info_url
        self.funding_rate_url = funding_rate_url
        self.timeout = timeout
        self.max_pages = max_pages
        self.page_pause = page_pause   # small gap between pages, to stay polite on rate limits
        self.session = make_session()
        self.logger = logging.getLogger(__name__)

    # ---------- generic helpers ----------
    def _get_json(self, url, params):
        response = self.session.get(url, params=params, timeout=self.timeout)
        response.raise_for_status()
        return response.json()

    def _paginate(self, url, params, start_time, time_of, label):
        """Walk forward from start_time, PAGE_LIMIT rows at a time, until a short page."""
        rows, cursor = [], start_time
        for _ in range(self.max_pages):
            page = self._get_json(url, {**params, "startTime": cursor, "limit": PAGE_LIMIT})
            if not isinstance(page, list):
                raise ValueError(f"Unexpected response for {label}: {type(page).__name__}")
            if not page:
                break
            rows.extend(page)
            if len(page) < PAGE_LIMIT:
                break
            cursor = time_of(page[-1]) + 1
            time.sleep(self.page_pause)
        else:
            self.logger.warning(f"{label}: hit max_pages={self.max_pages}, the rest comes next run")
        return rows

    # ---------- KLINES ----------
    def KlinesConfiguration(self, symbols=None, intervals=None, start_times=None):
        """start_times: {(symbol, interval): epoch ms}. Missing -> just the latest PAGE_LIMIT candles."""
        start_times = start_times or {}
        configurations = []
        for symbol in symbols or SYMBOLS:
            for interval in intervals or KLINE_INTERVALS:
                configurations.append({
                    "symbol": symbol,
                    "interval": interval,
                    "start_time": start_times.get((symbol, interval)),
                })
        return configurations

    def KlinesExtractor(self, symbol, interval, start_time=None):
        try:
            cutoff = now_ms()
            params = {"symbol": symbol, "interval": interval}
            label = f"{symbol} {interval}"
            if start_time is None:
                data = self._get_json(self.klines_url, {**params, "limit": PAGE_LIMIT})
            else:
                data = self._paginate(self.klines_url, params, start_time,
                                      time_of=lambda row: row[0], label=label)
            # Closed candles only: drop anything whose close_time has not passed yet
            data = [row for row in data if row[6] < cutoff]
            df = pd.DataFrame(data, columns=KLINE_COLUMNS)
            df["market"] = "spot"
            df["symbol"] = symbol
            df["interval"] = interval
            self.logger.info(f"Klines extracted: {len(df)} closed rows for {label}")
            return df
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error in KlinesExtractor {symbol} {interval}: {e}")
            raise

    def ExtractAllKlines(self, symbols=None, intervals=None, start_times=None):
        frames, failed = [], []
        for cfg in self.KlinesConfiguration(symbols, intervals, start_times):
            try:
                frames.append(self.KlinesExtractor(**cfg))
            except Exception as e:
                self.logger.error(f"Skipping {cfg['symbol']} {cfg['interval']}: {e}")
                failed.append({"symbol": cfg["symbol"], "interval": cfg["interval"], "error": str(e)})
        if failed:
            self.logger.warning(f"Klines: {len(failed)}/{len(frames) + len(failed)} configs failed")
        frames = [f for f in frames if not f.empty]
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(
            columns=KLINE_COLUMNS + ["market", "symbol", "interval"])
        return df, failed

    # ---------- EXCHANGE INFO ----------
    def ExtractExchangeInfo(self, symbols=None):
        symbols = symbols or SYMBOLS
        try:
            params = {"symbols": json.dumps(symbols, separators=(",", ":"))}
            data = self._get_json(self.exchange_info_url, params)
            df = pd.DataFrame(data["symbols"])
            df["market"] = "spot"
            self.logger.info(f"Exchange info extracted: {len(df)}/{len(symbols)} symbols")
            return {"server_time": data["serverTime"], "data": df}
        except Exception as e:
            self.logger.error(f"Error in ExtractExchangeInfo: {e}")
            raise

    # ---------- FUNDING RATE ----------
    def FundingRateConfigurations(self, symbols=None, start_times=None):
        """start_times: {futures symbol: epoch ms}. Missing -> just the latest PAGE_LIMIT rows."""
        start_times = start_times or {}
        return [{"symbol": symbol, "start_time": start_times.get(symbol)}
                for symbol in symbols or FUTURES_SYMBOLS]

    def FundingRateExtractor(self, symbol, start_time=None):
        try:
            if start_time is None:
                data = self._get_json(self.funding_rate_url, {"symbol": symbol, "limit": PAGE_LIMIT})
                if not isinstance(data, list):
                    raise ValueError(f"Unexpected response for {symbol}: {type(data).__name__}")
            else:
                data = self._paginate(self.funding_rate_url, {"symbol": symbol}, start_time,
                                      time_of=lambda row: int(row["fundingTime"]), label=symbol)
            df = pd.DataFrame(data)
            df["market"] = "futures"
            self.logger.info(f"Funding rate extracted: {len(df)} rows for {symbol}")
            return df
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error in FundingRateExtractor {symbol}: {e}")
            raise

    def ExtractAllFundingRate(self, symbols=None, start_times=None):
        frames, failed = [], []
        for cfg in self.FundingRateConfigurations(symbols, start_times):
            try:
                frames.append(self.FundingRateExtractor(**cfg))
            except Exception as e:
                self.logger.error(f"Skipping {cfg['symbol']}: {e}")
                failed.append({"symbol": cfg["symbol"], "error": str(e)})
        if failed:
            self.logger.warning(f"Funding rate: {len(failed)}/{len(frames) + len(failed)} symbols failed")
        frames = [f for f in frames if not f.empty]
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        return df, failed


# ==================================================
# 6. Load Layer (PostgreSQL)
# ==================================================

class PostgreSQLLoader:
    """Raw gets the API data exactly as sent. Staging gets typed, validated rows."""

    def __init__(self):
        self.logger = logging.getLogger(__name__)

    # ---------- generic helpers ----------
    @staticmethod
    def _records(df, columns, json_columns=()):
        """DataFrame -> list of plain tuples, with NaN/NaT/NA turned into None."""
        json_positions = {i for i, c in enumerate(columns) if c in json_columns}
        records = []
        for row in df[columns].itertuples(index=False, name=None):
            values = []
            for i, value in enumerate(row):
                value = _py(value)
                if i in json_positions and value is not None:
                    value = Json(value)
                values.append(value)
            records.append(tuple(values))
        return records

    def _insert(self, table, df, columns, json_columns=(), conflict=None):
        """Bulk insert. Returns how many rows were really inserted (conflicts are skipped)."""
        if df.empty:
            return 0
        df = df.reindex(columns=columns)  # columns Binance did not send become NULL
        column_sql = ", ".join(f'"{c}"' for c in columns)
        query = f"INSERT INTO {table} ({column_sql}) VALUES %s"
        if conflict:
            conflict_sql = ", ".join(f'"{c}"' for c in conflict)
            query += f" ON CONFLICT ({conflict_sql}) DO NOTHING"
        query += " RETURNING 1"
        records = self._records(df, columns, json_columns)
        with get_connection() as connection, connection.cursor() as cursor:
            inserted = execute_values(cursor, query, records, page_size=5000, fetch=True)
        return len(inserted)

    # ---------- watermarks (where the last run stopped) ----------
    def get_kline_watermarks(self, market="spot"):
        """{(symbol, interval): epoch ms of the latest staged open_time}."""
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT symbol, interval, MAX(open_time) FROM staging.klines "
                "WHERE market = %s GROUP BY symbol, interval",
                (market,),
            )
            return {(s, i): int(t.timestamp() * 1000) for s, i, t in cursor.fetchall()}

    def get_funding_watermarks(self, market="futures"):
        """{symbol: epoch ms of the latest staged funding_time}."""
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT symbol, MAX(funding_time) FROM staging.funding_rates "
                "WHERE market = %s GROUP BY symbol",
                (market,),
            )
            return {s: int(t.timestamp() * 1000) for s, t in cursor.fetchall()}

    # ---------- raw (no cleaning, values stay as Binance sent them) ----------
    def load_raw_klines(self, df, run_id):
        df = df.copy()
        df["open_time"] = df["open_time"].astype(str)
        df["close_time"] = df["close_time"].astype(str)
        df["run_id"] = str(run_id)
        return self._insert("raw.klines", df, RAW_KLINES_COLUMNS)

    def load_raw_funding_rates(self, df, run_id):
        df = df.copy()
        df["run_id"] = str(run_id)
        return self._insert("raw.funding_rates", df, RAW_FUNDING_COLUMNS)

    def load_raw_exchange_info(self, df, run_id):
        df = df.copy()
        df["run_id"] = str(run_id)
        return self._insert("raw.exchange_info", df, RAW_EXCHANGE_COLUMNS,
                            json_columns=RAW_EXCHANGE_JSON_COLUMNS)

    # ---------- staging (validated rows only) ----------
    def load_staging_klines(self, df):
        return self._insert("staging.klines", df, STAGING_KLINES_COLUMNS, conflict=KLINES_KEY)

    def load_staging_funding_rates(self, df):
        return self._insert("staging.funding_rates", df, STAGING_FUNDING_COLUMNS,
                            conflict=FUNDING_KEY)

    def load_staging_exchange_info(self, df):
        """Hash gate: only insert a symbol when its configuration differs from its latest staged row."""
        if df.empty:
            return 0
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT DISTINCT ON (market, symbol) market, symbol, row_hash "
                "FROM staging.exchange_info ORDER BY market, symbol, observed_at DESC"
            )
            latest = {(m, s): h.strip() for m, s, h in cursor.fetchall()}
        changed = [latest.get((m, s)) != h
                   for m, s, h in zip(df["market"], df["symbol"], df["row_hash"])]
        return self._insert("staging.exchange_info", df[changed], STAGING_EXCHANGE_COLUMNS,
                            conflict=["symbol", "observed_at", "market"])

    def load_staging_klines_parquet(self, parquet_dir, run_id, symbols, intervals,
                                    batch_size=250_000):
        """Spark's Parquet -> staging.klines.

        COPY each batch into a temp table, then INSERT ... ON CONFLICT DO NOTHING. COPY is far
        faster than row inserts, and the temp table hop is what lets us skip duplicates.
        """
        import pyarrow as pa
        import pyarrow.csv as pa_csv
        import pyarrow.dataset as ds

        if not Path(parquet_dir).exists():
            return 0
        partitioning = ds.partitioning(
            pa.schema([("interval", pa.string()), ("symbol", pa.string())]), flavor="hive")
        dataset = ds.dataset(str(parquet_dir), format="parquet", partitioning=partitioning)
        wanted = ds.field("symbol").isin(list(symbols)) & ds.field("interval").isin(list(intervals))

        data_columns = [c for c in STAGING_KLINES_COLUMNS if c != "run_id"]
        column_sql = ", ".join(f'"{c}"' for c in STAGING_KLINES_COLUMNS)
        conflict_sql = ", ".join(f'"{c}"' for c in KLINES_KEY)
        write_options = pa_csv.WriteOptions(include_header=False)

        loaded = 0
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE tmp_klines_backfill "
                           "(LIKE staging.klines INCLUDING DEFAULTS)")
            for batch in dataset.to_batches(columns=data_columns, filter=wanted,
                                            batch_size=batch_size):
                if batch.num_rows == 0:
                    continue
                table = pa.Table.from_batches([batch]).append_column(
                    "run_id", pa.array([str(run_id)] * batch.num_rows, pa.string()))
                buffer = io.BytesIO()
                pa_csv.write_csv(table, buffer, write_options)
                buffer.seek(0)
                cursor.execute("TRUNCATE tmp_klines_backfill")
                cursor.copy_expert(
                    f"COPY tmp_klines_backfill ({column_sql}) FROM STDIN WITH (FORMAT csv)", buffer)
                cursor.execute(
                    f"INSERT INTO staging.klines ({column_sql}) "
                    f"SELECT {column_sql} FROM tmp_klines_backfill "
                    f"ON CONFLICT ({conflict_sql}) DO NOTHING")
                loaded += cursor.rowcount
                connection.commit()   # commit per batch, so a crash keeps what already loaded
                self.logger.info(f"Backfill batch: {batch.num_rows} rows read, {loaded} loaded so far")
        return loaded

    # ---------- quarantine ----------
    def load_quarantine(self, run_id, table_name, df_rejected):
        """Insert rejected rows, skipping any row already quarantined (same table + same record)."""
        if df_rejected.empty:
            return 0
        rows, seen = [], set()
        for record in df_rejected.to_dict(orient="records"):
            message = record.pop("error_message")
            record.pop("run_id", None)   # run_id differs every run, it would defeat the dedupe
            clean = {k: (None if _is_null(v) else v) for k, v in record.items()}
            payload = _json_dumps(clean)
            if payload in seen:
                continue
            seen.add(payload)
            rows.append((str(run_id), table_name, payload, message))
        with get_connection() as connection, connection.cursor() as cursor:
            inserted = execute_values(
                cursor,
                "INSERT INTO quarantine.rejected_records (run_id, table_name, record, error_message) "
                "SELECT v.run_id::uuid, v.table_name, v.record::jsonb, v.error_message "
                "FROM (VALUES %s) AS v(run_id, table_name, record, error_message) "
                "WHERE NOT EXISTS (SELECT 1 FROM quarantine.rejected_records q "
                "WHERE q.table_name = v.table_name AND q.record = v.record::jsonb) "
                "RETURNING 1",
                rows,
                fetch=True,
            )
        if len(inserted) < len(rows):
            self.logger.info(f"Quarantine {table_name}: {len(rows) - len(inserted)} already quarantined")
        return len(inserted)


# ==================================================
# 7. Transform Layer (raw shape -> staging shape)
# ==================================================

class DataTransformer:
    """Types, renames, flattening and hashing. Does not judge the data, validation does that."""

    @staticmethod
    def compute_row_hash(values):
        """SHA-256 (64 hex chars) of the business values, formatted so equal numbers hash equally."""
        parts = []
        for value in values:
            if _is_null(value):
                parts.append(None)
            elif isinstance(value, Decimal):
                parts.append(format(value.normalize(), "f"))
            elif isinstance(value, (list, tuple)):
                parts.append(list(value))
            elif isinstance(value, np.generic):
                parts.append(value.item())
            else:
                parts.append(value)
        payload = json.dumps(parts, separators=(",", ":"), default=str)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def klines(self, df_raw, run_id):
        df = df_raw.copy()
        out = pd.DataFrame({
            "symbol": df["symbol"],
            "market": df["market"],
            "interval": df["interval"],
            "open_time": _to_utc(df["open_time"]),
            "close_time": _to_utc(df["close_time"]),
            "open": df["open"].map(_to_decimal),
            "high": df["high"].map(_to_decimal),
            "low": df["low"].map(_to_decimal),
            "close": df["close"].map(_to_decimal),
            "volume": df["volume"].map(_to_decimal),
            "quote_volume": df["quote_volume"].map(_to_decimal),
            "trade_count": pd.to_numeric(df["trade_count"], errors="coerce").astype("Int64"),
            "taker_buy_base_volume": df["taker_buy_base_volume"].map(_to_decimal),
            "taker_buy_quote_volume": df["taker_buy_quote_volume"].map(_to_decimal),
        })
        out["run_id"] = str(run_id)
        return (out.drop_duplicates(subset=["market", "symbol", "interval", "open_time"])
                   .reset_index(drop=True))

    def funding_rates(self, df_raw, run_id):
        df = df_raw.copy()
        if "rateType" in df.columns:
            has_value = df["rateType"].notna() & (df["rateType"] != "")
            rate_type = df["rateType"].where(has_value, DEFAULT_RATE_TYPE)
        else:
            rate_type = DEFAULT_RATE_TYPE
        out = pd.DataFrame({
            "symbol": df["symbol"],
            "market": df["market"],
            "funding_time": _to_utc(df["fundingTime"]),
            "funding_rate": df["fundingRate"].map(_to_decimal),
            "mark_price": df["markPrice"].map(_to_decimal) if "markPrice" in df.columns else None,
            "rate_type": rate_type,
        })
        out["run_id"] = str(run_id)
        return (out.drop_duplicates(subset=["market", "symbol", "funding_time", "rate_type"])
                   .reset_index(drop=True))

    def exchange_info(self, df_raw, server_time_ms, run_id):
        df = df_raw.copy()

        def col(name):
            if name in df.columns:
                return df[name]
            return pd.Series([None] * len(df), index=df.index, dtype=object)

        def integer(name):
            return pd.to_numeric(col(name), errors="coerce").astype("Int64")

        filters = col("filters")
        out = pd.DataFrame({
            "symbol": col("symbol"),
            # observed_at = Binance's own clock for this snapshot, shared by every symbol in it
            "observed_at": pd.to_datetime(server_time_ms, unit="ms", utc=True),
            "market": col("market"),
            "status": col("status"),
            "base_asset": col("baseAsset"),
            "quote_asset": col("quoteAsset"),
            "base_asset_precision": integer("baseAssetPrecision"),
            "quote_asset_precision": integer("quoteAssetPrecision"),
            "base_commission_precision": integer("baseCommissionPrecision"),
            "quote_commission_precision": integer("quoteCommissionPrecision"),
            "order_types": col("orderTypes"),
            "allowed_self_trade_prevention_modes": col("allowedSelfTradePreventionModes"),
            "default_self_trade_prevention_mode": col("defaultSelfTradePreventionMode"),
            "iceberg_allowed": col("icebergAllowed"),
            "oco_allowed": col("ocoAllowed"),
            "oto_allowed": col("otoAllowed"),
            "opo_allowed": col("opoAllowed"),
            "quote_order_qty_market_allowed": col("quoteOrderQtyMarketAllowed"),
            "allow_trailing_stop": col("allowTrailingStop"),
            "cancel_replace_allowed": col("cancelReplaceAllowed"),
            "amend_allowed": col("amendAllowed"),
            "peg_instructions_allowed": col("pegInstructionsAllowed"),
            "is_spot_trading_allowed": col("isSpotTradingAllowed"),
            "is_margin_trading_allowed": col("isMarginTradingAllowed"),
            # flattened out of the filters JSON
            "tick_size": filters.map(lambda f: _filter_value(f, ["PRICE_FILTER"], "tickSize")),
            "step_size": filters.map(lambda f: _filter_value(f, ["LOT_SIZE"], "stepSize")),
            "min_notional": filters.map(
                lambda f: _filter_value(f, ["NOTIONAL", "MIN_NOTIONAL"], "minNotional")),
        })
        out["row_hash"] = [
            self.compute_row_hash(values)
            for values in out[EXCHANGE_HASH_COLUMNS].itertuples(index=False, name=None)
        ]
        out["run_id"] = str(run_id)
        return (out.drop_duplicates(subset=["market", "symbol", "observed_at"])
                   .reset_index(drop=True))


# ==================================================
# 8. Validation Layer (same rules as the staging constraints)
# ==================================================

class DataValidator:
    """Splits a staging-shaped DataFrame into good rows and rejected rows (with a reason)."""

    @staticmethod
    def _split(df, check_row):
        if df.empty:
            return df, df.assign(error_message=pd.Series(dtype=object))
        errors = df.apply(check_row, axis=1)
        ok = errors.isna()
        return df[ok].copy(), df[~ok].assign(error_message=errors[~ok])

    @staticmethod
    def _missing(row, required):
        return [c for c in required if _is_null(row[c])]

    @staticmethod
    def _kline_error(row):
        required = ["symbol", "market", "interval", "open_time", "close_time", "open", "high",
                    "low", "close", "volume", "quote_volume", "trade_count",
                    "taker_buy_base_volume", "taker_buy_quote_volume"]
        missing = DataValidator._missing(row, required)
        if missing:
            return "null or unparseable: " + ", ".join(missing)
        if row["close_time"] <= row["open_time"]:
            return "close_time is not after open_time"
        if min(row["open"], row["high"], row["low"], row["close"]) <= 0:
            return "non-positive price"
        if row["high"] < row["low"]:
            return "high below low"
        if not (row["low"] <= row["open"] <= row["high"]):
            return "open outside low/high range"
        if not (row["low"] <= row["close"] <= row["high"]):
            return "close outside low/high range"
        amounts = [row["volume"], row["quote_volume"],
                   row["taker_buy_base_volume"], row["taker_buy_quote_volume"]]
        if min(amounts) < 0 or int(row["trade_count"]) < 0:
            return "negative volume or trade count"
        if (row["taker_buy_base_volume"] > row["volume"]
                or row["taker_buy_quote_volume"] > row["quote_volume"]):
            return "taker-buy volume exceeds total volume"
        return None

    @staticmethod
    def _funding_error(row):
        missing = DataValidator._missing(
            row, ["symbol", "market", "funding_time", "funding_rate", "rate_type"])
        if missing:
            return "null or unparseable: " + ", ".join(missing)
        if not _is_null(row["mark_price"]) and row["mark_price"] <= 0:
            return "mark_price must be positive"
        return None

    @staticmethod
    def _exchange_error(row):
        missing = DataValidator._missing(
            row, ["symbol", "market", "observed_at", "status", "base_asset", "quote_asset",
                  "row_hash"])
        if missing:
            return "null or unparseable: " + ", ".join(missing)
        for column in ("base_asset_precision", "quote_asset_precision",
                       "base_commission_precision", "quote_commission_precision",
                       "tick_size", "step_size", "min_notional"):
            if not _is_null(row[column]) and row[column] < 0:
                return f"{column} is negative"
        return None

    def klines(self, df):
        return self._split(df, self._kline_error)

    def funding_rates(self, df):
        return self._split(df, self._funding_error)

    def exchange_info(self, df):
        return self._split(df, self._exchange_error)


# ==================================================
# 9. Backfill Layer (bulk files + Spark)
# ==================================================

class BinanceVisionBackfill:
    """Historical klines from data.binance.vision.

    bronze: monthly zips downloaded, checksum-verified, unzipped to CSV in LANDING_DIR
    silver: Spark reads every landed CSV, types + validates + dedupes, writes Parquet to LAKE_DIR
    Then PostgreSQLLoader.load_staging_klines_parquet() moves the Parquet into staging.klines.

    Re-runnable: landed CSVs are not downloaded again, and each (interval, symbol) Parquet
    partition is rebuilt from all of its landed CSVs.
    """

    def __init__(self, base_url=BINANCE_VISION_KLINES_URL, landing_dir=LANDING_DIR,
                 lake_dir=LAKE_DIR, max_workers=8, timeout=60):
        self.base_url = base_url.rstrip("/")
        self.landing_dir = Path(landing_dir)
        self.lake_dir = Path(lake_dir)
        self.silver_klines_dir = self.lake_dir / "silver" / "klines"
        self.max_workers = max_workers
        self.timeout = timeout
        self.session = make_session()
        self.logger = logging.getLogger(__name__)

    # ---------- bronze: download ----------
    def plan(self, symbols=None, months_by_interval=None):
        """One task per (symbol, interval, month) to download."""
        months_by_interval = months_by_interval or SPARK_BACKFILL_MONTHS
        return [{"symbol": symbol, "interval": interval, "month": month}
                for interval, count in months_by_interval.items()
                for symbol in symbols or SYMBOLS
                for month in last_complete_months(count)]

    def _csv_path(self, symbol, interval, month):
        vision_interval = VISION_INTERVAL_NAMES.get(interval, interval)
        return (self.landing_dir / "spot" / "klines" / symbol / interval
                / f"{symbol}-{vision_interval}-{month}.csv")

    def _download_one(self, task):
        """Returns 'landed', 'cached' or 'missing'. Raises on anything else."""
        symbol, interval, month = task["symbol"], task["interval"], task["month"]
        csv_path = self._csv_path(symbol, interval, month)
        if csv_path.exists():
            return "cached"
        vision_interval = VISION_INTERVAL_NAMES.get(interval, interval)
        name = f"{symbol}-{vision_interval}-{month}.zip"
        url = f"{self.base_url}/{symbol}/{vision_interval}/{name}"

        response = self.session.get(url, timeout=self.timeout)
        if response.status_code == 404:
            return "missing"   # symbol was not listed yet that month
        response.raise_for_status()
        content = response.content

        checksum = self.session.get(url + ".CHECKSUM", timeout=self.timeout)
        if checksum.status_code == 200:
            expected = checksum.text.split()[0].strip().lower()
            actual = hashlib.sha256(content).hexdigest()
            if actual != expected:
                raise ValueError(f"checksum mismatch for {name}")
        else:
            self.logger.warning(f"No checksum for {name}, keeping it unverified")

        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            member = next(n for n in archive.namelist() if n.endswith(".csv"))
            data = archive.read(member)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = csv_path.with_suffix(".csv.part")
        temp_path.write_bytes(data)
        temp_path.replace(csv_path)   # rename at the end, so a crash never leaves half a CSV
        return "landed"

    def download(self, plan):
        """Parallel downloads (network-bound, so threads are fine). Returns a summary dict."""
        summary = {"landed": 0, "cached": 0, "missing": 0, "failed": []}
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            futures = {pool.submit(self._download_one, task): task for task in plan}
            for future in as_completed(futures):
                task = futures[future]
                try:
                    summary[future.result()] += 1
                except Exception as e:
                    label = f"{task['symbol']} {task['interval']} {task['month']}"
                    self.logger.error(f"Download failed {label}: {e}")
                    summary["failed"].append({**task, "error": str(e)})
        self.logger.info(f"Download: {summary['landed']} new, {summary['cached']} cached, "
                         f"{summary['missing']} not listed, {len(summary['failed'])} failed")
        return summary

    # ---------- silver: Spark ----------
    @staticmethod
    def get_spark():
        from pyspark.sql import SparkSession
        return (SparkSession.builder
                .appName("binance_klines_backfill")
                .master(SPARK_MASTER)
                .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
                .config("spark.sql.session.timeZone", "UTC")
                # overwrite only the partitions this job writes, keep the others
                .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
                .getOrCreate())

    def landed_dirs(self, symbols, intervals):
        dirs = [self.landing_dir / "spot" / "klines" / s / i for s in symbols for i in intervals]
        return [str(d) for d in dirs if d.exists() and any(d.glob("*.csv"))]

    def transform(self, spark, symbols, intervals, run_id):
        """Landed CSVs -> validated Parquet. Returns counts plus a pandas sample of bad rows."""
        from pyspark import StorageLevel
        from pyspark.sql import functions as F
        from pyspark.sql import types as T

        paths = self.landed_dirs(symbols, intervals)
        if not paths:
            self.logger.warning("Spark backfill: no landed CSVs, nothing to do")
            return {"extracted": 0, "rejected": 0, "bad_sample": pd.DataFrame()}

        schema = T.StructType([T.StructField(c, T.StringType()) for c in KLINE_COLUMNS])
        raw = (spark.read.csv(paths, schema=schema, header=False)
               .withColumn("source_file", F.col("_metadata.file_path"))
               # some bulk files carry a header line, drop it (not a record)
               .filter(F.col("open_time").rlike(r"^\d+$")))

        # symbol and interval come from the folder: .../klines/<SYMBOL>/<interval>/file.csv
        path_pattern = r"/klines/([^/]+)/([^/]+)/[^/]+\.csv$"

        def epoch_ms(column):
            # Bulk spot files switched to MICROseconds from 2025-01-01. Normalise to ms.
            value = F.expr(f"try_cast({column} AS BIGINT)")
            return F.when(value >= F.lit(10 ** 14), F.floor(value / 1000)).otherwise(value)

        def decimal(column):
            return F.expr(f"try_cast({column} AS DECIMAL(38,18))")   # bad text -> NULL

        typed = raw.select(
            F.nullif(F.regexp_extract("source_file", path_pattern, 1), F.lit("")).alias("symbol"),
            F.lit("spot").alias("market"),
            F.nullif(F.regexp_extract("source_file", path_pattern, 2), F.lit("")).alias("interval"),
            F.timestamp_millis(epoch_ms("open_time")).alias("open_time"),
            F.timestamp_millis(epoch_ms("close_time")).alias("close_time"),
            decimal("open").alias("open"),
            decimal("high").alias("high"),
            decimal("low").alias("low"),
            decimal("close").alias("close"),
            decimal("volume").alias("volume"),
            decimal("quote_volume").alias("quote_volume"),
            F.expr("try_cast(trade_count AS BIGINT)").alias("trade_count"),
            decimal("taker_buy_base_volume").alias("taker_buy_base_volume"),
            decimal("taker_buy_quote_volume").alias("taker_buy_quote_volume"),
            # keep the original text, for the quarantine record
            *[F.col(c).alias(f"raw_{c}") for c in KLINE_COLUMNS[:-1]],
            "source_file",
        )

        # Same rules and messages as DataValidator._kline_error. First failing rule wins.
        required = [c for c in STAGING_KLINES_COLUMNS if c != "run_id"]
        o, h, lo, c = F.col("open"), F.col("high"), F.col("low"), F.col("close")
        missing = F.concat_ws(", ", *[F.when(F.col(x).isNull(), F.lit(x)) for x in required])
        error = F.coalesce(
            F.when(missing != "", F.concat(F.lit("null or unparseable: "), missing)),
            F.when(F.col("close_time") <= F.col("open_time"), F.lit("close_time is not after open_time")),
            F.when(F.least(o, h, lo, c) <= 0, F.lit("non-positive price")),
            F.when(h < lo, F.lit("high below low")),
            F.when(~((lo <= o) & (o <= h)), F.lit("open outside low/high range")),
            F.when(~((lo <= c) & (c <= h)), F.lit("close outside low/high range")),
            F.when((F.least("volume", "quote_volume", "taker_buy_base_volume",
                            "taker_buy_quote_volume") < 0) | (F.col("trade_count") < 0),
                   F.lit("negative volume or trade count")),
            F.when((F.col("taker_buy_base_volume") > F.col("volume"))
                   | (F.col("taker_buy_quote_volume") > F.col("quote_volume")),
                   F.lit("taker-buy volume exceeds total volume")),
        )
        checked = typed.withColumn("error_message", error).persist(StorageLevel.MEMORY_AND_DISK)

        extracted = checked.count()
        good = (checked.filter(F.col("error_message").isNull())
                .filter(F.col("close_time") < F.current_timestamp())   # closed candles only
                .dropDuplicates(["market", "symbol", "interval", "open_time"])
                .select(*required))
        bad = checked.filter(F.col("error_message").isNotNull())
        rejected = bad.count()

        good.write.mode("overwrite").partitionBy("interval", "symbol").parquet(
            str(self.silver_klines_dir))
        if rejected:
            bad.select("symbol", "interval", *[f"raw_{c}" for c in KLINE_COLUMNS[:-1]],
                       "source_file", "error_message") \
               .write.mode("overwrite").parquet(
                   str(self.lake_dir / "quarantine" / "klines" / f"run_id={run_id}"))

        bad_sample = (bad.select("symbol", "interval",
                                 *[F.col(f"raw_{x}").alias(x) for x in KLINE_COLUMNS[:-1]],
                                 "source_file", "error_message")
                      .limit(MAX_QUARANTINE_ROWS).toPandas())
        checked.unpersist()
        self.logger.info(f"Spark backfill: extracted={extracted} rejected={rejected}")
        return {"extracted": extracted, "rejected": rejected, "bad_sample": bad_sample}


# ==================================================
# 10. Export Layer (Postgres staging -> S3 Parquet -> Athena tables)
# ==================================================

# Column kinds -> how Postgres selects them, and what they become in Parquet and Athena.
# Prices go out as decimal(38,9). Binance sends at most 8 decimals, so round(x, 9) loses nothing.
EXPORT_KINDS = {
    #  kind       select template                     Athena (Glue) type
    "string":    ('"{c}"',                             "string"),
    "uuid":      ('"{c}"::text',                       "string"),
    "char":      ('rtrim("{c}")',                      "string"),
    "timestamp": ('"{c}"',                             "timestamp"),
    "numeric":   ('round("{c}", 9)::numeric(38,9)',    "decimal(38,9)"),
    "int":       ('"{c}"',                             "bigint"),
    "bool":      ('"{c}"',                             "boolean"),
    "strings":   ('"{c}"',                             "array<string>"),
}

# The Athena staging tables mirror Postgres staging column for column.
EXPORT_TABLES = {
    "klines": {
        "source": "staging.klines",
        "columns": [("symbol", "string"), ("market", "string"), ("interval", "string"),
                    ("open_time", "timestamp"), ("close_time", "timestamp"),
                    ("open", "numeric"), ("high", "numeric"), ("low", "numeric"),
                    ("close", "numeric"), ("volume", "numeric"), ("quote_volume", "numeric"),
                    ("trade_count", "int"), ("taker_buy_base_volume", "numeric"),
                    ("taker_buy_quote_volume", "numeric"), ("run_id", "uuid"),
                    ("staged_at", "timestamp")],
    },
    "funding_rates": {
        "source": "staging.funding_rates",
        "columns": [("symbol", "string"), ("market", "string"), ("funding_time", "timestamp"),
                    ("funding_rate", "numeric"), ("mark_price", "numeric"),
                    ("rate_type", "string"), ("run_id", "uuid"), ("staged_at", "timestamp")],
    },
    "exchange_info": {
        "source": "staging.exchange_info",
        "columns": [("symbol", "string"), ("observed_at", "timestamp"), ("market", "string"),
                    ("status", "string"), ("base_asset", "string"), ("quote_asset", "string"),
                    ("base_asset_precision", "int"), ("quote_asset_precision", "int"),
                    ("base_commission_precision", "int"), ("quote_commission_precision", "int"),
                    ("order_types", "strings"), ("allowed_self_trade_prevention_modes", "strings"),
                    ("default_self_trade_prevention_mode", "string"),
                    ("iceberg_allowed", "bool"), ("oco_allowed", "bool"), ("oto_allowed", "bool"),
                    ("opo_allowed", "bool"), ("quote_order_qty_market_allowed", "bool"),
                    ("allow_trailing_stop", "bool"), ("cancel_replace_allowed", "bool"),
                    ("amend_allowed", "bool"), ("peg_instructions_allowed", "bool"),
                    ("is_spot_trading_allowed", "bool"), ("is_margin_trading_allowed", "bool"),
                    ("tick_size", "numeric"), ("step_size", "numeric"), ("min_notional", "numeric"),
                    ("row_hash", "char"), ("run_id", "uuid"), ("staged_at", "timestamp")],
    },
}


class LakeExporter:
    """Sends rows staged since the last export to the S3 lake, queryable through Athena.

    Postgres staging --(server-side cursor, chunks)--> local Parquet --> s3://<bucket>/staging/<table>/
    Each Athena staging table is an EXTERNAL table over that S3 folder, so a new file is
    queryable the moment it lands: no load job. The watermark moves only after every file
    is uploaded. If a crash lands between the upload and the watermark update, the next run
    sends those rows again: at-least-once, and the dbt staging models dedupe on the key.
    """

    def __init__(self, bucket=S3_BUCKET, region=AWS_REGION, database=ATHENA_STAGING_DATABASE,
                 workgroup=ATHENA_WORKGROUP, export_dir=EXPORT_DIR, chunk_rows=500_000,
                 keep_local=False):
        if not bucket:
            raise ValueError("Set S3_BUCKET (and the AWS_* keys) in .env before exporting")
        import boto3

        self.bucket, self.region, self.database, self.workgroup = bucket, region, database, workgroup
        self.s3 = boto3.client("s3", region_name=region)
        self.athena = boto3.client("athena", region_name=region)
        self.results = f"s3://{bucket}/athena-results/"
        self.export_dir = Path(export_dir)
        self.chunk_rows = chunk_rows
        self.keep_local = keep_local
        self._ready = set()
        self.logger = logging.getLogger(__name__)

    # ---------- Athena objects ----------
    def table_location(self, table):
        return f"s3://{self.bucket}/staging/{table}/"

    def run_athena(self, sql, timeout=120):
        """Run one Athena statement and wait for it. DDL like this scans no data, so it costs nothing."""
        execution_id = self.athena.start_query_execution(
            QueryString=sql,
            WorkGroup=self.workgroup,
            ResultConfiguration={"OutputLocation": self.results},
        )["QueryExecutionId"]
        deadline = time.time() + timeout
        while time.time() < deadline:
            status = self.athena.get_query_execution(QueryExecutionId=execution_id)[
                "QueryExecution"]["Status"]
            if status["State"] == "SUCCEEDED":
                return execution_id
            if status["State"] in ("FAILED", "CANCELLED"):
                raise RuntimeError(f"Athena query failed: {status.get('StateChangeReason')}\n{sql}")
            time.sleep(1)
        raise TimeoutError(f"Athena query still running after {timeout}s:\n{sql}")

    def create_table_sql(self, table):
        columns = ",\n  ".join(f"`{name}` {EXPORT_KINDS[kind][1]}"
                               for name, kind in EXPORT_TABLES[table]["columns"])
        return (f"CREATE EXTERNAL TABLE IF NOT EXISTS `{self.database}`.`{table}` (\n  {columns}\n)\n"
                f"STORED AS PARQUET\nLOCATION '{self.table_location(table)}'")

    def ensure_table(self, table):
        """Create the Glue database and the external table on first use (no-op when they exist)."""
        if table in self._ready:
            return
        self.run_athena(f"CREATE DATABASE IF NOT EXISTS `{self.database}`")
        self.run_athena(self.create_table_sql(table))
        self._ready.add(table)

    # ---------- watermarks ----------
    @staticmethod
    def get_watermark(table):
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT last_staged_at FROM audit.export_watermarks WHERE table_name = %s",
                           (table,))
            row = cursor.fetchone()
        return row[0] if row else None

    @staticmethod
    def set_watermark(table, staged_at, run_id, rows):
        with get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO audit.export_watermarks (table_name, last_staged_at, last_run_id, rows_exported) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (table_name) DO UPDATE SET "
                "last_staged_at = EXCLUDED.last_staged_at, last_run_id = EXCLUDED.last_run_id, "
                "rows_exported = audit.export_watermarks.rows_exported + EXCLUDED.rows_exported, "
                "updated_at = now()",
                (table, staged_at, run_id, rows),
            )

    # ---------- steps ----------
    @staticmethod
    def _to_arrow(rows, columns):
        import pyarrow as pa
        arrow_types = {
            "string": pa.string(), "uuid": pa.string(), "char": pa.string(),
            "timestamp": pa.timestamp("us", tz="UTC"), "numeric": pa.decimal128(38, 9),
            "int": pa.int64(), "bool": pa.bool_(), "strings": pa.list_(pa.string()),
        }
        values = list(zip(*rows))
        return pa.table({name: pa.array(values[i], type=arrow_types[kind])
                         for i, (name, kind) in enumerate(columns)})

    def write_parquet(self, table, export_id, watermark):
        """New staging rows -> Parquet files of chunk_rows each. Returns (paths, rows, cutoff)."""
        import pyarrow.parquet as pq

        spec = EXPORT_TABLES[table]
        select_sql = ", ".join(EXPORT_KINDS[kind][0].format(c=name) for name, kind in spec["columns"])
        out_dir = self.export_dir / table / export_id
        paths, total = [], 0

        with get_connection() as connection:
            with connection.cursor() as cursor:
                # Freeze the upper bound first, so rows staged while we export wait for the next run
                cursor.execute(f"SELECT max(staged_at) FROM {spec['source']}")
                cutoff = cursor.fetchone()[0]
            if cutoff is None or (watermark is not None and cutoff <= watermark):
                return [], 0, watermark

            where, params = "staged_at <= %s", [cutoff]
            if watermark is not None:
                where += " AND staged_at > %s"
                params.append(watermark)

            # Named (server-side) cursor: rows stream in chunks, the table never sits in memory
            with connection.cursor(name=f"export_{table}") as cursor:
                cursor.itersize = self.chunk_rows
                cursor.execute(f"SELECT {select_sql} FROM {spec['source']} WHERE {where} "
                               f"ORDER BY staged_at", params)
                while True:
                    rows = cursor.fetchmany(self.chunk_rows)
                    if not rows:
                        break
                    out_dir.mkdir(parents=True, exist_ok=True)
                    path = out_dir / f"{export_id}-part-{len(paths):05d}.parquet"
                    # Spark-compatible INT96-free Parquet with microsecond timestamps, which Athena reads
                    pq.write_table(self._to_arrow(rows, spec["columns"]), path,
                                   compression="snappy", coerce_timestamps="us")
                    paths.append(path)
                    total += len(rows)
                    self.logger.info(f"Export {table}: {total} rows written to Parquet")
        return paths, total, cutoff

    def upload(self, table, paths):
        """Local Parquet -> s3://<bucket>/staging/<table>/<export_id>-part-*.parquet

        Flat file names (no sub-folders) so the external table reads every file, and a unique
        export_id per attempt so a retry never overwrites or doubles an earlier attempt's file.
        """
        keys = []
        for path in paths:
            key = f"staging/{table}/{path.name}"
            self.s3.upload_file(str(path), self.bucket, key)
            keys.append(key)
        return keys

    def export_table(self, table, run_id):
        export_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}-{str(run_id)[:8]}"
        watermark = self.get_watermark(table)
        paths, rows, cutoff = self.write_parquet(table, export_id, watermark)
        if not rows:
            self.logger.info(f"Export {table}: nothing new since {watermark}")
            return 0
        self.ensure_table(table)
        keys = self.upload(table, paths)
        self.set_watermark(table, cutoff, run_id, rows)   # only after every file is in S3
        if not self.keep_local:
            shutil.rmtree(paths[0].parent, ignore_errors=True)
        self.logger.info(f"Export {table}: {rows} rows in {len(keys)} file(s) at {self.table_location(table)}")
        return rows

    def export_all(self, run_id, tables=None):
        """Each table on its own, so one failure doesn't block the others. Returns (counts, failed)."""
        counts, failed = {}, []
        for table in tables or EXPORT_TABLES:
            try:
                counts[table] = self.export_table(table, run_id)
            except Exception as e:
                self.logger.exception(f"Export {table} failed")
                failed.append({"table": table, "error": str(e)})
        return counts, failed
