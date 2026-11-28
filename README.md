# End-to-end Binance Crypto Trading Batch and Streaming Data Pipeline

# Project Overview

A batch and streaming data pipeline for real-time cryptocurrency trading as well as historical data analysis. The batch pipeline loads daily market data from the Binance REST API into a tested data warehouse on AWS, while the streaming pipeline turns live trades from the Binance WebSocket API into 1-minute candles within seconds. This project demonstrates the combination of modern data engineering concepts and up-to-date data engineering tools with a good comprehension of domain knowledge.

**Scope:** 15 USDT trading pairs, 6 candle intervals (`1m`, `30m`, `1h`, `1d`, `1w`, `1M`), perpetual futures funding rates, and the change history of each symbol's trading rules.

# Table of contents

---

- [Core Technologies](#core-technologies)
- [Architecture](#architecture)
- [Data Sources and Data Dictionary](#data-sources-and-data-dictionary)
- [Schema Explanation](#schema-explanation)
- [Data Quality](#data-quality)
- [Running The Pipeline](#running-the-pipeline)
- [Project Structure](#project-structure)
- [Testing and Results](#testing-and-results)
- [Known Limitations](#known-limitations)

# Core Technologies

---

**Data Ingestion:** Python, Binance REST API, Binance WebSocket API

**Database Definition, Querying, and Transformation:** SQL

**Message Broker:** Apache Kafka

**Batch and Stream Processing:** Apache Spark

**Data Storage and Management:** PostgreSQL

**Task Orchestration:** Apache Airflow

**Containerisation:** Docker and Docker Compose

**Cloud Storage and Analytics:** AWS S3, AWS Glue, Amazon Athena

**Data Transformation and Modeling:** dbt

# Architecture

---

![Architecture](docs/Architecture.drawio.png)

The project is split into two layers:

- **PostgreSQL (operational layer):** receives, validates and audits the data. It holds the `raw`, `staging`, `quarantine`, `audit` and `stream` schemas.
- **AWS (analytics layer):** clean staging data is exported to S3 as Parquet, and dbt builds the warehouse and marts in Athena.

Data Flow Diagrams:

- [Context Diagram](docs/DFDs/Context_Diagram.drawio.png)
- [Level 1 Diagram](docs/DFDs/Level_1_Diagram.drawio.png)
- [Level 2 Diagram](docs/DFDs/Level_2_diagram.drawio.png)

**Batch Pipeline**

The `binance_daily` DAG runs every day at 00:10 UTC, after the daily candle closes.

| Ordinal Number | Task                                             | Description                                                                                                                                               |
| -------------- | ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1              | `start_run`                                    | Opens a run record in `audit.pipeline_runs`                                                                                                             |
| 2              | `exchange_info`, `klines`, `funding_rates` | Extract new records since the last run, load them into `raw`, validate them, then load valid rows into `staging` and invalid rows into `quarantine` |
| 3              | `export_to_lake`                               | Exports newly staged rows to S3 as Parquet, queryable in Athena                                                                                           |
| 4              | `dbt_build`                                    | Builds the warehouse and marts in Athena and runs all data tests                                                                                          |
| 5              | `finish_success` / `finish_failed`           | Closes the run record with its final status                                                                                                               |

Historical data is loaded by the `binance_backfill` DAG or the command line. Apache Spark reads Binance's monthly bulk files (24 months of `1m` candles, 72 months of `30m` and `1h` candles), while `1d`, `1w`, `1M` candles and funding rates are loaded from the REST API since 2017 and 2019.

**Streaming Pipeline**

A Python producer opens one WebSocket connection for all 15 symbols and sends trades and 1-minute klines to Kafka. Spark Structured Streaming then runs four queries:

| Ordinal Number | Query       | Description                                                                                                                             |
| -------------- | ----------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| 1              | `bronze`  | Archives every raw message to S3 as Parquet, partitioned by topic and day                                                               |
| 2              | `candles` | Builds 1-minute candles (OHLCV and VWAP) from raw trades by event time, with a 2-minute watermark for late trades and duplicate removal |
| 3              | `klines`  | Stores Binance's official 1-minute klines                                                                                               |
| 4              | `dlq`     | Sends invalid messages to the `binance.dlq` topic and `stream.dead_letters`                                                         |

Two views are built on top of the stream tables: `stream.v_candle_reconciliation` compares the candles built from trades with Binance's official candles, and `stream.v_volume_spikes` flags minutes trading at 3x or more their trailing 30-minute average.

# Data Sources and Data Dictionary

---

Sources:

**KlinesAPI = "https://data-api.binance.vision/api/v3/klines"**

**ExchangeInfoAPI = "https://api.binance.com/api/v3/exchangeInfo"**

**FundingRateAPI = "https://fapi.binance.com/fapi/v1/fundingRate"**

**BulkFiles = "https://data.binance.vision/data/spot/monthly/klines"**

**Binance WebSocket API = "wss://stream.binance.com:9443/stream"** (`aggTrade`, `kline_1m`)

The raw tables keep the values exactly as Binance sends them (prices as text, times as Unix milliseconds). The data types below are those of the staging tables.

Klines Table Data Dictionary

| Ordinal Number | Column Name            | Meaning                                                                               | Data Type      | Unit             | Example                     |
| -------------- | ---------------------- | ------------------------------------------------------------------------------------- | -------------- | ---------------- | --------------------------- |
| 1              | open_time              | Start time of the candle                                                              | TIMESTAMPTZ    | UTC Timestamp    | `2026-10-26 12:00:00`     |
| 2              | open                   | First traded price within the window                                                  | NUMERIC(38,18) | USDT per BTC     | `80416.00`                |
| 3              | high                   | Highest traded price within the window                                                | NUMERIC(38,18) | USDT per BTC     | `80416.00`                |
| 4              | low                    | Lowest traded price within the window                                                 | NUMERIC(38,18) | USDT per BTC     | `80313.50`                |
| 5              | close                  | Last traded price within the window                                                   | NUMERIC(38,18) | USDT per BTC     | `80325.74`                |
| 6              | volume                 | Total quantity of the base asset traded                                               | NUMERIC(38,18) | BTC              | `58.21968`                |
| 7              | close_time             | End time of the candle                                                                | TIMESTAMPTZ    | UTC Timestamp    | `2026-10-26 12:59:59.999` |
| 8              | quote_volume           | Total traded value: sum of price multiplied by quantity for each trade                | NUMERIC(38,18) | USDT             | `4.678503e+06`            |
| 9              | trade_count            | Number of executed trades in the window                                               | BIGINT         | Trades           | `11069`                   |
| 10             | taker_buy_base_volume  | Base-asset quantity traded where the buyer immediately matched an existing sell order | NUMERIC(38,18) | BTC              | `31.80736`                |
| 11             | taker_buy_quote_volume | Total quote-asset value of those taker-buy trades                                     | NUMERIC(38,18) | USDT             | `2.555804e+06`            |
| 12             | symbol                 | The symbol representing a cryptocurrency on the market                                | TEXT           | None             | `BTCUSDT`                 |
| 13             | interval               | Duration of the trading window summarised by each candle                              | TEXT           | Encoded duration | `1h`                      |
| 14             | market                 | Market the candle comes from                                                          | TEXT           | None             | `spot`                    |

Funding Rate Table Data Dictionary

| Ordinal Number | Column Name  | Meaning                                                                                                | Data Type      | Unit          | Example                 |
| -------------- | ------------ | ------------------------------------------------------------------------------------------------------ | -------------- | ------------- | ----------------------- |
| 1              | symbol       | The symbol representing a futures contract (`1000SHIBUSDT` = 1000 SHIB per contract)                 | TEXT           | None          | `BTCUSDT`             |
| 2              | funding_time | Time of the funding settlement, normally 00:00, 08:00 and 16:00 UTC                                    | TIMESTAMPTZ    | UTC Timestamp | `2026-11-27 16:00:00` |
| 3              | funding_rate | Funding rate for that event, expressed as a decimal. Positive means long positions pay short positions | NUMERIC(38,18) | Decimal       | `0.0003939`           |
| 4              | mark_price   | Reference price used for valuing futures positions at settlement                                       | NUMERIC(38,18) | USDT          | `81160.00`            |
| 5              | rate_type    | Category of funding; set to `FUNDING` when Binance does not provide one                              | TEXT           | None          | `FUNDING`             |

Exchange Info Raw Table Data Dictionary

| Ordinal Numbers | Column name                     | Meaning                                                                               | Data Type | Unit           | Example                                                                                         |
| --------------- | ------------------------------- | ------------------------------------------------------------------------------------- | --------- | -------------- | ----------------------------------------------------------------------------------------------- |
| 1               | symbol                          | The symbol representing a cryptocurrency on the market                                | TEXT      | None           | `BTCUSDT`                                                                                     |
| 2               | status                          | Trading status                                                                        | TEXT      | None           | `TRADING`                                                                                     |
| 3               | baseAsset                       | Asset being bought or sold                                                            | TEXT      | None           | `BTC`                                                                                         |
| 4               | baseAssetPrecision              | Number of decimal places supported for the base asset                                 | INTEGER   | Decimal places | `8`                                                                                           |
| 5               | quoteAsset                      | Asset used to quote prices                                                            | TEXT      | None           | `USDT`                                                                                        |
| 6               | quotePrecision                  | Legacy quote precision field, marked for future removal                               | INTEGER   | Decimal places | `8`                                                                                           |
| 7               | quoteAssetPrecision             | Supported decimal places for the quote asset                                          | INTEGER   | Decimal places | `8`                                                                                           |
| 8               | baseCommissionPrecision         | Decimal places used for base-asset commission calculations                            | INTEGER   | Decimal places | `8`                                                                                           |
| 9               | quoteCommissionPrecision        | Decimal places used for quote-asset commission calculations                           | INTEGER   | Decimal places | `8`                                                                                           |
| 10              | orderTypes                      | List of supported order types                                                         | JSONB     | None           | `["LIMIT", "MARKET"]`                                                                         |
| 11              | icebergAllowed                  | Whether orders can display only part of their total quantity                          | BOOLEAN   | None           | `true`                                                                                        |
| 12              | ocoAllowed                      | Whether One-Cancels-the-Other order pairs are supported                               | BOOLEAN   | None           | `true`                                                                                        |
| 13              | otoAllowed                      | Whether One-Triggers-the-Other order pairs are supported                              | BOOLEAN   | None           | `true`                                                                                        |
| 14              | opoAllowed                      | Whether One-Places-the-Other order pairs are supported                                | BOOLEAN   | None           | `true`                                                                                        |
| 15              | quoteOrderQtyMarketAllowed      | Whether market orders can specify the quote-asset amount to spend or receive          | BOOLEAN   | None           | `true`                                                                                        |
| 16              | allowTrailingStop               | Whether trailing-stop orders are supported                                            | BOOLEAN   | None           | `true`                                                                                        |
| 17              | cancelReplaceAllowed            | Whether combined cancel-and-replace requests are supported                            | BOOLEAN   | None           | `true`                                                                                        |
| 18              | amendAllowed                    | Whether order quantity can be reduced while keeping queue priority                    | BOOLEAN   | None           | `true`                                                                                        |
| 19              | pegInstructionsAllowed          | Whether orders can derive their price from an order-book reference                    | BOOLEAN   | None           | `true`                                                                                        |
| 20              | isSpotTradingAllowed            | Whether the pair permits Spot trading                                                 | BOOLEAN   | None           | `true`                                                                                        |
| 21              | isMarginTradingAllowed          | Whether the pair permits Margin trading                                               | BOOLEAN   | None           | `true`                                                                                        |
| 22              | filters                         | Trading constraints, including price and quantity increments                          | JSONB     | None           | `[{"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000.00","tickSize":"0.01"}]` |
| 23              | permissions                     | Legacy list of symbol permissions; may be empty                                       | JSONB     | None           | `[]`                                                                                          |
| 24              | permissionSets                  | Nested account-permission requirements for trading the pair                           | JSONB     | None           | `[["SPOT","MARGIN"]]`                                                                         |
| 25              | defaultSelfTradePreventionMode  | Default behaviour when an order could match the account's or trade group's own orders | TEXT      | None           | `EXPIRE_MAKER`                                                                                |
| 26              | allowedSelfTradePreventionModes | List of supported self-trade prevention modes                                         | JSONB     | None           | `["NONE","EXPIRE_TAKER","EXPIRE_MAKER","EXPIRE_BOTH"]`                                        |

In staging, a new exchange info row is only written when the symbol's configuration changes. Each row carries `observed_at` (Binance's server time) and `row_hash` (SHA-256 of the business columns).

# Schema Explanation

---

**AWS Warehouse and Marts Entity Relationship Diagram**

![AWS Schema ERD](docs/AWS_Schema_ERD.png)

The warehouse is built by dbt in Athena in three layers:

- **Staging models:** rename columns and remove duplicate rows from the S3 export.
- **Warehouse (`binance_warehouse`):** a star schema.
  - `dim_instrument`: one row per spot or futures symbol.
  - `dim_instrument_config`: a Slowly Changing Dimension Type 2 holding every version of a symbol's trading rules, with `valid_from` and `valid_to`.
  - `fact_candle` and `fact_funding`: incremental Apache Iceberg tables, partitioned by month.
- **Marts (`binance_marts`):** one row per coin per day.

| Ordinal Number | Mart                      | Business Question                             | Key Metrics                                                         |
| -------------- | ------------------------- | --------------------------------------------- | ------------------------------------------------------------------- |
| 1              | `mart_daily_returns`    | How did each coin move?                       | Simple and log return, daily range, buy pressure                    |
| 2              | `mart_volatility`       | How risky is each coin?                       | 7-day and 30-day annualised volatility, 30-day correlation with BTC |
| 3              | `mart_trend`            | Is the coin trending?                         | 7, 30 and 200-day moving averages, drawdown from peak               |
| 4              | `mart_funding_vs_price` | Are futures traders positioned long or short? | Daily and annualised funding, funding regime, same-day spot return  |
| 5              | `mart_market_overview`  | How did the whole market perform?             | Market breadth, average return, BTC share of volume                 |

**Stream Entity Relationship Diagram**

![Stream Schema ERD](docs/Stream_Schema_ERD.png)

The stream tables have no foreign keys. `stream.live_candles_1m` and `stream.binance_klines_1m` are compared by symbol and minute in the reconciliation view, and `stream.processor_batches` logs one row per Spark micro-batch.

# Data Quality

---

| Ordinal Number | Stage                     | Checks                                                                                             | Handling of Invalid Data                                           |
| -------------- | ------------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| 1              | Batch validation (Python) | Null values, invalid prices, high below low, negative volumes, close time before open time         | Moved to `quarantine.rejected_records` with the rejection reason |
| 2              | PostgreSQL constraints    | The same rules as CHECK constraints on staging; audit record counts must add up                    | The insert fails                                                   |
| 3              | dbt tests (46)            | Unique and not-null keys, relationships between facts and dimensions, accepted values, candle gaps | The `dbt_build` task fails                                       |
| 4              | Stream validation (Spark) | Invalid JSON, missing fields, non-positive price or quantity                                       | Sent to `binance.dlq` and `stream.dead_letters`                |
| 5              | Stream reconciliation     | Candles built from trades against Binance's official candles                                       | Reported in `stream.v_candle_reconciliation`                     |

# Running The Pipeline

---

**Prerequisites:** WSL2 (Ubuntu), Docker Desktop, Python 3.12, Java 17, PostgreSQL 18, and an AWS account with an S3 bucket and an IAM user with access to S3, Athena and Glue.

```bash
# 1. Set up the environment
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
set -a; source .env; set +a

# 2. Create the database objects in order
for f in database_and_schema_batch audit_records_skipped export_watermarks database_and_schema_stream; do
  PGPASSWORD="$POSTGRES_PASSWORD" psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "SQL/$f.sql"
done

# 3. Run the batch pipeline and export to S3
python -m src.batch_pipeline.run_batch --symbols BTCUSDT --skip-export
python -m src.batch_pipeline.run_batch export

# 4. Load historical data (optional)
python -m src.batch_pipeline.run_batch backfill --symbols BTCUSDT --months 1 --intervals 1h

# 5. Build the warehouse and marts
cd dbt && dbt build --profiles-dir . && cd ..

# 6. Start Airflow (http://localhost:8080)
docker compose -f docker/compose-airflow.yml --project-directory . up -d --build

# 7. Start the streaming pipeline (Kafka UI: http://localhost:8081, Spark UI: http://localhost:4040)
docker compose -f docker/compose-kafka.yml --project-directory . up -d --build
```

# Project Structure

---

```
binance-data-pipeline/
├── README.md
├── requirements.txt
├── SQL/
│   ├── database_and_schema_batch.sql
│   ├── audit_records_skipped.sql
│   ├── export_watermarks.sql
│   └── database_and_schema_stream.sql
├── airflow/
│   └── dags/
│       ├── binance_daily.py
│       └── binance_backfill.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/
│   │   ├── generate_schema_name.sql
│   │   ├── incremental_strategy.sql
│   │   ├── surrogate_key.sql
│   │   └── test_expression_is_true.sql
│   ├── models/
│   │   ├── staging/
│   │   │   ├── _sources.yml
│   │   │   ├── _staging.yml
│   │   │   ├── stg_exchange_info.sql
│   │   │   ├── stg_funding_rates.sql
│   │   │   └── stg_klines.sql
│   │   ├── warehouse/
│   │   │   ├── _warehouse.yml
│   │   │   ├── dim_instrument.sql
│   │   │   ├── dim_instrument_config.sql
│   │   │   ├── fact_candle.sql
│   │   │   └── fact_funding.sql
│   │   └── marts/
│   │       ├── _marts.yml
│   │       ├── mart_daily_returns.sql
│   │       ├── mart_funding_vs_price.sql
│   │       ├── mart_market_overview.sql
│   │       ├── mart_trend.sql
│   │       └── mart_volatility.sql
│   ├── seeds/
│   │   ├── _seeds.yml
│   │   └── interval_reference.csv
│   └── tests/
│       ├── assert_candle_gaps.sql
│       └── assert_funding_cadence.sql
├── docker/
│   ├── airflow.Dockerfile
│   ├── compose-airflow.yml
│   ├── compose-kafka.yml
│   ├── requirements-airflow.txt
│   ├── requirements-stream.txt
│   └── stream.Dockerfile
├── docs/
│   ├── Architecture.drawio.png
│   ├── AWS_Schema_ERD.png
│   ├── Stream_Schema_ERD.png
│   └── DFDs/
│       ├── Context_Diagram.drawio.png
│       ├── Level_1_Diagram.drawio.png
│       └── Level_2_diagram.drawio.png
├── exploration/
│   └── exploration.py
└── src/
    ├── batch_pipeline/
    │   ├── batch_components.py
    │   └── run_batch.py
    └── stream_pipeline/
        ├── stream_components.py
        ├── run_producer.py
        └── run_processor.py
```

# Testing and Results

---

- `dbt build` on Athena: 59 of 59 checks passed (1 seed, 3 views, 7 tables, 2 incremental models and 46 tests).
- The `binance_daily` DAG runs end to end in Airflow with every task successful.
- The stream producer handles about 35 messages per second with no failed deliveries, and all four Spark queries write in real time.
- Each component was also tested against mock data during development, including reruns, partial failures, late and duplicate trades, and Slowly Changing Dimension point-in-time joins.

# Known Limitations

---

- Kafka runs as a single node and Spark runs in local mode, which suits a local machine but not production.
- PostgreSQL runs on the Windows host and is reached from Docker through `host.docker.internal`.
- Historical data has been loaded for BTCUSDT only; the full backfill (about 18 million rows) is ready to run.
- The Spark backfill runs from the command line, since the Airflow image does not include PySpark.
- The IAM permissions are broader than necessary and should be limited to one bucket and one Athena workgroup.
- Planned next: dbt models on the stream bronze data, a stream against batch completeness check, automated tests with CI, and a dashboard on the marts.
