# End-to-end Binance Crypto Trading Batch and Streaming Data Pipeline

# Project Oveview

A streaming and batch data pipeline for real-time cryptocurrency trading as well as historical data analysis. This project demonstrates the combination of modern data engineering concepts and up-to-date data engineering tools with a good comprehension of domain knowledge.

# Table of contents

---

- [Core Technologies](#core-technologies)
- [Architecture](#architecture)
- [Data Sources and Data Dictionary](#data-sources-and-data-dictionary)
- [Schema Explanation](#schema-explanation)
- [Running The Pipeline](#runningthepipeline)
- [Project Structure](#project-structure)
- [Testing and Results](#testing-and-results)
- [Known Limitations](#known-limitations)

# Core Technologies

---

**Data ingestion:** Python, Binance REST API, Binance Websocket API

**Database Definition, Querying, and Transformation:** SQL

**Message Broker:** Apache Kafka

**Stream Processing:** Apache Spark

**Data Storage and Management:** PostgreSQL

**Task Orchestration:** Apache Airflow

**Containerisation:** Docker and Docker Compose

**Cloud storage and analytics:** BigQuery

**Data Transformation and Modeling:** dbt

# Architecture

---

![Architecture](docs/Architecture.drawio.png)

# Data Sources and Data Dictionary

---

Sources:

**KlinesAPI = "https://data-api.binance.vision/api/v3/klines"**

**ExchangeInfoAPI = "https://api.binance.com/api/v3/exchangeInfo"**

**FundingRateAPI = "https://fapi.binance.com/fapi/v1/fundingRate"**

**Binance Websocket API**

Klines Raw Table Data Dictionary

| Ordinal Number | Column Name            | Meaning                                                                                | Data Type     | Unit             | Example                 |
| -------------- | ---------------------- | -------------------------------------------------------------------------------------- | ------------- | ---------------- | ----------------------- |
| 1              | open_time              | Recorded time when a trade is opened                                                   | TIMESTAMPTZ   | UTC Timestamp    | `2026-10-26 12:00:00` |
| 2              | open                   | First traded price within the window                                                   | NUMERIC(24,8) | USDT to BTC      | `80416.00`            |
| 3              | high                   | Highest traded price within the window                                                 | NUMERIC(24,8) | USDT to BTC      | `80416.00`            |
| 4              | low                    | Lowest traded price within the window                                                  | NUMERIC(24,8) | USDT to BTC      | `80313.50`            |
| 5              | close                  | Last traded price within the window                                                    | NUMERIC(24,8) | USDT to BTC      | `80325.74`            |
| 6              | volume                 | Total quantity of asset traded                                                         | NUMERIC(24,8) | BTC              | `58.21968`            |
| 7              | close_time             | Recorded time when a trade is close                                                    | TIMESTAMPTZ   | UTC Timestamp    | `12:04:59.999`        |
| 8              | quote_volume           | Total trade volume: Sum of price multiplied by sum of quantity                         | NUMERIC(24,8) | USDT             | `4.678503e+06`        |
| 9              | trade_count            | Number of executed trades in a time window                                             | BIGINT        | Trades           | `11069`               |
| 10             | taker_buy_base_volume  | Base-asset quantity traded where the buyer immediately matched an existing sell order. | NUMERIC(24,8) | BTC              | `31.80736`            |
| 11             | taker_buy_quote_volume | Total quote-asset value of those taker-buy trades.                                     | NUMERIC(24,8) | USDT             | `2.555804e+06`        |
| 12             | symbol                 | The symbol representing a cryptocurrency on the market                                 | TEXT          | None             | `BTCUSDT`             |
| 13             | interval               | Duration of the trading window summarized by each candle.                              | TEXT          | Encoded duration | `5m`                  |

Funding Rate Raw Table Data Dictionary

| Ordinal Number | Column Name | Meaning                                                                                                               | Data Type       | Unit            | Example       |
| -------------- | ----------- | --------------------------------------------------------------------------------------------------------------------- | --------------- | --------------- | ------------- |
| 1              | symbol      | The symbol representing a cryptocurrency on the market                                                                | TEXT            | None            | `BTCUSDT`   |
| 2              | fundingTime | Timestamp of the funding settlement, expressed as Unix milliseconds.                                                  | DATETIME        | UTC TIMESTAMP   | `179280000` |
| 3              | fundingRate | Funding rate for that event, expressed as a decimal.                                                                  | NUMERIC(24, 12) | NUMERIC(24, 12) | `0.0003939` |
| 4              | markPrice   | Mark price associated with that funding event. This is a reference price used for valuing futures positions.          | NUMERIC(24, 12) | NUMERIC(24, 12) | `81160.00`  |
| 5              | rateType    | Category of funding: `Regular` for normal funding; `Special` for additional funding generated by stock dividends. | TEXT            | None            | `Regular`   |

Exchange Info Raw Table Data Dictionary

| Ordinal Numbers | Column name                     | Meaning                                                                                | Data Type | Unit           | Example                                                                                         |
| --------------- | ------------------------------- | -------------------------------------------------------------------------------------- | --------- | -------------- | ----------------------------------------------------------------------------------------------- |
| 1               | symbol                          | The symbol representing a cryptocurrency on the market                                 | TEXT      | None           | `BTCUSDT`                                                                                     |
| 2               | status                          | Trading status                                                                         | TEXT      | None           | `BREAK`                                                                                       |
| 3               | baseAsset                       | Asset being bought or sold                                                             | TEXT      | None           | `BTC`                                                                                         |
| 4               | baseAssetPrecision              | Number of decimal places supported for the base asset.                                 | INTEGER   | Decimal places | `8`                                                                                           |
| 5               | quoteAsset                      | Asset used to quote prices                                                             | TEXT      | None           | `USDT`                                                                                        |
| 6               | quotePrecision                  | Legacy quote precision field, marked for future removal                                | INTEGER   | Decimal places | `8`                                                                                           |
| 7               | quoteAssetPrecision             | Supported decimal places for the quote asset                                           | INTEGER   | Decimal places | `8`                                                                                           |
| 8               | quoteCommisionPrecision         | Decimal places used for base-asset commission calculations                             | INTEGER   | Decimal places | `8`                                                                                           |
| 9               | quoteCommisionomPrecision       | Decimal places used for quote-asset commission calculations                            | INTEGER   | Decimal places | `8`                                                                                           |
| 10              | orderTypes                      | List of supported order types                                                          | JSONB     | None           | `["LIMIT", "MARKET"]`                                                                         |
| 11              | icebergAllowed                  | Whether orders can display only part of their total quantity                           | BOOLEAN   | None           | `true`                                                                                        |
| 12              | ocoAllowed                      | Whether One-Cancels-the-Other order pairs are supported                                | BOOLEAN   | None           | `true`                                                                                        |
| 13              | otoAllowed                      | Whether One-Triggers-the-Other order pairs are supported                               | BOOLEAN   | None           | `true`                                                                                        |
| 14              | opoAllowed                      | Whether One-Place-the-Other                                                            | BOOLEAN   | None           | `true`                                                                                        |
| 15              | quoteOrderQtyMarketAllowed      | Whether market orders can specify the quote-asset amount to spend or receive           | BOOLEAN   | None           | `true`                                                                                        |
| 16              | allowTrailingStop               | Whether trailing-stop orders are supported                                             | BOOLEAN   | None           | `true`                                                                                        |
| 17              | cancelReplaceAllowed            | Whether combined cancel-and-replace requests are supported                             | BOOLEAN   | None           | `true`                                                                                        |
| 18              | amendAllowed                    | Whether order quantity can be reduced while keeping queue priority                     | BOOLEAN   | None           | `true`                                                                                        |
| 19              | pegInstructionsAllowed          | Whether orders can derive their price from an order-book reference                     | BOOLEAN   | None           | `true`                                                                                        |
| 20              | isSpotTradingAllowed            | Whether the pair permits Spot trading                                                  | BOOLEAN   | None           | `true`                                                                                        |
| 21              | isMarginTradingAllowed          | Whether the pair permits Margin trading                                               | BOOLEAN   | None           | `true`                                                                                        |
| 22              | filters                         | Trading constraints, including price and quantity increments                           | JSONB     | None           | `[{"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000.00","tickSize":"0.01"}]` |
| 23              | permissions                     | Legacy list of symbol permissions; may be empty                                        | JSONB     | None           | `[]`                                                                                          |
| 24              | permissionsSets                 | Nested account-permission requirements for trading the pair                            | JSONB     | None           | [["SPOT","MARGIN"]]                                                                                                |
| 25              | defaultSelfTradePreventionMode  | Default behavior when an order could match the account’s or trade group’s own orders | TEXT      | None           | `EXPIRE_MAKER`                                                                                |
| 26              | allowedSelfTradePreventionModes | List of supported self-trade prevention modes                                          | JSONB     | None           | `["NONE","EXPIRE_TAKER","EXPIRE_MAKER","EXPIRE_BOTH"]`                                        |

# Schema Explanation

---

**Entity Relationship Diagram**

![Warehouse ERD](docs/Warehouse_ERD.png)
