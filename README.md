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

![Alt Text](Architecture.drawio.png)

# Data Sources and Data Dictionary

---

Sources:

**KlinesAPI = "https://data-api.binance.vision/api/v3/klines"**

**ExchangeInfoAPI = "https://api.binance.com/api/v3/exchangeInfo"**

**FundingRateAPI = "https://fapi.binance.com/fapi/v1/fundingRate"**

**Binance Websocket API**

Klines Raw Table Data Dictionary

| Ordinal Number | Column Name            | Meaning                                                                                | Data Type     | Unit        | Example                 |
| -------------- | ---------------------- | -------------------------------------------------------------------------------------- | ------------- | ----------- | ----------------------- |
| 1              | open_time              | Recorded time when a trade is opened                                                   | DATETIME      | DATETIME    | `2026-10-26 12:00:00` |
| 2              | open                   | First traded price within the window                                                   | DECIMAL(24,8) | USDT to BTC | `80416.00`            |
| 3              | high                   | Highest traded price within the window                                                 | DECIMAL(24,8) | USDT to BTC | `80416.00`            |
| 4              | low                    | Lowest traded price within the window                                                  | DECIMAL(24,8) | USDT to BTC | `80313.50`            |
| 5              | close                  | Last traded price within the window                                                    | DECIMAL(24,8) | USDT to BTC | `80325.74`            |
| 6              | volume                 | Total quantity of asset traded                                                         | DECIMAL(24,8) | BTC         | `58.21968`            |
| 7              | close_time             | Recorded time when a trade is close                                                    | DATETIME      | DATETIME    | `12:04:59.999`        |
| 8              | quote_volume           | Total trade volume: Sum of price multiplied by sum of quantity                         | DECIMAL(24,8) | USDT        | `4.678503e+06`        |
| 9              | trade_count            | Number of executed trades in a time window                                             | Integer       | Integer     | `11069`               |
| 10             | taker_buy_base_volume  | Base-asset quantity traded where the buyer immediately matched an existing sell order. | DECIMAL(24,8) | BTC         | `31.80736`            |
| 11             | taker_buy_quote_volume | Total quote-asset value of those taker-buy trades.                                     | DECIMAL(24,8) | USDT        | `2.555804e+06`        |
| 12             | symbol                 | The symbol representing a cryptocurrency on the market                                 | String        | String      | `BTCUSDT`             |
| 13             | interval               | Duration of the trading window summarized by each candle.                              | String        | String      | `5m`                  |

Funding Raw Table Data Dictionary

| Ordinal Number | Column Name | Meaning                                                                                                               | Data Type       | Unit            | Example       |
| -------------- | ----------- | --------------------------------------------------------------------------------------------------------------------- | --------------- | --------------- | ------------- |
| 1              | symbol      | The symbol representing a cryptocurrency on the market                                                                | String          | String          | `BTCUSDT`   |
| 2              | fundingTime | Timestamp of the funding settlement, expressed as Unix milliseconds.                                                  | DATETIME        | DATETIME        | `179280000` |
| 3              | fundingRate | Funding rate for that event, expressed as a decimal.                                                                  | DECIMAL(24, 12) | DECIMAL(24, 12) | `0.0003939` |
| 4              | markPrice   | Mark price associated with that funding event. This is a reference price used for valuing futures positions.          | DECIMAL(24, 12) | DECIMAL(24, 12) | `81160.00`  |
| 5              | rareType    | Category of funding: `Regular` for normal funding; `Special` for additional funding generated by stock dividends. | String          | String          | `Regular`   |
