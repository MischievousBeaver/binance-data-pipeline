"""Batch pipeline runner.

Daily (incremental):  python -m src.batch_pipeline.run_batch
Backfill (history):   python -m src.batch_pipeline.run_batch backfill
                      python -m src.batch_pipeline.run_batch backfill --symbols BTCUSDT ETHUSDT --months 3
Export only:          python -m src.batch_pipeline.run_batch export
No BigQuery yet:      add --skip-export to daily or backfill

Each run_* task takes a run_id, so Airflow can run them as separate tasks:
    start_run -> [run_exchange_info, run_klines, run_funding] -> run_export_to_bigquery -> finish_run
The Airflow DAGs in airflow/dags/ do exactly that.
"""
import argparse
import logging

from src.batch_pipeline.batch_components import (
    API_BACKFILL_INTERVALS,
    API_BACKFILL_START,
    FUNDING_BACKFILL_START,
    KLINE_INTERVALS,
    SPARK_BACKFILL_MONTHS,
    SPOT_TO_FUTURES,
    SYMBOLS,
    BigQueryExporter,
    BinanceExtractor,
    BinanceVisionBackfill,
    DataTransformer,
    DataValidator,
    PipelineAudit,
    PostgreSQLLoader,
    current_month_start_ms,
    date_to_ms,
)

logger = logging.getLogger(__name__)

audit = PipelineAudit()
extractor = BinanceExtractor()
loader = PostgreSQLLoader()
transformer = DataTransformer()
validator = DataValidator()


# ==================================================
# Run bookkeeping
# ==================================================

def start_run(pipeline_name="binance_batch"):
    return audit.start_run(pipeline_name)


def finish_run(run_id, status="success", error_message=None):
    audit.finish_run(run_id, status, error_message)


def _run_dataset(run_id, name, staging_table, raw_df, load_raw, transform, validate,
                 load_staging, note=None):
    """extract result -> raw -> transform -> validate -> staging + quarantine -> audit counts."""
    if raw_df.empty:
        logger.info(f"{name}: nothing new to load")
        if note:
            audit.add_note(run_id, note)
        return {"extracted": 0, "loaded": 0, "rejected": 0, "skipped": 0}

    load_raw(raw_df, run_id)                 # 1. raw: exactly what Binance sent
    staged = transform(raw_df)               # 2. types, names, hash
    good, bad = validate(staged)             # 3. split good rows from bad rows
    loaded = load_staging(good)              # 4. good rows to staging
    loader.load_quarantine(run_id, staging_table, bad)   # 5. bad rows to quarantine

    counts = {
        "extracted": len(raw_df),
        "loaded": loaded,
        "rejected": len(bad),
        # duplicates, already-staged rows, unchanged exchange_info symbols
        "skipped": len(raw_df) - loaded - len(bad),
    }
    audit.add_counts(run_id, **counts, note=note)
    logger.info(f"{name}: {counts}")
    return counts


def _failures_note(label, failed):
    return f"{len(failed)} {label} failed" if failed else None


# ==================================================
# Dataset tasks (one Airflow task each)
# ==================================================

def run_exchange_info(run_id, symbols=None):
    info = extractor.ExtractExchangeInfo(symbols)
    return _run_dataset(
        run_id, "exchange_info", "staging.exchange_info", info["data"],
        loader.load_raw_exchange_info,
        lambda df: transformer.exchange_info(df, info["server_time"], run_id),
        validator.exchange_info, loader.load_staging_exchange_info,
    )


def run_klines(run_id, symbols=None, intervals=None, start_times=None):
    """Incremental by default: start right after the latest staged candle.

    Pass start_times={(symbol, interval): ms} to override (the backfill does this).
    A symbol/interval with no history yet just gets its latest 1000 candles.
    """
    if start_times is None:
        start_times = {key: ms + 1 for key, ms in loader.get_kline_watermarks().items()}
    df, failed = extractor.ExtractAllKlines(symbols, intervals, start_times)
    return _run_dataset(
        run_id, "klines", "staging.klines", df,
        loader.load_raw_klines,
        lambda d: transformer.klines(d, run_id),
        validator.klines, loader.load_staging_klines,
        note=_failures_note("kline configs", failed),
    )


def run_funding(run_id, symbols=None, start_times=None):
    """Incremental by default, same idea as run_klines. symbols are futures symbols."""
    if start_times is None:
        start_times = {s: ms + 1 for s, ms in loader.get_funding_watermarks().items()}
    df, failed = extractor.ExtractAllFundingRate(symbols, start_times)
    return _run_dataset(
        run_id, "funding_rates", "staging.funding_rates", df,
        loader.load_raw_funding_rates,
        lambda d: transformer.funding_rates(d, run_id),
        validator.funding_rates, loader.load_staging_funding_rates,
        note=_failures_note("funding symbols", failed),
    )


def run_spark_backfill(run_id, symbols=None, months_by_interval=None):
    """Bulk monthly files -> Spark -> Parquet -> staging.klines. Raw is the landed CSVs."""
    symbols = symbols or SYMBOLS
    months_by_interval = months_by_interval or SPARK_BACKFILL_MONTHS
    intervals = list(months_by_interval)

    backfill = BinanceVisionBackfill()
    downloads = backfill.download(backfill.plan(symbols, months_by_interval))

    spark = backfill.get_spark()
    try:
        result = backfill.transform(spark, symbols, intervals, run_id)
    finally:
        spark.stop()

    loaded = loader.load_staging_klines_parquet(
        backfill.silver_klines_dir, run_id, symbols, intervals)
    loader.load_quarantine(run_id, "staging.klines", result["bad_sample"])

    notes = [_failures_note("backfill files", downloads["failed"])]
    if result["rejected"] > len(result["bad_sample"]):
        notes.append(f"{result['rejected']} bad backfill rows, first "
                     f"{len(result['bad_sample'])} in Postgres quarantine, all in Parquet")
    counts = {
        "extracted": result["extracted"],
        "loaded": loaded,
        "rejected": result["rejected"],
        "skipped": result["extracted"] - loaded - result["rejected"],
    }
    audit.add_counts(run_id, **counts, note="; ".join(n for n in notes if n) or None)
    logger.info(f"spark backfill: {counts}")
    return counts


def run_export_to_bigquery(run_id, tables=None):
    """Postgres staging -> GCS -> BigQuery, only rows staged since the last export."""
    counts, failed = BigQueryExporter().export_all(run_id, tables)
    summary = ", ".join(f"{table}={rows}" for table, rows in counts.items())
    audit.add_note(run_id, f"exported to BigQuery: {summary}" if summary else None)
    if failed:
        # Raise, so Airflow marks the task failed and dbt does not run on half an export
        raise RuntimeError(f"BigQuery export failed for: {', '.join(f['table'] for f in failed)}")
    logger.info(f"export: {counts}")
    return counts


# ==================================================
# Whole runs (local use; Airflow calls the tasks above instead)
# ==================================================

def _run_tasks(pipeline_name, tasks):
    """Run each task even if an earlier one fails. Status is failed if any task raised."""
    run_id = start_run(pipeline_name)
    errors = []
    for name, task in tasks:
        try:
            task(run_id)
        except Exception as e:
            logger.exception(f"{name} failed")
            errors.append(f"{name}: {e}")
    finish_run(run_id, "failed" if errors else "success", "; ".join(errors) or None)
    if errors:
        raise RuntimeError(f"Run {run_id} failed: {errors}")
    return run_id


def run_batch(symbols=None, export=True):
    """Daily incremental run."""
    futures = [SPOT_TO_FUTURES[s] for s in symbols] if symbols else None
    tasks = [
        ("exchange_info", lambda rid: run_exchange_info(rid, symbols)),
        ("klines", lambda rid: run_klines(rid, symbols)),
        ("funding_rates", lambda rid: run_funding(rid, futures)),
    ]
    if export:
        tasks.append(("export_to_bigquery", run_export_to_bigquery))
    return _run_tasks("binance_batch", tasks)


def backfill_plan(symbols=None, months_by_interval=None):
    """Where each backfill step starts. Shared by run_backfill() and the Airflow backfill DAG.

    Spark covers the big intervals up to the end of last month; REST fills this month (gap fill),
    the small intervals since 2017 and funding since Sep 2019.
    """
    symbols = symbols or SYMBOLS
    months_by_interval = months_by_interval or SPARK_BACKFILL_MONTHS
    spark_intervals = list(months_by_interval)
    api_intervals = [i for i in API_BACKFILL_INTERVALS if i not in spark_intervals]
    futures = [SPOT_TO_FUTURES[s] for s in symbols]

    gap_start, history_start = current_month_start_ms(), date_to_ms(API_BACKFILL_START)
    kline_starts = {(s, i): gap_start for s in symbols for i in spark_intervals}
    kline_starts.update({(s, i): history_start for s in symbols for i in api_intervals})
    funding_start = date_to_ms(FUNDING_BACKFILL_START)
    return {
        "symbols": symbols,
        "futures": futures,
        "months_by_interval": months_by_interval,
        "kline_intervals": spark_intervals + api_intervals,
        "kline_starts": kline_starts,
        "funding_starts": {s: funding_start for s in futures},
    }


def run_backfill(symbols=None, months_by_interval=None, skip_spark=False, export=True):
    """One-off history load. Run it once, then the daily run keeps things current.

    1. Spark: 1m/30m/1h from the monthly bulk files (up to the end of last month)
    2. REST gap fill: 1m/30m/1h from the 1st of this month to now (bulk files stop there)
    3. REST full history: 1d/1w/1M since 2017 (small, a few pages each)
    4. REST funding since Sep 2019
    5. Export everything new to BigQuery (same path as the daily run)
    """
    plan = backfill_plan(symbols, months_by_interval)
    tasks = [("exchange_info", lambda rid: run_exchange_info(rid, plan["symbols"]))]
    if not skip_spark:
        tasks.append(("spark_klines", lambda rid: run_spark_backfill(
            rid, plan["symbols"], plan["months_by_interval"])))
    tasks += [
        ("rest_klines", lambda rid: run_klines(rid, plan["symbols"], plan["kline_intervals"],
                                               start_times=plan["kline_starts"])),
        ("funding_rates", lambda rid: run_funding(rid, plan["futures"],
                                                  start_times=plan["funding_starts"])),
    ]
    if export:
        tasks.append(("export_to_bigquery", run_export_to_bigquery))
    return _run_tasks("binance_backfill", tasks)


# ==================================================
# CLI
# ==================================================

def main():
    parser = argparse.ArgumentParser(description="Binance batch pipeline")
    parser.add_argument("mode", nargs="?", choices=["daily", "backfill", "export"], default="daily")
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, help="default: all")
    parser.add_argument("--months", type=int,
                        help="backfill only: same number of months for every Spark interval")
    parser.add_argument("--intervals", nargs="+", choices=KLINE_INTERVALS,
                        help="backfill only: Spark intervals (default: %s)" % list(SPARK_BACKFILL_MONTHS))
    parser.add_argument("--skip-spark", action="store_true",
                        help="backfill only: REST parts only (gap fill, 1d/1w/1M, funding)")
    parser.add_argument("--skip-export", action="store_true",
                        help="daily/backfill: stop at Postgres staging, no BigQuery")
    args = parser.parse_args()

    if args.mode == "export":
        _run_tasks("binance_export", [("export_to_bigquery", run_export_to_bigquery)])
        return
    if args.mode == "daily":
        run_batch(args.symbols, export=not args.skip_export)
        return

    months = dict(SPARK_BACKFILL_MONTHS)
    if args.intervals:
        months = {i: months.get(i, args.months or 12) for i in args.intervals}
    if args.months:
        months = {i: args.months for i in months}
    run_backfill(args.symbols, months, args.skip_spark, export=not args.skip_export)


if __name__ == "__main__":
    main()
