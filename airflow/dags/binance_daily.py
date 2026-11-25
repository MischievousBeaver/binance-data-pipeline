"""
### binance_daily

Every day at 00:10 UTC (07:10 Hanoi), right after the daily candle closes:

1. `start_run` opens a row in `audit.pipeline_runs` and passes its id (audit_run_id) to every task
2. `exchange_info`, `klines`, `funding_rates` run in parallel: Binance -> raw -> staging (incremental)
3. `export_to_bigquery` sends rows staged since the last export to `binance_staging`
4. `dbt_build` builds the warehouse and marts, then runs the tests (only if the export succeeded)
5. `finish_success` / `finish_failed` close the audit row; exactly one of them runs

A dbt failure does not mark the ingest as failed: the data still landed in staging and BigQuery.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

# Binance hiccups are usually gone a couple of minutes later
EXTRACT_RETRIES = {"retries": 3, "retry_delay": timedelta(minutes=2)}
DBT = "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt"


@dag(
    dag_id="binance_daily",
    schedule="10 0 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,              # history comes from binance_backfill, not from replaying old dates
    max_active_runs=1,          # two runs at once would race on the same watermarks
    default_args={"owner": "khang", "retries": 0},
    tags=["binance", "batch"],
    doc_md=__doc__,
)
def binance_daily():
    # Imports live inside the tasks: the DAG file is parsed every few seconds, and the
    # pipeline modules open sessions and read .env when imported.

    @task
    def start_run():
        from src.batch_pipeline.run_batch import start_run
        return start_run("binance_batch")

    @task(**EXTRACT_RETRIES)
    def exchange_info(audit_run_id):
        from src.batch_pipeline.run_batch import run_exchange_info
        return run_exchange_info(audit_run_id)

    @task(**EXTRACT_RETRIES)
    def klines(audit_run_id):
        from src.batch_pipeline.run_batch import run_klines
        return run_klines(audit_run_id)

    @task(**EXTRACT_RETRIES)
    def funding_rates(audit_run_id):
        from src.batch_pipeline.run_batch import run_funding
        return run_funding(audit_run_id)

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def export_to_bigquery(audit_run_id):
        from src.batch_pipeline.run_batch import run_export_to_bigquery
        return run_export_to_bigquery(audit_run_id)

    @task(trigger_rule="all_success")
    def finish_success(audit_run_id):
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "success")

    @task(trigger_rule="one_failed")
    def finish_failed(audit_run_id):
        from src.batch_pipeline.run_batch import finish_run
        finish_run(audit_run_id, "failed", "an Airflow task failed, see its log")

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --target bigquery",
    )

    audit_run_id = start_run()
    extracts = [exchange_info(audit_run_id), klines(audit_run_id), funding_rates(audit_run_id)]
    export = export_to_bigquery(audit_run_id)

    extracts >> export >> dbt_build
    finished = [*extracts, export]
    finished >> finish_success(audit_run_id)
    finished >> finish_failed(audit_run_id)


binance_daily()
