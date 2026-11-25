"""
### binance_backfill

Manual trigger only. Loads history, then the daily DAG keeps it current.
Trigger with a config to narrow it, e.g. `{"symbols": ["BTCUSDT"], "months": 1}`.

Steps run one after another (Spark and the REST pages are memory and rate-limit heavy):
exchange_info -> spark_klines -> rest_klines -> funding_rates -> export_to_bigquery -> dbt_build
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task

DBT = "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt"


def _plan():
    """Read the trigger config and build the same plan the CLI uses."""
    from src.batch_pipeline.batch_components import SPARK_BACKFILL_MONTHS
    from src.batch_pipeline.run_batch import backfill_plan

    params = get_current_context()["params"]
    months = dict(SPARK_BACKFILL_MONTHS)
    if params.get("months"):
        months = {interval: int(params["months"]) for interval in months}
    return backfill_plan(params.get("symbols") or None, months), params


@dag(
    dag_id="binance_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "khang", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={
        "symbols": Param([], type="array", description="Spot symbols, empty = all 15"),
        "months": Param(None, type=["null", "integer"], minimum=1,
                        description="Months of 1m/30m/1h history for Spark, empty = defaults (24/72/72)"),
        "skip_spark": Param(False, type="boolean", description="Only the REST parts"),
    },
    tags=["binance", "batch", "backfill"],
    doc_md=__doc__,
)
def binance_backfill():

    @task
    def start_run():
        from src.batch_pipeline.run_batch import start_run
        return start_run("binance_backfill")

    @task
    def exchange_info(audit_run_id):
        from src.batch_pipeline.run_batch import run_exchange_info
        plan, _ = _plan()
        return run_exchange_info(audit_run_id, plan["symbols"])

    @task(retries=0)            # a Spark failure needs a look, not a blind retry
    def spark_klines(audit_run_id):
        from src.batch_pipeline.run_batch import run_spark_backfill
        plan, params = _plan()
        if params.get("skip_spark"):
            return "skipped by trigger config"
        return run_spark_backfill(audit_run_id, plan["symbols"], plan["months_by_interval"])

    @task
    def rest_klines(audit_run_id):
        from src.batch_pipeline.run_batch import run_klines
        plan, _ = _plan()
        return run_klines(audit_run_id, plan["symbols"], plan["kline_intervals"],
                          start_times=plan["kline_starts"])

    @task
    def funding_rates(audit_run_id):
        from src.batch_pipeline.run_batch import run_funding
        plan, _ = _plan()
        return run_funding(audit_run_id, plan["futures"], start_times=plan["funding_starts"])

    @task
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

    dbt_build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build --target bigquery")

    audit_run_id = start_run()
    steps = [exchange_info(audit_run_id), spark_klines(audit_run_id), rest_klines(audit_run_id),
             funding_rates(audit_run_id), export_to_bigquery(audit_run_id)]
    for upstream, downstream in zip(steps, steps[1:]):
        upstream >> downstream
    steps[-1] >> dbt_build
    steps >> finish_success(audit_run_id)
    steps >> finish_failed(audit_run_id)


binance_backfill()
