# Airflow + everything the batch pipeline needs.
# Build context is the repo root (see compose-airflow.yml), so paths below start there.
FROM apache/airflow:3.3.0

USER root
# Java for Spark (the backfill). default-jre-headless = the distro's LTS JDK (17 or 21), both fine for Spark 4.
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

# Pipeline libraries, installed next to Airflow with Airflow's own version pinned,
# so pip cannot upgrade it by accident
COPY docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

# dbt in its own virtualenv: its dependencies clash with Airflow's, so it never shares them.
# The DAG calls /opt/dbt-venv/bin/dbt directly.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.7 dbt-bigquery==1.12.4
