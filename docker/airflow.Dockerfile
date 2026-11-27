# Airflow + everything the batch pipeline needs.
# Build context is the repo root (see compose-airflow.yml), so paths below start there.
FROM apache/airflow:3.3.0-python3.12

USER root
# Java for Spark (the backfill). default-jre-headless = the distro's LTS JDK (17 or 21), both fine for Spark 4.
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/dbt-venv && chown airflow:0 /opt/dbt-venv
USER airflow

# Pipeline libraries, installed next to Airflow with Airflow's own version pinned,
# so pip cannot upgrade it by accident
COPY docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN PY_VER=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")') \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VER}.txt"

# dbt in its own virtualenv: its dependencies clash with Airflow's, so it never shares them.
# The DAG calls /opt/dbt-venv/bin/dbt directly.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.7 dbt-athena==1.11.2
