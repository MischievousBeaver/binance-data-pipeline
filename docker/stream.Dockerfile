# One image for both stream services: the producer (Python) and the Spark processor.
# Build context is the repo root (see compose-kafka.yml).
FROM python:3.12-slim

# Java for Spark
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY docker/requirements-stream.txt /tmp/requirements-stream.txt
RUN pip install --no-cache-dir -r /tmp/requirements-stream.txt

# Download the Spark-Kafka connector (matching the installed Spark) at BUILD time,
# so the processor starts without reaching Maven Central every time.
RUN python -c "import pyspark; from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.13:' + pyspark.__version__).getOrCreate().stop()"

ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
# src/ and data/ are mounted by compose, so code edits need a restart, not a rebuild
