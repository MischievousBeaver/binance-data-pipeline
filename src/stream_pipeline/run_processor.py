"""Kafka -> Spark Structured Streaming -> S3 (bronze) + Postgres (live candles, klines, dead letters).

From WSL:        python -m src.stream_pipeline.run_processor
In docker:       the `processor` service in docker/compose-kafka.yml
Checkpoints live in data/stream/checkpoints/: delete a query's folder to make it start over.
"""
import logging

from src.stream_pipeline.stream_components import build_spark, ensure_athena_bronze_table, start_queries

logger = logging.getLogger(__name__)


def main():
    ensure_athena_bronze_table()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    queries = start_queries(spark)
    logger.info(f"Started streaming queries: {', '.join(q.name for q in queries)}")
    # If any query dies, stop: docker's restart policy brings the whole processor back,
    # and every query resumes from its checkpoint.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
