"""Observe generated request events with a short Structured Streaming query.

Run with: spark-submit --master 'local[2]' structured_streaming.py --seconds 20
The rate source and console sink are for demonstration, not production delivery.
"""

import argparse
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F


def synthetic_requests(events):
    """Turn the rate source's nonnegative value into a path and duration."""
    return events.select(
        F.when(F.col("value") % 3 == 0, F.lit("/search"))
        .when(F.col("value") % 3 == 1, F.lit("/courses"))
        .otherwise(F.lit("/library"))
        .alias("path"),
        ((F.col("value") % 100) + 10).cast("double").alias("response_ms"),
    )


def streaming_summary(requests):
    """Keep lifetime totals for three paths; this is not a time-window query."""
    return requests.groupBy("path").agg(
        F.count("*").alias("request_count"),
        F.sum("response_ms").alias("total_ms"),
        F.avg("response_ms").alias("avg_ms"),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--seconds", type=int, default=20,
        help="Seconds to observe the query after startup (default: 20)",
    )
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error("--seconds must be a positive integer")

    spark = (
        SparkSession.builder.appName("Spark generated-event streaming lab")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(f"Spark version: {spark.version}")
        print(f"Master: {spark.sparkContext.master}")
        print(f"Spark UI while this program is running: {spark.sparkContext.uiWebUrl}")
        events = (
            spark.readStream.format("rate")
            .option("rowsPerSecond", 5)
            .option("numPartitions", 2)
            .load()
        )
        requests = synthetic_requests(events)
        print("\nGenerated request schema:")
        requests.printSchema()
        print(
            "\nComplete output shows cumulative results, not just the current batch.\n"
            "The initial batch may be empty; observed counts depend on execution timing.\n"
            f"Observing for up to {args.seconds} seconds after query startup."
        )
        # A distinct temporary checkpoint belongs to this run only. It is deleted
        # after the query stops; this demo does not demonstrate restart recovery.
        with TemporaryDirectory(prefix="spark-streaming-lab-") as checkpoint:
            query = None
            try:
                query = (
                    streaming_summary(requests).writeStream
                    .format("console")
                    .queryName("generated_request_totals")
                    .outputMode("complete")
                    .option("truncate", False)
                    .option("checkpointLocation", checkpoint)
                    .trigger(processingTime="2 seconds")
                    .start()
                )
                query.awaitTermination(args.seconds)
            finally:
                if query is not None:
                    query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
