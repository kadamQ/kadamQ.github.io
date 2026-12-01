"""Explore the request CSV with DataFrames, descriptive statistics, and SQL.

Run with: spark-submit --master 'local[2]' dataframe_analysis.py --pause
The helpers reuse the base lab's explicit schema and non-null cleaning policy.
"""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from spark_lab import clean_requests, read_requests


def project_requests(clean):
    """Keep the two measured fields and derive seconds from milliseconds."""
    return clean.select("path", "response_ms").withColumn(
        "response_seconds", F.col("response_ms") / 1000.0
    )


def slow_requests(clean, threshold_ms=80.0):
    """Include the threshold itself; 80 ms is an exercise choice, not an SLA."""
    return clean.filter(F.col("response_ms") >= threshold_ms)


def grouped_stats(clean):
    """Describe each path using the same non-null observations."""
    return clean.groupBy("path").agg(
        F.sum("response_ms").alias("total_ms"),
        F.count("*").alias("request_count"),
        F.min("response_ms").alias("min_ms"),
        F.max("response_ms").alias("max_ms"),
        F.avg("response_ms").alias("avg_ms"),
    )


def global_stats(clean):
    """Summarize all observed durations; stddev is the sample deviation."""
    return clean.select("response_ms").summary("count", "mean", "stddev", "min", "max")


def sql_stats(spark, clean):
    """Query a session-scoped view; this creates no persistent table."""
    clean.createOrReplaceTempView("analysis_requests")
    return spark.sql("""
        SELECT path,
               SUM(response_ms) AS total_ms,
               COUNT(*) AS request_count,
               MIN(response_ms) AS min_ms,
               MAX(response_ms) AS max_ms,
               AVG(response_ms) AS avg_ms
        FROM analysis_requests
        GROUP BY path
    """)


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", default=str(root / "requests.csv"))
    parser.add_argument("--pause", action="store_true", help="Keep the Spark UI open until Enter")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Spark DataFrame analysis lab")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    clean = None
    try:
        print(f"Spark version: {spark.version}")
        print(f"Master: {sc.master}")
        print(f"Spark UI while this program is running: {sc.uiWebUrl}")

        requests = read_requests(spark, args.csv)
        print("\nExplicit input schema:")
        requests.printSchema()
        sc.setJobGroup("analysis-input", "Read CSV and materialize the cleaned cache")
        print(f"Input rows: {requests.count()}")
        clean = clean_requests(requests).cache()
        print(f"Non-null rows: {clean.count()}")

        sc.setJobGroup("analysis-projection", "Select request fields and convert ms to seconds")
        print("\nProjection and derived seconds:")
        project_requests(clean).orderBy("path", "response_ms").show(truncate=False)

        sc.setJobGroup("analysis-slow", "Show requests with response_ms >= 80")
        print("\nSlow requests for this exercise (response_ms >= 80):")
        slow_requests(clean).orderBy("path", "response_ms").show(truncate=False)

        sc.setJobGroup("analysis-grouped", "Aggregate response statistics by path")
        grouped = grouped_stats(clean)  # Transformations describe a plan.
        print("\nGrouped physical plan before the result action:")
        grouped.explain(mode="formatted")
        print("\nPer-path statistics:")
        grouped.orderBy("path").show(truncate=False)  # Action executes the plan.

        sc.setJobGroup("analysis-summary", "Summarize all non-null response times")
        print("\nGlobal descriptive statistics (sample standard deviation):")
        global_stats(clean).show(truncate=False)

        sc.setJobGroup("analysis-sql", "Run the equivalent temporary-view SQL query")
        print("\nEquivalent SQL statistics:")
        sql_stats(spark, clean).orderBy("path").show(truncate=False)

        if args.pause:
            print(
                "\nInspect the labeled jobs, stages, SQL plans, and cached rows in the UI. "
                "One group may contain several jobs. Press Enter to stop.",
                flush=True,
            )
            # spark-submit does not forward stdin to the Python child. Read the
            # controlling terminal on the supported Linux/macOS/WSL platforms.
            with open("/dev/tty", encoding="utf-8") as terminal:
                terminal.readline()
    finally:
        if clean is not None:
            clean.unpersist(blocking=True)
        spark.stop()


if __name__ == "__main__":
    main()
