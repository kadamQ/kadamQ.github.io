"""A small, runnable Spark systems lab: schema -> plan -> tasks -> result.

Run with: spark-submit --master 'local[2]' spark_lab.py --rdd --wordcount
This is classic PySpark, not a Spark Connect client.
"""

import argparse
from operator import add
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


REQUEST_SCHEMA = StructType([
    StructField("path", StringType(), True),
    StructField("response_ms", DoubleType(), True),
])


def read_requests(spark, csv_path):
    """Use a known schema; a blank numeric cell is read as null."""
    return (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(REQUEST_SCHEMA)
        .csv(csv_path)
    )


def clean_requests(requests):
    """Exclude missing paths or response times before counting requests."""
    return requests.filter(
        F.col("path").isNotNull() & F.col("response_ms").isNotNull()
    )


def response_summary(clean):
    """AVG and SUM/COUNT agree when the same non-null rows are counted."""
    return (
        clean.groupBy("path")
        .agg(
            F.sum("response_ms").alias("total_ms"),
            F.count("*").alias("request_count"),
            F.avg("response_ms").alias("avg_ms"),
        )
        .withColumn("avg_from_parts", F.col("total_ms") / F.col("request_count"))
    )


def sql_summary(spark, clean):
    """A session-scoped view exposes the same data to Spark SQL."""
    clean.createOrReplaceTempView("clean_requests")
    return spark.sql("""
        SELECT path,
               SUM(response_ms) AS total_ms,
               COUNT(*) AS request_count,
               AVG(response_ms) AS avg_ms,
               SUM(response_ms) / COUNT(*) AS avg_from_parts
        FROM clean_requests
        GROUP BY path
    """)


def rdd_averages(clean):
    """Merge (sum, count) pairs, then divide once; never average averages."""
    return (
        clean.rdd
        .map(lambda row: (row.path, (row.response_ms, 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda total_count: total_count[0] / total_count[1])
    )


def word_counts(sc, text_path):
    """The same token-counting question as the Hadoop JavaWordCount lab."""
    return (
        sc.textFile(text_path)
        .flatMap(lambda line: line.split())
        .map(lambda word: (word, 1))
        .reduceByKey(add)
    )


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", default=str(root / "requests.csv"))
    parser.add_argument("--rdd", action="store_true", help="Run the optional RDD average")
    parser.add_argument("--wordcount", action="store_true", help="Run the Hadoop comparison")
    parser.add_argument("--words", default=str(root / "words.txt"))
    parser.add_argument("--pause", action="store_true", help="Keep the Spark UI open until Enter")
    args = parser.parse_args()

    # spark-submit supplies the master. Four shuffle partitions suit this tiny lab;
    # this is a teaching setting, not a recommendation for production workloads.
    spark = (
        SparkSession.builder.appName("Spark systems lab")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    clean = None
    try:
        print(f"Spark version: {spark.version}")
        print(f"Master: {spark.sparkContext.master}")
        print(f"AQE enabled: {spark.conf.get('spark.sql.adaptive.enabled')}")
        print(f"Spark UI while this program is running: {spark.sparkContext.uiWebUrl}")

        requests = read_requests(spark, args.csv)
        print("\nExplicit input schema:")
        requests.printSchema()
        print(f"Input rows: {requests.count()}")  # Action: runs work.

        clean = clean_requests(requests).cache()
        print("\ncache() requested persistence; the cached data is not materialized yet.")
        print(f"Valid rows: {clean.count()}")  # Action: materializes this small cache.
        print(f"Requested storage level: {clean.storageLevel}")

        summary = response_summary(clean)  # Transformations: build a plan.
        print("\nPhysical plan before the result action:")
        summary.explain(mode="formatted")
        print("\nDataFrame result (sum, count, and average):")
        summary.orderBy("path").show(truncate=False)  # Action.

        print("\nEquivalent Spark SQL result over a temporary view:")
        sql_summary(spark, clean).orderBy("path").show(truncate=False)

        if args.rdd:
            # collect is safe here because this supplied fixture has just 3 keys.
            # Do not collect an unbounded production result into the driver.
            print("\nRDD result (path, average milliseconds):")
            for result in sorted(rdd_averages(clean).collect()):
                print(result)

        if args.wordcount:
            # The supplied text has just 3 distinct words.
            print("\nWord count (word, occurrences):")
            for result in sorted(word_counts(spark.sparkContext, args.words).collect()):
                print(result)

        if args.pause:
            print(
                "\nInspect Jobs, Stages, SQL, and Storage in the Spark UI. Press Enter to stop.",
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
