"""Integration checks against a real local Spark session; no mocks."""

from pathlib import Path
import unittest

from pyspark.sql import SparkSession

import spark_lab


class SparkLabTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("Spark chapter lab checks")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.root = Path(__file__).resolve().parent
        cls.raw = spark_lab.read_requests(cls.spark, str(cls.root / "requests.csv"))
        cls.clean = spark_lab.clean_requests(cls.raw)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_missing_response_is_excluded_before_aggregation(self):
        # Replacing a missing duration with zero would produce the wrong denominator.
        self.assertEqual(self.raw.count(), 8)
        self.assertEqual(self.clean.count(), 7)

    def test_dataframe_totals_counts_and_weighted_average(self):
        # Hand-calculated values catch counting the null and averaging partial averages.
        rows = spark_lab.response_summary(self.clean).orderBy("path").collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("/courses", 200.0, 2, 100.0, 100.0),
                ("/library", 120.0, 2, 60.0, 60.0),
                ("/search", 120.0, 3, 40.0, 40.0),
            ],
        )

    def test_sql_returns_the_hand_calculated_result(self):
        rows = spark_lab.sql_summary(self.spark, self.clean).orderBy("path").collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("/courses", 200.0, 2, 100.0, 100.0),
                ("/library", 120.0, 2, 60.0, 60.0),
                ("/search", 120.0, 3, 40.0, 40.0),
            ],
        )

    def test_rdd_merges_sums_and_counts_across_partitions(self):
        # The first partition contains two /search records, the second contains one.
        # An unweighted average of their averages would give 52.5 rather than 40.0.
        partitioned = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize(
                [("/search", 10.0), ("/search", 20.0),
                 ("/search", 90.0), ("/courses", 80.0)],
                2,
            ),
            schema=spark_lab.REQUEST_SCHEMA,
        )
        self.assertEqual(
            dict(spark_lab.rdd_averages(partitioned).collect()),
            {"/search": 40.0, "/courses": 80.0},
        )

    def test_word_count_matches_the_hadoop_exercise(self):
        counts = spark_lab.word_counts(
            self.spark.sparkContext, str(self.root / "words.txt")
        )
        self.assertEqual(dict(counts.collect()), {"data": 1, "hadoop": 2, "spark": 2})


if __name__ == "__main__":
    unittest.main(verbosity=2)
