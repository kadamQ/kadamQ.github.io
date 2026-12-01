"""Checks for the analysis and streaming extensions using real local Spark."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

from pyspark.sql import SparkSession

import dataframe_analysis
import spark_lab
import structured_streaming


class SparkExtensionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("Spark extension checks")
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

    def test_projection_converts_milliseconds_to_seconds(self):
        # A wrong unit conversion or use of the uncleaned input changes these rows.
        rows = dataframe_analysis.project_requests(self.clean).orderBy(
            "path", "response_ms"
        ).collect()
        self.assertEqual(self.raw.count(), 8)
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("/courses", 80.0, 0.08),
                ("/courses", 120.0, 0.12),
                ("/library", 50.0, 0.05),
                ("/library", 70.0, 0.07),
                ("/search", 10.0, 0.01),
                ("/search", 20.0, 0.02),
                ("/search", 90.0, 0.09),
            ],
        )

    def test_slow_filter_includes_the_eighty_millisecond_boundary(self):
        # Using > instead of >= would lose the 80 ms request.
        rows = dataframe_analysis.slow_requests(self.clean).orderBy(
            "path", "response_ms"
        ).collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [("/courses", 80.0), ("/courses", 120.0), ("/search", 90.0)],
        )

    def test_grouped_statistics_match_hand_calculated_values(self):
        rows = dataframe_analysis.grouped_stats(self.clean).orderBy("path").collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("/courses", 200.0, 2, 80.0, 120.0, 100.0),
                ("/library", 120.0, 2, 50.0, 70.0, 60.0),
                ("/search", 120.0, 3, 10.0, 90.0, 40.0),
            ],
        )

    def test_sql_statistics_use_the_same_clean_rows(self):
        rows = dataframe_analysis.sql_stats(self.spark, self.clean).orderBy(
            "path"
        ).collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("/courses", 200.0, 2, 80.0, 120.0, 100.0),
                ("/library", 120.0, 2, 50.0, 70.0, 60.0),
                ("/search", 120.0, 3, 10.0, 90.0, 40.0),
            ],
        )

    def test_global_statistics_use_seven_observed_durations(self):
        # Filling the missing duration with zero changes count, mean, and deviation.
        stats = {
            row.summary: float(row.response_ms)
            for row in dataframe_analysis.global_stats(self.clean).collect()
        }
        self.assertEqual(stats["count"], 7)
        self.assertAlmostEqual(stats["mean"], 440.0 / 7)
        # Hand calculation: sum(x^2)=36800, sample variance=(36800-440^2/7)/6.
        self.assertAlmostEqual(stats["stddev"], ((36800 - 440**2 / 7) / 6) ** 0.5)
        self.assertEqual(stats["min"], 10.0)
        self.assertEqual(stats["max"], 120.0)

    def test_missing_paths_and_durations_are_both_excluded(self):
        raw = self.spark.createDataFrame(
            [(None, 900.0), ("/search", None), ("/search", 10.0), ("/library", 20.0)],
            schema=spark_lab.REQUEST_SCHEMA,
        )
        clean = spark_lab.clean_requests(raw)
        rows = dataframe_analysis.project_requests(clean).orderBy("path").collect()
        self.assertEqual(
            [tuple(row) for row in rows],
            [("/library", 20.0, 0.02), ("/search", 10.0, 0.01)],
        )

    def test_streaming_totals_accumulate_across_two_known_batches(self):
        # Real streaming state must retain batch 1 when batch 2 arrives. Values
        # 99, 100, and 101 also catch errors in the duration wrap at 100.
        with TemporaryDirectory(prefix="spark-stream-test-") as temporary:
            root = Path(temporary)
            incoming = root / "incoming"
            incoming.mkdir()
            events = (
                self.spark.readStream.schema("value LONG")
                .json(str(incoming))
            )
            totals = structured_streaming.streaming_summary(
                structured_streaming.synthetic_requests(events)
            )
            query_name = "request_totals_" + uuid4().hex
            query = None
            try:
                query = (
                    totals.writeStream.format("memory")
                    .queryName(query_name)
                    .outputMode("complete")
                    .option("checkpointLocation", str(root / "checkpoint"))
                    .start()
                )
                batches = [
                    (
                        [0, 1, 2, 3],
                        [
                            ("/courses", 1, 11.0, 11.0),
                            ("/library", 1, 12.0, 12.0),
                            ("/search", 2, 23.0, 11.5),
                        ],
                    ),
                    (
                        [4, 5, 6, 99, 100, 101],
                        [
                            ("/courses", 3, 35.0, 35.0 / 3),
                            ("/library", 3, 38.0, 38.0 / 3),
                            ("/search", 4, 148.0, 37.0),
                        ],
                    ),
                ]
                for batch_number, (values, expected) in enumerate(batches):
                    # Atomically expose each complete file to the streaming source.
                    staged = root / f"batch-{batch_number}.json"
                    staged.write_text(
                        "".join(json.dumps({"value": value}) + "\n" for value in values),
                        encoding="utf-8",
                    )
                    staged.rename(incoming / staged.name)
                    query.processAllAvailable()
                    rows = self.spark.table(query_name).orderBy("path").collect()
                    with self.subTest(batch=batch_number):
                        self.assertEqual([tuple(row) for row in rows], expected)
            finally:
                if query is not None:
                    query.stop()
                self.spark.catalog.dropTempView(query_name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
