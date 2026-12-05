"""Unit tests for batch optimization benchmark framework (W3-07, W3-08)."""

from __future__ import annotations

import unittest
from pathlib import Path

from pyspark.sql import SparkSession, types as T

from adaptive_recommender.batch.benchmark import (
    collect_environment_metadata,
    extract_physical_plan,
)


class BenchmarkFrameworkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.appName("unit-test-benchmarks")
            .master("local[2]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", "1g")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_collect_environment_metadata(self) -> None:
        meta = collect_environment_metadata(self.spark, Path.cwd())
        self.assertIn("timestamp_utc", meta)
        self.assertIn("platform", meta)
        self.assertIn("spark", meta)
        self.assertEqual(meta["spark"]["session_timezone"], "UTC")
        self.assertIsNotNone(meta["platform"]["python_version"])

    def test_extract_physical_plan(self) -> None:
        schema = T.StructType([
            T.StructField("id", T.LongType(), False),
            T.StructField("val", T.StringType(), True),
        ])
        df = self.spark.createDataFrame([(1, "a"), (2, "b")], schema)
        query = df.filter(df.id > 1)
        plan_str = extract_physical_plan(query)
        self.assertIsInstance(plan_str, str)
        self.assertTrue(len(plan_str) > 0)
        self.assertTrue("Filter" in plan_str or "Scan" in plan_str or "LocalTableScan" in plan_str)


if __name__ == "__main__":
    unittest.main()
