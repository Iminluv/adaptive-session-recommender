from __future__ import annotations

import unittest
import math
from datetime import datetime

from pyspark.sql import SparkSession, types as T

from adaptive_recommender.evaluation.offline import evaluate_ranked_predictions, prior_session_intent


class OfflineMetricTests(unittest.TestCase):
    def test_single_target_hit_and_binary_ndcg(self) -> None:
        metrics = evaluate_ranked_predictions([{
            "target_product_id": 7,
            "target_seen_in_october": True,
            "october_event_count": 8,
            "popularity": [4, 7], "als": [7], "adaptive": [4, 7],
        }])
        all_systems = metrics["cohorts"]["all"]["systems"]
        self.assertEqual(all_systems["popularity"]["hit_rate"], 1.0)
        self.assertAlmostEqual(all_systems["popularity"]["ndcg"], 1 / math.log2(3))
        self.assertEqual(metrics["cohorts"]["active_5plus"]["denominator_targets"], 1)

    def test_empty_als_list_keeps_zero_credit_target_in_denominator(self) -> None:
        metrics = evaluate_ranked_predictions([{
            "target_product_id": 99,
            "target_seen_in_october": False,
            "october_event_count": 1,
            "popularity": [1], "als": None, "adaptive": [1],
            "adaptive_fallback": True,
        }])
        all_cohort = metrics["cohorts"]["all"]
        als = all_cohort["systems"]["als"]
        self.assertEqual(all_cohort["denominator_targets"], 1)
        self.assertEqual(als["hit_rate"], 0.0)
        self.assertEqual(als["ndcg"], 0.0)
        self.assertEqual(als["coverage_at_k"], 0.0)
        self.assertEqual(all_cohort["systems"]["adaptive"]["fallback_share"], 1.0)


class PriorIntentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[2]").appName("offline-evaluation-tests")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_future_and_same_timestamp_categories_are_excluded(self) -> None:
        schema = T.StructType([
            T.StructField("user_id", T.StringType()), T.StructField("user_session", T.StringType()),
            T.StructField("event_time", T.TimestampType()), T.StructField("category_code", T.StringType()),
            T.StructField("event_type", T.StringType()),
        ])
        rows = [
            ("u1", "s1", datetime(2019, 11, 1, 0, 0), "cat_a", "view"),
            ("u1", "s1", datetime(2019, 11, 1, 0, 0), "cat_b", "cart"),
            ("u1", "s1", datetime(2019, 11, 1, 0, 1), "cat_a", "view"),
            ("u2", "s2", datetime(2019, 11, 1, 0, 0), None, "view"),
        ]
        result = prior_session_intent(self.spark.createDataFrame(rows, schema))
        keyed = {(r.user_id, r.event_time): r.category_intent for r in result.collect()}
        self.assertEqual(keyed[("u1", datetime(2019, 11, 1, 0, 0))], {})
        self.assertEqual(keyed[("u1", datetime(2019, 11, 1, 0, 1))].keys(), {"cat_a", "cat_b"})
        self.assertEqual(keyed[("u2", datetime(2019, 11, 1, 0, 0))], {})


if __name__ == "__main__":
    unittest.main()
