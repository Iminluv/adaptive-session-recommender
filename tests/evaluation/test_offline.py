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

    def test_purchase_slice_evaluation(self) -> None:
        metrics = evaluate_ranked_predictions([{
            "target_product_id": 55,
            "target_seen_in_october": True,
            "october_event_count": 3,
            "event_type": "purchase",
            "popularity": [10, 55], "als": [55], "adaptive": [55],
        }])
        self.assertIn("purchase", metrics["cohorts"])
        purchase_cohort = metrics["cohorts"]["purchase"]
        self.assertEqual(purchase_cohort["denominator_targets"], 1)
        self.assertEqual(purchase_cohort["systems"]["adaptive"]["hit_rate"], 1.0)


class TimeToAdaptTests(unittest.TestCase):
    def test_adaptation_detection_and_reachability(self) -> None:
        from adaptive_recommender.evaluation.adaptation import compute_time_to_adapt

        # Session 1: Shifts from cat_a to cat_b; cat_b is in user candidates; adapts at step 2
        events = [
            {"user_id": "u1", "user_session": "s1", "category_code": "cat_a", "adaptive_top_k_categories": ["cat_a"]},
            {"user_id": "u1", "user_session": "s1", "category_code": "cat_b", "adaptive_top_k_categories": ["cat_a"]},
            {"user_id": "u1", "user_session": "s1", "category_code": "cat_b", "adaptive_top_k_categories": ["cat_b", "cat_a"]},
            # Session 2: Shifts to cat_c which is NOT in candidate pool -> unreachable
            {"user_id": "u2", "user_session": "s2", "category_code": "cat_x", "adaptive_top_k_categories": ["cat_x"]},
            {"user_id": "u2", "user_session": "s2", "category_code": "cat_c", "adaptive_top_k_categories": ["cat_x"]},
        ]
        candidates = {
            "u1": [{"product_id": 1, "category_code": "cat_a"}, {"product_id": 2, "category_code": "cat_b"}],
            "u2": [{"product_id": 3, "category_code": "cat_x"}],
        }
        res = compute_time_to_adapt(events, candidates, k=10)
        self.assertEqual(res["category_shift_sessions"], 2)
        self.assertEqual(res["reachable_shifts"], 1)
        self.assertEqual(res["unreachable_shifts_due_to_candidate_ceiling"], 1)
        self.assertEqual(res["successfully_adapted_sessions"], 1)
        self.assertEqual(res["mean_steps_to_adapt"], 2.0)
        self.assertEqual(res["adapted_within_2_steps_pct"], 100.0)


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
