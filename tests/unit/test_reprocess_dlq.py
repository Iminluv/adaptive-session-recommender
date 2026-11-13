"""Unit tests for the DLQ reprocessor CLI and repair logic (F-15)."""

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

# Ensure local src/ takes precedence for imports
_SRC_DIR = str(Path(__file__).resolve().parent.parent.parent / "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from scripts.reprocess_dlq import attempt_event_repair, main, reprocess_events


class DLQReprocessorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime.now(timezone.utc).isoformat()
        self.base_valid_event = {
            "schema_version": 1,
            "event_id": "dlq-test-valid-1",
            "event_time": self.now,
            "ingest_time": self.now,
            "event_type": "view",
            "product_id": 1001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 499.0,
            "user_id": "520088904",
            "user_session": "session-123",
            "event_source": "browser",
        }

    def test_repair_missing_schema_version_and_source(self) -> None:
        payload = dict(self.base_valid_event)
        payload.pop("schema_version")
        payload.pop("event_source")

        repaired, actions = attempt_event_repair(payload)
        self.assertIsNotNone(repaired)
        assert repaired is not None
        self.assertEqual(repaired["schema_version"], 1)
        self.assertEqual(repaired["event_source"], "dlq_reprocessed")
        self.assertIn("set_schema_version_1", actions)
        self.assertIn("default_event_source", actions)

    def test_repair_negative_price(self) -> None:
        payload = dict(self.base_valid_event)
        payload["price"] = -79.99

        repaired, actions = attempt_event_repair(payload)
        self.assertIsNotNone(repaired)
        assert repaired is not None
        self.assertEqual(repaired["price"], 79.99)
        self.assertIn("sanitize_negative_price", actions)

    def test_repair_clock_skew(self) -> None:
        payload = dict(self.base_valid_event)
        # event_time later than ingest_time
        payload["event_time"] = "2026-11-14T01:00:00+00:00"
        payload["ingest_time"] = "2026-11-14T00:59:00+00:00"

        repaired, actions = attempt_event_repair(payload)
        self.assertIsNotNone(repaired)
        assert repaired is not None
        self.assertEqual(repaired["ingest_time"], payload["event_time"])
        self.assertIn("align_clock_skew_ingest_time", actions)

    def test_irreparable_corrupted_event(self) -> None:
        payload = dict(self.base_valid_event)
        payload["event_type"] = "invalid_unknown_action"
        payload["product_id"] = -999

        repaired, _ = attempt_event_repair(payload)
        self.assertIsNone(repaired)

    def test_reprocess_events_classification(self) -> None:
        valid_ev = dict(self.base_valid_event)

        repairable_ev = dict(self.base_valid_event)
        repairable_ev["price"] = -50.0

        irreparable_ev = dict(self.base_valid_event)
        irreparable_ev["event_type"] = "bogus_type"

        unparseable_str = "not valid json {"

        events = [valid_ev, repairable_ev, irreparable_ev, unparseable_str]
        report, replayed = reprocess_events(
            events=events,
            source_name="test_source",
            target_topic="ecommerce.live",
            dry_run=True,
            enable_repair=True,
        )

        self.assertEqual(report.total_read, 4)
        self.assertEqual(report.valid_as_is, 1)
        self.assertEqual(report.repaired, 1)
        self.assertEqual(report.irreparable, 2)  # irreparable_ev + unparseable
        self.assertEqual(report.unparseable, 1)
        self.assertEqual(len(replayed), 2)  # valid + repaired

        # Verify summary output formatting
        summary_text = report.format_text()
        self.assertIn("DLQ Reprocessor & Diagnostic Summary (F-15)", summary_text)
        self.assertIn("Valid As-Is:           1 (25.0%)", summary_text)
        self.assertIn("Successfully Repaired: 1 (25.0%)", summary_text)

    def test_cli_execution_with_input_file(self) -> None:
        with tempfile.NamedTemporaryFile("w+", suffix=".jsonl", delete=False) as tf:
            repairable_ev = dict(self.base_valid_event)
            repairable_ev["price"] = -25.0
            tf.write(json.dumps(self.base_valid_event) + "\n")
            tf.write(json.dumps(repairable_ev) + "\n")
            tf_path = Path(tf.name)

        try:
            exit_code = main(["--input-file", str(tf_path), "--dry-run", "--json"])
            self.assertEqual(exit_code, 0)
        finally:
            if tf_path.exists():
                tf_path.unlink()


if __name__ == "__main__":
    unittest.main()
