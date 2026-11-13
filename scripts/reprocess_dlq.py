#!/usr/bin/env python3
"""DLQ Reprocessor CLI utility (F-15).

Reads events from the Kafka dead-letter queue topic (ecommerce.dlq) or file,
inspects validation errors, attempts automated repair where feasible,
replays eligible events to the target streaming topic, and reports DLQ statistics.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure local src/ takes precedence for imports
_SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from adaptive_recommender.common.errors import ValidationError
from adaptive_recommender.common.logging import get_logger, setup_logging
from adaptive_recommender.common.schemas import Event
from adaptive_recommender.common.validation import validate_event

logger = get_logger("adaptive_recommender.scripts.reprocess_dlq")


@dataclass
class DLQReprocessReport:
    """Summary statistics from DLQ inspection and reprocessing."""

    source: str
    target_topic: str
    dry_run: bool
    total_read: int = 0
    valid_as_is: int = 0
    repaired: int = 0
    irreparable: int = 0
    unparseable: int = 0
    replayed: int = 0
    initial_error_breakdown: dict[str, int] = field(default_factory=dict)
    repairs_applied_breakdown: dict[str, int] = field(default_factory=dict)
    irreparable_error_breakdown: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def format_text(self) -> str:
        pct_valid = (self.valid_as_is / self.total_read * 100) if self.total_read else 0.0
        pct_repaired = (self.repaired / self.total_read * 100) if self.total_read else 0.0
        pct_irreparable = (self.irreparable / self.total_read * 100) if self.total_read else 0.0
        pct_unparseable = (self.unparseable / self.total_read * 100) if self.total_read else 0.0

        mode_str = "DRY RUN (Use --replay to publish)" if self.dry_run else "LIVE REPLAY (Published)"
        lines = [
            "=" * 64,
            "DLQ Reprocessor & Diagnostic Summary (F-15)",
            "=" * 64,
            f"Source:                {self.source}",
            f"Target Topic:          {self.target_topic}",
            f"Execution Mode:        {mode_str}",
            f"Total Messages Read:   {self.total_read}",
            "-" * 64,
            f"Valid As-Is:           {self.valid_as_is} ({pct_valid:.1f}%)",
            f"Successfully Repaired: {self.repaired} ({pct_repaired:.1f}%)",
            f"Irreparable:           {self.irreparable} ({pct_irreparable:.1f}%)",
            f"Unparseable JSON:      {self.unparseable} ({pct_unparseable:.1f}%)",
            f"Replayed to Target:    {self.replayed}",
            "-" * 64,
            "Initial Validation Error Breakdown:",
        ]
        if self.initial_error_breakdown:
            for code, count in sorted(self.initial_error_breakdown.items(), key=lambda x: -x[1]):
                lines.append(f"  - {code}: {count}")
        else:
            lines.append("  (None)")

        lines.append("Repairs Applied Breakdown:")
        if self.repairs_applied_breakdown:
            for action, count in sorted(self.repairs_applied_breakdown.items(), key=lambda x: -x[1]):
                lines.append(f"  - {action}: {count}")
        else:
            lines.append("  (None)")

        lines.append("Irreparable Reason Breakdown:")
        if self.irreparable_error_breakdown:
            for code, count in sorted(self.irreparable_error_breakdown.items(), key=lambda x: -x[1]):
                lines.append(f"  - {code}: {count}")
        else:
            lines.append("  (None)")

        lines.append("=" * 64)
        return "\n".join(lines)


def attempt_event_repair(payload: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    """Attempt automated non-destructive repairs on salvageable DLQ records."""
    repaired = dict(payload)
    repairs_applied: list[str] = []

    # 1. Normalize schema_version (default to 1 if missing or 0)
    schema_ver = repaired.get("schema_version")
    if schema_ver is None or schema_ver == 0 or schema_ver != 1:
        repaired["schema_version"] = 1
        repairs_applied.append("set_schema_version_1")

    # 2. Populate default event_source if omitted
    if not repaired.get("event_source"):
        repaired["event_source"] = "dlq_reprocessed"
        repairs_applied.append("default_event_source")

    # 3. Numeric ID type coercion if passed as string digits
    if isinstance(repaired.get("product_id"), str) and repaired["product_id"].isdigit():
        repaired["product_id"] = int(repaired["product_id"])
        repairs_applied.append("cast_product_id_to_int")

    if isinstance(repaired.get("category_id"), str) and repaired["category_id"].isdigit():
        repaired["category_id"] = int(repaired["category_id"])
        repairs_applied.append("cast_category_id_to_int")

    # 4. Ingest time population and clock-skew alignment
    if not repaired.get("ingest_time"):
        repaired["ingest_time"] = datetime.now(timezone.utc).isoformat()
        repairs_applied.append("populate_missing_ingest_time")

    event_time_raw = repaired.get("event_time")
    ingest_time_raw = repaired.get("ingest_time")
    if event_time_raw and ingest_time_raw:
        try:
            # Parse timestamps to detect event_time > ingest_time clock skew
            et = datetime.fromisoformat(str(event_time_raw).replace("Z", "+00:00"))
            it = datetime.fromisoformat(str(ingest_time_raw).replace("Z", "+00:00"))
            if et > it:
                # Align ingest_time with event_time to satisfy temporal invariant
                repaired["ingest_time"] = repaired["event_time"]
                repairs_applied.append("align_clock_skew_ingest_time")
        except Exception:
            pass

    # 5. Sanitize negative price (e.g. clamp negative or absolute refund value)
    if repaired.get("price") is not None:
        try:
            p = float(repaired["price"])
            if p < 0:
                repaired["price"] = abs(p)
                repairs_applied.append("sanitize_negative_price")
        except (ValueError, TypeError):
            pass

    # Re-validate repaired event
    valid_event, remaining_errors = validate_event(repaired)
    if valid_event is not None:
        return repaired, repairs_applied
    return None, repairs_applied


def reprocess_events(
    events: list[dict[str, Any] | str],
    source_name: str,
    target_topic: str,
    dry_run: bool = True,
    enable_repair: bool = True,
    producer: Any | None = None,
) -> tuple[DLQReprocessReport, list[dict[str, Any]]]:
    """Process a list of raw DLQ message payloads or unparsed strings."""
    report = DLQReprocessReport(
        source=source_name,
        target_topic=target_topic,
        dry_run=dry_run,
        total_read=len(events),
    )

    initial_errors = Counter()
    repairs_applied_counter = Counter()
    irreparable_counter = Counter()
    replayed_events: list[dict[str, Any]] = []

    for item in events:
        if isinstance(item, str):
            try:
                payload = json.loads(item)
            except Exception:
                report.unparseable += 1
                irreparable_counter["unparseable_json"] += 1
                report.irreparable += 1
                continue
        elif isinstance(item, dict):
            payload = item
        else:
            report.unparseable += 1
            report.irreparable += 1
            irreparable_counter["invalid_payload_type"] += 1
            continue

        # Check if already valid as-is
        valid_event, errors = validate_event(payload)
        if valid_event is not None:
            report.valid_as_is += 1
            replayed_events.append(payload)
            continue

        # Record initial validation failure codes
        for err in errors:
            initial_errors[err.code] += 1

        if not enable_repair:
            report.irreparable += 1
            for err in errors:
                irreparable_counter[err.code] += 1
            continue

        # Attempt repair
        repaired_dict, repairs_done = attempt_event_repair(payload)
        for repair_action in repairs_done:
            repairs_applied_counter[repair_action] += 1

        if repaired_dict is not None:
            report.repaired += 1
            replayed_events.append(repaired_dict)
        else:
            report.irreparable += 1
            # Re-evaluate to get post-repair failure reason
            _, post_errors = validate_event(dict(payload))
            for err in post_errors:
                irreparable_counter[err.code] += 1

    # Replay eligible events to Kafka if not in dry-run mode
    if not dry_run and producer is not None:
        for ev in replayed_events:
            key = str(ev.get("user_id") or ev.get("product_id") or "")
            producer.send(target_topic, key=key, value=ev)
        producer.flush()
        report.replayed = len(replayed_events)
    elif not dry_run and producer is None:
        logger.warning("Producer is None; skipping live event replay")

    report.initial_error_breakdown = dict(initial_errors)
    report.repairs_applied_breakdown = dict(repairs_applied_counter)
    report.irreparable_error_breakdown = dict(irreparable_counter)

    return report, replayed_events


def read_from_file(file_path: Path) -> list[dict[str, Any] | str]:
    """Read DLQ events from a JSON or JSONL file."""
    text = file_path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        return data if isinstance(data, list) else [data]
    return [line for line in text.splitlines() if line.strip()]


def read_from_kafka(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    max_messages: int = 500,
    timeout_seconds: float = 5.0,
) -> list[dict[str, Any] | str]:
    """Read DLQ events from Kafka topic."""
    try:
        from kafka import KafkaConsumer
    except ImportError:
        raise RuntimeError("kafka-python-ng is not installed")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",")],
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=int(timeout_seconds * 1000),
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    records: list[dict[str, Any] | str] = []
    try:
        for msg in consumer:
            records.append(msg.value)
            if len(records) >= max_messages:
                break
    finally:
        consumer.close()

    return records


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="reprocess_dlq.py",
        description="Inspect, validate, repair, and replay Dead-Letter Queue (DLQ) events (F-15).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Comma-separated Kafka bootstrap broker addresses (default: localhost:9092)",
    )
    parser.add_argument(
        "--dlq-topic",
        default=os.environ.get("KAFKA_DLQ_TOPIC", "ecommerce.dlq"),
        help="Dead letter queue topic to read from (default: ecommerce.dlq)",
    )
    parser.add_argument(
        "--target-topic",
        default=os.environ.get("KAFKA_TARGET_TOPIC", "ecommerce.live"),
        help="Target streaming topic for replaying valid and repaired events (default: ecommerce.live)",
    )
    parser.add_argument(
        "--group-id",
        default=None,
        help="Kafka consumer group ID (default: unique ephemeral group dlq-reprocessor-<timestamp>)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=500,
        help="Maximum messages to consume from the DLQ topic (default: 500)",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=5.0,
        help="Consumer poll timeout in seconds (default: 5.0)",
    )
    parser.add_argument(
        "--input-file",
        type=Path,
        default=None,
        help="Optional path to a JSON or JSONL file with DLQ records (bypasses Kafka)",
    )
    parser.add_argument(
        "--output-file",
        type=Path,
        default=None,
        help="Optional path to write repaired/reprocessed events as JSONL",
    )
    parser.add_argument(
        "--replay",
        action="store_true",
        default=False,
        help="Execute active replay to the target topic (default is dry-run mode)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=None,
        help="Perform inspection and diagnostic reporting without publishing to target topic",
    )
    parser.add_argument(
        "--no-repair",
        action="store_true",
        default=False,
        help="Disable automatic repair heuristics and only classify events",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        help="Output summary statistics as formatted JSON",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    # Establish dry-run vs replay logic: dry-run by default unless --replay is explicitly specified
    dry_run = True
    if args.replay:
        dry_run = False
    if args.dry_run is not None:
        dry_run = args.dry_run

    enable_repair = not args.no_repair

    # 1. Fetch raw messages from file or Kafka
    raw_events: list[dict[str, Any] | str] = []
    source_desc = ""

    if args.input_file:
        source_desc = f"file '{args.input_file}'"
        if not args.input_file.exists():
            print(f"Error: Input file {args.input_file} does not exist", file=sys.stderr)
            return 1
        try:
            raw_events = read_from_file(args.input_file)
        except Exception as exc:
            print(f"Error reading input file {args.input_file}: {exc}", file=sys.stderr)
            return 1
    else:
        source_desc = f"Kafka topic '{args.dlq_topic}'"
        group_id = args.group_id or f"dlq-reprocessor-{int(time.time())}"
        try:
            raw_events = read_from_kafka(
                bootstrap_servers=args.bootstrap_servers,
                topic=args.dlq_topic,
                group_id=group_id,
                max_messages=args.max_messages,
                timeout_seconds=args.timeout_seconds,
            )
        except Exception as exc:
            print(
                f"Notice: Could not read from Kafka at {args.bootstrap_servers} ({exc}). "
                "Ensure Kafka broker is running or use --input-file <path>",
                file=sys.stderr,
            )
            raw_events = []

    # 2. Setup producer if active replay requested
    producer = None
    if not dry_run and raw_events:
        try:
            from kafka import KafkaProducer

            producer = KafkaProducer(
                bootstrap_servers=[s.strip() for s in args.bootstrap_servers.split(",")],
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                acks="all",
                retries=3,
            )
        except Exception as exc:
            print(f"Error initializing KafkaProducer for replay: {exc}", file=sys.stderr)
            return 1

    try:
        # 3. Reprocess events and gather statistics
        report, replayed_events = reprocess_events(
            events=raw_events,
            source_name=source_desc,
            target_topic=args.target_topic,
            dry_run=dry_run,
            enable_repair=enable_repair,
            producer=producer,
        )

        # 4. Write output file if requested
        if args.output_file and replayed_events:
            args.output_file.parent.mkdir(parents=True, exist_ok=True)
            with args.output_file.open("w", encoding="utf-8") as f:
                for ev in replayed_events:
                    f.write(json.dumps(ev, default=str) + "\n")

        # 5. Output report
        if args.json:
            print(json.dumps(report.to_dict(), indent=2))
        else:
            print(report.format_text())

        return 0
    finally:
        if producer is not None:
            try:
                producer.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
