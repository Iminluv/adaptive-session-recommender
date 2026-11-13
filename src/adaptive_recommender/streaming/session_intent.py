"""Session intent scoring and feature aggregation logic."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from typing import Any, Iterable

from pyspark.sql import DataFrame, functions as F


SESSION_WEIGHTS = {
    "view": 1.0,
    "cart": 4.0,
    "remove_from_cart": -3.0,
    "purchase": 5.0,
}


def _ensure_pyspark_python() -> None:
    """Ensure Spark workers and driver execute under the same Python interpreter."""
    if "PYSPARK_PYTHON" not in os.environ:
        os.environ["PYSPARK_PYTHON"] = sys.executable
    if "PYSPARK_DRIVER_PYTHON" not in os.environ:
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def compute_session_intent(valid_events_df: DataFrame) -> DataFrame:
    """Compute real-time session intent scores by user, session, and category."""
    # Filter for session-relevant events having category, session, and user
    filtered = valid_events_df.filter(
        F.col("user_id").isNotNull()
        & F.col("user_session").isNotNull()
        & F.col("category_code").isNotNull()
        & F.col("event_type").isin(*SESSION_WEIGHTS)
    )

    weight_expr = F.when(F.col("event_type") == "view", F.lit(SESSION_WEIGHTS["view"]))
    weight_expr = weight_expr.when(F.col("event_type") == "cart", F.lit(SESSION_WEIGHTS["cart"]))
    weight_expr = weight_expr.when(F.col("event_type") == "remove_from_cart", F.lit(SESSION_WEIGHTS["remove_from_cart"]))
    weight_expr = weight_expr.when(F.col("event_type") == "purchase", F.lit(SESSION_WEIGHTS["purchase"]))

    weighted = filtered.withColumn("weight", weight_expr)

    # Aggregate by (user_id, user_session, category_code)
    aggregated = (
        weighted.groupBy("user_id", "user_session", "category_code")
        .agg(
            F.sum("weight").alias("raw_score"),
            F.max("event_time").alias("last_event_time"),
            F.count(F.lit(1)).alias("event_count"),
        )
    )

    # Intent score is non-negative; bounded between 0.0 and 1.0 using tanh scaling
    # normalized_score = 2 / (1 + exp(-raw_score / 5)) - 1 if raw_score > 0 else 0
    intent_score_expr = F.when(
        F.col("raw_score") > 0,
        F.round((2.0 / (1.0 + F.exp(-F.col("raw_score") / 5.0))) - 1.0, 4),
    ).otherwise(F.lit(0.0))

    return aggregated.withColumn("intent_score", intent_score_expr)


def _write_partition_to_cassandra(
    rows: Iterable[Any],
    host: str = "localhost",
    port: int = 9042,
    keyspace: str = "ecommerce",
    concurrency: int = 50,
    session: Any | None = None,
    raise_on_error: bool = False,
) -> int:
    """Worker-level execution writing a partition of session intent rows to Cassandra concurrently."""
    iterator = iter(rows)
    first = next(iterator, None)
    if first is None:
        return 0

    def iter_all():
        yield first
        yield from iterator

    cluster = None
    close_session_at_exit = False
    if session is None:
        try:
            from cassandra.cluster import Cluster
        except ImportError:
            print("cassandra-driver not available on worker, skipping Cassandra upsert", file=sys.stderr)
            return 0

        try:
            cluster = Cluster([host], port=port, connect_timeout=3.0, control_connection_timeout=3.0)
            session = cluster.connect(keyspace)
            close_session_at_exit = True
        except Exception as exc:
            print(f"Warning: Cassandra worker connection error ({host}:{port}): {exc}", file=sys.stderr)
            if raise_on_error:
                raise
            return 0

    stmt = session.prepare(
        """
        INSERT INTO session_intent (user_id, user_session, category_code, intent_score, last_event_time, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """
    )

    try:
        from cassandra.concurrent import execute_concurrent_with_args
    except ImportError:
        execute_concurrent_with_args = None

    now = datetime.now(timezone.utc)
    chunk: list[tuple[Any, ...]] = []
    part_count = 0

    def flush_chunk(batch_params: list[tuple[Any, ...]]) -> int:
        if not batch_params:
            return 0
        if execute_concurrent_with_args is not None:
            results = execute_concurrent_with_args(
                session,
                stmt,
                batch_params,
                concurrency=concurrency,
                raise_on_first_error=raise_on_error,
            )
            return sum(1 for success, _ in results if success)
        else:
            c = 0
            for params in batch_params:
                try:
                    session.execute(stmt, params)
                    c += 1
                except Exception as exc:
                    if raise_on_error:
                        raise
                    print(f"Warning: Cassandra execute statement error: {exc}", file=sys.stderr)
            return c

    try:
        for r in iter_all():
            chunk.append(
                (
                    str(r["user_id"]),
                    str(r["user_session"]),
                    str(r["category_code"]),
                    float(r["intent_score"]),
                    r["last_event_time"],
                    now,
                )
            )
            if len(chunk) >= 500:
                part_count += flush_chunk(chunk)
                chunk = []

        if chunk:
            part_count += flush_chunk(chunk)
    finally:
        if close_session_at_exit and cluster is not None:
            try:
                cluster.shutdown()
            except Exception:
                pass

    return part_count


def write_session_intent_to_cassandra(
    batch_df: DataFrame,
    batch_id: int,
    host: str = "localhost",
    port: int = 9042,
    keyspace: str = "ecommerce",
    concurrency: int = 50,
    raise_on_error: bool = False,
) -> int:
    """Micro-batch writer upserting session intent records into Cassandra without driver .collect()."""
    if batch_df.isEmpty():
        return 0

    try:
        from cassandra.cluster import Cluster
    except ImportError:
        print("cassandra-driver not available, skipping Cassandra upsert", file=sys.stderr)
        return 0

    _ensure_pyspark_python()

    sc = batch_df.sparkSession.sparkContext
    records_written_accum = sc.accumulator(0)

    def write_partition(partition_iter: Iterable[Any]) -> None:
        count = _write_partition_to_cassandra(
            rows=partition_iter,
            host=host,
            port=port,
            keyspace=keyspace,
            concurrency=concurrency,
            raise_on_error=raise_on_error,
        )
        records_written_accum.add(count)

    batch_df.rdd.foreachPartition(write_partition)
    return records_written_accum.value
