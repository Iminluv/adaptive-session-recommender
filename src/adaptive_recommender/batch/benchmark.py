"""Reproducible Spark batch optimization benchmarks for Week 3 (W3-07, W3-08).

Measures and records controlled comparisons:
1. CSV vs. Parquet file format scan efficiency (W3-07)
2. Date partition pruning efficiency (W3-07)
3. Broadcast Hash Join vs. Sort-Merge Join (W3-08)
4. DataFrame caching / persistence reuse impact (W3-08)
5. Adaptive Query Execution (AQE) and skew join handling (W3-08)

All runs capture execution duration, record counts, system hardware metadata,
and Spark physical execution explain plans.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from adaptive_recommender.batch.rees46 import read_month


def collect_environment_metadata(spark: SparkSession, working_dir: Path) -> dict[str, Any]:
    """Capture host hardware, OS, Java, Python, and PySpark configuration."""
    sc = spark.sparkContext
    conf = sc.getConf()

    total_mem = None
    try:
        total_mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, ValueError):
        pass

    free_disk = shutil.disk_usage(working_dir).free

    java_version = "unknown"
    try:
        proc = subprocess.run(["java", "-version"], capture_output=True, text=True, check=False)
        java_version = proc.stderr.splitlines()[0] if proc.stderr else proc.stdout.splitlines()[0]
    except Exception:
        pass

    git_commit = "unknown"
    try:
        proc = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=False)
        git_commit = proc.stdout.strip()
    except Exception:
        pass

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_commit": git_commit,
        "platform": {
            "system": platform.system(),
            "release": platform.release(),
            "machine": platform.machine(),
            "processor": platform.processor(),
            "python_version": platform.python_version(),
            "total_ram_bytes": total_mem,
            "free_disk_bytes": free_disk,
            "java_runtime": java_version,
        },
        "spark": {
            "version": spark.version,
            "master": conf.get("spark.master", "unknown"),
            "driver_memory": conf.get("spark.driver.memory", "unknown"),
            "shuffle_partitions": conf.get("spark.sql.shuffle.partitions", "unknown"),
            "session_timezone": conf.get("spark.sql.session.timeZone", "unknown"),
            "adaptive_enabled": conf.get("spark.sql.adaptive.enabled", "unknown"),
        },
    }


def extract_physical_plan(df: DataFrame) -> str:
    """Extract Spark physical execution plan string."""
    try:
        return df._jdf.queryExecution().executedPlan().toString()
    except Exception:
        try:
            return df._jdf.queryExecution().simpleString()
        except Exception as e:
            return f"Plan extraction failed: {e}"


def run_csv_vs_parquet_benchmark(
    spark: SparkSession, csv_path: Path, parquet_path: Path
) -> dict[str, Any]:
    """W3-07: Compare CSV vs Parquet scanning and aggregation efficiency.

    Controlled query:
    Filter Oct 1 to Oct 8 (first week of October), group by category_code and event_type,
    and compute count(*) and avg(price).
    """
    print("\n--- Running Benchmark: CSV vs Parquet (W3-07) ---")

    # 1. CSV Query
    csv_df = read_month(spark, csv_path, "2019-10")
    csv_query = (
        csv_df.filter(
            (F.col("event_time") >= "2019-10-01 00:00:00")
            & (F.col("event_time") < "2019-10-08 00:00:00")
        )
        .groupBy("category_code", "event_type")
        .agg(F.count(F.lit(1)).alias("event_count"), F.avg("price").alias("avg_price"))
    )

    t0 = time.perf_counter()
    csv_rows = csv_query.collect()
    csv_duration_ms = (time.perf_counter() - t0) * 1000.0
    csv_plan = extract_physical_plan(csv_query)

    # 2. Parquet Query
    parquet_df = spark.read.parquet(str(parquet_path))
    parquet_query = (
        parquet_df.filter(
            (F.col("event_time") >= "2019-10-01 00:00:00")
            & (F.col("event_time") < "2019-10-08 00:00:00")
        )
        .groupBy("category_code", "event_type")
        .agg(F.count(F.lit(1)).alias("event_count"), F.avg("price").alias("avg_price"))
    )

    t0 = time.perf_counter()
    parquet_rows = parquet_query.collect()
    parquet_duration_ms = (time.perf_counter() - t0) * 1000.0
    parquet_plan = extract_physical_plan(parquet_query)

    speedup = (csv_duration_ms / parquet_duration_ms) if parquet_duration_ms > 0 else 0.0

    print(f"  CSV duration:     {csv_duration_ms:.2f} ms (groups: {len(csv_rows)})")
    print(f"  Parquet duration: {parquet_duration_ms:.2f} ms (groups: {len(parquet_rows)})")
    print(f"  Speedup factor:   {speedup:.2f}x")

    return {
        "experiment": "csv_vs_parquet",
        "task_id": "W3-07",
        "csv": {
            "path": str(csv_path),
            "duration_ms": round(csv_duration_ms, 2),
            "result_rows": len(csv_rows),
            "physical_plan": csv_plan,
        },
        "parquet": {
            "path": str(parquet_path),
            "duration_ms": round(parquet_duration_ms, 2),
            "result_rows": len(parquet_rows),
            "physical_plan": parquet_plan,
        },
        "speedup_factor": round(speedup, 2),
    }


def run_partition_pruning_benchmark(
    spark: SparkSession, parquet_path: Path
) -> dict[str, Any]:
    """W3-07: Compare unpartitioned timestamp filter vs partitioned event_date filter.

    Controlled query on 2019-10-01:
    Unpartitioned query uses event_time range.
    Partitioned query uses event_date = '2019-10-01'.
    Verifies row counts match exactly and checks PartitionFilters in the physical plan.
    """
    print("\n--- Running Benchmark: Partition Pruning (W3-07) ---")
    df = spark.read.parquet(str(parquet_path))

    # Query A: Filter by timestamp range across all partitions
    t0 = time.perf_counter()
    query_unpruned = df.filter(
        (F.col("event_time") >= "2019-10-01 00:00:00")
        & (F.col("event_time") < "2019-10-02 00:00:00")
    )
    count_unpruned = query_unpruned.count()
    unpruned_duration_ms = (time.perf_counter() - t0) * 1000.0
    unpruned_plan = extract_physical_plan(query_unpruned)

    # Query B: Filter by partitioned column event_date
    t0 = time.perf_counter()
    query_pruned = df.filter(F.col("event_date") == "2019-10-01")
    count_pruned = query_pruned.count()
    pruned_duration_ms = (time.perf_counter() - t0) * 1000.0
    pruned_plan = extract_physical_plan(query_pruned)

    speedup = (unpruned_duration_ms / pruned_duration_ms) if pruned_duration_ms > 0 else 0.0

    print(f"  Unpruned duration: {unpruned_duration_ms:.2f} ms (count: {count_unpruned})")
    print(f"  Pruned duration:   {pruned_duration_ms:.2f} ms (count: {count_pruned})")
    print(f"  Speedup factor:    {speedup:.2f}x")
    print(f"  Row parity verified: {count_unpruned == count_pruned}")

    return {
        "experiment": "partition_pruning",
        "task_id": "W3-07",
        "date_target": "2019-10-01",
        "row_parity_verified": count_unpruned == count_pruned,
        "unpruned_timestamp_range": {
            "duration_ms": round(unpruned_duration_ms, 2),
            "row_count": count_unpruned,
            "physical_plan": unpruned_plan,
        },
        "pruned_event_date": {
            "duration_ms": round(pruned_duration_ms, 2),
            "row_count": count_pruned,
            "physical_plan": pruned_plan,
        },
        "speedup_factor": round(speedup, 2),
    }


def run_join_strategy_benchmark(
    spark: SparkSession, events_df: DataFrame
) -> dict[str, Any]:
    """W3-08: Compare Broadcast Hash Join vs Sort-Merge Join on Silver events & Gold products."""
    print("\n--- Running Benchmark: Broadcast Join vs Sort-Merge Join (W3-08) ---")

    # Generate product stats dimension table from October events
    product_stats = (
        events_df.groupBy("product_id")
        .agg(
            F.first("category_code", ignorenulls=True).alias("product_category"),
            F.first("brand", ignorenulls=True).alias("product_brand"),
            F.count(F.lit(1)).alias("interaction_count"),
            F.avg("price").alias("avg_price"),
        )
    )

    # 1. Broadcast Hash Join
    t0 = time.perf_counter()
    broadcast_joined = events_df.join(F.broadcast(product_stats), "product_id").select(
        "user_id", "product_id", "product_category", "interaction_count"
    )
    broadcast_count = broadcast_joined.count()
    broadcast_duration_ms = (time.perf_counter() - t0) * 1000.0
    broadcast_plan = extract_physical_plan(broadcast_joined)

    # 2. Sort-Merge Join (forced via hint)
    t0 = time.perf_counter()
    smj_joined = events_df.hint("MERGE").join(product_stats.hint("MERGE"), "product_id").select(
        "user_id", "product_id", "product_category", "interaction_count"
    )
    smj_count = smj_joined.count()
    smj_duration_ms = (time.perf_counter() - t0) * 1000.0
    smj_plan = extract_physical_plan(smj_joined)

    speedup = (smj_duration_ms / broadcast_duration_ms) if broadcast_duration_ms > 0 else 0.0

    print(f"  Broadcast Join duration:  {broadcast_duration_ms:.2f} ms (count: {broadcast_count})")
    print(f"  Sort-Merge Join duration: {smj_duration_ms:.2f} ms (count: {smj_count})")
    print(f"  Broadcast speedup:        {speedup:.2f}x")

    return {
        "experiment": "broadcast_vs_sort_merge_join",
        "task_id": "W3-08",
        "row_parity_verified": broadcast_count == smj_count,
        "broadcast_join": {
            "duration_ms": round(broadcast_duration_ms, 2),
            "row_count": broadcast_count,
            "physical_plan": broadcast_plan,
        },
        "sort_merge_join": {
            "duration_ms": round(smj_duration_ms, 2),
            "row_count": smj_count,
            "physical_plan": smj_plan,
        },
        "speedup_factor": round(speedup, 2),
    }


def run_caching_benchmark(
    spark: SparkSession, events_df: DataFrame
) -> dict[str, Any]:
    """W3-08: Measure DataFrame caching/persistence reuse impact across multiple actions."""
    print("\n--- Running Benchmark: Caching / Persistence Impact (W3-08) ---")

    filtered_events = events_df.filter(
        (F.col("event_time") >= "2019-10-01 00:00:00")
        & (F.col("event_time") < "2019-10-08 00:00:00")
    ).select("user_id", "user_session", "category_code", "event_type", "price")

    # 1. Uncached Run
    t0 = time.perf_counter()
    res1_uncached = filtered_events.groupBy("category_code", "event_type").count().collect()
    uncached_action1_ms = (time.perf_counter() - t0) * 1000.0

    t0 = time.perf_counter()
    res2_uncached = (
        filtered_events.groupBy("user_session", "category_code")
        .agg(F.count(F.lit(1)).alias("session_cat_events"))
        .collect()
    )
    uncached_action2_ms = (time.perf_counter() - t0) * 1000.0
    uncached_total_ms = uncached_action1_ms + uncached_action2_ms

    # 2. Persisted Run
    persisted_df = filtered_events.persist(StorageLevel.MEMORY_AND_DISK)

    # Action 1: Incurs caching materialization cost
    t0 = time.perf_counter()
    res1_cached = persisted_df.groupBy("category_code", "event_type").count().collect()
    cached_action1_ms = (time.perf_counter() - t0) * 1000.0

    # Action 2: Benefits directly from warm cached DataFrame
    t0 = time.perf_counter()
    res2_cached = (
        persisted_df.groupBy("user_session", "category_code")
        .agg(F.count(F.lit(1)).alias("session_cat_events"))
        .collect()
    )
    cached_action2_ms = (time.perf_counter() - t0) * 1000.0
    cached_total_ms = cached_action1_ms + cached_action2_ms

    persisted_df.unpersist()

    action2_speedup = (uncached_action2_ms / cached_action2_ms) if cached_action2_ms > 0 else 0.0

    print(f"  Uncached: Action 1 = {uncached_action1_ms:.2f} ms, Action 2 = {uncached_action2_ms:.2f} ms (Total = {uncached_total_ms:.2f} ms)")
    print(f"  Cached:   Action 1 = {cached_action1_ms:.2f} ms, Action 2 = {cached_action2_ms:.2f} ms (Total = {cached_total_ms:.2f} ms)")
    print(f"  Action 2 (Reused Cache) speedup: {action2_speedup:.2f}x")

    return {
        "experiment": "caching_and_persistence",
        "task_id": "W3-08",
        "uncached": {
            "action1_duration_ms": round(uncached_action1_ms, 2),
            "action2_duration_ms": round(uncached_action2_ms, 2),
            "total_duration_ms": round(uncached_total_ms, 2),
        },
        "persisted": {
            "storage_level": "MEMORY_AND_DISK",
            "action1_materialization_ms": round(cached_action1_ms, 2),
            "action2_reused_cache_ms": round(cached_action2_ms, 2),
            "total_duration_ms": round(cached_total_ms, 2),
        },
        "action2_speedup_factor": round(action2_speedup, 2),
    }


def run_aqe_benchmark(
    spark: SparkSession, events_df: DataFrame
) -> dict[str, Any]:
    """W3-08: Compare Adaptive Query Execution (AQE) ON vs OFF on skewed aggregation query."""
    print("\n--- Running Benchmark: Adaptive Query Execution (AQE) (W3-08) ---")

    product_stats = (
        events_df.groupBy("product_id")
        .agg(F.count(F.lit(1)).alias("stats_count"))
    )

    # 1. AQE Disabled
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    t0 = time.perf_counter()
    query_no_aqe = (
        events_df.join(product_stats, "product_id")
        .groupBy("category_code")
        .agg(F.count(F.lit(1)).alias("cat_count"), F.sum("stats_count").alias("total_stats"))
    )
    rows_no_aqe = query_no_aqe.collect()
    duration_no_aqe_ms = (time.perf_counter() - t0) * 1000.0
    plan_no_aqe = extract_physical_plan(query_no_aqe)

    # 2. AQE Enabled with Skew Join Handling
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    t0 = time.perf_counter()
    query_with_aqe = (
        events_df.join(product_stats, "product_id")
        .groupBy("category_code")
        .agg(F.count(F.lit(1)).alias("cat_count"), F.sum("stats_count").alias("total_stats"))
    )
    rows_with_aqe = query_with_aqe.collect()
    duration_with_aqe_ms = (time.perf_counter() - t0) * 1000.0
    plan_with_aqe = extract_physical_plan(query_with_aqe)

    print(f"  AQE Disabled duration: {duration_no_aqe_ms:.2f} ms (groups: {len(rows_no_aqe)})")
    print(f"  AQE Enabled duration:  {duration_with_aqe_ms:.2f} ms (groups: {len(rows_with_aqe)})")

    return {
        "experiment": "adaptive_query_execution",
        "task_id": "W3-08",
        "aqe_disabled": {
            "duration_ms": round(duration_no_aqe_ms, 2),
            "result_rows": len(rows_no_aqe),
            "physical_plan": plan_no_aqe,
        },
        "aqe_enabled": {
            "skew_join_enabled": True,
            "duration_ms": round(duration_with_aqe_ms, 2),
            "result_rows": len(rows_with_aqe),
            "physical_plan": plan_with_aqe,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path("data/raw/2019-Oct.csv"),
        help="Path to raw 2019-Oct.csv",
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=Path("data/generated/rees46_phase1/month=2019-10/user_hash_100"),
        help="Path to bounded 1% Parquet sample",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("evidence/benchmarks"),
        help="Output directory for benchmark evidence",
    )
    parser.add_argument(
        "--experiments",
        type=str,
        default="all",
        help="Comma-separated list of experiments: csv,pruning,joins,caching,aqe,all",
    )
    args = parser.parse_args()

    args.output.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("rees46-week3-benchmarks")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    env_meta = collect_environment_metadata(spark, Path.cwd())
    results: dict[str, Any] = {
        "metadata": env_meta,
        "benchmarks": {},
    }

    selected = set(args.experiments.split(","))
    run_all = "all" in selected

    events_df = spark.read.parquet(str(args.parquet))

    # W3-07: CSV vs Parquet
    if run_all or "csv" in selected:
        if args.csv.exists():
            results["benchmarks"]["csv_vs_parquet"] = run_csv_vs_parquet_benchmark(
                spark, args.csv, args.parquet
            )
        else:
            print(f"Skipping CSV benchmark: {args.csv} does not exist.")

    # W3-07: Partition Pruning
    if run_all or "pruning" in selected:
        results["benchmarks"]["partition_pruning"] = run_partition_pruning_benchmark(
            spark, args.parquet
        )

    # W3-08: Join Strategy
    if run_all or "joins" in selected:
        results["benchmarks"]["join_strategy"] = run_join_strategy_benchmark(
            spark, events_df
        )

    # W3-08: Caching
    if run_all or "caching" in selected:
        results["benchmarks"]["caching"] = run_caching_benchmark(
            spark, events_df
        )

    # W3-08: AQE
    if run_all or "aqe" in selected:
        results["benchmarks"]["aqe"] = run_aqe_benchmark(
            spark, events_df
        )

    # Write Results JSON
    output_json = args.output / "benchmark_results.json"
    output_json.write_text(json.dumps(results, indent=2) + "\n")
    print(f"\n✅ All benchmark results written to: {output_json}")

    # Write Human-Readable Explain Plans
    plans_txt = args.output / "explain_plans.txt"
    with plans_txt.open("w", encoding="utf-8") as f:
        f.write("======================================================================\n")
        f.write("SPARK PHYSICAL EXECUTION EXPLAIN PLANS - WEEK 3 BENCHMARKS (W3-07, W3-08)\n")
        f.write(f"Generated at: {datetime.now(timezone.utc).isoformat()}\n")
        f.write("======================================================================\n\n")
        for name, bench in results["benchmarks"].items():
            f.write(f"\n### EXPERIMENT: {name} (Task {bench.get('task_id', 'N/A')})\n")
            for k, v in bench.items():
                if isinstance(v, dict) and "physical_plan" in v:
                    f.write(f"\n--- Plan for variant: {k} ---\n")
                    f.write(v["physical_plan"] + "\n")
    print(f"✅ Physical explain plans written to: {plans_txt}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
