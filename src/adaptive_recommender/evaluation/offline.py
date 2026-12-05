"""Denominator-safe metrics and point-in-time session features for offline evaluation."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, Window, functions as F


K = 10
ALS_CANDIDATE_POOL = 50
SESSION_WEIGHTS = {"view": 1.0, "cart": 4.0, "purchase": 5.0}


def _hit_ndcg(target: int, ranked: Sequence[int], k: int = K) -> tuple[float, float]:
    """Binary single-target HitRate/NDCG contribution; absent targets score zero."""
    try:
        rank = list(ranked[:k]).index(target) + 1
    except ValueError:
        return 0.0, 0.0
    return 1.0, 1.0 / math.log2(rank + 1)


def evaluate_ranked_predictions(
    rows: Iterable[Mapping[str, Any]], *, k: int = K
) -> dict[str, Any]:
    """Aggregate all target rows without dropping unscorable ALS or cold items.

    Each row requires target_product_id, target_seen_in_october, october_event_count,
    and ranked product-id sequences named popularity, als, and adaptive. Missing/None
    rankings are treated as empty lists, so they remain zero-credit denominator rows.
    """
    if k < 1:
        raise ValueError("k must be positive")
    cohorts: dict[str, dict[str, Any]] = defaultdict(lambda: {
        "targets": 0, "seen_item_targets": 0, "cold_item_targets": 0,
        "secondary_targets": 0, "systems": defaultdict(lambda: {
            "scored": 0, "hit": 0.0, "ndcg": 0.0, "fallback": 0
        }),
    })
    for row in rows:
        target = row.get("target_product_id")
        if target is None:
            continue
        seen = bool(row.get("target_seen_in_october", False))
        secondary = int(row.get("october_event_count") or 0) >= 5
        is_purchase = row.get("event_type") == "purchase"
        groups = ["all", "seen_item" if seen else "cold_item"]
        if secondary:
            groups.append("active_5plus")
        if is_purchase:
            groups.append("purchase")
        for group in groups:
            out = cohorts[group]
            out["targets"] += 1
            out["seen_item_targets"] += int(seen)
            out["cold_item_targets"] += int(not seen)
            out["secondary_targets"] += int(secondary)
            for system in ("popularity", "als", "adaptive"):
                ranked = row.get(system) or []
                hit, ndcg = _hit_ndcg(int(target), ranked, k)
                stats = out["systems"][system]
                stats["hit"] += hit
                stats["ndcg"] += ndcg
                stats["scored"] += int(bool(ranked))
                if system == "adaptive":
                    stats["fallback"] += int(bool(row.get("adaptive_fallback", False)))
    result: dict[str, Any] = {"k": k, "cohorts": {}}
    for group, values in cohorts.items():
        n = values["targets"]
        systems = {}
        for system, stats in values["systems"].items():
            systems[system] = {
                "hit_rate": stats["hit"] / n if n else 0.0,
                "ndcg": stats["ndcg"] / n if n else 0.0,
                "coverage_at_k": stats["scored"] / n if n else 0.0,
                "fallback_share": stats["fallback"] / n if n and system == "adaptive" else None,
            }
        result["cohorts"][group] = {
            "denominator_targets": n,
            "seen_item_targets": values["seen_item_targets"],
            "cold_item_targets": values["cold_item_targets"],
            "secondary_targets": values["secondary_targets"],
            "systems": systems,
        }
    return result


def prior_session_intent(events: DataFrame) -> DataFrame:
    """Return prior-prefix category intent per user/session/timestamp bucket.

    Equal-time rows are aggregated before the cumulative window, so events in the
    same timestamp bucket cannot leak into one another. Output columns are
    user_id, user_session, event_time, category_intent (map<string,double>).
    """
    relevant = events.filter(
        F.col("user_id").isNotNull() & F.col("user_session").isNotNull()
        & F.col("category_code").isNotNull()
        & F.col("event_type").isin(*SESSION_WEIGHTS)
    )
    weight = F.when(F.col("event_type") == "view", 1.0)
    weight = weight.when(F.col("event_type") == "cart", 4.0)
    weight = weight.when(F.col("event_type") == "purchase", 5.0)
    buckets = relevant.withColumn("weight", weight).groupBy(
        "user_id", "user_session", "event_time", "category_code"
    ).agg(F.sum("weight").alias("bucket_weight"))
    session_times = events.select("user_id", "user_session", "event_time").where(
        F.col("user_id").isNotNull() & F.col("user_session").isNotNull()
    ).distinct()
    session_categories = relevant.select("user_id", "user_session", "category_code").distinct()
    grid = session_times.join(session_categories, ["user_id", "user_session"], "inner")
    grid = grid.join(buckets, ["user_id", "user_session", "event_time", "category_code"], "left").fillna(
        {"bucket_weight": 0.0}
    )
    window = (Window.partitionBy("user_id", "user_session", "category_code")
              .orderBy(F.col("event_time").cast("long"))
              .rowsBetween(Window.unboundedPreceding, -1))
    prior = grid.withColumn("prior_raw", F.coalesce(F.sum("bucket_weight").over(window), F.lit(0.0)))
    score = F.when(F.col("prior_raw") > 0,
                   2.0 / (1.0 + F.exp(-F.col("prior_raw") / 5.0)) - 1.0).otherwise(0.0)
    prior = prior.withColumn("intent_score", F.round(score, 4)).filter(F.col("intent_score") > 0)
    # Grid carries prior scores forward for categories absent from the current bucket.
    maps = prior.groupBy("user_id", "user_session", "event_time").agg(
        F.map_from_entries(F.collect_list(F.struct("category_code", "intent_score"))).alias("category_intent")
    )
    empty_map = F.map_from_arrays(F.array().cast("array<string>"), F.array().cast("array<double>"))
    return session_times.join(maps, ["user_id", "user_session", "event_time"], "left").withColumn(
        "category_intent", F.coalesce("category_intent", empty_map)
    )


def october_baselines(october: DataFrame, output: str | Path, *, candidates_per_user: int = 50) -> dict[str, Any]:
    """Fit October implicit ALS and produce distributed ALS/popularity top-N lists.

    ID maps are derived as Spark DataFrames from indexed interactions. No index labels
    or per-user prediction loops are collected to the driver.
    """
    from pyspark.ml.feature import StringIndexer
    from pyspark.ml.recommendation import ALS

    weights = F.when(F.col("event_type") == "view", 1.0).when(F.col("event_type") == "cart", 3.0).when(F.col("event_type") == "purchase", 5.0)
    interactions = (october.filter(F.col("user_id").isNotNull() & F.col("event_type").isin("view", "cart", "purchase"))
                    .withColumn("weight", weights)
                    .groupBy("user_id", "product_id").agg(F.sum("weight").alias("rating")))
    user_indexer = StringIndexer(inputCol="user_id", outputCol="user_idx", handleInvalid="skip")
    item_indexer = StringIndexer(inputCol="product_id", outputCol="item_idx", handleInvalid="skip")
    user_model = user_indexer.fit(interactions)
    user_indexed = user_model.transform(interactions)
    item_model = item_indexer.fit(user_indexed)
    indexed = item_model.transform(user_indexed)
    # Keep the ID associations distributed; StringIndexer labels are never read.
    user_map = indexed.select("user_id", F.col("user_idx").cast("int").alias("user_idx")).distinct()
    item_map = indexed.select("product_id", F.col("item_idx").cast("int").alias("item_idx")).distinct()
    train = indexed.select(F.col("user_idx").cast("int"), F.col("item_idx").cast("int"), F.col("rating").cast("float"))
    model = ALS(userCol="user_idx", itemCol="item_idx", ratingCol="rating", implicitPrefs=True,
                coldStartStrategy="drop", rank=10, maxIter=10, regParam=0.1, alpha=1.0, seed=42).fit(train)
    als = (model.recommendForAllUsers(candidates_per_user)
           .select("user_idx", F.explode("recommendations").alias("rec"))
           .select("user_idx", F.col("rec.item_idx").alias("item_idx"), F.col("rec.rating").alias("als_score"))
           .join(user_map, "user_idx").join(item_map, "item_idx")
           .select("user_id", "product_id", "als_score"))
    popularity = october.groupBy("product_id").agg(F.count(F.lit(1)).alias("popularity_score"))
    pop_window = Window.orderBy(F.desc("popularity_score"), F.asc("product_id"))
    popularity = (popularity.withColumn("rank", F.row_number().over(pop_window))
                  .filter(F.col("rank") <= candidates_per_user))
    base = Path(output)
    als_path, pop_path = base / "als_candidates", base / "popularity_candidates"
    als.write.mode("overwrite").parquet(str(als_path))
    popularity.write.mode("overwrite").parquet(str(pop_path))
    return {"als": als, "popularity": popularity, "model": model, "user_map": user_map, "item_map": item_map}


def november_targets(october: DataFrame, november: DataFrame) -> DataFrame:
    """Return all November event targets for October-warm users, with prior intent.

    The target frame is left-joined to intent, so sessions with only null-category
    events remain in the primary metric denominator with an empty intent map.
    """
    warm = october.groupBy("user_id").agg(F.count(F.lit(1)).alias("october_event_count"))
    seen_items = october.select("product_id").distinct().withColumn("target_seen_in_october", F.lit(True))
    targets = november.join(warm, "user_id", "inner").withColumnRenamed("product_id", "target_product_id")
    targets = targets.join(seen_items, targets.target_product_id == seen_items.product_id, "left").drop(seen_items.product_id)
    targets = targets.withColumn("target_seen_in_october", F.coalesce("target_seen_in_october", F.lit(False)))
    intents = prior_session_intent(november)
    empty_map = F.map_from_arrays(F.array().cast("array<string>"), F.array().cast("array<double>"))
    targets = targets.join(intents, ["user_id", "user_session", "event_time"], "left")
    return targets.withColumn("category_intent", F.coalesce("category_intent", empty_map))


def rank_targets(targets: DataFrame, october: DataFrame, baselines: Mapping[str, Any]) -> DataFrame:
    """Build popularity, static ALS, and adaptive rankings with Spark expressions."""
    metadata = october.groupBy("product_id").agg(
        F.first("category_code", ignorenulls=True).alias("category_code"),
        F.count(F.lit(1)).alias("october_pop_count"),
    )
    max_pop = metadata.agg(F.max("october_pop_count").alias("max_pop"))
    metadata = metadata.crossJoin(max_pop).withColumn(
        "popularity_score", F.col("october_pop_count") / F.col("max_pop")
    ).drop("max_pop")
    als = baselines["als"].join(metadata, "product_id", "left")
    als_order = Window.partitionBy("user_id").orderBy(F.desc("als_score"), F.asc("product_id"))
    als = als.withColumn("rank", F.row_number().over(als_order)).filter(F.col("rank") <= ALS_CANDIDATE_POOL)
    als_lists = als.groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct(
        "rank", "product_id", "als_score", "category_code", "popularity_score"
    ))).alias("als_candidates"))
    popularity = baselines["popularity"].filter(F.col("rank") <= K)
    pop_list = popularity.agg(F.sort_array(F.collect_list(F.struct("rank", "product_id"))).alias("popularity_candidates"))
    rows = targets.join(als_lists, "user_id", "left").crossJoin(pop_list)
    ranked = F.transform(F.col("als_candidates"), lambda c: F.struct(
        F.when(F.size("category_intent") > 0,
            (F.lit(0.35) * c["als_score"]
             + F.lit(0.50) * F.coalesce(F.element_at(F.col("category_intent"), c["category_code"]), F.lit(0.0))
             + F.lit(0.10) * F.coalesce(c["popularity_score"], F.lit(0.0)))
            * (F.lit(1.0) + F.lit(0.5) * F.coalesce(F.element_at(F.col("category_intent"), c["category_code"]), F.lit(0.0)))
        ).otherwise(c["als_score"]).alias("score"),
        c["product_id"].alias("product_id"), c["rank"].alias("rank")))
    rerank = F.array_sort(ranked, lambda l, r: F.when(l["score"] > r["score"], -1)
                          .when(l["score"] < r["score"], 1)
                          .when(l["product_id"] < r["product_id"], -1).otherwise(1))
    rows = rows.withColumn("adaptive_fallback", F.col("als_candidates").isNull() | (F.size("als_candidates") == 0))
    adaptive_ids = F.when(
        F.col("adaptive_fallback"), F.transform(F.col("popularity_candidates"), lambda x: x["product_id"])
    ).otherwise(F.transform(F.slice(rerank, 1, K), lambda x: x["product_id"]))
    return rows.select(
        "user_id", "user_session", "event_time", "event_type", "target_product_id", "target_seen_in_october",
        "october_event_count", F.transform(F.col("popularity_candidates"), lambda x: x["product_id"]).alias("popularity"),
        F.transform(F.slice(F.col("als_candidates"), 1, K), lambda x: x["product_id"]).alias("als"),
        adaptive_ids.alias("adaptive"),
        "adaptive_fallback",
    )


def run_evaluation(october: DataFrame, november: DataFrame, output: str | Path) -> dict[str, Any]:
    """Run the bounded chronological evaluation and persist aggregate metrics."""
    output = Path(output)
    baselines = october_baselines(october, str(output / "candidates"), candidates_per_user=50)
    targets = november_targets(october, november)
    ranked = rank_targets(targets, october, baselines)
    records = (row.asDict(recursive=True) for row in ranked.select(
        "target_product_id", "target_seen_in_october", "october_event_count", "event_type",
        "popularity", "als", "adaptive", "adaptive_fallback"
    ).toLocalIterator())
    metrics = evaluate_ranked_predictions(records, k=K)
    output.mkdir(parents=True, exist_ok=True)
    result_path = output / "metrics.json"
    import json
    result_path.write_text(json.dumps(metrics, indent=2) + "\n")
    return {"metrics": metrics, "metrics_path": str(result_path)}
