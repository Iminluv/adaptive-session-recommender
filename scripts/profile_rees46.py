"""Profile the October/November REES46 CSVs with bounded Spark settings."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
FILES = {"october": RAW / "2019-Oct.csv", "november": RAW / "2019-Nov.csv"}
SCHEMA = "event_time STRING, event_type STRING, product_id STRING, category_id STRING, category_code STRING, brand STRING, price STRING, user_id STRING, user_session STRING"


def profile(spark: SparkSession, path: Path):
    df = (
        spark.read.option("header", True).option("timestampFormat", "yyyy-MM-dd HH:mm:ss z")
        .schema(SCHEMA).csv(str(path))
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss z"))
        .withColumn("price_num", F.col("price").cast("double"))
    )
    return df


def main() -> int:
    missing = [str(p) for p in FILES.values() if not p.is_file()]
    if missing:
        print(json.dumps({"missing": missing}), file=sys.stderr)
        return 2
    spark = (SparkSession.builder.master("local[2]").appName("rees46-phase0-profile")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .config("spark.driver.memory", "4g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    frames = {name: profile(spark, path).cache() for name, path in FILES.items()}
    result = {"files": {}, "sample_predicate": "pmod(xxhash64(cast(user_id AS string)), 1000) = 0"}
    for name, df in frames.items():
        row = df.agg(
            F.count("*").alias("rows"), F.min("event_ts").cast("string").alias("min_utc"),
            F.max("event_ts").cast("string").alias("max_utc"),
            F.sum(F.col("event_ts").isNull().cast("long")).alias("bad_timestamps"),
            F.sum(F.col("price_num").isNull().cast("long")).alias("null_or_bad_prices"),
            F.sum((F.col("price_num") < 0).cast("long")).alias("negative_prices"),
            F.sum(F.col("user_id").isNull().cast("long")).alias("null_users"),
            F.sum(F.col("category_code").isNull().cast("long")).alias("null_categories"),
            F.sum(F.col("brand").isNull().cast("long")).alias("null_brands"),
            F.approx_count_distinct("user_id").alias("users_approx"),
            F.approx_count_distinct("product_id").alias("products_approx"),
            F.approx_count_distinct("category_code").alias("categories_approx"),
            F.approx_count_distinct("brand").alias("brands_approx"),
        ).first().asDict()
        row["event_types"] = {r[0]: r[1] for r in df.groupBy("event_type").count().collect()}
        sample = df.filter(F.col("user_id").isNotNull() & (F.pmod(F.xxhash64(F.col("user_id")), F.lit(1000)) == 0))
        row["sample_rows"] = sample.count()
        row["sample_users_approx"] = sample.agg(F.approx_count_distinct("user_id")).first()[0]
        row["sample_events_per_user"] = sample.groupBy("user_id").count().agg(F.expr("percentile_approx(count, array(0.5, 0.9, 0.99))")).first()[0]
        row["sample_events_per_item"] = sample.groupBy("product_id").count().agg(F.expr("percentile_approx(count, array(0.5, 0.9, 0.99))")).first()[0]
        result["files"][name] = row
    oct_users = frames["october"].select("user_id").where("user_id is not null").distinct()
    nov_users = frames["november"].select("user_id").where("user_id is not null").distinct()
    result["user_overlap_approx"] = {
        "october": oct_users.count(), "november": nov_users.count(),
        "shared": oct_users.join(nov_users, "user_id", "inner").count(),
    }
    report = json.dumps(result, indent=2, default=str) + "\n"
    report_path = ROOT / "data" / "generated" / "profiles" / "phase0-rees46.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report)
    print(report, end="")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
