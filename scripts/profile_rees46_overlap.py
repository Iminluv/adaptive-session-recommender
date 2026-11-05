"""Compute exact October/November item, category, and brand overlaps."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[1]
FILES = {"october": ROOT / "data/raw/2019-Oct.csv", "november": ROOT / "data/raw/2019-Nov.csv"}
DIMENSIONS = ("product_id", "category_id", "category_code", "brand")


def main() -> int:
    spark = (SparkSession.builder.master("local[2]").appName("rees46-overlap-profile")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .config("spark.driver.memory", "4g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    dims = {}
    for month, path in FILES.items():
        raw = spark.read.option("header", True).csv(str(path), inferSchema=False)
        dims[month] = {column: raw.select(F.trim(F.col(column)).alias("value"))
                       .where(F.col("value").isNotNull() & (F.col("value") != ""))
                       .distinct() for column in DIMENSIONS}
    result = {}
    for column in DIMENSIONS:
        oct_values, nov_values = dims["october"][column], dims["november"][column]
        oct_count, nov_count = oct_values.count(), nov_values.count()
        shared = oct_values.join(nov_values, "value", "inner").count()
        result[column] = {"october_distinct": oct_count, "november_distinct": nov_count,
                          "shared_distinct": shared,
                          "november_seen_in_october_rate": shared / nov_count if nov_count else None,
                          "november_cold_rate": (nov_count-shared) / nov_count if nov_count else None}
    report = json.dumps(result, indent=2) + "\n"
    out = ROOT / "data/generated/profiles/phase0-overlap.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report)
    print(report, end="")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
