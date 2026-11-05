"""Typed reader and deterministic bounded conversion for REES46 monthly CSVs."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


CSV_COLUMNS = ("event_time", "event_type", "product_id", "category_id", "category_code", "brand", "price", "user_id", "user_session")
CSV_SCHEMA = T.StructType([T.StructField(name, T.StringType(), True) for name in CSV_COLUMNS])
TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss z"


def read_month(spark: SparkSession, path: str | Path, month: str) -> DataFrame:
    """Read one REES46 CSV, type its fields, and retain row-level quality flags."""
    if month not in {"2019-10", "2019-11"}:
        raise ValueError("month must be 2019-10 or 2019-11")
    raw = spark.read.option("header", True).schema(CSV_SCHEMA).csv(str(path))
    typed = (
        raw.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP_FORMAT))
        .withColumn("product_id", F.col("product_id").cast("long"))
        .withColumn("category_id", F.col("category_id").cast("long"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("source_month", F.lit(month))
    )
    expected_month = F.date_format("event_time", "yyyy-MM") == month
    valid = (
        F.col("event_time").isNotNull() & expected_month
        & F.col("event_type").isin("view", "cart", "purchase")
        & F.col("product_id").isNotNull() & (F.col("product_id") > 0)
        & F.col("price").isNotNull() & (F.col("price") >= 0)
        & F.col("user_id").isNotNull() & F.col("user_session").isNotNull()
    )
    return typed.withColumn("is_valid", F.coalesce(valid, F.lit(False)))


def stable_user_sample(df: DataFrame, fraction_denominator: int = 100) -> DataFrame:
    """Select users by stable hash; keep every event for sampled users."""
    if fraction_denominator < 1:
        raise ValueError("fraction_denominator must be positive")
    return df.filter(
        F.col("user_id").isNotNull()
        & (F.pmod(F.xxhash64(F.col("user_id")), F.lit(fraction_denominator)) == 0)
    )


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def convert(october_path: Path, november_path: Path, output: Path, sample_denominator: int = 100) -> dict:
    spark = (SparkSession.builder.appName("rees46-canonical-conversion")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    files = {"2019-10": october_path, "2019-11": november_path}
    manifest = {"run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
                "created_at": datetime.now(timezone.utc).isoformat(),
                "git_commit": subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip(),
                "timestamp_format": TIMESTAMP_FORMAT, "sample_predicate": f"pmod(xxhash64(user_id), {sample_denominator}) = 0",
                "files": {}, "sample_denominator": sample_denominator}
    for month, source in files.items():
        sample = stable_user_sample(read_month(spark, source, month), sample_denominator).persist(StorageLevel.DISK_ONLY)
        target = output / f"month={month}" / f"user_hash_{sample_denominator}"
        sample_count = sample.count()
        invalid_count = sample.filter(~F.col("is_valid")).count()
        valid = sample.filter("is_valid").drop("is_valid")
        valid.write.mode("overwrite").partitionBy("event_date").parquet(str(target))
        manifest["files"][month] = {"source": str(source), "source_bytes": source.stat().st_size,
            "source_sha256": _sha256(source), "sample_rows": sample_count,
            "sample_invalid_rows": invalid_count,
            "sample_valid_rows": sample_count-invalid_count,
            "sample_users_approx": sample.agg(F.approx_count_distinct("user_id")).first()[0],
            "sample_parquet": str(target)}
        sample.unpersist()
    manifest_path = output / "manifests" / f"rees46-{manifest['run_id']}.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    spark.stop()
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--october", type=Path, default=Path("data/raw/2019-Oct.csv"))
    parser.add_argument("--november", type=Path, default=Path("data/raw/2019-Nov.csv"))
    parser.add_argument("--output", type=Path, default=Path("data/generated/rees46"))
    parser.add_argument("--sample-denominator", type=int, default=100)
    args = parser.parse_args()
    print(json.dumps(convert(args.october, args.november, args.output, args.sample_denominator), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
