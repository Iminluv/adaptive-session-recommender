"""CLI for bounded October-to-November recommendation evaluation."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from .offline import run_evaluation


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--october", type=Path, default=Path("data/generated/rees46_phase1/month=2019-10/user_hash_100"))
    parser.add_argument("--november", type=Path, default=Path("data/generated/rees46_phase1/month=2019-11/user_hash_100"))
    parser.add_argument("--output", type=Path, default=Path("data/generated/evaluation_phase3"))
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("rees46-week3-evaluation")
             .master("local[2]")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .config("spark.driver.memory", "4g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    october, november = spark.read.parquet(str(args.october)), spark.read.parquet(str(args.november))
    result = run_evaluation(october, november, args.output)
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    config = {"k": 10, "als_rank": 10, "als_max_iter": 10, "candidate_count": 50,
              "sample": "pmod(xxhash64(user_id), 100) = 0", "observation": "each November event for October-warm users"}
    manifest = {"run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
                "created_at": datetime.now(timezone.utc).isoformat(), "git_commit": commit,
                "config": config, "config_sha256": hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest(),
                "inputs": {"october": str(args.october), "november": str(args.november)},
                "metrics_path": result["metrics_path"]}
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps({**manifest, "metrics": result["metrics"]}, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
