# REES46 Dataset Acquisition and Profile

**Status:** Phase 0 full-file profile run; user overlap and 0.1% hash sample profiled. Product/category/brand cross-month overlap and final machine/resource record remain to be completed.
**Last checked:** 2026-11-05

## Planned source

- Dataset: REES46 multi-category behavior data, with the October 2019 and November 2019 files only.
- Expected files: `2019-Oct.csv` and `2019-Nov.csv`.
- Source: [Kaggle dataset](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store); [REES46 datasets page](https://rees46.com/en/datasets).
- Local location: `data/raw/` (ignored by Git); raw CSVs and downloaded ZIP archives are local only and not committed.
- Acquisition: downloaded from Kaggle on 2026-11-05 using the authenticated Kaggle CLI; extracted the two CSV files.
- Dataset license shown by Kaggle CLI: `copyright-authors`; retain source attribution.

| File | Source bytes (Kaggle) | Extracted bytes | SHA-256 |
|---|---:|---:|---|
| `2019-Oct.csv` | 5,668,612,855 | 5,668,612,855 | `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80` |
| `2019-Nov.csv` | 9,006,762,395 | 9,006,762,395 | `addd9a27ed99abdece368019ebfba19568972c7fcbe949db3484aab8a3bcffec` |

## Phase 0 environment audit

Read-only checks performed on 2026-11-05:

| Item | Observed |
|---|---|
| Device | User-reported Mac M4, 16 GB RAM; runtime reports Apple Silicon `arm64` |
| Free disk | 88 GiB at `/Users/iminluv/Vscode/Bigdata` on `/dev/disk3s5` |
| Default Python | `python3` 3.11.9; PySpark is not installed in this global interpreter |
| Project Python | `.venv/bin/python`; PySpark 3.5.8, PyArrow 18.1.0, NumPy 1.26.4 import successfully |
| Java | Homebrew OpenJDK 17.0.21.0.2 exists at `/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home`; direct `java -version` without `JAVA_HOME` does not locate it |
| Project runtime configuration | `Makefile` sets `PYTHON ?= .venv/bin/python` and `JAVA_HOME ?= /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home` |
| CSV presence | Neither expected CSV was found under the repository's `data/` directory or repository root |

The free-space figure is a point-in-time check and must be refreshed after download and before materialization. The project runtime is already present. Use the project virtual environment and the Makefile's `JAVA_HOME` setting (or export that same path in a shell) for Spark commands. The raw CSVs are the remaining Phase 0 profiling prerequisite.

## Planned bounded sample

Use one deterministic predicate on non-null `user_id` for both source months, retaining every row for each selected user. The initial feasibility pilot is 0.1% of user IDs, for example:

```text
pmod(xxhash64(cast(user_id AS string)), 1000) = 0
```

Record the Spark version and exact expression in the run manifest. The 0.1% pilot is not presumed to support meaningful ALS metrics. Before interpreting ALS results, profile selected users, events by month, interactions per user/item, user/item coverage, and October/November overlap. The sample still requires downloading and scanning both raw CSVs; it only reduces downstream data materialization and model work.

## Data profile and processing record

Profile run: `scripts/profile_rees46.py` with `.venv/bin/python`, OpenJDK 17, Spark `local[2]`, 4 GiB driver memory, 32 shuffle partitions, UTC session timezone. The complete machine-readable output is at the ignored local path `data/generated/profiles/phase0-rees46.json`.

| Measure | October | November |
|---|---:|---:|
| Rows | 42,448,764 | 67,501,979 |
| Timestamp range UTC | 2019-10-01 00:00:00 – 2019-10-31 23:59:59 | 2019-11-01 00:00:00 – 2019-11-30 23:59:59 |
| Bad/unparsed timestamps | 0 | 0 |
| Null or nonnumeric prices | 0 | 0 |
| Negative prices | 0 | 0 |
| Null users | 0 | 0 |
| Null category codes | 13,515,609 (31.8%) | 21,898,171 (32.4%) |
| Null brands | 6,113,008 (14.4%) | 9,218,235 (13.7%) |
| Events by type (view / cart / purchase) | 40,779,399 / 926,516 / 742,849 | 63,556,110 / 3,028,930 / 916,939 |
| Approx. unique users | 2,997,758 | 3,665,069 |
| Approx. unique products | 169,543 | 188,102 |
| Approx. unique categories | 125 | 128 |
| Approx. unique brands | 3,679 | 4,328 |
| Rows selected by 0.1% hash | 40,709 | 65,628 |
| Approx. selected users | 3,024 | 3,688 |
| Sample events/user p50, p90, p99 | 4, 35, 123 | 5, 43, 182 |
| Sample events/item p50, p90, p99 | 2, 6, 31 | 2, 8, 40 |

Exact distinct-user counts and exact shared users from the Spark join: October 3,022,290; November 3,696,117; shared 1,401,758. Approximate cardinalities are explicitly labeled; the per-user/item percentiles describe selected rows only.

Still pending in Phase 0:

- October/November item, category, and brand overlap and their cold-start coverage;
- additional ALS graph diagnostics needed to decide whether the 0.1% pilot can support an ALS run;
- a refreshed resource check and any further profiling needed before Phase 1 materialization.

Raw CSVs and generated Parquet must remain untracked under ignored local data paths. No source data has been downloaded, profiled, transformed, or committed.
