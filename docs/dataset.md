# REES46 Dataset Acquisition and Profile

**Status:** Phase 0 full-file profile and all requested overlap checks completed; Phase 1 bounded 1% conversion completed.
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
| CSV presence | Both expected CSVs are present in `data/raw/`; sizes and checksums are recorded above |

The free-space figure is a point-in-time check and must be refreshed before materialization. The project runtime and raw CSVs are present. Use the project virtual environment and the Makefile's `JAVA_HOME` setting (or export that same path in a shell) for Spark commands.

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

Exact distinct-user counts and exact shared users from the Spark join: October 3,022,290; November 3,696,117; shared 1,401,758 (37.9% of November users are October-warm). Approximate cardinalities are explicitly labeled; the per-user/item percentiles describe selected rows only. The 0.1% sample is sparse: October sample medians are 4 events/user and 2 events/item. Do not use this pilot alone for ALS quality claims. The active-user training cohort remains undecided pending the user's choice.

The source contains only `view`, `cart`, and `purchase` events; `remove_from_cart` has zero occurrences in both months. Do not synthesize remove events or treat the serving-side remove weight as observed offline evidence.

Still pending in Phase 0:

- a refreshed resource check before any larger materialization.

Item/category/brand overlap was subsequently computed exactly by `scripts/profile_rees46_overlap.py`; the exact counts and November cold rates are in ignored `data/generated/profiles/phase0-overlap.json`:

| Dimension | October distinct | November distinct | Shared | November seen in October | November cold |
|---|---:|---:|---:|---:|---:|
| `product_id` | 166,794 | 190,662 | 150,580 | 79.0% | 21.0% |
| `category_id` | 624 | 684 | 617 | 90.2% | 9.8% |
| `category_code` | 126 | 129 | 126 | 97.7% | 2.3% |
| `brand` | 3,445 | 4,201 | 3,343 | 79.6% | 20.4% |

## Phase 1 bounded conversion

Run with `.venv/bin/python -m adaptive_recommender.batch.rees46 --output data/generated/rees46_phase1`, using `local[2]`, UTC, 32 shuffle partitions, and Spark's default driver memory. Only the 1% user-hash sample was materialized; raw full-month Parquet was not written. Both source CSVs were scanned. The output is date-partitioned Parquet under ignored `data/generated/rees46_phase1/`.

| Month | Sample predicate | Sample rows | Invalid sampled rows | Approx. sampled users |
|---|---|---:|---:|---:|
| 2019-10 | `pmod(xxhash64(user_id), 100) = 0` | 431,209 | 0 | 30,138 |
| 2019-11 | `pmod(xxhash64(user_id), 100) = 0` | 676,258 | 0 | 36,988 |

The run manifest is in ignored `data/generated/rees46_phase1/manifests/`. Output paths and source hashes are recorded there. Spark emitted a Parquet writer memory warning about scaling row-group sizes to 95% of heap for eight writers; the conversion completed successfully. Keep the 1% bounded output as the local working data and measure disk again before increasing scale.

The approved evaluation contract uses all eligible November targets for October-warm users in the primary denominator, including cold-item targets. Report seen-item and cold-item results separately. Pure ALS receives zero credit when it cannot score a target and reports Coverage@10; the adaptive pipeline uses popularity fallback and reports fallback share. A separate secondary diagnostic covers October users with at least five October events.

Raw CSVs, ZIP archives, and generated Parquet/profile JSON remain local and untracked under ignored data paths. Full-month Parquet has not been materialized.
