# Week 3 Offline Recommendation Evaluation

## Run scope

- Source split: October 2019 training, November 2019 held-out next-event evaluation.
- Input: deterministic 1% user-hash Parquet sample under `data/generated/rees46_phase1/`; this is a bounded sample, not a full-data claim.
- Target unit: each November event for users with at least one October event.
- Primary denominator: all 422,653 eligible November target events for October-warm users, including cold-item targets.
- Secondary cohort: target events for sampled October users with at least five October events.
- Metrics: binary HitRate@10 and NDCG@10. Unscorable pure ALS targets stay in the denominator with zero credit. Coverage@10 is the fraction with a nonempty ALS candidate list. Adaptive uses popularity fallback when a user has no ALS candidates.
- Seen/cold item slices use October product presence. Same-timestamp session events are bucketed together and excluded from their own prior intent; future categories with zero prior score are omitted from the intent map. Null-category-only sessions receive an empty intent map via a left join.

## Model and ranking setup

October implicit-feedback weights: view=1, cart=3, purchase=5. ALS: rank 10, maxIter 10, regParam 0.1, alpha 1.0, seed 42, top 50 candidates. User/item index associations stay in Spark DataFrames; no index-label lists are collected to Python. Popularity ranks October product event counts. Adaptive candidate scoring matches the checked-in serving formula and weights (ALS 0.35, session intent 0.50, popularity 0.10); popularity fallback is used for users without ALS candidates.

## Results

Run: latest bounded rerun after retaining 50 ALS candidates through adaptive reranking. Machine-readable metrics and run manifest are local, ignored outputs at `data/generated/evaluation_phase3/metrics.json` and `manifest.json`. ALS candidates are now kept to 50 until adaptive scoring; each displayed list is sliced to K=10 after its own ranking.

| Cohort | Targets | System | HitRate@10 | NDCG@10 | Coverage@10 | Fallback share |
|---|---:|---|---:|---:|---:|---:|
| Primary all | 422,653 | October popularity | 0.0567 | 0.0288 | 1.0000 | — |
| Primary all | 422,653 | Static ALS | 0.0682 | 0.0390 | 1.0000 | — |
| Primary all | 422,653 | Adaptive | 0.0812 | 0.0471 | 1.0000 | 0.0000 |
| Seen item | 349,994 | October popularity | 0.0685 | 0.0348 | 1.0000 | — |
| Seen item | 349,994 | Static ALS | 0.0824 | 0.0471 | 1.0000 | — |
| Seen item | 349,994 | Adaptive | 0.0980 | 0.0569 | 1.0000 | 0.0000 |
| Cold item | 72,659 | All three systems | 0.0000 | 0.0000 | 1.0000 | Adaptive 0.0000 |
| ≥5 October events | 346,646 | October popularity | 0.0528 | 0.0269 | 1.0000 | — |
| ≥5 October events | 346,646 | Static ALS | 0.0692 | 0.0394 | 1.0000 | — |
| ≥5 October events | 346,646 | Adaptive | 0.0812 | 0.0470 | 1.0000 | 0.0000 |

## Limits and interpretation

The run is on a 1% user-hash sample and must not be described as a full-dataset estimate. The 72,659 cold-item targets are unreachable for October-only item candidates and therefore score zero for all three systems; this slice is retained to expose catalog cold-start rather than hidden from the denominator. No users required adaptive popularity fallback in this sample. Time-to-Adapt and Purchase HitRate were not computed. Focused tests for metric math, denominator preservation, and session timestamp/future-key leakage pass. Local run uses `local[2]` and a 4 GiB driver heap. Review this implementation and the split/session semantics before treating these metrics as course-final results.
