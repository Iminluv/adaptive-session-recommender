# 4-Week Development Plan — Adaptive Session-Aware Product Recommendation System

**Status:** Active — aligned with [docs/designs/DEVELOPMENT_PLAN.md](docs/designs/DEVELOPMENT_PLAN.md) and current repository state  
**Course:** IT4043E Big Data Storage and Processing  
**Architecture:** Lambda Architecture  
**Deployment policy:** Compose first (`docker-compose.yml`), Kubernetes or cloud-equivalent smoke deployment in Week 4 (`W4-04`)  
**Task progress:** 35 Done · 2 In Progress · 12 Not Started (49 total)

---

## 1. Overview & Architecture

```text
Batch layer:   October REES46 -> Spark Batch -> Silver Parquet + Gold Aggregates -> MLlib ALS Candidates -> Cassandra
Speed layer:   November replay + live web events -> Kafka (KRaft) -> Spark Structured Streaming -> Session Intent -> Cassandra
Serving layer: Cassandra + FastAPI (normalization, adaptive re-ranking, cold-start fallbacks) -> React/Vite demo UI
```

### Current Milestone Status

- **Gate G1 (Week 1 — Batch & Baseline Serving):** ✅ **Complete** — Sample validation, Silver Parquet, Gold ALS candidates, and baseline FastAPI serving (`make sample`, `make api-sample`) verified.
- **Gate G2 (Week 2 — Streaming Vertical Slice):** ✅ **Complete** — Kafka KRaft + Cassandra via Docker Compose, deterministic replay producer, Spark Structured Streaming (10m watermark, deduplication, DLQ, partition-streamed Cassandra sink), React/Vite demo UI, and `make e2e-sample` verified.
- **Gate G3 (Week 3 — Adaptation, Evaluation & Benchmarks):** 🟡 **In Progress** — Session intent (`W3-01`), normalization/reranking/cold-start (`W3-02`..`W3-04`), temporal evaluation + Time-to-Adapt (`W3-05`, `W3-06`), and Spark storage/join/cache/AQE benchmarks (`W3-07`, `W3-08`) are **Done**. Streaming throughput/latency (`W3-09`), executor scaling (`W3-10`), and Gate G3 freeze (`W3-12`) remain.
- **Gate G4 (Week 4 — Reliability, Deployment & Final Report):** ⬜ **Pending** — Prometheus `/metrics` & structured JSON logging (`ADR-005`) are implemented (`W4-01` In Progress); Grafana panels, checkpoint kill/restart drill (`W4-02`), Kubernetes/cloud smoke deployment (`W4-04`), reproduction rehearsal, and final report remain.

---

## 2. Team Roles & Ownership

| Member | Primary Ownership | Secondary Ownership | Weekly Expectation |
| :--- | :--- | :--- | ---: |
| **Member 1** | Data profiling, HDFS/Parquet Bronze-Silver-Gold, Spark batch, ALS, offline evaluation & batch benchmarks | Report data/method sections | 12–15 h |
| **Member 2** | Kafka, Spark Structured Streaming, state/watermark, Cassandra, Docker Compose & Week 4 Kubernetes/cloud smoke deployment | Distributed streaming benchmarks and recovery | 12–15 h |
| **Member 3** | Repository scaffolding, FastAPI serving, React/Vite demo UI, adaptive reranking & cold-start, Prometheus/Grafana monitoring, final demo | Re-ranking evaluation and report integration | 12–15 h |

### Key Fixed Decisions

- **Temporal split:** October = train/history; November = chronological test/replay (no future leakage).
- **Canonical event semantics:** `view`, `cart`, `remove_from_cart`, `purchase`; preserve original `product_id`, `event_time`, and runtime `ingest_time`; route invalid records to `ecommerce.dlq`.
- **Offline ALS + online re-ranking:** No per-click ALS retraining; live clicks update session intent and normalized weighted re-ranking (`60% ALS + 25% Session Intent + 10% Popularity`).
- **Cold-start required:** Known users, new users with clicks, and completely unknown users each have a verified fallback path.
- **Consistency & exactly-once:** Eventual consistency is accepted; claim at-least-once delivery with deterministic `event_id`, deduplication, and idempotent upserts rather than unqualified exactly-once.
- **Compose first, Kubernetes last:** Use `docker-compose.yml` for local development and Weeks 1–3; perform Kubernetes or cloud-equivalent smoke deployment in Week 4 (`W4-04`).

---

## 3. Master Task Register (Weeks 1–4)

| ID | Week | Workstream | Task | Owner | Effort (h) | Depends on | Deliverable / Acceptance Evidence | Priority | Status |
| :--- | :---: | :--- | :--- | :--- | :---: | :--- | :--- | :---: | :---: |
| P0-01 | W1 | Planning | Confirm member roles, available hardware, dataset location, and Kubernetes/cloud access | All (M1/M2/M3) | 2 | None | Decision log entry, docs/environment.md, and assigned owners | P0 | Done |
| P0-02 | W1 | Data | Acquire October/November data and record file sizes/checksums | Member 1 | 2 | P0-01 | docs/dataset.md source and acquisition record | P0 | Done |
| P0-03 | W1 | Data | Inspect schemas, event types, nulls, cardinalities, and row counts | Member 1 | 4 | P0-02 | Profiling output for both months (data/generated/profiles/phase0-rees46.json) | P0 | Done |
| P0-04 | W1 | Data | Measure Oct/Nov overlap and identify cold-start severity | Member 1 | 3 | P0-03 | User/product/category/brand overlap table (phase0-overlap.json) | P0 | Done |
| P0-05 | W1 | Data | Inspect skew and select sample rows covering all event types | Member 1 | 3 | P0-03 | Sample selection notes and skew summary in docs/dataset.md | P0 | Done |
| P0-06 | W1 | Architecture | Freeze canonical event schema, config keys, and timestamp contract | All (M1/M2/M3) | 2 | P0-03 | common/schemas.py, .env.example, review sign-off | P0 | Done |
| W1-01 | W1 | Batch | Scaffold repository, test layout, run commands, and configuration loader | Member 3 | 3 | P0-06 | Makefile, pyproject.toml, reproducible make sample command | P0 | Done |
| W1-02 | W1 | Batch | Create data/sample/ and DEV/FULL data mode | Member 1 | 4 | P0-05 | data/sample/events.jsonl with documented provenance | P0 | Done |
| W1-03 | W1 | Storage | Load October sample/full input to Bronze layer (local/HDFS) | Member 1 | 4 | W1-02 | Bronze path exists and is readable by Spark batch job | P0 | Done |
| W1-04 | W1 | Batch | Build Spark schema validation and invalid-record report | Member 1 | 5 | W1-03 | Null/type/range validation and data/generated/quality/invalid_events | P0 | Done |
| W1-05 | W1 | Batch | Build Silver Parquet with date partitions and derived date fields | Member 1 | 5 | W1-04 | Partitioned Silver Parquet and row-count reconciliation | P0 | Done |
| W1-06 | W1 | Batch | Implement windows, pivot/unpivot, custom aggregation, and multi-stage transforms | Member 1 | 7 | W1-05 | Spark batch job plus explainable sample outputs | P0 | Done |
| W1-07 | W1 | Batch | Build user/product/category statistics and join examples | Member 1 | 5 | W1-05 | Gold tables (product_stats) and join plan evidence | P0 | Done |
| W1-08 | W1 | ML | Create weighted implicit feedback and train initial MLlib ALS | Member 1 | 6 | W1-07 | ALS model and implicit_feedback Gold table on sample data | P0 | Done |
| W1-09 | W1 | ML | Generate Top-50/Top-100 candidates and baseline response | Member 1 / Member 3 | 5 | W1-08 | als_candidates table and passing make api-sample response | P0 | Done |
| W1-10 | W1 | Infrastructure | Start Docker Compose services and health checks | Member 2 | 5 | P0-06 | docker-compose.yml (Kafka KRaft + Cassandra 4.1) with healthchecks | P0 | Done |
| W1-11 | W1 | Integration | Record G1 demo and fix the first vertical-slice defects | All (M1/M2/M3) | 5 | W1-09, W1-10 | Gate G1 checklist passed (recorded in README.md) | P0 | Done |
| W2-01 | W2 | Streaming | Create Kafka topics, producer config, and deterministic replay event IDs | Member 2 | 5 | P0-06 | ecommerce.replay, ecommerce.live, ecommerce.dlq + common/event_ids.py | P0 | Done |
| W2-02 | W2 | Streaming | Implement November replay producer with configurable rate | Member 2 | 6 | W2-01 | streaming/replay_producer.py preserving event_time and setting ingest_time | P0 | Done |
| W2-03 | W2 | Streaming | Parse and validate stream records; route invalid events to DLQ | Member 2 | 6 | W2-02 | streaming/stream_events.py + DLQ routing and scripts/reprocess_dlq.py | P0 | Done |
| W2-04 | W2 | Streaming | Add event-time windows, watermark candidates, checkpoint, and deduplication | Member 2 | 8 | W2-03 | 10m watermark, deduplication, and data/generated/checkpoints/session_intent | P0 | Done |
| W2-05 | W2 | Streaming | Implement session feature aggregation and Cassandra state sink | Member 2 | 8 | W2-04 | Partition-streamed Cassandra upsert sink (ADR-001, ADR-004) | P0 | Done |
| W2-06 | W2 | Serving | Implement Cassandra candidate/product/session repositories | Member 3 | 5 | W1-09, W2-05 | serving/repositories.py + scripts/seed_cassandra.py + unit tests | P0 | Done |
| W2-07 | W2 | Serving | Implement FastAPI /products, /events, /recommendations/{user_id}, /health | Member 3 | 6 | W2-06 | api/main.py with Pydantic models, CORS, OpenAPI, and 18 contract tests (ADR-002) | P0 | Done |
| W2-08 | W2 | Frontend | Build catalog, product detail, cart, and recommendation shell | Member 3 | 8 | W2-07 | React/Vite web/ demo loading dataset-backed products | P0 | Done |
| W2-09 | W2 | Frontend | Generate event semantics for open, add, remove, and successful checkout | Member 3 | 5 | W2-08 | Browser actions emit canonical view/cart/remove_from_cart/purchase events | P0 | Done |
| W2-10 | W2 | Integration | Complete G2 replay/live -> Kafka -> Spark -> Cassandra -> API path | All (M1/M2/M3) | 8 | W2-05, W2-07, W2-09 | make e2e-sample passing; evidence/commands/e2e-sample.txt archived | P0 | Done |
| W3-01 | W3 | ML | Implement weighted session intent and time decay | Member 2 | 5 | W2-05 | streaming/session_intent.py with time-decayed category/brand intent | P0 | Done |
| W3-02 | W3 | Serving | Normalize ALS, intent, popularity, and brand scores | Member 3 | 4 | W3-01 | serving/reranker.py with bounded score normalization & unit tests | P0 | Done |
| W3-03 | W3 | Serving | Implement weighted re-ranking with configurable parameters | Member 3 | 5 | W3-02 | Top-K adapts after dominant session category (60% ALS / 25% Intent / 10% Pop) | P0 | Done |
| W3-04 | W3 | Serving | Implement known-user, new-user, and global-popularity cold-start paths | Member 3 | 5 | W3-03 | serving/fallbacks.py; API never fails for unknown users | P0 | Done |
| W3-05 | W3 | Evaluation | Implement temporal Popularity vs ALS vs adaptive evaluation | Member 1 | 7 | W1-08, W3-03 | evaluation/offline.py + evaluation/run.py (NDCG@10, HitRate@10) | P0 | Done |
| W3-06 | W3 | Evaluation | Implement Time-to-Adapt and Purchase HitRate@10 where data supports it | Member 1 | 5 | W3-05 | evaluation/adaptation.py + data/generated/evaluation_phase3/metrics.json | P1 | Done |
| W3-07 | W3 | Benchmark | Compare CSV, Parquet, and partition pruning | Member 1 | 5 | W1-05 | batch/benchmark.py + evidence/benchmarks/benchmark_results.json | P0 | Done |
| W3-08 | W3 | Benchmark | Compare broadcast vs sort-merge, caching, and AQE/skew handling | Member 1 / Member 2 | 8 | W1-07 | evidence/benchmarks/explain_plans.txt + measured runtime comparisons | P0 | Done |
| W3-09 | W3 | Benchmark | Run replay throughput, Kafka lag, and P50/P95/P99 streaming latency | Member 2 | 7 | W2-02, W2-04 | Rate/lag/latency table and saturation point evidence | P0 | Not Started |
| W3-10 | W3 | Benchmark | Run 1/2/4 executor scaling with fixed workload | Member 2 | 5 | W3-09 | Speedup/efficiency table with fixed workload config | P1 | Not Started |
| W3-11 | W3 | Documentation | Draft architecture, data, benchmark, and reproducibility docs | All (M1/M2/M3) | 6 | W3-05, W3-09 | QUICKSTART_GUIDE, dataset.md, evaluation.md, SWARM_DECISION_LOG (pending streaming benchmarks) | P0 | In Progress |
| W3-12 | W3 | Integration | Record G3 demo and freeze benchmark configurations | All (M1/M2/M3) | 4 | W3-03, W3-09 | Gate G3 checklist and frozen benchmark config snapshot | P0 | Not Started |
| W4-01 | W4 | Monitoring | Add Prometheus metrics and core Grafana panels | Member 3 | 6 | W3-09 | Prometheus /metrics + JSON logging done (ADR-005); Grafana dashboard panels pending | P1 | In Progress |
| W4-02 | W4 | Reliability | Execute kill/restart from checkpoint and inspect duplicate/loss behavior | Member 2 | 6 | W2-04, W2-05 | Recovery report with measured duplicate/loss/lag results | P0 | Not Started |
| W4-03 | W4 | Deployment | Harden Compose startup, health checks, and one-command sample run | Member 2 / Member 3 | 5 | W4-01 | Clean-environment sample run succeeds reproducibly | P0 | Not Started |
| W4-04 | W4 | Deployment | Deploy minimum stack to Kubernetes or approved cloud equivalent | Member 2 | 8 | W4-03 | Kubernetes/cloud deployment manifests, runbook, and smoke evidence | P0 | Not Started |
| W4-05 | W4 | QA | Run unit, integration, schema, API, and UI smoke tests | All (M1/M2/M3) | 6 | W4-02, W4-03 | Full test report and documented limitations | P0 | Not Started |
| W4-06 | W4 | Reproducibility | Execute full reproduction rehearsal from sample data | All (M1/M2/M3) | 6 | W4-05 | Reproduction log with elapsed times from clean environment | P0 | Not Started |
| W4-07 | W4 | Report | Finalize problem, architecture, implementation, lessons learned, limitations | All (M1/M2/M3) | 8 | W4-06 | Final report draft tied directly to archived evidence | P0 | Not Started |
| W4-08 | W4 | Demo | Freeze demo persona/data, script, screenshots, and fallback recording | Member 3 | 5 | W4-06 | 8-10 minute live demo script and fallback recording | P0 | Not Started |
| W4-09 | W4 | Presentation | Rehearse technical questions and benchmark explanation | All (M1/M2/M3) | 4 | W4-07, W4-08 | Timed rehearsal and Q&A preparation notes | P0 | Not Started |
| W4-10 | W4 | Acceptance | Run G4 checklist and archive code, config, results, and docs | All (M1/M2/M3) | 4 | W4-07, W4-08, W4-09 | Final Gate G4 acceptance record | P0 | Not Started |

---

## 4. Risk Register & Rescue Plan

| ID | Risk | Probability | Impact | Trigger | Mitigation / Rescue Action | Owner | Status |
| :--- | :--- | :---: | :---: | :--- | :--- | :--- | :---: |
| K01 | Full dataset exceeds student hardware | High | High | Sample succeeds but full run exceeds available disk/RAM/time | Use sample and bounded user_hash_100 subsets for development; run full October only for selected evidence; report hardware limits | Member 1 | Mitigated |
| K02 | Kubernetes/cloud access unavailable by Week 4 | Medium | High | No local cluster (kind/minikube) or cloud account ready for W4-04 | Use Docker Compose through Week 3; install Minikube/kind or use Oracle Free Tier (deploy/oracle/) for Week 4 smoke deployment | Member 2 | Open |
| K03 | Spark/Cassandra sink instability or duplicates | Medium | High | Sink retries, schema mismatch, or restart duplicates | Deterministic keys, partition-streamed idempotent upserts (ADR-004), TTL caching (ADR-001), and measured restart drill (W4-02) | Member 2 | Mitigated |
| K04 | Streaming state grows unexpectedly | Medium | High | Memory or state rows grow unbounded during replay | Bound session windows, enforce 10-minute watermark, test 2/5/10m trade-offs, and document chosen bound | Member 2 | Open |
| K05 | Benchmark results not reproducible | Medium | Medium | Same script yields incomparable workload or metrics | Change one factor at a time, freeze config, record machine/runtime versions, archive raw JSON and explain plans | All (M1/M2/M3) | Mitigated |
| K06 | UI consumes too much time | Low | Medium | Frontend backlog delays benchmarks or reliability testing | Keep minimal catalog/detail/cart/recommendation shell; cut marketplace polish | Member 3 | Mitigated |
| K07 | Cold-start overlap is low between Oct and Nov | High | High | Few November users/products appear in October | Measure overlap early (done in phase0-overlap.json), provide category/global popularity fallback, report coverage explicitly | Member 1 | Mitigated |
| K08 | Evaluation leakage from future November data | Medium | High | November features leak into training or pre-event snapshots | Enforce October-only artifacts and strict pre-event temporal evaluation snapshots | Member 1 | Mitigated |
| K09 | Exactly-once claim is challenged | Medium | High | Restart produces duplicates or non-transactional Cassandra writes | State at-least-once delivery with idempotent upserts and document measured restart behavior honestly | Member 2 | Open |

---

## 5. Verification & Reproduction Commands

- `make check` — Python version, `git diff --check`, bytecode compile check.
- `make sample-fixture` — Validate canonical sample events (`data/sample/events.jsonl`).
- `make test-unit` — Run unit, streaming, evaluation, benchmark, and API contract tests.
- `make batch-sample` / `make api-sample` — Gate G1 batch & baseline serving verification.
- `make up && make seed-cassandra && make e2e-sample` — Gate G2 full streaming vertical slice.
- `make benchmark-batch` / `make benchmark-eval` — Week 3 Spark optimization & temporal evaluation evidence.
