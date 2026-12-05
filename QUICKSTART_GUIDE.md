# Adaptive Session-Aware Recommender: Quickstart & Feature Verification Guide

> **Welcome!** This interactive guide walks you step-by-step through running, inspecting, and observing every single feature of the project on your machine—from the PySpark batch ML pipeline and streaming Kafka/Cassandra ingestion to the FastAPI serving layer, Prometheus metrics, DLQ recovery CLI, and the interactive React demo UI.

---

## 🗺️ System Architecture Overview

```
 [ Batch History (Oct) ] ──> Spark ALS ──> Parquet / Cassandra Candidates
                                                      │
                                                      ▼
 [ Live Clickstream ] ──> Kafka ──> Spark Streaming ──> Cassandra (session_intent)
                                                      │
                                                      ▼
                                       FastAPI (Adaptive Re-ranking)
                                                      │
                                     ┌────────────────┴────────────────┐
                                     ▼                                 ▼
                           React / Vite Web UI                 Prometheus /metrics
                           (http://localhost:5173)             (http://localhost:8000/metrics)
```

---

## 0. Prerequisites & Environment Check

Ensure Python 3.11, OpenJDK 17, and Docker are available:

```bash
# Verify Python virtual environment (auto-loads pinned packages)
.venv/bin/python --version   # Expected: Python 3.11.x

# Verify Docker daemon is running
docker compose version

# Verify code style and syntax across all Python packages
make check
```

---

## 1. Run Automated Test Suites (40 Tests)

Execute the full suite of unit, contract, API, streaming, and observability tests:

```bash
make test-unit
```
> **What to observe:** All 40 tests execute in ~6 seconds with `OK`. You will see contract tests verifying OpenAPI schemas, CORS headers, non-blocking asynchronous Kafka ingestion, Cassandra partition queries without `ALLOW FILTERING`, and DLQ repair heuristics.

---

## 2. Milestone Gate G1: Spark Batch ALS Pipeline

Run the local PySpark batch pipeline on sample historical e-commerce events:

```bash
# 1. Validate deterministic sample fixture
make sample-fixture

# 2. Run Spark batch pipeline (cleans data to Silver Parquet, computes Gold ALS candidates)
make batch-sample
```
> **What to observe:**
> - Check generated Silver Parquet: `ls -la data/generated/silver/events/`
> - Check generated Gold ALS candidates: `ls -la data/generated/gold/als_candidates/`
> - Inspect the run manifest: `cat data/generated/manifests/batch-*.json`

---

## 3. Launch Infrastructure (Kafka KRaft & Cassandra 4.1)

Start local containerized Kafka and Cassandra with persistent volumes:

```bash
# Start Docker containers in the background
make up

# Check container health status (wait until both report 'healthy')
docker compose ps
```

Initialize the Cassandra keyspace, apply the 24h TTL, and seed precomputed ALS candidates and global popularity tables:

```bash
make seed-cassandra
```
> **What to observe:** Cassandra tables created under keyspace `ecommerce`:
> - `session_intent` (with `default_time_to_live = 86400` to prevent tombstones)
> - `recommendations_candidates` (precomputed collaborative filtering scores)
> - `global_popularity` (clustered by rank ascending)
> - `product_stats` (catalog metadata)

---

## 4. Milestone Gate G2: Real-Time Streaming & Kafka Replay

Open two terminal windows to watch real-time stream processing in action:

### Terminal A: Start Spark Structured Streaming
```bash
make stream-sample
```
> **What it does:** Starts Spark Structured Streaming listening to Kafka topics `ecommerce.replay` and `ecommerce.live`. It applies a 10-minute watermark, deduplicates events, aggregates category intent scores concurrently into Cassandra, and routes invalid records to `ecommerce.dlq`.

### Terminal B: Replay Historical Events
```bash
make replay-sample RATE=20
```
> **What to observe in Terminal A:** Spark micro-batch progress reports showing events consumed, session intent upserted into Cassandra without driver `.collect()` bottlenecks, and a completion manifest saved to `data/generated/manifests/streaming-*.json`.

---

## 5. Automated End-to-End Acceptance Verification

Run the comprehensive G2 automated verification harness:

```bash
make e2e-sample
```
> **What to observe:** The test script runs a complete live simulation:
> 1. Verifies Cassandra and Serving API health.
> 2. Fetches baseline ALS recommendations for `user-1`.
> 3. Emits 3 clickstream events for smartphone products into Kafka.
> 4. Runs Spark Structured Streaming to aggregate intent into Cassandra.
> 5. Asserts **live rank elevation**: smartphone recommendations dynamically elevate to Rank #1 without retraining ALS!
> 6. Injects a malformed event and verifies quarantine into Dead-Letter Queue (`ecommerce.dlq`).
> 7. Saves complete audit evidence to `evidence/commands/e2e-sample.txt`.

---

## 6. Serving API, OpenAPI Docs & Prometheus Observability

Start the FastAPI serving service:

```bash
make api-run
```
*(The server starts at `http://localhost:8000`)*

### A. Interactive Swagger / OpenAPI Documentation
Open your browser to:
👉 **[http://localhost:8000/docs](http://localhost:8000/docs)**
> **What to observe:** Every route (`/recommendations`, `/products`, `/events`, `/health`, `/metrics`) possesses fully typed Pydantic response models, request bodies, and error schemas.

### B. Test Serving Endpoints with `curl` (in a new terminal)

1. **Health Check:**
   ```bash
   curl -s http://localhost:8000/health | jq .
   ```

2. **Personalized Recommendations for Known User (`user-1`):**
   ```bash
   curl -s http://localhost:8000/recommendations/user-1 | jq .
   ```

3. **Adaptive Session-Aware Recommendations (with active session ID):**
   ```bash
   curl -s "http://localhost:8000/recommendations/user-1?user_session=sess-123" | jq .
   ```

4. **Cold-Start Popularity Fallback (for unknown user):**
   ```bash
   curl -s http://localhost:8000/recommendations/unknown-new-user | jq .
   ```
   *(Notice: `"fallback": true`, served from the deterministic `global_popularity` table)*

5. **Emit a Live Clickstream Event (Non-blocking async ingestion):**
   ```bash
   curl -s -X POST http://localhost:8000/events \
     -H "Content-Type: application/json" \
     -d '{
       "schema_version": 1,
       "event_id": "manual-test-evt-001",
       "event_time": "2026-11-14T03:00:00Z",
       "ingest_time": "2026-11-14T03:00:05Z",
       "event_type": "view",
       "product_id": 1001,
       "category_code": "electronics.smartphone",
       "brand": "samsung",
       "price": 499.0,
       "user_id": "user-1",
       "user_session": "sess-123",
       "event_source": "manual_curl"
     }' | jq .
   ```

6. **Prometheus Operational Metrics:**
   ```bash
   curl -s http://localhost:8000/metrics
   ```
   > **What to observe:** Plain-text Prometheus metrics:
   > - `recommender_http_requests_total` partitioned by route, method, and HTTP status
   > - `recommender_http_request_duration_seconds` with p50, p90, and p99 latency quantiles
   > - `recommender_storage_healthy` dynamic gauge indicating Cassandra/Parquet storage health

---

## 7. Dead-Letter Queue (DLQ) Diagnostic & Repair Utility

Inspect and test the automated DLQ recovery CLI tool:

```bash
# 1. View CLI documentation and repair heuristics
.venv/bin/python scripts/reprocess_dlq.py --help

# 2. Dry-run inspection on sample data (diagnoses clock skew, negative prices, missing fields)
.venv/bin/python scripts/reprocess_dlq.py --input-file data/sample/events.jsonl --dry-run --json
```
> **What to observe:** The tool classifies events into `valid_as_is`, `repaired`, and `irreparable`, reporting applied repairs (such as auto-defaulting missing schema versions or clamping price anomalies).

---

## 8. Interactive React + Vite Web Demo UI

Launch the web frontend:

```bash
make ui-dev
```
Open your browser to:
👉 **[http://localhost:5173](http://localhost:5173)**

> **Interactive Demo Features to Try:**
> 1. **Persona Switcher**: Switch between `user-1` (Existing profile), `user-2`, `user-3`, and `anonymous` (Cold start). Notice how recommendations reflect their precomputed ALS preferences.
> 2. **Click Products**: Click "View Product" or "Add to Cart" on different smartphone or audio items.
> 3. **Live Re-ranking**: Notice the **Session Intent indicator bar** light up with your dominant category and the product shelf dynamically re-rank items in real-time with smooth GSAP animations!

---

## 9. Teardown & Environment Cleanup

When finished testing, clean up your background processes and containers:

```bash
# Stop Docker containers (Cassandra & Kafka)
make down

# Purge local generated test checkpoints and caches
make clean
```

---

## 📚 Related Documentation
- [README.md](file:///Users/iminluv/Vscode/Bigdata/README.md): Project overview, milestones, and course rubric mapping.
- [docs/decisions/SWARM_DECISION_LOG.md](file:///Users/iminluv/Vscode/Bigdata/docs/decisions/SWARM_DECISION_LOG.md): Full architectural decision records (ADR-000 to ADR-005).
- [docs/dataset.md](file:///Users/iminluv/Vscode/Bigdata/docs/dataset.md): REES46 dataset acquisition, SHA-256 hashes, and 109M row profiling.
- [CONTRIBUTING.md](file:///Users/iminluv/Vscode/Bigdata/CONTRIBUTING.md): Project rulebook and contribution guidelines.
