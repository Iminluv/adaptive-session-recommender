# Swarm Decision & Change Log

> **Protocol**: This log permanently records every architectural decision, schema modification, interface contract update, and verification proof executed by swarm workers during the enterprise remediation phase.
> Every entry must be posted to the shared message board and committed with atomic Conventional Commits.

---

## Index of Architectural Decision Records (ADRs)

| ADR ID | Workstream / Domain | Finding Reference | Author | Status | Title |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **ADR-000** | Governance | Plan Baseline | `@coordinator` | **Approved** | Swarm remediation plan and integration branch initialization |
| **ADR-001** | Storage & Serving | F-01, F-05, F-12, F-16 | `@storage` | **Approved** | Cassandra query efficiency, tombstone elimination, and in-memory TTL caching |
| **ADR-002** | Serving / API | F-02, F-07, F-10, F-13 | `@serving` | **Approved** | OpenAPI Pydantic response models, CORS middleware, non-blocking Kafka emission, and structured error handling |
| **ADR-003** | DevOps / Infrastructure | F-03, F-08, F-1.5 | `@devops` | **Approved** | Cross-platform JAVA_HOME discovery, persistent volumes, and CI workflow |
| **ADR-004** | Streaming & Real-Time Pipeline | F-5.3 | `@streaming` | **Approved** | Elimination of driver-level .collect() via worker partition streaming to Cassandra and Kafka DLQ |
| **ADR-005** | Observability & Reliability | F-04, F-11, F-15 | `@observability` | **Approved** | Structured JSON logging, Prometheus metrics exposition, and DLQ reprocessing automation |

---

### [ADR-000] Swarm Remediation Plan & Integration Branch Initialization
- **Author**: `@coordinator`
- **Timestamp**: 2026-11-13T23:13:00Z
- **Impacted Files**: `docs/decisions/SWARM_DECISION_LOG.md`
- **Context & Problem**: The project audit identified 18 critical, high, and medium severity findings across architecture, storage, serving, streaming, security, CI/CD, and observability.
- **Decision & Changes Made**:
  1. Created isolated integration branch `feat/enterprise-remediation-20261113`.
  2. Established Wave-based multi-agent swarm delegation matrix.
  3. Formed central decision tracking repository in `docs/decisions/SWARM_DECISION_LOG.md` for cross-agent visibility.
- **Verification Evidence**: `git branch --show-current` confirms branch isolation; unit test baseline established at 23 passing tests.

---

### [ADR-001] Cassandra Query Efficiency, Tombstone Elimination, and In-Memory TTL Caching
- **Author**: `@storage`
- **Timestamp**: 2026-11-13T23:45:00Z
- **Impacted Files**: `deploy/cassandra/init.cql`, `src/adaptive_recommender/serving/repositories.py`, `scripts/seed_cassandra.py`
- **Context & Problem**:
  - **F-01**: `get_session_intents` executed full-cluster scans using `ALLOW FILTERING` when querying without `user_session`, causing severe partition scanning and timeout risks across distributed Cassandra nodes.
  - **F-05**: Serving re-ranker called `get_product()` sequentially for up to N candidates per request, introducing O(N) database roundtrips and degrading recommendation latency under load.
  - **F-12**: Fallback product retrieval in `get_products()` scanned arbitrary token ring partitions (`SELECT ... FROM product_stats LIMIT 200`), failing to retrieve true globally popular products deterministically.
  - **F-16**: `session_intent` table lacked default TTL, accumulating unbounded tombstone markers during high-churn streaming event updates and degrading compaction performance.
- **Decision & Changes Made**:
  1. **Tombstone Elimination (F-16)**: Added `WITH default_time_to_live = 86400` to `session_intent` in `deploy/cassandra/init.cql` to automatically expire transient session intent data after 24 hours.
  2. **Deterministic Global Popularity Table (F-12)**: Added dedicated `global_popularity` table with composite key `PRIMARY KEY ((bucket), rank)` clustered by `rank ASC` in `deploy/cassandra/init.cql`. Seeded top products into this table in `scripts/seed_cassandra.py` partitioned under `bucket = "global"`.
  3. **Full-Cluster Scan Elimination (F-01)**: Removed `ALLOW FILTERING` from `CassandraServingRepository.get_session_intents`. Enforced safe query routing requiring `user_session` to satisfy the composite partition key `((user_id, user_session))`; safely returns empty list for queries lacking session context without touching the Cassandra cluster.
  4. **In-Memory TTL Caching (F-05, F-12)**: Implemented monotonic in-memory TTL caching for `get_product()` and `get_products()` in `CassandraServingRepository`. Prevents O(N) sequential database roundtrips during re-ranking and serves hot product stats with zero network latency.
- **Verification Evidence**:
  - `.venv/bin/python -m unittest tests/unit/test_serving.py` passes all 5 tests.
  - Clean syntax check across `deploy/cassandra/init.cql`, `src/adaptive_recommender/serving/repositories.py`, and `scripts/seed_cassandra.py`.

---

### [ADR-002] OpenAPI Pydantic Response Models, CORS Middleware, Non-Blocking Kafka Emission, and Structured Error Handling
- **Author**: `@serving`
- **Timestamp**: 2026-11-14T00:15:00Z
- **Impacted Files**: `api/main.py`, `tests/unit/test_api.py`, `docs/decisions/SWARM_DECISION_LOG.md`
- **Context & Problem**:
  - **F-10**: Endpoints lacked explicit Pydantic response models, preventing OpenAPI documentation (`/docs`, `/openapi.json`) from declaring schemas and types for client code generation.
  - **F-07**: Serving API lacked `CORSMiddleware` configuration with `ALLOWED_ORIGINS` support, blocking browser-based single-page apps and production frontends running outside the Vite reverse proxy from accessing endpoints.
  - **F-13**: `/events` endpoint executed synchronous `producer.flush()` directly on the asyncio event loop thread, causing event loop thread starvation, request latency spikes, and head-of-line blocking under high ingestion throughput.
  - **F-02**: Silent `except Exception: pass` swallowed errors during Kafka event emission and live session intent updates, returning HTTP 202 `accepted` even when downstream messaging or database updates failed.
- **Decision & Changes Made**:
  1. **OpenAPI Schema Generation (F-10)**: Defined explicit Pydantic response models: `HealthResponse`, `ProductItemResponse`, `ProductListResponse`, `EventAcceptedResponse`, `RecommendationItemResponse`, `RecommendationResponse`, and `ErrorResponse`. Bound `response_model=` and status code documentation across all API endpoints (`/health`, `/products`, `/products/{product_id}`, `/events`, `/recommendations/{user_id}`).
  2. **CORS Middleware Support (F-07)**: Integrated `CORSMiddleware` with configurable `ALLOWED_ORIGINS` environment variable (defaulting to `*`, supporting comma-separated origin whitelists) with `allow_credentials=True`, `allow_methods=["*"]`, and `allow_headers=["*"]`. Added dedicated unit test coverage for preflight OPTIONS requests and cross-origin GET requests.
  3. **Non-Blocking Kafka Ingestion (F-13)**: Eliminated inline `producer.flush()` inside the `/events` route. Offloaded Kafka event emission and synchronous repository session intent updates to worker threads via `asyncio.to_thread()`, preventing asyncio event loop starvation. Implemented graceful producer flushing on application shutdown via FastAPI `lifespan`.
  4. **Structured Error Handling (F-02)**: Removed all bare `except Exception: pass` swallow blocks. Wrapped Kafka emission and session intent updates in structured error handlers returning appropriate HTTP status codes (HTTP 502 `STREAM_PUBLISH_FAILED`, HTTP 500 `INTENT_RECORDING_FAILED`) and actionable remediation fields (`code`, `message`, `fix`, `recovery`, `request_id`). Added a global unhandled `Exception` handler to ensure consistent JSON error envelopes.
- **Verification Evidence**:
  - `.venv/bin/python -m unittest tests/unit/test_api.py` passes all 16 tests (8 original contract tests + 8 new tests verifying OpenAPI schema generation, CORS headers, whitelist enforcement, asynchronous non-blocking Kafka emission, structured 502/500 error responses, and single-product retrieval).
  - Full unit test suite `.venv/bin/python -m unittest discover tests/unit` passes 27/27 tests.

---

### [ADR-003] Cross-Platform JAVA_HOME Auto-Discovery, Persistent Docker Volumes, and CI Pipeline
- **Author**: `@devops`
- **Timestamp**: 2026-11-13T23:55:00Z
- **Impacted Files**: `Makefile`, `docker-compose.yml`, `.github/workflows/ci.yml`, `docs/decisions/SWARM_DECISION_LOG.md`
- **Context & Problem**:
  1. **F-08**: The `Makefile` hardcoded `JAVA_HOME` to an Apple Silicon Homebrew path (`/opt/homebrew/opt/openjdk@17/...`), failing builds and Spark jobs on Linux, Intel Macs, or non-default JVM installations.
  2. **F-08**: `make check` only performed Python version check and `git diff --check`, failing to validate Python source syntax across the repository.
  3. **F-1.5**: `docker-compose.yml` ran Kafka and Cassandra without persistent named volumes, causing data loss on container recreation.
  4. **F-03**: The repository lacked automated continuous integration (CI), relying purely on manual local testing without pull-request validation gates.
- **Decision & Changes Made**:
  1. Updated `Makefile` to dynamically discover `JAVA_HOME` across environment variables (`$$JAVA_HOME`), macOS Apple Silicon Homebrew paths (`/opt/homebrew/opt/openjdk...`), macOS Intel Homebrew paths (`/usr/local/opt/openjdk...`), macOS `/usr/libexec/java_home`, Linux standard distributions (`/usr/lib/jvm/java-17-openjdk*`, `/usr/lib/jvm/default-java`), and system PATH `javac`/`java` fallbacks.
  2. Extended `make check` target to run `compileall -q src api tests scripts` ensuring Python syntax validity in addition to `git diff --check`.
  3. Configured persistent named volumes in `docker-compose.yml`: `cassandra-data` mapped to `/var/lib/cassandra` and `kafka-data` mapped to `/var/lib/kafka/data`, declared in top-level `volumes`.
  4. Created `.github/workflows/ci.yml` running on `ubuntu-latest` with Python 3.11 (`actions/setup-python@v5`) and OpenJDK 17 (`actions/setup-java@v4`), executing `make install`, `make check`, and `make test-unit` on all pushes and pull requests.
- **Verification Evidence**:
  - `make check` runs syntax compilation across `src`, `api`, `tests`, `scripts` and `git diff --check` cleanly with exit code 0.
  - `make test-unit` passes all 23 unit tests with auto-discovered `JAVA_HOME`.
  - `docker compose config` validates compose configuration with `cassandra-data` and `kafka-data` volume mounts.

---

### [ADR-004] Elimination of Driver-Level .collect() via Worker Partition Streaming to Cassandra and Kafka DLQ
- **Author**: `@streaming`
- **Timestamp**: 2026-11-14T00:35:00Z
- **Impacted Files**: `src/adaptive_recommender/streaming/session_intent.py`, `src/adaptive_recommender/streaming/stream_events.py`, `docs/decisions/SWARM_DECISION_LOG.md`
- **Context & Problem**:
  - **F-5.3**: In `write_session_intent_to_cassandra()`, streaming micro-batch data was collected to driver memory via `batch_df.collect()`, followed by sequential, synchronous `session.execute()` calls on the Spark driver. In high-throughput streaming workloads, this introduces severe driver Out-Of-Memory (OOM) risks and serializes writes, destroying streaming throughput.
  - **F-5.3**: In `process_dlq_microbatch()`, invalid dead-letter queue records were similarly pulled into driver memory via `dlq_batch_df.collect()` and pushed one-by-one over a single driver `KafkaProducer`. Under sudden surges of malformed events, the driver process easily exhausts its JVM/Python heap and stalls the entire structured streaming query.
- **Decision & Changes Made**:
  1. **Distributed Worker-Level Cassandra Upserts (F-5.3)**:
     - Refactored `write_session_intent_to_cassandra()` in `src/adaptive_recommender/streaming/session_intent.py` to use `batch_df.rdd.foreachPartition()`.
     - Partition writes execute on Spark workers using chunked parameters (up to 500 records per chunk) and `cassandra.concurrent.execute_concurrent_with_args(session, stmt, chunk, concurrency=concurrency, raise_on_first_error=False)`.
     - Replaced driver-side count accumulation with a thread-safe PySpark accumulator (`records_written_accum`), returning total upserted records without pulling any dataset rows to the driver.
     - Added PySpark worker Python interpreter auto-discovery (`PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` matching `sys.executable`) to guarantee worker subprocesses have access to `cassandra-driver`.
  2. **Distributed Kafka DLQ Partition Streaming (F-5.3)**:
     - Refactored `process_dlq_microbatch()` in `src/adaptive_recommender/streaming/stream_events.py` to use `dlq_batch_df.rdd.foreachPartition()` with worker-level `KafkaProducer` instances.
     - Configured per-partition Kafka producers with batched buffering (`batch_size=16384`, `linger_ms=10`, `request_timeout_ms=3000`, `max_block_ms=3000`) and graceful socket flushing/closure in `finally` blocks.
     - Supported native Spark Kafka streaming sink (`format("kafka")` with `select(key, to_json(struct(*)).alias("value"))`) as an alternative configurable path.
     - Bound dead-letter count tracking to a SparkContext accumulator (`records_routed_accum`), ensuring manifests reflect accurate DLQ routing counts with O(1) driver memory complexity.
- **Verification Evidence**:
  - `JAVA_HOME=$(make -f Makefile -n test-unit | grep -o 'JAVA_HOME=[^ ]*' | cut -d= -f2) .venv/bin/python -m unittest discover tests/streaming` passes all 4 streaming tests.
  - Driver `.collect()` elimination verified by testing with mock execution and verifying `batch_df.collect` is never invoked.
  - `make check` passes git diff checks and python syntax compilation across `src/`, `api/`, `tests/`, `scripts/`.

---

### [ADR-005] Structured JSON Logging, Prometheus Metrics Exposition, and DLQ Reprocessing Automation
- **Author**: `@observability`
- **Timestamp**: 2026-11-14T01:50:00Z
- **Impacted Files**: `src/adaptive_recommender/common/logging.py`, `api/main.py`, `scripts/reprocess_dlq.py`, `tests/unit/test_api.py`, `tests/unit/test_reprocess_dlq.py`, `docs/decisions/SWARM_DECISION_LOG.md`
- **Context & Problem**:
  - **F-04**: The project lacked structured logging standards, relying on ad-hoc print statements or default unstructured log formatters, complicating log parsing, log aggregation, and error tracing in production environments.
  - **F-11**: The FastAPI serving layer lacked Prometheus-compatible operational metrics, offering no visibility into HTTP request rates, HTTP status codes, latency percentiles, in-flight requests, or underlying storage backend health.
  - **F-15**: Dead-letter queue (DLQ) events routed to Kafka topic `ecommerce.dlq` had no tooling for inspection, automated validation, repair of salvageable schema/clock discrepancies, or controlled replay back into the active streaming ingestion topic.
- **Decision & Changes Made**:
  1. **Structured JSON Logging (F-04)**: Implemented `src/adaptive_recommender/common/logging.py` featuring `JSONFormatter`, `setup_logging()`, and `get_logger()`. Log records format as single-line JSON with ISO-8601 UTC timestamp, standard log level, logger name, message, exception stack traces, and arbitrary custom metadata passed via `extra={...}`.
  2. **Prometheus Metrics Exposition (F-11)**: Added thread-safe `PrometheusMetrics` collector and endpoint `GET /metrics` in `api/main.py` serving Prometheus text exposition format (version 0.0.4). Implemented request lifecycle middleware tracking `recommender_http_requests_total` partitioned by HTTP method, handler path template, and status code; `recommender_http_requests_in_progress` gauge; `recommender_http_request_duration_seconds` summary with p50, p90, p99 quantiles, sum, and count; and dynamic `recommender_storage_healthy` gauge querying repository health at scrape time.
  3. **DLQ Reprocessing & Diagnostic Utility (F-15)**: Created `scripts/reprocess_dlq.py` CLI utility with comprehensive diagnostic reporting, automated repair heuristics (schema_version defaulting, ingest_time clock skew alignment, negative price clamping, string-to-int ID coercion), dry-run inspection, offline file input/output mode, and Kafka replay production into `ecommerce.live`.
- **Verification Evidence**:
  - Unit test suite `.venv/bin/python -m unittest tests/unit/test_api.py` passes all 19 tests, verifying `/metrics` exposition format, quantile math, storage health gauge behavior, and structured JSON logging.
  - New test suite `.venv/bin/python -m unittest tests/unit/test_reprocess_dlq.py` passes all 6 tests, verifying repair rules, classification percentages, and CLI file execution.
  - Full unit test suite `.venv/bin/python -m unittest discover tests/unit` passes all 36 tests with 100% success.
  - `scripts/reprocess_dlq.py --help` verified with exit code 0.
  - `make check` passes clean syntax validation across all packages and `git diff --check`.
