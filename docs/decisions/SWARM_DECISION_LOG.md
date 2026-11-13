# Swarm Decision & Change Log

> **Protocol**: This log permanently records every architectural decision, schema modification, interface contract update, and verification proof executed by swarm workers during the enterprise remediation phase.
> Every entry must be posted to the shared message board and committed with atomic Conventional Commits.

---

## Index of Architectural Decision Records (ADRs)

| ADR ID | Workstream / Domain | Finding Reference | Author | Status | Title |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **ADR-000** | Governance | Plan Baseline | `@coordinator` | **Approved** | Swarm remediation plan and integration branch initialization |
| **ADR-001** | Storage & Serving | F-01, F-05, F-12, F-16 | `@storage` | **Approved** | Cassandra query efficiency, tombstone elimination, and in-memory TTL caching |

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
