# Swarm Decision & Change Log

> **Protocol**: This log permanently records every architectural decision, schema modification, interface contract update, and verification proof executed by swarm workers during the enterprise remediation phase.
> Every entry must be posted to the shared message board and committed with atomic Conventional Commits.

---

## Index of Architectural Decision Records (ADRs)

| ADR ID | Workstream / Domain | Finding Reference | Author | Status | Title |
| :---: | :--- | :---: | :---: | :---: | :--- |
| **ADR-000** | Governance | Plan Baseline | `@coordinator` | **Approved** | Swarm remediation plan and integration branch initialization |
| **ADR-003** | DevOps / Infrastructure | F-03, F-08, F-1.5 | `@devops` | **Approved** | Cross-platform JAVA_HOME discovery, persistent volumes, and CI workflow |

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
