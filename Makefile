PYTHON ?= .venv/bin/python
JAVA_HOME ?= $(shell \
	if [ -n "$$JAVA_HOME" ]; then echo "$$JAVA_HOME"; \
	elif [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then echo "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"; \
	elif [ -d "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home" ]; then echo "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"; \
	elif [ -d "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then echo "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"; \
	elif [ -d "/usr/local/opt/openjdk/libexec/openjdk.jdk/Contents/Home" ]; then echo "/usr/local/opt/openjdk/libexec/openjdk.jdk/Contents/Home"; \
	elif command -v /usr/libexec/java_home >/dev/null 2>&1 && /usr/libexec/java_home -v 17 >/dev/null 2>&1; then /usr/libexec/java_home -v 17; \
	elif command -v /usr/libexec/java_home >/dev/null 2>&1 && /usr/libexec/java_home >/dev/null 2>&1; then /usr/libexec/java_home; \
	elif [ -d "/usr/lib/jvm/java-17-openjdk-amd64" ]; then echo "/usr/lib/jvm/java-17-openjdk-amd64"; \
	elif [ -d "/usr/lib/jvm/java-17-openjdk-arm64" ]; then echo "/usr/lib/jvm/java-17-openjdk-arm64"; \
	elif [ -d "/usr/lib/jvm/java-17-openjdk" ]; then echo "/usr/lib/jvm/java-17-openjdk"; \
	elif [ -d "/usr/lib/jvm/default-java" ]; then echo "/usr/lib/jvm/default-java"; \
	elif command -v javac >/dev/null 2>&1; then dirname $$(dirname $$(readlink -f $$(which javac) 2>/dev/null || realpath $$(which javac) 2>/dev/null || which javac)); \
	elif command -v java >/dev/null 2>&1; then dirname $$(dirname $$(readlink -f $$(which java) 2>/dev/null || realpath $$(which java) 2>/dev/null || which java)); \
	fi)

RATE ?= 10

.PHONY: install check test-unit sample-fixture batch-sample api-sample api-run sample up down seed-cassandra replay-sample stream-sample ui-dev ui-build e2e-sample benchmark-batch benchmark-eval clean

install:
	python3 -m venv .venv
	.venv/bin/python -m pip install -e .

check:
	$(PYTHON) --version
	git diff --check
	$(PYTHON) -m compileall -q src api tests scripts

up:
	docker compose up -d

down:
	docker compose down

seed-cassandra:
	PYTHONPATH=src:. $(PYTHON) scripts/seed_cassandra.py

replay-sample:
	PYTHONPATH=src:. $(PYTHON) -m adaptive_recommender.streaming.replay_producer --input data/sample/events.jsonl --rate $(RATE)

stream-sample:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src:. $(PYTHON) -m adaptive_recommender.streaming.stream_events

test-unit:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src:. $(PYTHON) -m unittest discover -s tests -p 'test_*.py' -v

sample-fixture:
	PYTHONPATH=src $(PYTHON) scripts/validate_sample.py data/sample/events.jsonl

batch-sample:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src $(PYTHON) -m adaptive_recommender.batch.run_sample --input data/sample/events.jsonl --output data/generated

api-sample:
	PYTHONPATH=src:. $(PYTHON) scripts/run_api_sample.py

api-run:
	PYTHONPATH=src:. $(PYTHON) -m uvicorn api.main:app --host 0.0.0.0 --port 8000

sample: sample-fixture batch-sample api-sample

ui-dev:
	cd web && npm run dev

ui-build:
	cd web && npm run build

e2e-sample:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src:. $(PYTHON) scripts/run_g2_e2e.py

benchmark-batch:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src:. $(PYTHON) -m adaptive_recommender.batch.benchmark --csv data/raw/2019-Oct.csv --parquet data/generated/rees46_phase1/month=2019-10/user_hash_100 --output evidence/benchmarks

benchmark-eval:
	JAVA_HOME=$(JAVA_HOME) PYTHONPATH=src:. $(PYTHON) -m adaptive_recommender.evaluation.run --october data/generated/rees46_phase1/month=2019-10/user_hash_100 --november data/generated/rees46_phase1/month=2019-11/user_hash_100 --output data/generated/evaluation_phase3

clean:
	rm -rf data/generated/silver data/generated/gold data/generated/manifests data/generated/als_model data/checkpoints
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true

