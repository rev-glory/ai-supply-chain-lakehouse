-include .env
export

# Sampling defaults: keep local runs small. Override with SAMPLE_PAGES=... make ingest-sample
SAMPLE_PAGES ?= 3
SAMPLE_REPOS ?= 5

.PHONY: help up down topics ingest-sample ingest test-unit test-spark lint check \
        silver silver-models silver-licenses silver-lineage \
        silver-check silver-check-models silver-check-licenses silver-check-lineage \
        gold gold-check gold-gate gold-gate-demo \
        pipeline \
        clean clean-silver clean-gold

help:
	@echo "Targets:"
	@echo "  up                 Start (or create) the Kafka container and wait for health"
	@echo "  down               Stop Docker Compose and the kafka container"
	@echo "  topics             Create the three Kafka topics"
	@echo "  ingest-sample      Small Hugging Face sample run (no OSV)"
	@echo "  ingest             Full catalog run (long)"
	@echo "  test-unit          Run unit tests"
	@echo "  lint               Run ruff"
	@echo "  check              lint + test-unit"
	@echo "  silver             Build all Silver tables in dependency order"
	@echo "  silver-check       Run all Silver checks"
	@echo "  gold               Build Gold tables and reports from Silver"
	@echo "  gold-check         Run Gold checks"
	@echo "  test-spark         Run Spark fixture tests (bridge)"
	@echo "  pipeline           Build Silver, then Gold"
	@echo "  clean              Remove temp and cache folders"
	@echo "  clean-silver       Remove Silver Delta tables (Bronze and state are kept)"
	@echo "  clean-gold         Remove Gold tables and reports (Silver, Bronze and state are kept)"
	@echo "  gold-gate          Build Gold into staging, check, promote only if all pass"
	@echo "  gold-gate-demo     Same gate with a deliberate failure (should block)"
	@echo "  test-spark         Run Spark fixture tests (bridge)"

up:
	@if [ -n "$$(docker ps -aq -f name=^kafka$$)" ]; then \
		echo "Existing kafka container found. Starting it."; \
		docker start kafka >/dev/null; \
	else \
		echo "No kafka container found. Creating it with compose."; \
		docker compose up -d; \
	fi
	@echo "Waiting for Kafka health check..."
	@for i in $$(seq 1 30); do \
		status=$$(docker inspect -f '{{.State.Health.Status}}' kafka 2>/dev/null); \
		if [ "$$status" = "healthy" ]; then echo "Kafka is healthy."; exit 0; fi; \
		sleep 2; \
	done; \
	echo "Kafka did not become healthy. Recent logs:"; \
	docker compose logs --tail 50 kafka; \
	exit 1

down:
	-docker compose down
	@if [ -n "$$(docker ps -q -f name=^kafka$$)" ]; then docker stop kafka >/dev/null && echo "Stopped kafka container."; fi

topics:
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.models.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.datasets.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic osv.pypi.changes --partitions 3 --replication-factor 1 --config retention.ms=604800000

# Small, bounded run for development and demos (HF catalog sample, no OSV bootstrap).
ingest-sample:
	python -m ingestion.ingest_catalog --max-pages $(SAMPLE_PAGES) --max-repos $(SAMPLE_REPOS) --skip-osv

# Full catalog run. Long-running; intended for the final demo only.
ingest:
	python -m ingestion.ingest_catalog

test-unit:
	python -m pytest tests/unit -q

lint:
	ruff check ingestion config scripts spark_jobs tests

check: lint test-unit

# ---- Silver layer (Spark + Delta). Order matters: lineage reads silver.models. ----

silver: silver-models silver-licenses silver-lineage

silver-models:
	python -m spark_jobs.silver_models

silver-licenses:
	python -m spark_jobs.silver_model_licenses

silver-lineage:
	python -m spark_jobs.silver_model_lineage_edges

# Checks run after the builds. Each exits non-zero on any FAIL, which stops make.
silver-check: silver-check-models silver-check-licenses silver-check-lineage

silver-check-models:
	python -m scripts.spot_check_silver_models

silver-check-licenses:
	python -m scripts.check_silver_model_licenses

silver-check-lineage:
	python -m scripts.check_silver_model_lineage_edges

# ---- Gold layer (Spark + Delta). Reads Silver and config/license_mapping.csv. ----

gold:
	python -m spark_jobs.gold_tables

gold-check:
	python -m scripts.check_gold

# Build into staging, check, and promote only if every check passes.
gold-gate:
	python -m scripts.gold_gate

# Demo: same gate, but breaks one staging row first. Expected result: blocked,
# with the published Gold tables unchanged.
gold-gate-demo:
	GOLD_GATE_BREAK=1 python -m scripts.gold_gate

# Spark-backed tests (bridge fixtures). Slower than test-unit, so not part of check.
test-spark:
	python -m pytest tests/spark -q

# Silver, then the gated Gold build. Use this for a full rebuild from Bronze.
pipeline: silver gold-gate

clean:
	rm -rf data/temp .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +

# Removes Silver Delta tables so the build can be tested from scratch.
# Does not touch Bronze or state.db. Rejected rows are replaced by each job on rerun.
clean-silver:
	rm -rf data/silver

# Removes Gold tables and reports. Gold is rebuilt from Silver, so this is always safe.
clean-gold:
	rm -rf data/gold data/gold_staging data/gold_previous