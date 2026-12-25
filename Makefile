# File: Makefile
# Purpose: Single entry point for every project command: setup, ingestion, Kafka, Silver, Gold, tests, and cleanup.
# Contents: help, Kafka container targets, ingestion targets, Kafka consume and reconcile, Silver build and checks, Gold build and gate, test and lint, pipeline, cleanup.
# Depends on: .env (optional), Docker (for the kafka container), and the Python modules in ingestion/, spark_jobs/, and scripts/.
# Used by: Developers on the command line. The Airflow DAG in dags/ calls some of the same modules directly.

-include .env
export

# Sampling defaults. Keep local runs small. Override with: SAMPLE_PAGES=... make ingest-sample
SAMPLE_PAGES ?= 3
SAMPLE_REPOS ?= 5
SAMPLE_LINEAGE_BUDGET ?= 300

# Targets that do not create a file with the same name.
.PHONY: help up down topics bootstrap bootstrap-storage bootstrap-state run run-counts \
        ingest-sample ingest test-unit test-spark lint check \
        consume consume-replay reconcile \
        silver silver-models silver-models-rebuild \
        silver-licenses silver-licenses-rebuild \
        silver-lineage silver-lineage-rebuild \
        silver-check silver-check-models silver-check-licenses silver-check-lineage \
        gold gold-check gold-gate gold-gate-demo \
        pipeline cdf-smoke clean clean-silver clean-gold

# Print the list of available targets.
help:
	@echo "Setup and ingestion:"
	@echo "  up                    Start (or create) the Kafka container and wait for health"
	@echo "  down                  Stop Docker Compose and the kafka container"
	@echo "  topics                Create the Kafka topics, including pipeline.dlq"
	@echo "  ingest-sample         Small Hugging Face sample run (no OSV)"
	@echo "  ingest                Full catalog run (long)"
	@echo ""
	@echo "Kafka:"
	@echo "  consume               Read new events (fixed group, resumes where it left off)"
	@echo "  consume-replay        Read every retained event into a fresh group"
	@echo "  reconcile             Check consumed events against Bronze, per run"
	@echo ""
	@echo "Silver:"
	@echo "  silver                Build all Silver tables in dependency order"
	@echo "  silver-models         Incremental silver.models from Bronze CDF"
	@echo "  silver-check          Run all Silver checks"
	@echo "  silver-models-rebuild Full rebuild of silver.models (validation only)"
	@echo "  silver-licenses-rebuild Full rebuild of silver.model_licenses (validation only)"
	@echo "  silver-lineage-rebuild Full rebuild of silver.model_lineage_edges (validation only)"
	@echo "  cdf-smoke             Verify Spark S3A, Delta, and CDF against SeaweedFS"
	@echo ""
	@echo "Gold:"
	@echo "  gold                  Build Gold tables directly (no gate)"
	@echo "  gold-check            Run Gold checks"
	@echo "  gold-gate             Build Gold into staging, check, promote only if all pass"
	@echo "  gold-gate-demo        Same gate with a deliberate failure (should block)"
	@echo ""
	@echo "Testing:"
	@echo "  test-unit             Run unit tests"
	@echo "  test-spark            Run Spark fixture tests (bridge)"
	@echo "  lint                  Run ruff"
	@echo "  check                 lint + test-unit"
	@echo ""
	@echo "Pipeline and cleanup:"
	@echo "  pipeline              Build Silver, then gated Gold"
	@echo "  clean                 Remove temp and cache folders"
	@echo "  clean-silver          Remove Silver Delta tables (Bronze and state are kept)"
	@echo "  clean-gold            Remove Gold tables and reports (Silver, Bronze and state are kept)"
	@echo "  bootstrap             Bucket, Kafka topics, and state tables (after make up)"
	@echo "  run                   Models ingestion, Silver models build, and spot check"
	@echo "  run-counts            Print run and row counts as JSON for comparing two runs"
	@echo "  bootstrap-osv         One-time OSV all.zip load (publishes events, then sets the watermark)"
	@echo "  bootstrap-osv-force   Run the OSV bootstrap again"

dirs:
	mkdir -p data/state data/bronze data/silver data/temp data/consumed

up: dirs
	docker compose -f docker-compose.yml -f docker-compose.s3.yml up -d --wait --wait-timeout 120
	@echo "Kafka and SeaweedFS are running."

down:
	-docker compose -f docker-compose.yml -f docker-compose.s3.yml down

# Full first-time setup. Requires `make up` first. Safe to rerun.
bootstrap: bootstrap-storage topics bootstrap-state

# Create the lakehouse bucket on SeaweedFS.
bootstrap-storage:
	python -m scripts.bootstrap_storage

# Create the Postgres state tables.
bootstrap-state:
	python -m scripts.bootstrap_state

# One-time OSV bootstrap. Requires Kafka to be running.
bootstrap-osv:
	python -m scripts.bootstrap_osv

bootstrap-osv-force:
	python -m scripts.bootstrap_osv --force

# Create the four topics. --if-not-exists makes this safe to rerun.
# Retention: 604800000 ms is 7 days; 2592000000 ms is 30 days (for the DLQ).
topics:
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.models.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.datasets.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic osv.pypi.changes --partitions 3 --replication-factor 1 --config retention.ms=604800000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic pipeline.dlq --partitions 1 --replication-factor 1 --config retention.ms=2592000000
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic gold.changes --partitions 3 --replication-factor 1 --config retention.ms=604800000

# Small, bounded run for development and demos (HF catalog sample, no OSV bootstrap).
ingest-sample:
	python -m ingestion.ingest_catalog --max-pages $(SAMPLE_PAGES) --max-repos $(SAMPLE_REPOS) --skip-osv --lineage-budget $(SAMPLE_LINEAGE_BUDGET)

# Full catalog run. Long-running; intended for the final demo only.
ingest:
	python -m ingestion.ingest_catalog

# Models-only pipeline: models ingestion, then the Silver models build, then its spot check.
# Override the ingestion flags for a small run, e.g.:
#   make run RUN_ARGS="--max-pages 3 --max-repos 5"
RUN_ARGS ?= --entities models --skip-osv --lineage-budget 0

run: dirs
	python -m ingestion.ingest_catalog $(RUN_ARGS)
	$(MAKE) silver-models
	$(MAKE) silver-check-models

# Print counts for comparing two runs: recent runs, Bronze rows, Silver rows.
# Usage: make run-counts > data/temp/run1.json, then diff against a second run.
run-counts:
	python -m scripts.checks.run_counts

# Unit tests. Pure Python, no Spark, no network.
test-unit:
	python -m pytest tests/unit -q

# Spark-backed tests (bridge fixtures). Slower than test-unit, so not part of check.
test-spark:
	python -m pytest tests/spark -q

# Lint the project source with ruff.
lint:
	ruff check ingestion config scripts spark_jobs tests

# Default quality gate for local development: lint and unit tests.
check: lint test-unit

# ---- Kafka ----

# Fixed group: resumes from the last committed offset. Reads only new events.
consume:
	python -m ingestion.kafka_consumer

# Fresh group each run (timestamp in the name): reads every retained event from the beginning.
consume-replay:
	python -m ingestion.kafka_consumer --from-beginning --idle-timeout 60 --group replay-$$(date +%s)

# Compare consumed events with Bronze, run by run.
reconcile:
	python -m scripts.checks.reconcile_events

# ---- Silver layer (Spark + Delta). Order matters: lineage reads silver.models. ----

silver: silver-models silver-licenses silver-lineage

# Incremental Silver models from Bronze CDF.
silver-models:
	python -m spark_jobs.silver_models

# Full rebuild from Bronze. Validation only.
silver-models-rebuild:
	python -m spark_jobs.silver_models --rebuild

# Build silver.model_licenses.
silver-licenses:
	python -m spark_jobs.silver_model_licenses

# Full rebuild from Bronze. Validation only.
silver-licenses-rebuild:
	python -m spark_jobs.silver_model_licenses --rebuild

# Build silver.model_lineage_edges.
silver-lineage:
	python -m spark_jobs.silver_model_lineage_edges

silver-lineage-rebuild:
	python -m spark_jobs.silver_model_lineage_edges --rebuild

# Checks run after the builds. Each exits non-zero on any FAIL, which stops make.
silver-check: silver-check-models silver-check-licenses silver-check-lineage

# Re-derive a sample of silver.models rows from Bronze and compare.
silver-check-models:
	python -m scripts.checks.spot_check_silver_models

# Check license mapping agreement for silver.model_licenses.
silver-check-licenses:
	python -m scripts.checks.check_silver_model_licenses

# Recompute lineage edges independently and compare with silver.model_lineage_edges.
silver-check-lineage:
	python -m scripts.checks.check_silver_model_lineage_edges

# ---- Gold layer (Spark + Delta). Reads Silver and config/licence_mapping.csv. ----

# Direct build: writes straight to data/gold with no checks. Development use only.
gold:
	python -m spark_jobs.gold_tables

# Run the Gold checks against the published tables.
gold-check:
	python -m scripts.checks.check_gold

# Build into staging, check, and promote only if every check passes.
gold-gate:
	python -m scripts.gates.gold_gate

# Demo: same gate, but breaks one staging row first. Expected result: blocked,
# with the published Gold tables unchanged.
gold-gate-demo:
	GOLD_GATE_BREAK=1 python -m scripts.gates.gold_gate

# ---- Pipeline and cleanup ----

# Silver, then the gated Gold build. Use this for a full rebuild from Bronze.
pipeline: silver gold-gate

# Verify Spark S3A, Delta, and CDF against SeaweedFS. Run once before Silver.
cdf-smoke:
	python -m scripts.checks.cdf_smoke

# Remove temporary and cache folders. Does not touch data/bronze, data/silver, or data/gold.
clean:
	rm -rf data/temp .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +

# Removes Silver Delta tables so the build can be tested from scratch.
clean-silver:
	rm -rf data/silver

# Removes Gold tables and reports. Gold is rebuilt from Silver, so this is always safe.
clean-gold:
	rm -rf data/gold data/gold_staging data/gold_previous