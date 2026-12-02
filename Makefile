-include .env
export

# Sampling defaults: keep local runs small. Override with SAMPLE_PAGES=... make ingest-sample
SAMPLE_PAGES ?= 3
SAMPLE_REPOS ?= 50

.PHONY: help up down topics ingest-sample ingest test-unit lint check clean

help:
	@echo "Targets: up down topics ingest-sample ingest test-unit lint check clean"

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
	ruff check ingestion config scripts tests

check: lint test-unit

clean:
	rm -rf data/temp .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +