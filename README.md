# AI Supply-Chain Lakehouse

A local big-data pipeline that ingests Hugging Face model metadata and the OSV PyPI vulnerability feed, lands them in a medallion lakehouse (Bronze, Silver, Gold), and produces Gold tables and reports about the AI supply chain: serialization risk, license conflicts through lineage, and model adoption.

The AI supply chain is the data domain. The engineering (incremental ingestion, Kafka change events, Spark on Delta Lake, data quality gates, orchestration) is the point of the project.

---

## Contents

- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Data layers](#data-layers)
- [Quality gates](#quality-gates)
- [Quickstart](#quickstart)
- [Make targets](#make-targets)
- [Airflow](#airflow)
- [Configuration](#configuration)
- [Testing](#testing)
- [Known issues](#known-issues)
- [Limitations](#limitations)

---

## Architecture

```
Hugging Face Hub API ──► ingest_catalog ──► Bronze (gzip JSONL, partitioned)
        │                      │                 ▲
        │                      └─► Kafka topics ─┤  (change events)
OSV PyPI feeds ─────► osv_client ──────────────┘        │
                                                         ▼
                                   Silver (Spark + Delta, MERGE)
                                   models · model_licenses · model_lineage_edges
                                                         │
                                                         ▼
                                   Gold (Spark + Delta) via promotion gate
                                   dims · facts · bridge · reports
```

Each stage is a separate command. Reruns on the same input do not change the output. The Silver and Gold stages run through `make` targets, and Airflow calls the same targets on a schedule.

### Stages

1. **Ingestion (`ingestion/`).** Pages through the Hugging Face model and dataset catalogs, sorted by `lastModified`, with a watermark in SQLite and a 15-minute overlap window. For each new record it downloads `README.md` and `config.json` with bounded concurrency and rate-limit handling. Raw payloads are written to Bronze unmodified, with hashes and ingestion metadata. A change event per record is published to Kafka.
2. **OSV sync (`ingestion/osv_client.py`).** A one-time bootstrap loads `all.zip` for PyPI advisories into Bronze. Incremental syncs read `modified_id.csv` and fetch the changed advisories.
3. **Kafka (`ingestion/kafka_producer.py`, `ingestion/kafka_consumer.py`).** Producers are idempotent (`acks=all`). The consumer validates each event, writes valid ones to local JSONL under `data/consumed/`, sends malformed ones to `pipeline.dlq`, and commits offsets only after the local write succeeds.
4. **Silver (`spark_jobs/silver_*.py`).** Parses the Bronze payloads, keeps one row per entity, normalizes licenses, extracts lineage edges, and validates them. Results are written as Delta tables with MERGE.
5. **Gold (`spark_jobs/gold_tables.py`).** Builds dimensions, facts, a lineage closure bridge (depth cap 25, cycle flag), and a daily metrics snapshot. Reports are written as CSV folders.
6. **Gate (`scripts/gates/gold_gate.py`).** Builds Gold into a staging folder, runs the Gold checks against it, and promotes staging to the published location only if every check passes. A blocked gate leaves the published tables unchanged.

---

## Repository layout

```
ai-supply-chain-lakehouse/
├── README.md                     This file
├── Makefile                      Single entry point for every workflow step
├── docker-compose.yml            Local Kafka broker
├── pyproject.toml                Pytest configuration
├── requirements.txt              Runtime dependencies
├── requirements-dev.txt          Dev dependencies (ruff, pytest)
├── .env.example                  Template for local secrets (HF_TOKEN)
├── .gitignore                    Excludes data, secrets, caches, and build output
│
├── docs/
│   ├── AIRFLOW_SETUP.md          How to run the Airflow DAG locally
│   └── docker.md                 Docker and Kafka container notes
│
├── config/                       Settings and reference data
│   ├── settings.py               Environment-driven constants (paths, concurrency, overlap)
│   ├── logging_setup.py          JSON-line log formatter and configure()
│   └── licence_mapping.csv       Raw license tag to policy bucket mapping
│
├── ingestion/                    Bronze layer: pulls data from external sources
│   ├── hf_client.py              Hugging Face API pagination, file fetch, retries, rate gate
│   ├── ingest_catalog.py         Orchestrates the Hugging Face and OSV ingestion run
│   ├── osv_client.py             OSV all.zip bootstrap and modified_id.csv sync
│   ├── kafka_producer.py         Idempotent producer and publish helper
│   ├── kafka_consumer.py         Validating consumer with DLQ routing
│   ├── state_store.py            SQLite watermarks and run records
│   ├── io_utils.py               Shared file-writing helper (write_jsonl_gz)
│   └── timeutil.py               Timestamp parsing helper
│
├── spark_jobs/                   Silver and Gold transformations (Spark + Delta)
│   ├── silver_models.py          Silver models table: dedupe, format flags
│   ├── silver_model_licenses.py  Silver license table: normalize, map, reject
│   ├── silver_model_lineage_edges.py   Lineage edges with validation
│   └── gold_tables.py            Gold dimensions, facts, lineage bridge, reports
│
├── scripts/                      Operator tools, grouped by purpose
│   ├── gates/                    Blocking decisions
│   │   └── gold_gate.py          Staged Gold build; promotes only if all checks pass
│   ├── checks/                   Validation that exits non-zero on failure
│   │   ├── check_gold.py
│   │   ├── check_silver_model_licenses.py
│   │   ├── check_silver_model_lineage_edges.py
│   │   ├── spot_check_silver_models.py
│   │   ├── check_bronze.py
│   │   ├── check_kafka_run.py
│   │   ├── reconcile_events.py
│   │   ├── delta_check.py
│   │   ├── spark_check.py
│   │   └── smoke_kafka.py
│   ├── inspection/               Read-only views for humans
│   │   ├── inspect_bronze.py
│   │   ├── count_bronze.py
│   │   └── show_runs.py
│   └── debug/                    One-off debugging helpers (pending review)
│       ├── check_gz_integrity.py
│       ├── check_runs.py
│       ├── check_state.py
│       └── check_watermark.py
│
├── dags/
│   └── lakehouse_pipeline_dag.py Airflow DAG that calls the Makefile targets
│
└── tests/
    ├── conftest.py               Shared pytest fixtures
    ├── unit/                     Pure Python, no Spark, no network
    └── spark/                    Spark fixture tests for the lineage bridge
```

Runtime output lives under `data/` (gitignored):

- `data/bronze` – raw, append-only Bronze tables
- `data/silver` – Silver Delta tables
- `data/gold` – published Gold tables and reports
- `data/gold_staging`, `data/gold_previous` – gate working folders
- `data/consumed` – events read from Kafka
- `data/state/state.db` – watermarks, run records, rejected records, gold run records
- `data/temp` – scratch space, such as the OSV zip download

---

## Data layers

### Bronze

Append-only, gzip-compressed JSON Lines, partitioned by `ingestion_date` and `run_id`.

| Table | Contents |
|---|---|
| `bronze/hf_models` | One row per model, with the full API record as `_payload` |
| `bronze/hf_datasets` | Same shape for datasets |
| `bronze/hf_models_repo_files`, `bronze/hf_datasets_repo_files` | `README.md` and `config.json` per repo, with fetch status |
| `bronze/osv_pypi_advisories` | One row per OSV advisory, from the bootstrap zip or the incremental fetch |

Every Bronze row carries `_run_id`, `_ingested_at_utc`, `_source_url`, `_source`, `_payload`, and `_payload_sha256`.

### Silver

Delta tables, written with MERGE on business keys.

| Table | Key | Purpose |
|---|---|---|
| `silver/models` | `model_id` | One row per model, newest Bronze row wins. Format flags `has_safetensors` and `has_pickle_weights`, gate fields, downloads |
| `silver/model_licenses` | `model_id` | Normalized license tag and its `policy_bucket` |
| `silver/model_lineage_edges` | `child_id`, `parent_id`, `relation_type` | Edges from `base_model:` and `dataset:` tags, after validation |

Relation types: `finetune`, `quantized`, `adapter`, `merge`, `base`, and `dataset`.

### Gold

Dimensions, facts, and the bridge are rebuilt with overwrite on each run. The daily metrics table is the only MERGE target.

| Table | Grain | Notes |
|---|---|---|
| `dim_license_policy` | `license_key` | Includes an `__unknown__` row |
| `dim_author` | `author_key` | |
| `fact_models` | `model_id` | License, author, format, and gate fields |
| `bridge_model_lineage` | `model_id`, `ancestor_id`, `hop_depth` | Closure over lineage, depth cap 25, `has_cycle` and `truncated` flags |
| `fact_model_daily_metrics` | `snapshot_date`, `model_id` | One snapshot per run date |

Reports, written as CSV folders under `data/gold/reports/`:

- `serialization_risk`: pickle-only models, ranked by downloads.
- `license_conflicts`: permissive models with a copyleft, non-commercial, or custom-restricted ancestor.

---

## Quality gates

1. **Silver checks** (`make silver-check`) re-derive a sample of rows from Bronze, check license mapping agreement, and recompute lineage edges independently in Python.
2. **Gold checks** (`scripts/checks/check_gold.py`) run against the staging copy. Any `[FAIL]` line blocks promotion.
3. **Promotion** (`scripts/gates/gold_gate.py`) moves staging to `data/gold` only if the build and every check pass. `make gold-gate-demo` injects a deliberate failure and should be blocked (exit code 99).

Rejected records (unknown licenses, orphan or malformed lineage tags, self-references) are written to the `rejected_records` table in the state database and excluded from Silver and Gold. They are counted, not silently dropped.

---

## Quickstart

Requirements: Python 3.11, Docker (for Kafka), and Java 11 or 17 for PySpark.

The project uses two virtual environments:

- `.venv` holds the project's packages (PySpark, Delta, the Kafka client, tests). The pipeline commands and the Airflow tasks both run from this one.
- `.airflow-venv` holds Airflow only. It runs the scheduler and web UI, and it does not need the project requirements.

Run every command from the project root.

### A. Run the pipeline from the command line

```bash
cd ~/project/ai-supply-chain-lakehouse

# 1. Project environment
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

# 2. Optional: Hugging Face token (raises rate limits)
cp .env.example .env        # then set HF_TOKEN

# 3. Start Kafka and create topics
make up
make topics

# 4. Small sample run: Hugging Face ingestion only, no OSV bootstrap
make ingest-sample

# 5. Build Silver, then the gated Gold build
make pipeline
make gold-check

# 6. Tests and lint
make check
```

For a full catalog run, use `make ingest`. It is long-running and intended for a final demo, not development.

### B. Run the pipeline under Airflow

This setup gives the project its own Airflow home inside the project folder, with its own configuration, database, logs, and DAG folder. It does not use or change any other Airflow installation on the machine.

Complete section A first, so that `.venv` exists and has the project requirements installed.

#### 1. Stop any other Airflow that is running

A second Airflow will conflict with one already using port 8080:

```bash
pkill -f "airflow standalone" || true
pkill -f "airflow scheduler" || true
pkill -f "airflow webserver" || true
```

#### 2. Create the Airflow environment

```bash
cd ~/project/ai-supply-chain-lakehouse
python3.11 -m venv .airflow-venv
source .airflow-venv/bin/activate

AIRFLOW_VERSION=2.10.4
PYTHON_VERSION=3.11
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
deactivate
```

#### 3. Create the project settings file

Create `airflow.env` in the project root:

```bash
cat > airflow.env <<'EOF'
# airflow.env: project-local Airflow settings. Load with: source airflow.env
export LAKEHOUSE_REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export AIRFLOW_HOME="$LAKEHOUSE_REPO/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$LAKEHOUSE_REPO/dags"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Tasks run "make" and "python" from the PATH. Put the project
# environment first, so tasks use the project's packages.
export PATH="$LAKEHOUSE_REPO/.venv/bin:$PATH"
EOF
```

Add these to `.gitignore`:

```
.airflow/
.airflow-venv/
```

Confirm the project environment is complete before starting Airflow:

```bash
source .venv/bin/activate
python -c "import confluent_kafka, pyspark, delta; print('project env ok')"
deactivate
```

#### 4. Initialize the database and start Airflow

Every terminal used for Airflow must load both environments and the settings file:

```bash
cd ~/project/ai-supply-chain-lakehouse
source .airflow-venv/bin/activate
source airflow.env
```

Then initialize and start:

```bash
airflow db migrate
airflow standalone
```

`airflow standalone` prints the `admin` password in the terminal. Keep this terminal open while Airflow runs. Stop Airflow with `Ctrl+C`.

#### 5. Confirm Airflow is using the project's settings

In a second terminal, load the same files and run these checks:

```bash
cd ~/project/ai-supply-chain-lakehouse
source .airflow-venv/bin/activate
source airflow.env

airflow config get-value core dags_folder            # ends in /dags inside the project
airflow config get-value database sql_alchemy_conn   # points at .airflow/airflow.db
airflow dags list-import-errors                      # no errors
airflow dags list | grep lakehouse_pipeline          # the DAG is listed
which python                                         # .../ai-supply-chain-lakehouse/.venv/bin/python
```

If the first two values point outside the project, the settings file was not loaded in that terminal. Load it again and repeat the check. If `which python` shows `.airflow-venv`, the PATH line in `airflow.env` was not loaded.

#### 6. Open the UI and run the pipeline

1. Open `http://localhost:8080` and sign in as `admin` with the password from step 4.
2. Find `lakehouse_pipeline`, unpause it with the toggle on the left, and trigger a run.
3. For a small first run, set `max_pages=1` and `max_repos=5` in the trigger form.
4. Watch the tasks in this order: `ensure_kafka`, `ingest`, `silver_models`, `silver_licenses`, `silver_lineage`, `silver_check`, `gold_gate`.

#### 7. Read the results

- A green task has passed.
- A `gold_gate` task marked **skipped** means the gate blocked promotion because a Gold check failed. This is expected. Open the task log to see the `[FAIL]` lines.
- A red task has failed. Open its log and look at the last traceback.

#### Notes

- Docker must be running before the first run, because `ensure_kafka` starts the Kafka container.
- The Airflow home, database, and logs are in `.airflow/`. Deleting that folder resets Airflow for this project without affecting the global installation or the pipeline data in `data/`.
- Tasks inherit the environment that Airflow starts with. If you change `airflow.env`, stop and restart `airflow standalone` so the change takes effect.
- If a task log shows `No module named ...`, check that `.venv` has the project requirements installed (section A, step 1), and that `airflow.env` was loaded before Airflow started.
---

## Make targets

| Group | Target | What it does |
|---|---|---|
| Setup | `up`, `down` | Start or stop the Kafka container and wait for health |
| | `topics` | Create the three change topics and `pipeline.dlq` |
| Ingestion | `ingest-sample` | Bounded Hugging Face run (defaults: 3 pages, 5 repos), no OSV |
| | `ingest` | Full catalog run |
| Kafka | `consume` | Read new events with a fixed consumer group |
| | `consume-replay` | Read every retained event into a fresh group |
| | `reconcile` | Compare consumed events with Bronze, run by run |
| Silver | `silver` | Models, then licenses, then lineage |
| | `silver-check` | All Silver checks |
| Gold | `gold` | Direct build, no gate (development only) |
| | `gold-check` | Gold checks against the published tables |
| | `gold-gate` | Gated build and promotion |
| | `gold-gate-demo` | Gate with a deliberate failure (must block) |
| Pipeline | `pipeline` | `silver`, then `gold-gate` |
| Testing | `test-unit`, `test-spark`, `lint`, `check` | `check` runs lint and unit tests |
| Cleanup | `clean`, `clean-silver`, `clean-gold` | Remove caches, Silver tables, or Gold tables. Bronze and state are never removed |

Run `make help` for the full list.

---

## Airflow

`dags/lakehouse_pipeline_dag.py` defines the daily DAG `lakehouse_pipeline`, which runs at 02:00:

`ensure_kafka` → `ingest` → `silver_models` → `silver_licenses` → `silver_lineage` → `silver_check` → `gold_gate`

- `ingest` has no retries, because a retry would append duplicate Bronze parts.
- `gold_gate` treats exit code 99 (blocked) as a skip, not a failure.
- Every task calls a `make` target, except `gold_gate`, which calls the gate module directly so its exit code is visible.
- `max_pages` and `max_repos` can be set per trigger.

See `docs/AIRFLOW_SETUP.md` for setup. The DAG reads `LAKEHOUSE_REPO` to find the project path.

---

## Configuration

Set these in the environment or in `.env`. Defaults are in `config/settings.py`, `ingestion/kafka_producer.py`, and `ingestion/kafka_consumer.py`.

| Variable | Default | Purpose |
|---|---|---|
| `HF_TOKEN` | unset | Hugging Face token. Optional, raises rate limits |
| `OVERLAP_MINUTES` | `15` | Watermark overlap window for Hugging Face ingestion |
| `BRONZE_ROOT` | `data/bronze` | Bronze output directory |
| `STATE_DB_PATH` | `data/state/state.db` | SQLite state database |
| `HF_REPO_FETCH_CONCURRENCY` | `16` | Worker threads for repo file fetches |
| `HF_REPO_FETCH_CHUNK` | `500` | Repos per Bronze part file |
| `HF_FILE_FETCH_DELAY_S` | `0` | Optional delay between file fetches |
| `OSV_FETCH_CONCURRENCY` | `8` | Worker threads for OSV advisory fetches |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka broker address |
| `CONSUMED_ROOT` | `data/consumed` | Local output for consumed events |
| `GOLD_ROOT` | `data/gold` | Gold output directory (the gate points this at staging) |
| `GOLD_GATE_BREAK` | unset | Set to `1` to inject a staging failure |

---

## Testing

| Suite | Location | Needs | Command |
|---|---|---|---|
| Unit | `tests/unit/` | Python only (some modules import PySpark) | `make test-unit` |
| Spark | `tests/spark/` | PySpark and Delta | `make test-spark` |

The unit suite covers the ingestion clients and row builders, the state store, the Kafka producer, the OSV parser and download, the Silver rules, and the gate's decision and promotion logic.

The Spark suite tests the lineage bridge on small graphs with known answers. It is kept out of `make check` because it is slower. Run it before changing `build_bridge`.

**Current status:** all unit tests pass on a clean environment. Confirm the Spark suite before relying on bridge changes.

---

## Design notes

- **Bronze keeps raw payloads.** Parsing happens in Spark, so changing a parser never requires refetching from Hugging Face.
- **Watermarks move only after a successful commit.** For Hugging Face, the watermark is saved after the Kafka publish succeeds. If publishing fails, the next run re-fetches the same records.
- **Gold is promoted, not written in place.** A failed check leaves the last good Gold tables in place.
- **Retries live in the clients.** HTTP retry and rate-limit handling is inside `hf_client.py`. Airflow retries are used only where a retry is safe.