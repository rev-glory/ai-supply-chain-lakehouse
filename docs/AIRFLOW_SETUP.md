# Airflow Setup for the AI Supply-Chain Lakehouse

This guide sets up Apache Airflow to run the lakehouse pipeline (ingest, Silver builds, gated Gold promotion) using the project's existing `make` targets.

Airflow runs on the host, in the project virtual environment, with its own home directory and its own SQLite metadata database. It is kept separate from any other Airflow installation on the machine (for example, a MySQL-backed `~/airflow`).

---

## 1. Layout

| Path | Purpose |
|---|---|
| `~/project/ai-supply-chain-lakehouse/` | Project repository and `venv/` |
| `~/airflow-lakehouse/` | Airflow home for this project only (`AIRFLOW_HOME`) |
| `~/airflow-lakehouse/airflow.db` | Airflow metadata (SQLite). Not the pipeline's data. |
| `~/airflow-lakehouse/env.sh` | Environment variables for this Airflow instance |
| `~/airflow-lakehouse/dags/` | Symlink to the project DAG |
| `data/state/state.db` (in repo) | Pipeline watermarks and run history. Separate from Airflow. |

Airflow's database stores only scheduling state. Watermarks, Bronze, and Silver data stay in the project.

---

## 2. Prerequisites

- Python 3.11 (Airflow 2.10 supports 3.8 to 3.12)
- The project virtual environment with project dependencies installed
- Kafka running locally on `127.0.0.1:9092` (the ingest step publishes to it)
- Java and Spark, if the Silver and Gold tasks run PySpark locally

Check the Python version inside the venv:

```bash
cd ~/project/ai-supply-chain-lakehouse
source venv/bin/activate
python --version
```

---

## 3. Install Airflow into the project venv

```bash
AIRFLOW_VERSION=2.10.4
PY_VER="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"

pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VER}.txt"
```

Airflow pins many shared packages. After installing, confirm the project still works:

```bash
python -m pytest tests/unit -q
```

If a pinned package changes behavior (for example `requests` or `confluent-kafka`), fix the project side, not Airflow's pins.

---

## 4. Create the Airflow home and environment file

Create the directories:

```bash
mkdir -p ~/airflow-lakehouse/dags
```

Write the environment file once:

```bash
cat > ~/airflow-lakehouse/env.sh <<EOF
export AIRFLOW_HOME="$HOME/airflow-lakehouse"
export LAKEHOUSE_REPO="$HOME/project/ai-supply-chain-lakehouse"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$HOME/airflow-lakehouse/airflow.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
EOF
```

Load it in every new terminal before running any Airflow command:

```bash
source ~/airflow-lakehouse/env.sh
```

Why these settings:

- `AIRFLOW_HOME` keeps Airflow state out of the repo and away from any other Airflow.
- `SequentialExecutor` runs one task at a time. The ingest and Silver steps are heavy, and running them in parallel would compete for the same CPU and the same state files.
- `sqlite://` is the metadata database for this single-user local setup. Environment variables override `airflow.cfg`, so the database choice holds even if a config file exists.
- `LOAD_EXAMPLES=False` hides Airflow's sample DAGs.

---

## 5. Link the project DAG

Link the DAG instead of copying it, so edits in the repo are picked up:

```bash
ln -sf ~/project/ai-supply-chain-lakehouse/dags/lakehouse_pipeline_dag.py ~/airflow-lakehouse/dags/
ls -l ~/airflow-lakehouse/dags/
```

---

## 6. Initialize the metadata database

```bash
source ~/airflow-lakehouse/env.sh
airflow db migrate
airflow config get-value database sql_alchemy_conn
```

The last command must print a `sqlite:///.../airflow-lakehouse/airflow.db` path. If it prints `mysql://...`, the environment file was not loaded in this shell. Run `source ~/airflow-lakehouse/env.sh` and check again.

---

## 7. Check the DAG

```bash
airflow dags list-import-errors
airflow dags list | grep lakehouse
airflow tasks list lakehouse_pipeline
```

Expected:
- No import errors.
- `lakehouse_pipeline` is listed.
- Tasks: `ingest`, `silver_models`, `silver_licenses`, `silver_lineage`, `silver_check`, `gold_gate`.

---

## 8. Test tasks before a full run

Test one task at a time, without the scheduler:

```bash
airflow tasks test lakehouse_pipeline silver_models 2026-12-05
```

Test the whole graph in one process:

```bash
airflow dags test lakehouse_pipeline 2026-12-05
```

`dags test` runs every task, including `ingest`, so it can take a long time on a full catalog. Test `ingest` on its own first if needed.

---

## 9. Start Airflow

```bash
source ~/airflow-lakehouse/env.sh
airflow standalone
```

This starts the scheduler and the web UI together. Open `http://localhost:8080`.

- Username: `admin`
- Password: printed in the terminal, and saved to `~/airflow-lakehouse/standalone_admin_password.txt`

Stop it with `Ctrl+C` in the terminal where it runs.

---

## 10. Run the pipeline

1. In the UI, open `lakehouse_pipeline`.
2. Unpause the DAG (toggle on the left).
3. Click **Trigger DAG**.
4. Watch the graph. Tasks run in order: `ingest`, then the Silver tasks, then `gold_gate`.
5. Click a task and open **Log** to see the same output you get from `make`.

The DAG has `schedule=None`, so it runs only when triggered.

---

## 11. Verify the results

After a successful run:

```bash
DB=$(python -c "from config.settings import STATE_DB_PATH; print(STATE_DB_PATH)")
sqlite3 "$DB" "SELECT entity, status, rows_in, rows_out, finished_at FROM runs ORDER BY started_at DESC LIMIT 6;"
sqlite3 "$DB" "SELECT entity, last_modified FROM watermarks;"
```

- Latest run for each entity should show `success`.
- `gold_gate` should pass. A blocked gate is a data-quality result, not an Airflow bug.

---

## 12. Task design and retries

| Task | Retries | Reason |
|---|---|---|
| `ingest` | 0 | A retry after partial failure appends duplicate Bronze parts. Rerun by hand after checking the cause. |
| `silver_*` | 1 | Silver writes are idempotent MERGEs. |
| `silver_check` | 1 | Read-only check. |
| `gold_gate` | 0 | A blocked gate must not be retried into a pass. |

`max_active_runs=1` prevents two runs from writing the same state at once.

---

## 13. Troubleshooting

**`ModuleNotFoundError: No module named 'MySQLdb'`**
The shell is using a config that points at MySQL. Run `source ~/airflow-lakehouse/env.sh`, then `airflow config get-value database sql_alchemy_conn` to confirm it shows SQLite.

**`Address already in use` on port 8080**
Another Airflow webserver is running, often from `~/airflow`. Find it with `pgrep -af airflow` and stop it. Only one instance can use the default port.

**DAG does not appear in the UI**
Check `airflow dags list-import-errors`. Confirm the symlink exists in `~/airflow-lakehouse/dags/` and that `LAKEHOUSE_REPO` points at the repo.

**`make: *** No rule to make target`**
The `make` target name in the DAG does not match the Makefile. Check with:

```bash
grep -nE '^(ingest|silver[a-z-]*|gold[a-z-]*):' ~/project/ai-supply-chain-lakehouse/Makefile
```

**Task fails with `python: command not found` or wrong packages**
Tasks run `make`, which uses the `python` on `PATH`. Start Airflow from a shell where the project venv is active, so `python` resolves to `venv/bin/python`:

```bash
source ~/project/ai-supply-chain-lakehouse/venv/bin/activate
source ~/airflow-lakehouse/env.sh
airflow standalone
```

**Ingest task re-downloads everything after a failure**
Expected for `ingest`, since it has no watermark rollback for partial Bronze writes. Check the Bronze partitions for the failed run and remove them if you want clean demo data, as described in the project notes.

**Stale `airflow.db` or confusing state after many edits**
Reset only Airflow's own metadata. This does not touch the pipeline's data:

```bash
source ~/airflow-lakehouse/env.sh
airflow db reset --yes
```

---

## 14. What is not covered

- Scheduling (`@daily`). Set `schedule` in the DAG once manual runs are reliable.
- Docker-based Airflow. Kafka advertises `127.0.0.1`, which a container cannot reach, so Airflow runs on the host.
- Postgres as the metadata database. SQLite is enough for this single-user demo.
- Splitting `ingest` into HF and OSV tasks. Planned as a later improvement.
