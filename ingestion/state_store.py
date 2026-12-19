# File: ingestion/state_store.py
# Purpose: Pipeline state in Postgres: watermarks, run records, the lineage queue, known repo IDs, and rejected records.
# Contents: connect(), get_watermark(), set_watermark(), start_run(), finish_run(), is_known(), add_known_ids(), enqueue_lineage(), pending_lineage(), set_lineage_status(), lineage_status(), count_pending(), replace_rejects(), append_rejects(), record_rejects().
# Depends on: ingestion.db (transaction, ensure_schema).
# Used by: ingestion/ingest_catalog.py, ingestion/osv_client.py, ingestion/lineage.py, spark_jobs/silver_model_licenses.py, spark_jobs/silver_model_lineage_edges.py, scripts/gates/gold_gate.py.

from ingestion import db


def connect():
    """Create the state tables if they do not exist. Safe to call on every run."""
    db.ensure_schema()


def _require_aware(value):
    """Raise if a datetime has no timezone.

    Args:
        value: datetime to check.

    Raises:
        ValueError: If value has no tzinfo.
    """
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware")


def get_watermark(entity):
    """Return the stored watermark for a source.

    Args:
        entity: Source name, for example "hf_models".

    Returns:
        A timezone-aware datetime, or None if no watermark is stored.
    """
    with db.transaction() as conn:
        row = conn.execute(
            "SELECT last_modified FROM watermarks WHERE entity = %s", (entity,)
        ).fetchone()
    return row[0] if row else None


def set_watermark(entity, value):
    """Store a watermark for a source. Never moves it backwards.

    The comparison happens inside the same statement as the write, so concurrent
    runs cannot move it backwards.

    Args:
        entity: Source name.
        value: Timezone-aware datetime for the new watermark.

    Raises:
        ValueError: If value has no timezone.
    """
    _require_aware(value)
    with db.transaction() as conn:
        conn.execute(
            """
            INSERT INTO watermarks (entity, last_modified, updated_at)
            VALUES (%s, %s, now())
            ON CONFLICT (entity) DO UPDATE SET
                last_modified = EXCLUDED.last_modified,
                updated_at    = now()
            WHERE watermarks.last_modified < EXCLUDED.last_modified
            """,
            (entity, value),
        )


def start_run(run_id, entity):
    """Record a new run with status "running".

    Args:
        run_id: Unique run identifier.
        entity: Source name the run belongs to.
    """
    with db.transaction() as conn:
        conn.execute(
            "INSERT INTO runs (run_id, entity, started_at, status) VALUES (%s, %s, now(), 'running')",
            (run_id, entity),
        )


def finish_run(run_id, status, rows_in, rows_out):
    """Set the final status and row counts of a run.

    Args:
        run_id: Run identifier passed to start_run().
        status: "success" or "failed".
        rows_in: Number of input records the run handled.
        rows_out: Number of rows written to Bronze.
    """
    with db.transaction() as conn:
        conn.execute(
            """
            UPDATE runs
            SET status = %s, rows_in = %s, rows_out = %s, finished_at = now()
            WHERE run_id = %s
            """,
            (status, rows_in, rows_out, run_id),
        )


def is_known(kind, repo_id):
    """Return True if the repo is already in Bronze for this kind ("models" or "datasets")."""
    with db.transaction() as conn:
        row = conn.execute(
            "SELECT 1 FROM known_ids WHERE kind = %s AND repo_id = %s", (kind, repo_id)
        ).fetchone()
    return row is not None


def add_known_ids(kind, repo_ids):
    """Record repos as known for this kind. Existing entries are left alone."""
    with db.transaction() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO known_ids (kind, repo_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                [(kind, r) for r in repo_ids],
            )


def enqueue_lineage(kind, repo_id, depth):
    """Queue a parent repo as pending. Returns True only if it was newly queued.

    A repo already in the queue, in any status, is not queued again.
    """
    with db.transaction() as conn:
        cur = conn.execute(
            """
            INSERT INTO lineage_queue (kind, repo_id, depth, status, attempts, last_run_id, updated_at)
            VALUES (%s, %s, %s, 'pending', 0, NULL, now())
            ON CONFLICT (kind, repo_id) DO NOTHING
            """,
            (kind, repo_id, depth),
        )
        return cur.rowcount == 1


def pending_lineage(limit):
    """Return up to limit pending parents as (kind, repo_id, depth), shallowest first."""
    with db.transaction() as conn:
        return conn.execute(
            """
            SELECT kind, repo_id, depth FROM lineage_queue
            WHERE status = 'pending'
            ORDER BY depth, updated_at, kind, repo_id
            LIMIT %s
            """,
            (limit,),
        ).fetchall()


def set_lineage_status(kind, repo_id, status, run_id):
    """Set a parent's status ("ok", "unresolvable", or "pending") and count the attempt."""
    with db.transaction() as conn:
        conn.execute(
            """
            UPDATE lineage_queue
            SET status = %s, attempts = attempts + 1, last_run_id = %s, updated_at = now()
            WHERE kind = %s AND repo_id = %s
            """,
            (status, run_id, kind, repo_id),
        )


def lineage_status(kind, repo_id):
    """Return the status of a queued parent, or None if it was never queued."""
    with db.transaction() as conn:
        row = conn.execute(
            "SELECT status FROM lineage_queue WHERE kind = %s AND repo_id = %s", (kind, repo_id)
        ).fetchone()
    return row[0] if row else None


def count_pending():
    """Return the number of parents still pending."""
    with db.transaction() as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM lineage_queue WHERE status = 'pending'"
        ).fetchone()[0]


def _insert_rejects(cur, run_id, source_table, rows):
    """Insert reject rows. rows is a list of (source_key, stage, reason, detail)."""
    cur.executemany(
        """
        INSERT INTO rejected_records
            (run_id, source_table, source_key, stage, reason, detail)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        [(run_id, source_table, key, stage, reason, detail) for key, stage, reason, detail in rows],
    )


def replace_rejects(source_table, run_id, rows):
    """Replace all rejects for one source with the current build's rejects.

    Used by Silver jobs. Each build describes the current state of the data, so earlier
    rejects for the same source are removed in the same transaction.

    Args:
        source_table: Source name, for example "silver.model_licenses".
        run_id: Run identifier written to each reject row.
        rows: List of (source_key, stage, reason, detail).

    Returns:
        The number of rows written.
    """
    with db.transaction() as conn:
        conn.execute("DELETE FROM rejected_records WHERE source_table = %s", (source_table,))
        with conn.cursor() as cur:
            _insert_rejects(cur, run_id, source_table, rows)
    return len(rows)


def append_rejects(run_id, source_table, rows):
    """Add rejects without removing earlier ones. Used for events, such as failed fetches.

    Args:
        run_id: Run identifier written to each reject row.
        source_table: Source name.
        rows: List of (source_key, stage, reason, detail).

    Returns:
        The number of rows written.
    """
    with db.transaction() as conn:
        with conn.cursor() as cur:
            _insert_rejects(cur, run_id, source_table, rows)
    return len(rows)


def record_rejects(run_id, source_table, rows):
    """Alias for append_rejects, kept so ingestion/lineage.py needs no change."""
    return append_rejects(run_id, source_table, rows)

def record_gold_run(run_id, started, finished, status, stage, failed_checks, detail):
    """Write one row to gold_runs.

    Args:
        run_id: Unique run identifier.
        started: Timezone-aware datetime for the run start.
        finished: Timezone-aware datetime for the run end.
        status: "promoted" or "blocked".
        stage: Where the run ended: "build", "checks", or "promotion".
        failed_checks: Number of failed checks.
        detail: Short text explaining the outcome.
    """
    with db.transaction() as conn:
        conn.execute(
            """
            INSERT INTO gold_runs
                (run_id, started_at, finished_at, status, stage, failed_checks, detail)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (run_id, started, finished, status, stage, failed_checks, detail),
        )