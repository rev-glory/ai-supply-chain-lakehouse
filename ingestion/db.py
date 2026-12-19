# File: ingestion/db.py
# Purpose: Postgres connections and schema for pipeline state. The only module that opens the state database.
# Contents: SCHEMA, DDL, ensure_schema(), transaction().
# Depends on: psycopg, config.settings.
# Used by: ingestion/state_store.py, scripts/bootstrap_state.py, scripts/migrate_state_to_postgres.py, tests/conftest.py.

import re
from contextlib import contextmanager

import psycopg

from config import settings as cfg

# Set by tests to a per-test schema name. None in normal use.
SCHEMA = None

DDL = [
    """CREATE TABLE IF NOT EXISTS watermarks (
        entity        TEXT PRIMARY KEY,
        last_modified TIMESTAMPTZ NOT NULL,
        updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS runs (
        run_id      TEXT PRIMARY KEY,
        entity      TEXT NOT NULL,
        started_at  TIMESTAMPTZ NOT NULL,
        finished_at TIMESTAMPTZ,
        status      TEXT NOT NULL,
        rows_in     BIGINT,
        rows_out    BIGINT
    )""",
    """CREATE TABLE IF NOT EXISTS known_ids (
        kind    TEXT NOT NULL,
        repo_id TEXT NOT NULL,
        PRIMARY KEY (kind, repo_id)
    )""",
    """CREATE TABLE IF NOT EXISTS lineage_queue (
        kind        TEXT NOT NULL,
        repo_id     TEXT NOT NULL,
        depth       INTEGER NOT NULL,
        status      TEXT NOT NULL,
        attempts    INTEGER NOT NULL DEFAULT 0,
        last_run_id TEXT,
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (kind, repo_id)
    )""",
    "CREATE INDEX IF NOT EXISTS lineage_pending_idx ON lineage_queue (status, depth)",
    """CREATE TABLE IF NOT EXISTS rejected_records (
        id           BIGSERIAL PRIMARY KEY,
        run_id       TEXT NOT NULL,
        source_table TEXT NOT NULL,
        source_key   TEXT,
        stage        TEXT NOT NULL,
        reason       TEXT NOT NULL,
        detail       TEXT,
        created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS gold_runs (
        run_id        TEXT PRIMARY KEY,
        started_at    TIMESTAMPTZ NOT NULL,
        finished_at   TIMESTAMPTZ NOT NULL,
        status        TEXT NOT NULL,
        stage         TEXT NOT NULL,
        failed_checks INTEGER NOT NULL,
        detail        TEXT
    )""",
    "CREATE INDEX IF NOT EXISTS rejected_source_idx ON rejected_records (source_table)",
    # gold_runs is added after gold_gate.py is reviewed.
]

_SAFE_NAME = re.compile(r"[a-z_][a-z0-9_]*")

# Keys (database, schema) whose tables are known to exist in this process.
_ready = set()


def _dsn():
    """Return the connection string without the database name."""
    return (
        f"host={cfg.POSTGRES_HOST} port={cfg.POSTGRES_PORT} "
        f"user={cfg.POSTGRES_USER} password={cfg.POSTGRES_PASSWORD}"
    )


def _dbname():
    """Return the database to use: the test database when a test schema is set."""
    return cfg.TEST_POSTGRES_DB if SCHEMA else cfg.POSTGRES_DB


def _connect():
    """Open a new connection. The caller is responsible for closing it."""
    return psycopg.connect(f"{_dsn()} dbname={_dbname()}", autocommit=False)


def _apply_schema(conn):
    """Point this transaction at the test schema, if one is set. Must run inside a transaction."""
    if SCHEMA:
        if not _SAFE_NAME.fullmatch(SCHEMA):
            raise ValueError(f"unsafe schema name: {SCHEMA!r}")
        conn.execute(f"SET LOCAL search_path TO {SCHEMA}")


def ensure_schema():
    """Create the state tables if they do not exist. Runs once per database per process.

    The DDL commits in its own transaction before the cache is set, so a later failure
    cannot leave the cache claiming tables that were rolled back.
    """
    key = (_dbname(), SCHEMA)
    if key in _ready:
        return
    _ensure_database(_dbname())
    conn = _connect()
    try:
        with conn.transaction():
            _apply_schema(conn)
            for statement in DDL:
                conn.execute(statement)
    finally:
        conn.close()
    _ready.add(key)


@contextmanager
def transaction():
    """Yield a connection inside one transaction. Commits on success, rolls back on error."""
    ensure_schema()
    conn = _connect()
    try:
        with conn.transaction():
            _apply_schema(conn)
            yield conn
    finally:
        conn.close()

def _ensure_database(dbname):
    """Create the database if it does not exist. Connects to the maintenance database to do so."""
    conn = psycopg.connect(f"{_dsn()} dbname=postgres", autocommit=True)
    try:
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)
        ).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{dbname}"')
    finally:
        conn.close()