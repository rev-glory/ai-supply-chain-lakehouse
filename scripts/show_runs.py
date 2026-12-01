import sqlite3

from config.settings import STATE_DB_PATH

with sqlite3.connect(STATE_DB_PATH) as conn:
    for row in conn.execute(
        "SELECT run_id, entity, status, rows_in, rows_out FROM runs ORDER BY started_at"
    ):
        print(row)