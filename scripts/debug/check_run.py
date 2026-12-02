# check_runs.py
import sqlite3

c = sqlite3.connect("data/state/state.db")
rows = c.execute(
    "select run_id, status, rows_in, rows_out from runs "
    "where entity = 'osv_pypi_advisories' order by started_at desc limit 3"
).fetchall()
print(rows)
