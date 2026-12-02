# check_state.py
import sqlite3

c = sqlite3.connect("data/state/state.db")
print(c.execute(
    "select run_id, status, rows_in, rows_out from runs "
    "where entity = 'osv_pypi_advisories' order by started_at desc limit 3"
).fetchall())
print(c.execute(
    "select entity, last_modified from watermarks where entity = 'osv_pypi_advisories'"
).fetchall())