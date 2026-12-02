import sqlite3

c = sqlite3.connect("data/state/state.db")
print(c.execute(
    "select entity, last_modified from watermarks where entity in ('hf_models','hf_datasets','osv_pypi_advisories')"
).fetchall())