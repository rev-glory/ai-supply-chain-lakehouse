import gzip
import json
import sys
from collections import Counter
from pathlib import Path

BRONZE = Path("data/bronze")
run_filter = set(sys.argv[1:])  # optional: pass run IDs to restrict the count

counts = Counter()
for path in BRONZE.rglob("*.jsonl.gz"):
    table = path.relative_to(BRONZE).parts[0]
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            if run_filter and row["_run_id"] not in run_filter:
                continue
            counts[(table, row["_source"])] += 1

for (table, source), n in sorted(counts.items()):
    print(f"{table:30} {source:15} {n}")