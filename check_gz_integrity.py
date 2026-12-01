import glob
import gzip

for f in glob.glob("data/bronze/**/*.jsonl.gz", recursive=True):
    try:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            count = sum(1 for _ in fh)
        print("OK ", count, f)
    except Exception as exc:
        print("BAD", f, type(exc).__name__, exc) # noqa: BLE001