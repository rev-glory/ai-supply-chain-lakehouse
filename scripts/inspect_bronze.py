"""
Inspect Bronze data for models and datasets.

Read-only. For each entity, prints the Bronze envelope fields, the parsed
_payload fields, repo file status counts, and one sibling example.
Run from the project root: python -m scripts.inspect_bronze
"""

import glob
import gzip
import json
from collections import Counter, defaultdict

BRONZE_ROOT = "data/bronze"
SAMPLE_CHARS = 200  # truncate long values so output stays readable

# Each entity: envelope folder, repo files folder
ENTITIES = {
    "models": ("hf_models", "hf_models_repo_files"),
    "datasets": ("hf_datasets", "hf_datasets_repo_files"),
}

def read_rows(entity_dir):
    pattern = f"{BRONZE_ROOT}/{entity_dir}/**/*.jsonl.gz"
    rows = []
    for path in glob.glob(pattern, recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)
    return rows


def describe(records, title):
    """Print field presence, types, and a sample for each key in a list of dicts."""
    print(f"\n=== {title} ({len(records)} records) ===")
    if not records:
        print("No records found.")
        return

    presence = Counter()
    types = defaultdict(Counter)
    samples = {}

    for rec in records:
        for key, value in rec.items():
            presence[key] += 1
            types[key][type(value).__name__] += 1
            if value not in (None, "", [], {}) and key not in samples:
                samples[key] = value

    for key in sorted(presence):
        pct = 100 * presence[key] / len(records)
        type_str = ", ".join(f"{t}:{n}" for t, n in types[key].most_common())
        sample = repr(samples.get(key, ""))[:SAMPLE_CHARS]
        print(f"- {key}  present {pct:.0f}%  types [{type_str}]")
        print(f"    sample: {sample}")


def inspect_entity(label, envelope_dir, repo_files_dir):
    
    envelope_rows = read_rows(envelope_dir)
    file_rows = read_rows(repo_files_dir)

    describe(envelope_rows, f"{envelope_dir} envelope (Bronze columns)")
    describe(file_rows, f"{repo_files_dir} envelope (Bronze columns)")

    # Inner fields: the JSON inside _payload
    payloads = []
    bad = 0
    for row in envelope_rows:
        try:
            payloads.append(json.loads(row["_payload"]))
        except (KeyError, json.JSONDecodeError):
            bad += 1
    describe(payloads, f"{envelope_dir} _payload fields (parsed JSON)")
    print(f"\n{envelope_dir} rows with unparseable _payload: {bad}")

    print(f"\n=== {repo_files_dir}: filename and status counts ===")
    print(Counter((r.get("filename"), r.get("status")) for r in file_rows).most_common())

    with_siblings = [p for p in payloads if p.get("siblings")]
    if with_siblings:
        print(f"\n=== siblings for one {label[:-1]} (drives format flags) ===")
        print(f"id: {with_siblings[0].get('id')}")
        for s in with_siblings[0]["siblings"][:10]:
            print(f"  {s}")
    else:
        print(f"\nNo {label} payloads contain siblings.")

def main():
    for label, (envelope_dir, repo_files_dir) in ENTITIES.items():
        inspect_entity(label, envelope_dir, repo_files_dir)

if __name__ == "__main__":
    main()


# https://huggingface.co/api/models?sort=lastModified&direction=-1&expand[]=siblings