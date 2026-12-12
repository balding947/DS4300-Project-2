"""Step 3 - Extract each dataset from its source system and load it, untransformed, into the
bronze layer:  s3://$S3_BUCKET/raw/<dataset>/<date_loaded>/

* PostgreSQL trips  -> COPY (SELECT * FROM public.trips) TO STDOUT (CSV + header) -> gzip
* MongoDB documents -> one MongoDB Extended JSON document per line (JSON Lines)

Every load writes a `_manifest.json` (source system, extract time, file names, row counts) next to
the data, confirms the rows now in S3 equal the Step 2 baseline, and is idempotent: the
raw/<dataset>/<date_loaded>/ prefix is emptied first and files have fixed names, so running the
step twice on the same day replaces the day's files instead of duplicating them.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
import tempfile
from pathlib import Path

from bson import json_util

from pipeline import config
from pipeline.common import (
    delete_prefix, ensure_bucket, list_keys, log, md_table, mongo_client, pg_connect, raw_prefix,
    read_json, run_header, s3_client, utc_now_iso, write_json, write_markdown,
)

JSON_OPTS = json_util.JSONOptions(json_mode=json_util.JSONMode.RELAXED)


# ------------------------------------------------------------------------------ extractors
def extract_trips(out_path: Path) -> tuple[int, int, str]:
    """Stream the table out of PostgreSQL exactly as stored. Returns (rows, source_count, query)."""
    query = "COPY (SELECT * FROM public.trips) TO STDOUT WITH (FORMAT csv, HEADER true)"
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM public.trips")
        source_count = cur.fetchone()[0]
        # mtime=0 -> byte-identical output for identical data (makes re-runs comparable)
        with open(out_path, "wb") as raw_fh, gzip.GzipFile(fileobj=raw_fh, mode="wb", mtime=0) as gz:
            with cur.copy(query) as copy:
                for block in copy:
                    gz.write(block)
        rows = cur.rowcount
    return rows, source_count, query


def extract_collection(db: str, coll: str, out_path: Path) -> tuple[int, int, str]:
    """Dump every document (including MongoDB's _id) as one JSON object per line."""
    client = mongo_client()
    collection = client[db][coll]
    source_count = collection.count_documents({})
    rows = 0
    with open(out_path, "w", encoding="utf-8", newline="\n") as fh:
        for doc in collection.find({}).sort("_id", 1):
            fh.write(json_util.dumps(doc, json_options=JSON_OPTS, ensure_ascii=False) + "\n")
            rows += 1
    client.close()
    return rows, source_count, f"db.{coll}.find({{}}).sort({{_id: 1}})  [database {db}]"


# ------------------------------------------------------------------------------ helpers
def md5_of(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def count_rows_in_s3(s3, key: str) -> int:
    """Re-read the object that is now in S3 and count its data rows (proves what landed)."""
    body = s3.get_object(Bucket=config.S3_BUCKET, Key=key)["Body"]
    if key.endswith(".csv.gz"):
        # parse as CSV (robust to quoted newlines); minus the header row
        with gzip.open(body, "rt", encoding="utf-8", newline="") as fh:
            return sum(1 for _ in csv.reader(fh)) - 1
    # JSON Lines: exactly one document per line
    return sum(chunk.count(b"\n") for chunk in body.iter_chunks(1 << 20))


# ------------------------------------------------------------------------------ main
def load_dataset(s3, name: str, spec: dict, baseline: dict, workdir: Path) -> dict:
    prefix = raw_prefix(name, config.LOAD_DATE)
    local = workdir / spec["file"]

    started = utc_now_iso()
    if name == "bluebikes_trips":
        rows, source_count, query = extract_trips(local)
    else:
        rows, source_count, query = extract_collection(spec["db"], spec["collection"], local)
    finished = utc_now_iso()

    # idempotency: clear today's prefix, then write files with fixed names
    replaced = delete_prefix(s3, prefix)
    key = prefix + spec["file"]
    s3.upload_file(str(local), config.S3_BUCKET, key)
    rows_in_s3 = count_rows_in_s3(s3, key)
    baseline_count = baseline["datasets"][name]["count"]

    manifest = {
        "dataset": name,
        "source_system": spec["system"],
        "source_object": spec["location"],
        "extract_query": query,
        "transformation_applied": "none (values exported exactly as stored in the source system)",
        "extract_started_at_utc": started,
        "extract_finished_at_utc": finished,
        "date_loaded": config.LOAD_DATE,
        "s3_prefix": f"s3://{config.S3_BUCKET}/{prefix}",
        "files": [{
            "file_name": spec["file"], "s3_key": key, "format": spec["format"],
            "bytes": local.stat().st_size, "md5": md5_of(local), "rows": rows_in_s3,
        }],
        "row_count_step2_baseline": baseline_count,
        "row_count_in_source_at_extract": source_count,
        "row_count_extracted": rows,
        "row_count_in_s3": rows_in_s3,
        "counts_match_baseline": rows_in_s3 == baseline_count == source_count == rows,
        "objects_replaced_in_prefix": replaced,
    }
    s3.put_object(Bucket=config.S3_BUCKET, Key=prefix + "_manifest.json",
                  Body=json.dumps(manifest, indent=2).encode("utf-8"), ContentType="application/json")
    write_json(f"manifests/{name}.json", manifest)
    status = "OK" if manifest["counts_match_baseline"] else "MISMATCH"
    log(f"{name:26s} {rows_in_s3:>10,} rows -> s3://{config.S3_BUCKET}/{key}  [{status}, replaced {replaced} old objects]")
    return manifest


def main() -> None:
    config.check_storage_config()
    s3 = s3_client()
    ensure_bucket(s3)
    baseline = read_json("step2_baseline_counts.json")

    manifests = []
    with tempfile.TemporaryDirectory() as tmp:
        for name, spec in config.DATASETS.items():
            manifests.append(load_dataset(s3, name, spec, baseline, Path(tmp)))

    objects_today = {m["dataset"]: len(list_keys(s3, raw_prefix(m["dataset"], config.LOAD_DATE))) for m in manifests}
    rows = [[m["dataset"], m["source_system"], m["row_count_step2_baseline"], m["row_count_in_source_at_extract"],
             m["row_count_in_s3"], "yes" if m["counts_match_baseline"] else "NO", m["files"][0]["s3_key"],
             m["objects_replaced_in_prefix"], objects_today[m["dataset"]]] for m in manifests]
    md = (
        run_header("Step 3 - Extract & load to the bronze layer")
        + f"\nLoad date: **{config.LOAD_DATE}**. Full manifests: `docs/generated/manifests/` "
          "and `_manifest.json` beside each file in S3.\n\n"
        + md_table(["dataset", "source system", "Step 2 baseline", "in source at extract", "rows in S3",
                    "counts match", "S3 key", "old objects replaced", "objects in prefix now"], rows)
        + "\n\n*Idempotency:* each run deletes `raw/<dataset>/<date_loaded>/` before writing fixed file "
          "names, so `objects in prefix now` is always 2 (data file + manifest) no matter how many times "
          "the step runs that day; `old objects replaced` > 0 shows a same-day re-run overwrote rather "
          "than appended.\n"
    )
    write_markdown("step3_extract_load.md", md)
    write_json("step3_extract_load.json", {"load_date": config.LOAD_DATE, "manifests": manifests,
                                           "objects_in_prefix": objects_today})
    if not all(m["counts_match_baseline"] for m in manifests):
        raise SystemExit("Row counts in S3 do not match the Step 2 baseline - see step3_extract_load.md")
    log("step 3 complete")


if __name__ == "__main__":
    main()
