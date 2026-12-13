"""Step 2 - Set up and bootstrap the source systems.

1. Download each public source file once into data/downloads (cached: an existing file is never
   requested again, so re-running the pipeline does not spam the data providers) and check its
   SHA-256 against the files the documented results come from.
2. Load the Bluebikes trip CSVs into PostgreSQL (fixed 13-column tabular data -> relational table).
3. Load the GBFS JSON feeds and the NOAA daily-weather JSON into MongoDB (JSON documents ->
   document store; nested objects, arrays and optional fields are kept exactly as published).
4. Record row / document counts as the baseline that Steps 3 and 6 reconcile against.

Re-running is safe: the trips table and the collections are dropped and reloaded from the same
files, so the source systems always end up in the same state.
"""
from __future__ import annotations

import hashlib
import json
import zipfile
from datetime import datetime, timezone

import requests

from pipeline import config
from pipeline.common import (
    log, md_table, mongo_client, pg_connect, run_header, utc_now_iso, write_json, write_markdown,
)


def sha256_of(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_reference(item: dict) -> dict:
    """Compare a downloaded file with the SHA-256 of the copy the documented results come from."""
    ref = config.SOURCE_SHA256.get(item["file"])
    item["sha256"] = sha256_of(config.DOWNLOAD_DIR / item["file"])
    item["matches_reference"] = None if ref is None else item["sha256"] == ref
    if item["matches_reference"] is False:
        log(f"WARNING    {item['file']} differs from the reference copy (SHA-256 {item['sha256'][:12]}... "
            f"expected {ref[:12]}...): the source was re-published, so counts will differ from docs/")
    return item

TRIPS_DDL = """
DROP TABLE IF EXISTS public.trips;
CREATE TABLE public.trips (
    ride_id            VARCHAR(32),
    rideable_type      VARCHAR(32),
    started_at         TIMESTAMP,          -- local Boston wall-clock time, as published
    ended_at           TIMESTAMP,
    start_station_name TEXT,
    start_station_id   VARCHAR(32),
    end_station_name   TEXT,
    end_station_id     VARCHAR(32),
    start_lat          DOUBLE PRECISION,
    start_lng          DOUBLE PRECISION,
    end_lat            DOUBLE PRECISION,
    end_lng            DOUBLE PRECISION,
    member_casual      VARCHAR(16)
);
COMMENT ON TABLE public.trips IS 'Bluebikes trip history Q3 2026 loaded unchanged from the published monthly CSV files';
"""


# ------------------------------------------------------------------------------ downloads
def download(url: str, file_name: str) -> dict:
    dest = config.DOWNLOAD_DIR / file_name
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        log(f"cached     {file_name} ({dest.stat().st_size / 1e6:.1f} MB) - not requested again")
        return {"file": file_name, "url": url, "status": "cached", "bytes": dest.stat().st_size}
    log(f"download   {url}")
    tmp = dest.with_name(dest.name + ".part")
    with requests.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with open(tmp, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
    tmp.replace(dest)
    return {"file": file_name, "url": url, "status": "downloaded", "bytes": dest.stat().st_size}


def download_all() -> list[dict]:
    items = [(config.TRIP_BASE_URL + f, f) for f in config.TRIP_FILES]
    items += [
        (config.GBFS_STATION_INFO_URL, config.GBFS_STATION_INFO_FILE),
        (config.GBFS_REGIONS_URL, config.GBFS_REGIONS_FILE),
        (config.NOAA_URL, config.NOAA_FILE),
    ]
    return [check_reference(download(url, name)) for url, name in items]


# ------------------------------------------------------------------------------ PostgreSQL
def open_trip_csv(file_name: str):
    """Binary stream of the CSV inside a monthly file (zip or plain csv)."""
    path = config.DOWNLOAD_DIR / file_name
    if path.suffix.lower() == ".zip":
        archive = zipfile.ZipFile(path)
        # skip macOS resource-fork entries such as __MACOSX/._202607-bluebikes-tripdata.csv
        members = [n for n in archive.namelist()
                   if n.lower().endswith(".csv") and not n.startswith("__MACOSX/")]
        if len(members) != 1:
            raise SystemExit(f"{file_name}: expected exactly one CSV inside, found {members}")
        return archive.open(members[0]), members[0]
    return open(path, "rb"), path.name


MONTHS_SQL = ("SELECT to_char(started_at, 'YYYY-MM'), to_char(ended_at, 'YYYY-MM'), COUNT(*) "
              "FROM public.trips GROUP BY 1, 2")


def filing_rule(cells: dict) -> str:
    """How Bluebikes cut one monthly file, from its rows per (start month, end month)."""
    starts, ends = {s for s, _ in cells}, {e for _, e in cells}
    if len(starts) == 1 and len(ends) == 1:
        return "one month; no trip crosses a month boundary"
    if len(ends) == 1:
        return f"by end month: every trip ended in {next(iter(ends))}"
    if len(starts) == 1:
        return f"by start month: every trip started in {next(iter(starts))}"
    return "mixed start and end months"


def load_trips() -> dict:
    cols = ", ".join(config.TRIP_COLUMNS)
    per_file = []
    seen: dict = {}
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(TRIPS_DDL)
        for file_name in config.TRIP_FILES:
            stream, member = open_trip_csv(file_name)
            # HEADER MATCH makes PostgreSQL verify the CSV header equals our column list,
            # so a schema change in a future Bluebikes file fails loudly instead of loading garbage.
            sql = f"COPY public.trips ({cols}) FROM STDIN WITH (FORMAT csv, HEADER MATCH)"
            with stream, cur.copy(sql) as copy:
                while chunk := stream.read(1 << 20):
                    copy.write(chunk)
            rows = cur.rowcount
            # The rows this file added per (start month, end month): the table's breakdown now minus before.
            # It shows how Bluebikes cut the file, which decides which trips sit at the study period's edges.
            cur.execute(MONTHS_SQL)
            now = {(s, e): n for s, e, n in cur.fetchall()}
            added = {k: n - seen.get(k, 0) for k, n in sorted(now.items()) if n != seen.get(k, 0)}
            seen = now
            per_file.append({"file": file_name, "csv_member": member, "rows_loaded": rows,
                             "filed": filing_rule(added),
                             "rows_by_start_and_end_month": [{"start_month": s, "end_month": e, "rows": n}
                                                             for (s, e), n in added.items()]})
            log(f"postgres   {file_name}: {rows:,} rows ({per_file[-1]['filed']})")
        cur.execute("SELECT COUNT(*) FROM public.trips")
        total = cur.fetchone()[0]
        cur.execute("SELECT version()")
        version = cur.fetchone()[0].split(",")[0]
        conn.commit()
    months = [{"start_month": s, "end_month": e, "rows": n} for (s, e), n in sorted(seen.items())]
    return {"table": "bluebikes.public.trips", "rows": total, "per_file": per_file, "server": version,
            "rows_by_start_and_end_month": months}


# ------------------------------------------------------------------------------ MongoDB
def read_download(file_name: str):
    return json.loads((config.DOWNLOAD_DIR / file_name).read_text(encoding="utf-8"))


def replace_collection(client, db: str, coll: str, docs: list[dict]) -> int:
    collection = client[db][coll]
    collection.drop()
    if docs:
        collection.insert_many(docs)
    return collection.count_documents({})


def load_mongo() -> dict:
    stations_feed = read_download(config.GBFS_STATION_INFO_FILE)
    regions_feed = read_download(config.GBFS_REGIONS_FILE)
    weather = read_download(config.NOAA_FILE)

    client = mongo_client()
    out = {"server": f"MongoDB {client.server_info()['version']}"}
    # GBFS: one document per station / region, stored exactly as published (nested + arrays kept)
    n = replace_collection(client, "gbfs", "station_information", stations_feed["data"]["stations"])
    out["gbfs.station_information"] = {
        "documents": n,
        "feed_last_updated_epoch": stations_feed.get("last_updated"),
        "feed_last_updated_utc": datetime.fromtimestamp(stations_feed["last_updated"], timezone.utc).isoformat(),
        "feed_version": stations_feed.get("version"),
    }
    n = replace_collection(client, "gbfs", "system_regions", regions_feed["data"]["regions"])
    out["gbfs.system_regions"] = {"documents": n, "feed_last_updated_epoch": regions_feed.get("last_updated")}
    # NOAA: one document per day; optional fields (WT01, WT03, ...) only exist on some days
    n = replace_collection(client, "noaa", "daily_summaries", weather)
    dates = sorted(d["DATE"] for d in weather)
    out["noaa.daily_summaries"] = {"documents": n, "first_date": dates[0], "last_date": dates[-1]}
    for key, val in out.items():
        if isinstance(val, dict):
            log(f"mongodb    {key}: {val['documents']:,} documents")
    client.close()
    return out


# ------------------------------------------------------------------------------ main
def main() -> None:
    started = utc_now_iso()
    downloads = download_all()
    pg = load_trips()
    mongo = load_mongo()

    baseline = {
        "generated_at": utc_now_iso(),
        "bootstrap_started_at": started,
        "downloads": downloads,
        "datasets": {
            "bluebikes_trips": {"source_system": pg["server"], "object": pg["table"],
                                "count": pg["rows"], "unit": "rows", "per_file": pg["per_file"],
                                "rows_by_start_and_end_month": pg["rows_by_start_and_end_month"]},
            "gbfs_station_information": {"source_system": mongo["server"], "object": "gbfs.station_information",
                                         "count": mongo["gbfs.station_information"]["documents"], "unit": "documents",
                                         "details": mongo["gbfs.station_information"]},
            "gbfs_system_regions": {"source_system": mongo["server"], "object": "gbfs.system_regions",
                                    "count": mongo["gbfs.system_regions"]["documents"], "unit": "documents",
                                    "details": mongo["gbfs.system_regions"]},
            "noaa_daily_weather": {"source_system": mongo["server"], "object": "noaa.daily_summaries",
                                   "count": mongo["noaa.daily_summaries"]["documents"], "unit": "documents",
                                   "details": mongo["noaa.daily_summaries"]},
        },
    }
    write_json("step2_baseline_counts.json", baseline)

    rows = [[name, d["source_system"], d["object"], d["count"], d["unit"]] for name, d in baseline["datasets"].items()]
    file_rows = [[p["file"], p["csv_member"], p["rows_loaded"], p["filed"]] for p in pg["per_file"]]
    month_rows = [[p["file"], m["start_month"], m["end_month"], m["rows"]]
                  for p in pg["per_file"] for m in p["rows_by_start_and_end_month"]]
    dl_rows = [[d["file"], d["status"], d["bytes"], d["sha256"],
                {True: "yes", False: "NO - re-published?", None: "no reference"}[d["matches_reference"]]]
               for d in downloads]
    gbfs = mongo["gbfs.station_information"]
    md = (
        run_header("Step 2 - Source-system baseline counts")
        + "\n## Baseline counts\n\n" + md_table(["dataset", "source system", "object", "count", "unit"], rows)
        + "\n\n## Trip rows loaded per published file\n\n"
        + md_table(["file", "CSV inside", "rows", "how the file is cut"], file_rows)
        + "\n\n## Trip rows per file by start month and end month\n\nEach Q3 file holds the trips that *ended* in "
          "its month, so the July file also holds trips that started on June 30. A trip that started on "
          f"{config.STUDY_END} and ended in October is in none of these files (Bluebikes cut its October file by "
          "start month; see docs/02_source_systems.md).\n\n"
        + md_table(["file", "start month", "end month", "rows"], month_rows)
        + f"\n\nGBFS snapshot `last_updated` = {gbfs['feed_last_updated_epoch']} "
          f"({gbfs['feed_last_updated_utc']}); NOAA dates {mongo['noaa.daily_summaries']['first_date']} .. "
          f"{mongo['noaa.daily_summaries']['last_date']}.\n"
        + "\n## Source downloads (cached in data/downloads)\n\n"
        + md_table(["file", "status", "bytes", "SHA-256", "same as the documented run's copy"], dl_rows)
    )
    write_markdown("step2_baseline_counts.md", md)
    log("step 2 complete")


if __name__ == "__main__":
    main()
