# Step 1 — Plan

## 1.1 Dataset pair (option 1: Bike share, Boston)

| # | Dataset | Source | Format | Scope used |
|---|---------|--------|--------|------------|
| 1 | **Bluebikes trip history** | <https://s3.amazonaws.com/hubway-data/index.html> | Monthly zipped CSV (Sep 2026 is published as a plain CSV) | Q3 2026: `202607-bluebikes-tripdata.zip`, `202608-bluebikes-tripdata.zip`, `202609-bluebikes-tripdata.csv` |
| 2 | **Bluebikes GBFS feed – `station_information.json`** | <https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json> (plus the companion `system_regions.json` from the same feed, used only to turn `region_id` into a municipality name) | Nested JSON | Snapshot taken 2026-12-12 |

**Join key between 1 and 2:** the trip file's `start_station_id` / `end_station_id`
(e.g. `A32046`) equals the GBFS field **`short_name`** (the GBFS `station_id` is an internal
UUID/long and does *not* match the trip file).

We chose the most recent *complete* calendar quarter (Q3 2026) so that the current GBFS
snapshot describes the stations riders actually used (fewer join failures than an older quarter).

## 1.2 Third dataset

| Field | Value |
|-------|-------|
| **Name** | NOAA NCEI *Global Historical Climatology Network – Daily* (GHCN-Daily), "daily-summaries" dataset |
| **Station** | `USW00014739` – Boston Logan International Airport, MA |
| **Source / access** | NCEI Access Data Service API (no key required): `https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=USW00014739&startDate=2026-07-01&endDate=2026-09-30&format=json&units=standard&includeStationName=true&includeStationLocation=1` |
| **Format** | JSON array, one object per day; values are strings (some left-padded with spaces); weather-type flags (`WT01`, `WT03`, ...) appear only on days they were observed |
| **Join key** | Calendar date: weather `DATE` (`YYYY-MM-DD`) = local calendar date of the trip's `started_at` (Dataset 1); station arrivals are counted on the date of `ended_at`. Daily departures/arrivals per station are then joined to GBFS on station code, so all three datasets meet in the curated tables. |
| **Units** | `units=standard` → °F, inches, mph |

## 1.3 Business questions (each needs all three datasets)

**BQ1 – Weather sensitivity of demand.**
*How much does wet or extreme weather reduce Bluebikes demand, and which municipalities lose
the most rides per dock on wet days compared with dry days?*

* Trips → departures per station per day (and member vs. casual mix).
* NOAA weather → classifies every day (dry / light rain / heavy rain; temperature band).
* GBFS → each station's dock **capacity** and **municipality** (`region_id` → region name), needed to
  normalize demand per dock and to roll stations up to municipalities.
* Method: every wet or hot day is compared with the *dry* (for heat: dry 65–89 °F) days of the **same
  month and day type** (weekday vs. weekend/holiday). Riding grows from July to September as students
  return, most wet days fall in September and every hot day in July or August, so a plain average per
  weather category would partly measure the month instead of the weather.

**BQ2 – Rebalancing / expansion priorities on peak days.**
*On good riding days (dry, high of 65–89 °F), which stations are under the most pressure —
highest turnover per dock and largest net imbalance between departures and arrivals relative to
capacity — and should be prioritized for rebalancing or dock expansion?*

* Trips → departures and arrivals per station per day.
* NOAA weather → identifies "good riding days".
* GBFS → capacity (per-dock normalization), station name, municipality, coordinates.

## 1.4 Initial pipeline configuration plan

```
 public sources                source systems (docker)          S3 on Floci (bronze)               Spark + Iceberg (Glue catalog)          serving
 ───────────────               ───────────────────────          ────────────────────               ─────────────────────────────          ───────
 hubway-data trip CSVs ──► PostgreSQL 16  (bluebikes.public.trips) ──► raw/bluebikes_trips/<date>/trips.csv.gz ─┐
 GBFS station_information ─► MongoDB 7 (gbfs.station_information) ──► raw/gbfs_station_information/<date>/*.jsonl ├─► silver (clean)  ─► gold (curated) ─► Athena saved queries
 GBFS system_regions ──────► MongoDB 7 (gbfs.system_regions) ───────► raw/gbfs_system_regions/<date>/*.jsonl      │   bluebikes_silver    bluebikes_gold
 NOAA daily summaries ─────► MongoDB 7 (noaa.daily_summaries) ──────► raw/noaa_daily_weather/<date>/*.jsonl ──────┘
```

| Concern | Plan |
|---------|------|
| Orchestration | `docker compose up` starts PostgreSQL, MongoDB and Floci, waits for their health checks, then a one-shot `pipeline` container runs Steps 2 → 7 in order (`run_pipeline.sh`). |
| AWS services | [Floci](https://github.com/floci-io/floci), the free local AWS emulator used in class, serves S3, the Glue Data Catalog, Athena and STS on `http://floci:4566`. No AWS account is needed. Floci's Athena runs the SQL in a DuckDB sidecar container (`floci-duck`). |
| Configuration | Environment variables in `docker-compose.yml`: `AWS_ENDPOINT_URL=http://floci:4566` (sends every boto3, Iceberg and S3A call to Floci), `AWS_ACCESS_KEY_ID=000000000000` (Floci reads a 12-digit key as the account ID), `S3_BUCKET`, `AWS_REGION`. Constants (study period, file list, table names) live in `pipeline/config.py`. |
| Source downloads | Downloaded once into `./data/downloads/` and cached (never re-requested if the file exists) so we do not spam the providers. Large trip files are git-ignored; the small GBFS/NOAA snapshots are committed so graders reproduce our exact numbers. Every file is checked against the SHA-256 of the copy our results come from (`pipeline/config.py`), so a re-published file is reported instead of silently changing the numbers. |
| Bronze layout | `s3://$S3_BUCKET/raw/<dataset>/<date_loaded>/<file>` + `_manifest.json` per dataset/day. Trips as gzip CSV (`COPY ... TO STDOUT`), Mongo collections as JSON Lines (Extended JSON, unmodified). |
| Idempotency | Deterministic object names; each run first deletes the `raw/<dataset>/<today>/` prefix, then rewrites it. Downstream jobs read only the latest `date_loaded`. Iceberg tables are rebuilt with `CREATE OR REPLACE`. Running twice on one day therefore never duplicates data. |
| Compute | PySpark 3.5 (local mode) with Apache Iceberg 1.10 (`format-version=2`, Parquet/Snappy so Athena can read it). |
| Catalog | Iceberg `GlueCatalog` → Glue databases `bluebikes_silver` (clean) and `bluebikes_gold` (curated); tables are registered in Glue automatically when written. |
| Serving | Six Athena **saved queries** (named queries) in the `primary` workgroup over `bluebikes_gold`; their results are saved to `results/athena/*.csv` and included in the report. (Floci stores saved queries but not views, so saved queries are used; the assignment allows either.) |
| Validation | Automated row-count reconciliation (source → raw → clean → curated), key null/uniqueness checks, and a three-record trace, all written to `docs/generated/`. |

### Pre-implementation data profiling (used to confirm suitability)

Profiled on 2026-12-12 with a throw-away script before building the pipeline; the pipeline
re-computes and documents every number in `docs/generated/`.

* Trips Q3 2026: 1,668,165 rows (530,297 / 582,663 / 555,205), identical 13-column headers,
  0 duplicate `ride_id`s, 87 trips that started on 2026-06-30 (inside the July file: Bluebikes files
  a trip under the month it *ended*; see [02_source_systems.md](02_source_systems.md)).
* GBFS snapshot: 596 stations, `short_name` unique, one code with trailing whitespace (`"T32007 "`,
  same in the trip file), one non-ASCII name, 42 stations without `region_id`; `system_regions`
  has 17 regions.
* Trip ↔ GBFS: after trim/upper-case, 95.0 % of trip starts and ends match a GBFS `short_name`;
  37 trip station codes are absent from the December snapshot.
* NOAA: 92 daily records for 2026-07-01 … 2026-09-30 (67 dry, 13 light-rain, 12 heavy-rain days;
  daily highs 58–101 °F).
