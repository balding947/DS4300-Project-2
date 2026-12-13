# DS4300 Project 2 — Bluebikes ELT Pipeline

An end-to-end, containerized **ELT** pipeline for Boston's Bluebikes bike-share system.
Three public datasets are bootstrapped into source databases, extracted untouched into an S3
**bronze** layer, cleaned with **Spark** into **Apache Iceberg** silver tables, integrated into curated
gold tables registered in the **Glue Data Catalog**, and served through **Athena** saved queries.
S3, Glue and Athena run locally on **[Floci](https://github.com/floci-io/floci)**, the AWS emulator used
in class, so no AWS account is needed. One `docker compose up` runs everything.

| | |
|---|---|
| Dataset 1 | Bluebikes trip history, Q3 2026 (1,668,165 trips, monthly CSVs) |
| Dataset 2 | Bluebikes GBFS `station_information.json` (596 stations) + `system_regions.json` (17 regions) |
| Dataset 3 | NOAA GHCN-Daily weather, Boston Logan `USW00014739`, 2026-07-01 … 2026-09-30 (92 days) |
| Join keys | trip `start/end_station_id` = GBFS `short_name`; GBFS `region_id` = region `region_id`; trip local date = NOAA `DATE` |

**Business questions** (each needs all three datasets — details in [docs/01_plan.md](docs/01_plan.md)):

* **BQ1** – How much does wet or extreme weather reduce Bluebikes demand, and which municipalities lose the
  most rides per dock on wet days compared with dry days?
* **BQ2** – On good riding days (dry, high of 65–89 °F), which stations are under the most pressure —
  highest dock turnover and largest net imbalance between departures and arrivals — and should be
  prioritized for rebalancing or dock expansion?

The final report is [`report/DS4300_Project2_Bluebikes_ELT.pdf`](report/DS4300_Project2_Bluebikes_ELT.pdf)
(slide deck on the course template, PPTX alongside) and the business answers are in
[docs/07_serving.md](docs/07_serving.md).

## Architecture

```
 public sources ─► source systems (docker) ─► S3 bronze ─────────────► Spark: silver (Iceberg) ─► Spark: gold (Iceberg) ─► Athena saved queries
 trip CSVs        PostgreSQL 16 public.trips   raw/bluebikes_trips/<date>/trips.csv.gz          bluebikes_silver.*        bluebikes_gold.*        bq1_* / bq2_*
 GBFS JSON        MongoDB 7 gbfs.*             raw/gbfs_station_information/<date>/*.jsonl      (typed, flattened,        (joined, curated,       (6 queries, workgroup
                                               raw/gbfs_system_regions/<date>/*.jsonl            keys normalized,          registered in the        primary)
 NOAA JSON        MongoDB 7 noaa.*             raw/noaa_daily_weather/<date>/*.jsonl             de-duplicated)            Glue Data Catalog)
                                               + _manifest.json per dataset/day
                  └──────────── S3, Glue Data Catalog and Athena: Floci (local AWS emulator, http://floci:4566) ────────────┘
```

`docker compose up` → PostgreSQL, MongoDB and Floci become healthy → the one-shot `pipeline` container runs
[`run_pipeline.sh`](run_pipeline.sh): preflight → Step 2 bootstrap → Step 3 extract/load → Step 4 clean →
Step 5 integrate → Step 6 validate → Step 7 serve. Every step writes its evidence to
[`docs/generated/`](docs/generated/).

### AWS services on Floci

| Compose service | Role |
|---|---|
| `floci` (`floci/floci:2.6.0`) | S3, Glue Data Catalog, Athena and STS on port 4566; state kept in the `flocidata` volume |
| `floci-duck` (`floci/floci-duck:0.4.3`) | DuckDB engine that executes Floci's Athena queries, reading the Iceberg files from Floci's S3 |

The pipeline uses the normal AWS APIs (boto3, Iceberg's `GlueCatalog`, Spark's S3A connector). Compose sets
`AWS_ENDPOINT_URL=http://floci:4566`, `AWS_ACCESS_KEY_ID=000000000000` (Floci reads a 12-digit key as the
account ID) and the bucket `ds4300-bluebikes`; that endpoint is the only difference from real AWS. As the
class put it, an emulator shows that the code is correct, not that it is fast or cheap.

## Data access

**Shared data folder: not used.** Nothing has to be downloaded by hand. Step 2 fetches the three trip files
from the public Bluebikes bucket on the first run and caches them; the small GBFS and NOAA snapshots are
committed. Every source file lives in `data/downloads/`:

| File in `data/downloads/` | Size | How it gets there |
|---|---|---|
| `202607-bluebikes-tripdata.zip` | 21.4 MB | Step 2 downloads https://s3.amazonaws.com/hubway-data/202607-bluebikes-tripdata.zip (git-ignored) |
| `202608-bluebikes-tripdata.zip` | 22.5 MB | Step 2 downloads https://s3.amazonaws.com/hubway-data/202608-bluebikes-tripdata.zip (git-ignored) |
| `202609-bluebikes-tripdata.csv` | 132.8 MB | Step 2 downloads https://s3.amazonaws.com/hubway-data/202609-bluebikes-tripdata.csv (git-ignored) |
| `gbfs_station_information.json` | 345 KB | committed snapshot of https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json (2026-12-12) |
| `gbfs_system_regions.json` | 768 B | committed snapshot of https://gbfs.lyft.com/gbfs/1.1/bos/en/system_regions.json |
| `noaa_daily_summaries_USW00014739_2026-07-01_2026-09-30.json` | 27 KB | committed; from the NOAA NCEI Access Data Service (`dataset=daily-summaries`, station `USW00014739`) |

To download the trip files yourself instead (optional), save them under these names in `data/downloads/`:
Step 2 uses any file that is already there and does not request it again. Either way, Step 2 compares every
file with the SHA-256 of the copy our results come from (`SOURCE_SHA256` in `pipeline/config.py`) and warns
if Bluebikes has re-published it, because every count downstream would then change.

Bluebikes files each trip under the month it *ended*: the July file holds 87 trips that started on June 30
(kept as July 1 arrivals). The October file, however, is cut by *start* month, so the few trips that started
on September 30 and ended on October 1 are in no published file; see
[docs/02_source_systems.md](docs/02_source_systems.md#24-how-bluebikes-cuts-the-monthly-files-and-the-study-periods-edges).

## How to run

Requirements: Docker Desktop with about 8 GB of memory for Docker (the setting the runs were tested with)
and internet access on the first run. No AWS account, credentials or `.env` file.

```bash
docker compose up --build --exit-code-from pipeline
```

`--exit-code-from pipeline` stops the other containers when the pipeline ends and returns its exit code
(0 = every step and all 27 validation checks passed). The first run downloads ≈ 177 MB of trip files once
into `data/downloads/` and pulls the Floci images.

* Results: Athena query results in `results/athena/`, evidence in `docs/generated/` (including
  `pipeline_run_timings.csv`, the duration of every step).
* Rebuild the slide deck from the new results: `python report/build_report.py` fills the course template
  (`report/template/`) with them (needs `pip install -r report/requirements.txt`; LibreOffice for the PDF
  export).

### Useful commands

```bash
docker compose run --rm pipeline python -m pipeline.step4_clean       # re-run one step
docker compose up -d floci floci-duck                                 # start Floci alone to look around
aws --endpoint-url http://localhost:4566 s3 ls s3://ds4300-bluebikes/raw/ --recursive   # needs the AWS CLI
aws --endpoint-url http://localhost:4566 glue get-tables --database-name bluebikes_gold
docker exec -it bluebikes-postgres psql -U bluebikes -c "SELECT COUNT(*) FROM trips;"
docker exec -it bluebikes-mongo mongosh --quiet --eval "db.getSiblingDB('gbfs').station_information.countDocuments()"
docker compose down -v                                                # remove containers and volumes
```

For the `aws` commands, set `AWS_ACCESS_KEY_ID=000000000000`, `AWS_SECRET_ACCESS_KEY=test` and
`AWS_DEFAULT_REGION=us-east-1` first, so the CLI uses the same Floci account as the pipeline.

## Repository layout

```
docker-compose.yml          source systems + Floci (S3, Glue, Athena) + pipeline
Dockerfile                  Python 3.11 + Java 17 + PySpark 3.5.10 + Iceberg 1.10.2 + S3/Glue connectors
run_pipeline.sh             runs preflight and Steps 2-7 in order
pipeline/
  config.py                 all settings (env-driven) and constants (study period, files, table names)
  common.py, spark_utils.py shared helpers (AWS clients, connections, Spark session, key normalization)
  preflight.py              AWS endpoint / credential / bucket check
  step2_bootstrap_sources.py   download (cached) + load PostgreSQL & MongoDB + baseline counts
  step3_extract_load.py        source -> S3 raw/<dataset>/<date_loaded>/ + manifests (idempotent)
  step4_clean.py               Spark: explicit types, flatten/explode, normalize keys, de-dup -> silver Iceberg
  step5_integrate.py           Spark: joins, join-failure analysis, gold Iceberg tables
  step6_validate.py            counts raw->clean->curated, key checks, record traces
  step7_serve.py               Glue inventory + Athena saved queries and their results
  sql/                         the six saved Athena queries
docs/                       step-by-step documentation (01-07), the requirements audit (08) + generated evidence
results/athena/             saved-query results (CSV) and the stored SQL
report/                     the report deck (PDF, PPTX), its generator and the course template it fills
data/downloads/             cached source files (trip files are git-ignored and re-downloaded)
```

## Checklist → evidence

A full audit against the assignment, item by item, with the problems it found and how each was fixed:
[docs/08_requirements_audit.md](docs/08_requirements_audit.md).

| Step | Requirement | Where it is satisfied |
|---|---|---|
| 1 | Dataset pair chosen | Option 1, Bluebikes — [docs/01_plan.md](docs/01_plan.md) §1.1 |
| 1 | Third public dataset that joins | NOAA GHCN-Daily (Boston Logan) — §1.2 |
| 1 | Third dataset source, name, join key | §1.2 table |
| 1 | Two business questions needing all three datasets | §1.3 |
| 1 | Initial pipeline configuration plan | §1.4 |
| 2 | Provided datasets in appropriate source systems + reason | PostgreSQL (trips), MongoDB (GBFS) — [docs/02_source_systems.md](docs/02_source_systems.md), [step2](pipeline/step2_bootstrap_sources.py) |
| 2 | Third dataset in appropriate source system + reason | MongoDB `noaa.daily_summaries` — docs/02 |
| 2 | Baseline row/document counts | [docs/generated/step2_baseline_counts.md](docs/generated/step2_baseline_counts.md) (also: how each monthly file is cut, SHA-256 of every source file) |
| 3 | Repeatable Python extract, no transformation | [step3_extract_load.py](pipeline/step3_extract_load.py) — [docs/03_bronze.md](docs/03_bronze.md) |
| 3 | S3 `raw/<dataset>/<date_loaded>/`, appropriate format | gzip CSV / JSON Lines — docs/03 |
| 3 | Manifest per dataset (system, extract time, files, rows) | `_manifest.json` in S3 + [docs/generated/manifests/](docs/generated/manifests/) |
| 3 | Loaded counts match Step 2 | [docs/generated/step3_extract_load.md](docs/generated/step3_extract_load.md) |
| 3 | Safe to run twice on the same day | prefix cleared + fixed file names; re-run test in docs/03 |
| 4 | Read raw files in S3 with Spark | [step4_clean.py](pipeline/step4_clean.py) (`s3a://`) — [docs/04_cleaning.md](docs/04_cleaning.md) |
| 4 | Explicit types for all attributes | explicit schemas + casts; cast failures counted |
| 4 | Flatten nested JSON, explode arrays to child tables | `rental_uris` → columns; `rental_methods`, `eightd_station_services` → child tables |
| 4 | Normalize join keys | `normalize_key()` (diacritics of every Latin letter, whitespace, case; strings keep leading zeros); missing station codes restored from the station name |
| 4 | Duplicates removed/flagged with counts | [docs/generated/step4_cleaning_report.md](docs/generated/step4_cleaning_report.md): key duplicates removed, probable and near duplicates flagged |
| 4 | Cleaned datasets as Iceberg tables | `bluebikes_silver`: trips, stations, station_rental_methods, station_eightd_services, regions, weather_daily |
| 5 | Join the three datasets on normalized keys | [step5_integrate.py](pipeline/step5_integrate.py) — [docs/05_integration.md](docs/05_integration.md) |
| 5 | Join failures on each side + hypotheses | [docs/generated/step5_integration_report.md](docs/generated/step5_integration_report.md) + docs/05 |
| 5 | Curated Iceberg tables answering the BQs | `bluebikes_gold`: trips_enriched, station_day_weather, daily_weather_ridership |
| 5 | What one row of each table means | docs/05 |
| 6 | Row counts raw → clean → curated, differences explained | [docs/generated/step6_validation_report.md](docs/generated/step6_validation_report.md) — [docs/06_validation.md](docs/06_validation.md) |
| 6 | Curated join keys not null / unique where expected | step6 report §2 (13 key checks) and §3 (9 reconciliations) |
| 6 | By-hand trace of three records | [docs/06_validation.md](docs/06_validation.md) + [step6_record_traces.md](docs/generated/step6_record_traces.md), with the traced numbers recounted from PostgreSQL in plain SQL |
| 6 | Whole pipeline incl. source bootstrap in `docker compose up` | [docker-compose.yml](docker-compose.yml), [run_pipeline.sh](run_pipeline.sh) |
| 7 | Curated tables registered in Glue Data Catalog | Iceberg `GlueCatalog` (Glue on Floci); inventory in `docs/generated/step7_query_results.md` — [docs/07_serving.md](docs/07_serving.md) |
| 7 | ≥ 3 Athena views / saved queries | 6 Athena saved queries (named queries) from [pipeline/sql/](pipeline/sql/) |
| 7 | Query results in the final report | [report/](report/) slide deck |
| 7 | Business questions answered from the queries | docs/07 + slide deck |
| + | Don't spam sources; large data not in git but available | cached downloads; trip files fetched from the public bucket; small GBFS/NOAA snapshots committed |
| + | Dockerized like the class setup | Docker Compose with Floci, the class's AWS emulator, for S3, Glue and Athena |

## Verification status

* **Clean environment, then a same-day re-run (2026-12-12).** With all project volumes removed, the
  pipeline image deleted and a fresh copy of the repository, `docker compose build --no-cache` and
  `docker compose up --exit-code-from pipeline` exited 0 with 27 of 27 validation checks passing. A
  second, plain `docker compose up` on the same volumes also exited 0 with byte-identical query results.
  It replaced each bronze prefix's 2 objects instead of adding to them and updated the 6 saved queries in
  place (same ids), so Floci held no duplicated objects, tables or saved queries. The evidence in
  `docs/generated/` and `results/athena/` comes from that second run. The same test on the code before the
  audit also passed, and it downloaded the trip files from the public Bluebikes bucket.
* **Cross-checked:** every saved query, run again with Spark SQL on the same gold tables, returns exactly
  Athena's (DuckDB's) result, cell by cell.
* **Not tested:** real AWS. Floci shows the code is correct, not how fast or cheap it would be on AWS.

Details (commands, times, checks): [docs/06_validation.md](docs/06_validation.md#verification-status);
what the audit found and changed: [docs/08_requirements_audit.md](docs/08_requirements_audit.md).
