# DS4300 Project 2 — Bluebikes ELT Pipeline

An end-to-end, containerized **ELT** pipeline for Boston's Bluebikes bike-share system.
Three public datasets are bootstrapped into source databases, extracted untouched into an S3
**bronze** layer, cleaned with **Spark** into **Apache Iceberg** silver tables, integrated into curated
gold tables registered in the **AWS Glue Data Catalog**, and served through **Amazon Athena** views.
One `docker compose up` runs everything.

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

The final report (slide deck) is in [`report/`](report/) and the business answers in
[docs/07_serving.md](docs/07_serving.md).

## Architecture

```
 public sources ─► source systems (docker) ─► S3 bronze ─────────────► Spark: silver (Iceberg) ─► Spark: gold (Iceberg) ─► Athena views
 trip CSVs        PostgreSQL 16 public.trips   raw/bluebikes_trips/<date>/trips.csv.gz          bluebikes_silver.*        bluebikes_gold.*        bluebikes_gold.v_*
 GBFS JSON        MongoDB 7 gbfs.*             raw/gbfs_station_information/<date>/*.jsonl      (typed, flattened,        (joined, curated,       (5 views)
                                               raw/gbfs_system_regions/<date>/*.jsonl            keys normalized,          registered in the
 NOAA JSON        MongoDB 7 noaa.*             raw/noaa_daily_weather/<date>/*.jsonl             de-duplicated)            Glue Data Catalog)
                                               + _manifest.json per dataset/day
```

`docker compose up` → PostgreSQL + MongoDB become healthy → the one-shot `pipeline` container runs
[`run_pipeline.sh`](run_pipeline.sh): preflight → Step 2 bootstrap → Step 3 extract/load → Step 4 clean →
Step 5 integrate → Step 6 validate → Step 7 serve. Every step writes its evidence to
[`docs/generated/`](docs/generated/).

## How to run

Requirements: Docker Desktop (≈ 6 GB RAM for Docker), internet access on the first run.

### Graded run — AWS (S3 + Glue Data Catalog + Athena)

1. Copy the environment template and fill it in:
   ```bash
   cp .env.example .env
   ```
   * `S3_BUCKET` – a globally unique bucket name (created automatically if it does not exist)
   * `AWS_REGION` – e.g. `us-east-1`
   * `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary AWS Academy/SSO credentials,
     `AWS_SESSION_TOKEN`. The identity needs S3, Glue and Athena permissions.
2. Run everything:
   ```bash
   docker compose up --build
   ```
   (`docker compose up --build --exit-code-from pipeline` stops the databases when the pipeline ends and
   returns its exit code.) The pipeline steps took 3 min 23 s in our offline run once the image was built;
   AWS mode adds the S3 uploads and Athena queries. The first run also downloads ≈ 180 MB of trip files
   once into `data/downloads/`.
3. Results: Athena query results in `results/athena/`, evidence in `docs/generated/` (including
   `pipeline_run_timings.csv`, the duration of every step).
4. Rebuild the slide deck from the new results: `python report/build_report.py`
   (needs `pip install -r report/requirements.txt`; LibreOffice for the PDF export).

### Offline test run — no AWS account needed

```bash
docker compose -f docker-compose.yml -f docker-compose.local.yml up --build --exit-code-from pipeline
```

Same pipeline, but S3 → a local S3-compatible store (SeaweedFS), Glue → an Iceberg Hadoop catalog, and
the Athena view SQL is executed with Spark SQL (results in `results/spark_local/`, labeled as such).

### Useful commands

```bash
docker compose run --rm pipeline python -m pipeline.step4_clean       # re-run one step
docker exec -it bluebikes-postgres psql -U bluebikes -c "SELECT COUNT(*) FROM trips;"
docker exec -it bluebikes-mongo mongosh --quiet --eval "db.getSiblingDB('gbfs').station_information.countDocuments()"
docker compose down -v                                                # remove containers and volumes
```

## Repository layout

```
docker-compose.yml          source systems + pipeline (AWS mode)
docker-compose.local.yml    override for the offline test mode
Dockerfile                  Python 3.11 + Java 17 + PySpark 3.5.10 + Iceberg 1.10.2 + S3/Glue connectors
run_pipeline.sh             runs preflight and Steps 2-7 in order
pipeline/
  config.py                 all settings (env-driven) and constants (study period, files, table names)
  common.py, spark_utils.py shared helpers (S3, connections, Spark session, key normalization)
  preflight.py              configuration / credential / bucket check
  step2_bootstrap_sources.py   download (cached) + load PostgreSQL & MongoDB + baseline counts
  step3_extract_load.py        source -> S3 raw/<dataset>/<date_loaded>/ + manifests (idempotent)
  step4_clean.py               Spark: explicit types, flatten/explode, normalize keys, de-dup -> silver Iceberg
  step5_integrate.py           Spark: joins, join-failure analysis, gold Iceberg tables
  step6_validate.py            counts raw->clean->curated, key checks, record traces
  step7_serve.py               Glue inventory + Athena views & queries (Spark SQL in offline mode)
  sql/                         the five Athena view definitions
docs/                       step-by-step documentation (01-07) + generated evidence
results/                    query results (athena/ or spark_local/)
report/                     slide-deck generator, PPTX and PDF
data/downloads/             cached source files (trip files are git-ignored and re-downloaded)
```

## Checklist → evidence

| Step | Requirement | Where it is satisfied |
|---|---|---|
| 1 | Dataset pair chosen | Option 1, Bluebikes — [docs/01_plan.md](docs/01_plan.md) §1.1 |
| 1 | Third public dataset that joins | NOAA GHCN-Daily (Boston Logan) — §1.2 |
| 1 | Third dataset source, name, join key | §1.2 table |
| 1 | Two business questions needing all three datasets | §1.3 |
| 1 | Initial pipeline configuration plan | §1.4 |
| 2 | Provided datasets in appropriate source systems + reason | PostgreSQL (trips), MongoDB (GBFS) — [docs/02_source_systems.md](docs/02_source_systems.md), [step2](pipeline/step2_bootstrap_sources.py) |
| 2 | Third dataset in appropriate source system + reason | MongoDB `noaa.daily_summaries` — docs/02 |
| 2 | Baseline row/document counts | [docs/generated/step2_baseline_counts.md](docs/generated/step2_baseline_counts.md) |
| 3 | Repeatable Python extract, no transformation | [step3_extract_load.py](pipeline/step3_extract_load.py) — [docs/03_bronze.md](docs/03_bronze.md) |
| 3 | S3 `raw/<dataset>/<date_loaded>/`, appropriate format | gzip CSV / JSON Lines — docs/03 |
| 3 | Manifest per dataset (system, extract time, files, rows) | `_manifest.json` in S3 + [docs/generated/manifests/](docs/generated/manifests/) |
| 3 | Loaded counts match Step 2 | [docs/generated/step3_extract_load.md](docs/generated/step3_extract_load.md) |
| 3 | Safe to run twice on the same day | prefix cleared + fixed file names; re-run test in docs/03 |
| 4 | Read raw files in S3 with Spark | [step4_clean.py](pipeline/step4_clean.py) (`s3a://`) — [docs/04_cleaning.md](docs/04_cleaning.md) |
| 4 | Explicit types for all attributes | explicit schemas + casts; cast failures counted |
| 4 | Flatten nested JSON, explode arrays to child tables | `rental_uris` → columns; `rental_methods`, `eightd_station_services` → child tables |
| 4 | Normalize join keys | `normalize_key()` (diacritics, whitespace, case; strings keep leading zeros) |
| 4 | Duplicates removed/flagged with counts | [docs/generated/step4_cleaning_report.md](docs/generated/step4_cleaning_report.md) |
| 4 | Cleaned datasets as Iceberg tables | `bluebikes_silver`: trips, stations, station_rental_methods, station_eightd_services, regions, weather_daily |
| 5 | Join the three datasets on normalized keys | [step5_integrate.py](pipeline/step5_integrate.py) — [docs/05_integration.md](docs/05_integration.md) |
| 5 | Join failures on each side + hypotheses | [docs/generated/step5_integration_report.md](docs/generated/step5_integration_report.md) + docs/05 |
| 5 | Curated Iceberg tables answering the BQs | `bluebikes_gold`: trips_enriched, station_day_weather, daily_weather_ridership |
| 5 | What one row of each table means | docs/05 |
| 6 | Row counts raw → clean → curated, differences explained | [docs/generated/step6_validation_report.md](docs/generated/step6_validation_report.md) — [docs/06_validation.md](docs/06_validation.md) |
| 6 | Curated join keys not null / unique where expected | step6 report §2 |
| 6 | By-hand trace of three records | [docs/06_validation.md](docs/06_validation.md) + [step6_record_traces.md](docs/generated/step6_record_traces.md) |
| 6 | Whole pipeline incl. source bootstrap in `docker compose up` | [docker-compose.yml](docker-compose.yml), [run_pipeline.sh](run_pipeline.sh) |
| 7 | Curated tables registered in Glue Data Catalog | Iceberg `GlueCatalog`; inventory in `docs/generated/step7_query_results.md` — [docs/07_serving.md](docs/07_serving.md) |
| 7 | ≥ 3 Athena views / saved queries | 5 views in [pipeline/sql/](pipeline/sql/) |
| 7 | Query results in the final report | [report/](report/) slide deck |
| 7 | Business questions answered from the views | docs/07 + slide deck |
| + | Don't spam sources; large data not in git but available | cached downloads; trip files fetched from the public bucket; small GBFS/NOAA snapshots committed |

## Verification status

* **Verified, offline mode:** four complete `docker compose up` runs on 2026-12-12 (the first on fresh
  volumes, the rest same-day re-runs), each exit code 0 with 19/19 validation checks passing and identical
  counts and query results. The evidence in `docs/generated/` and `results/spark_local/` comes from the
  final run.
* **Not yet run, AWS mode:** the S3 + Glue Data Catalog + Athena path is implemented but untested, because no
  AWS credentials were available. Run it as described in [How to run](#how-to-run), then rebuild the deck.

Details (commands, times, what each mode substitutes):
[docs/06_validation.md](docs/06_validation.md#verification-status).
