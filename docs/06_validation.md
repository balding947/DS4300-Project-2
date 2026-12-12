# Step 6 — Validation

Code: [`pipeline/step6_validate.py`](../pipeline/step6_validate.py), run automatically after Step 5; the
pipeline stops with an error if any check fails.
Evidence: [`docs/generated/step6_validation_report.md`](generated/step6_validation_report.md) and
[`docs/generated/step6_record_traces.md`](generated/step6_record_traces.md).

## 6.1 Row counts: source → raw → clean → curated

| Dataset | Source system | Raw (S3 manifest) | Raw read by Spark | Clean (silver) | Curated (gold) |
|---|---|---|---|---|---|
| Trips | 1,668,165 | 1,668,165 | 1,668,165 | 1,668,165 | `trips_enriched` 1,668,165 · Σ `daily.total_trips` 1,668,078 · Σ `station_day.departures` 1,584,319 |
| GBFS stations | 596 | 596 | 596 | 596 (+ 1,192 rows in `station_rental_methods`) | 585 distinct stations in `station_day_weather` |
| GBFS regions | 17 | 17 | 17 | 17 | 11 distinct `region_name` values in `station_day_weather` |
| NOAA weather | 92 | 92 | 92 | 92 | 92 rows in `daily_weather_ridership` |

Differences, explained:

* **Source → raw → clean: none.** No rows are lost on the way to silver; the trip de-duplication removed
  0 rows (Step 4).
* **Trips, curated.** `trips_enriched` keeps every trip (left joins). The daily table sums to 87 fewer
  trips (1,668,078): the 87 trips that started on 2026-06-30, before the study period, have no weather
  day. (Probable duplicates would also be excluded, but there were 0.) The station-day table sums to
  1,584,319 departures: only study-period trips whose start station exists in the GBFS snapshot can be
  counted per station (1,584,403 trips match a start station; 84 of them are among the 87 pre-quarter
  trips).
* **Stations, curated.** 585 = 596 − 11 GBFS stations that had no trip in Q3 (the station × day grid only
  includes stations that were used).
* **Regions, curated.** 11 names = the 10 regions that have stations used in Q3 + the label
  `Unassigned (no region_id)` for the 42 stations without a region; 7 region ids have no stations.
* **Weather, curated.** 92 = 92: one row per study day.

## 6.2 Join keys are not NULL and unique where expected

13 key checks, all **PASS** (full table in the
[step 6 report](generated/step6_validation_report.md#2-join-keys-not-null-and-unique-where-expected)):

| Table | Key | Rows | NULL keys | Duplicate keys |
|---|---|---|---|---|
| silver.trips | `ride_id` | 1,668,165 | 0 | 0 |
| silver.stations | `station_short_name` | 596 | 0 | 0 |
| silver.station_rental_methods | (`station_short_name`, `rental_method`) | 1,192 | 0 | 0 |
| silver.regions | `region_id` | 17 | 0 | 0 |
| silver.weather_daily | (`weather_station_id`, `weather_date`) | 92 | 0 | 0 |
| gold.trips_enriched | `ride_id` | 1,668,165 | 0 | 0 |
| gold.station_day_weather | (`station_id`, `trip_date`) | 53,820 | 0 | 0 |
| gold.daily_weather_ridership | `trip_date` | 92 | 0 | 0 |

Keys that are not unique by design are checked for NULLs only: `trips_enriched.trip_date` (every trip
has a date), `start_station_id` on every row where `start_station_matched`, `trip_date` on every row
where `weather_matched`, and the joined attributes (`capacity`, `region_name`, `precip_category`,
`tmax_f`) on the station-day and daily tables. All have 0 NULLs.

Six aggregate reconciliations also **PASS**, e.g. Σ `daily.total_trips` = trips that started in the
study period (1,668,078 = 1,668,078); Σ `station_day.departures` = study-period trips with a GBFS start
station (1,584,319 = 1,584,319); Σ `station_day.arrivals` = trips ending in the study period at a GBFS
station (1,582,030 = 1,582,030); station-day rows = 585 stations × 92 days (53,820).
**Overall: 19 of 19 checks pass.**

## 6.3 By-hand trace of three records

The step picks the three records automatically so the trace always exercises the hard parts: a GBFS
station whose raw code contains stray whitespace, a trip that started there on the wettest day that has
such a trip, and that day's weather. In this run that is station **`'T32007 '`** (Salem State
University, note the trailing space), trip **`8B7711B6F2C42E9F`**, and weather day **2026-09-27**
(1.50 in of rain). Every stage's record is printed in full in
[`step6_record_traces.md`](generated/step6_record_traces.md); here is the walk-through.

**Trip `8B7711B6F2C42E9F`.**

1. *Source (PostgreSQL `public.trips`)*: classic bike, casual rider, `started_at` 2026-09-27 17:00:30.957,
   `ended_at` 17:18:18.890, `start_station_id` = `'T32007 '` (with the space), `end_station_id` = `T32005`.
2. *Bronze (`raw/bluebikes_trips/2026-12-12/trips.csv.gz`)*: the same CSV line, values unchanged,
   including the trailing space inside `T32007 ,`.
3. *Silver (`bluebikes_silver.trips`)*: `start_station_id` normalized to `T32007`; `trip_date` 2026-09-27;
   `duration_minutes` 17.8 (17 min 47.9 s); not an outlier, inside the study period, not a duplicate.
4. *Gold (`bluebikes_gold.trips_enriched`)*: `start_station_matched` = true, so the GBFS join worked
   *because of* the normalization; `start_region` = `Unassigned (no region_id)`, `start_capacity` = 15;
   `weather_matched` = true with `prcp_in` 1.5 → `Heavy rain`, `tmax_f` 60 → `Cool (<65F)`, Sunday →
   `Weekend/Holiday`.

**Station `T32007`.**

1. *Source (MongoDB `gbfs.station_information`)*: `short_name` `"T32007 "`, `capacity` 15, no `region_id`,
   nested `rental_uris {android, ios}`, `rental_methods ["KEY", "CREDITCARD"]`,
   `eightd_station_services []`.
2. *Bronze (`station_information.jsonl`)*: the identical JSON document on one line.
3. *Silver*: `stations.station_short_name` = `T32007`; `rental_uris` flattened into `rental_uri_android` /
   `rental_uri_ios`; `rental_method_count` 2; two child rows in `station_rental_methods`
   (`CREDITCARD`, `KEY`).
4. *Gold (`station_day_weather`, 2026-09-27)*: 2 departures (both casual), 0 arrivals, `net_flow` −2,
   `turnover_per_dock` = (2 + 0) / 15 = 0.1333, with the day's weather attached.

**Weather day 2026-09-27.**

1. *Source (MongoDB `noaa.daily_summaries`)*: strings as published: `PRCP "1.50"`, `TMAX "60"`,
   `TMIN "56"`, `WDF2 "   40"` (space-padded), `WT01 "    1"` (fog flag present).
2. *Bronze (`daily_summaries.jsonl`)*: the identical document, padding included.
3. *Silver (`weather_daily`)*: trimmed and typed: `prcp_in` 1.5 (DOUBLE), `tmax_f` 60 (INT),
   `fastest_2min_wind_dir_deg` 40, `wt_fog` true.
4. *Gold (`daily_weather_ridership`)*: 2,693 trips that day (2,023 member, 670 casual; 1,227 e-bike,
   1,466 classic), 2,555 of them from GBFS stations; `Heavy rain`, `Cool (<65F)`, `Weekend/Holiday`.

**Checked by hand, outside the pipeline.** We recomputed the gold numbers above directly from the
downloaded source files with a few lines of Python (reading the CSVs and JSON, no Spark, no pipeline
code). The results match the pipeline exactly: 2,693 trips started on 2026-09-27, of which 2,023 member,
670 casual, 1,227 e-bike, 1,466 classic, and 2,555 from a station code in the GBFS snapshot; 2 trips
started at `T32007` that day and 0 ended there; the GBFS document has `short_name` `"T32007 "`,
capacity 15 and no `region_id`; NOAA has `PRCP` 1.50 and `TMAX` 60 with `WT01` present.

## 6.4 The whole pipeline runs in `docker compose up`

[`docker-compose.yml`](../docker-compose.yml) defines `postgres` (PostgreSQL 16) and `mongo` (MongoDB 7),
each with a health check, and the one-shot `pipeline` container, which starts only when both are
healthy (`depends_on: condition: service_healthy`). The pipeline runs
[`run_pipeline.sh`](../run_pipeline.sh): preflight → Step 2 (create and **bootstrap the source
systems**) → Steps 3–7. Each step's duration is recorded in
[`docs/generated/pipeline_run_timings.csv`](generated/pipeline_run_timings.csv). Final run, local mode:
preflight 1 s, Step 2 6 s, Step 3 17 s, Step 4 85 s, Step 5 45 s, Step 6 32 s, Step 7 17 s, 3 min 23 s
in total.

## Verification status

What was actually executed, and what was not:

| Run (all on 2026-12-12, UTC) | Command | Mode | Result |
|---|---|---|---|
| 1 · 09:26:59–09:30:14 | `docker compose -f docker-compose.yml -f docker-compose.local.yml up --build --exit-code-from pipeline` on **fresh volumes** (empty databases and S3), outputs cleared, NOAA file deleted so the pipeline downloaded it again | offline | exit 0, 19/19 checks |
| 2 · 09:31:04–09:34:23 | same command, same volumes (same-day re-run) | offline | exit 0, identical counts and query results; every bronze prefix had its 2 objects replaced |
| 3 · 09:37:28–09:40:50 | same, after rebuilding the image (logging and timing changes) | offline | exit 0, identical results |
| 4 · 09:52:51–09:56:13 | same, after the final code changes (text and spelling only) | offline | exit 0, identical results; this run produced the files in `docs/generated/` and `results/spark_local/` |

**Verified (offline mode).** Every step from source bootstrap to query results, end to end in Docker,
four times: the bronze layout, manifests and count checks, same-day idempotency, Spark reading `s3a://`,
Iceberg format-v2 tables written to S3-compatible storage, the gold tables, 19/19 validation checks,
and the five view definitions, executed with Spark SQL.

**Offline mode substitutes:**

* S3 → SeaweedFS 4.57, an S3-compatible server in a container (MinIO images are no longer available
  from Docker Hub)
* AWS Glue Data Catalog → an Iceberg Hadoop catalog on that storage
* Athena → Spark SQL, running the same `pipeline/sql/*.sql` view bodies, written in portable SQL

**Not yet executed: AWS mode** (real S3, Glue Data Catalog, Athena). This machine has no AWS credentials,
so the code paths for Glue registration (`GlueCatalog` + `S3FileIO`), Athena `CREATE OR REPLACE VIEW` and
query execution, and the STS credential check in the preflight are written but **untested**. To produce
the graded Athena results:

1. Copy `.env.example` to `.env` and set `S3_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY` (and `AWS_SESSION_TOKEN` for AWS Academy / temporary credentials).
2. `docker compose up --build --exit-code-from pipeline`
3. Check `docs/generated/step7_query_results.md` (it should say *Amazon Athena*) and `results/athena/`.
4. `python report/build_report.py` to rebuild the slide deck from the Athena results.

**Downloads.** The pipeline's download code ran in run 1 (NOAA file, byte-identical to the earlier copy).
The trip files and GBFS snapshot were already cached from the profiling step, so their download URLs
were checked separately (HTTP 200; the trip files' sizes equal the cached files: 21,350,439,
22,461,227 and 132,839,377 bytes). A fresh clone downloads the trip files on its first run.
