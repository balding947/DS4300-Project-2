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
each with a health check; `floci` (the local AWS emulator for S3, Glue, Athena and STS, health check
built into its image) with its DuckDB sidecar `floci-duck`; and the one-shot `pipeline` container, which
starts only when PostgreSQL, MongoDB and Floci are healthy (`depends_on: condition: service_healthy`).
The pipeline runs [`run_pipeline.sh`](../run_pipeline.sh): preflight → Step 2 (create and **bootstrap
the source systems**) → Steps 3–7. Each step's duration is recorded in
[`docs/generated/pipeline_run_timings.csv`](generated/pipeline_run_timings.csv). Final run (run 2 below):
preflight 1 s, Step 2 20 s, Step 3 31 s, Step 4 167 s, Step 5 59 s, Step 6 41 s, Step 7 6 s, 5 min 25 s
in total.

## Verification status

What was actually executed:

| Run (2026-12-12, UTC) | Command | Result |
|---|---|---|
| 1 · 19:32–19:38 (incl. image build) | `docker compose up --build --exit-code-from pipeline` on **empty volumes** (no databases, empty Floci) with `docs/generated/` emptied | exit 0, 19/19 checks; Glue lists the 9 Iceberg tables; the 5 saved queries were created and run |
| 2 · 19:39–19:45 | same command, same volumes (same-day re-run) | exit 0, identical counts and query results; every bronze prefix had its 2 objects replaced; the 5 saved queries were updated in place (same ids). This run produced the files in `docs/generated/` and `results/athena/` |

**Checked after the runs:**

* **Floci's state**, read back through the AWS APIs: 5 saved queries (each name once), exactly 2
  objects in every `raw/` prefix, 6 silver and 3 gold tables in Glue, one bucket.
* **Same numbers as before the switch to Floci.** The Step 2–6 evidence of both runs is identical to
  our earlier test runs apart from timestamps, the bucket name and MongoDB ObjectIds. Step 3 differs
  only in "objects replaced" (0 on empty volumes) and in the JSON Lines MD5s (new ObjectIds).
* **Two engines agree.** The Athena results (DuckDB inside Floci) equal, cell by cell for all five
  queries, the results Spark SQL computed from the same gold tables in the earlier test runs.

**What this does not show.** Floci answers the same S3, Glue, Athena and STS API calls as AWS, so these
runs show that the code is correct. They say nothing about speed or cost on real AWS, and Floci's
Athena runs DuckDB rather than Trino. Real AWS was not used. The code only uses standard AWS APIs, so
it should need nothing more than real credentials and no `AWS_ENDPOINT_URL`, but that is untested.

**History.** Before Floci, the pipeline was tested four times with a local S3-compatible server
(SeaweedFS) and Spark SQL standing in for Athena. That test mode was removed once Floci provided S3,
Glue and Athena together.

**Downloads.** The trip files and the GBFS snapshot were cached from the profiling step, so their
download URLs were checked separately (HTTP 200; the trip files' sizes equal the cached files:
21,350,439, 22,461,227 and 132,839,377 bytes). The pipeline's own download code ran when it fetched the
NOAA file in an earlier test run. A fresh clone downloads the trip files on its first run.
