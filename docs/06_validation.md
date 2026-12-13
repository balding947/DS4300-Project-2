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
  0 rows, and the 425 near duplicates are flagged, not removed (Step 4).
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
| gold.station_day_weather | (`station_id`, `trip_date`) | 52,886 | 0 | 0 |
| gold.daily_weather_ridership | `trip_date` | 92 | 0 | 0 |

Keys that are not unique by design are checked for NULLs only: `trips_enriched.trip_date` (every trip
has a date), `start_station_id` on every row where `start_station_matched`, `trip_date` on every row
where `weather_matched`, and the joined attributes (`capacity`, `region_name`, `precip_category`,
`first_active_date` on the station-day table; `precip_category`, `tmax_f`, `trip_month`,
`docks_in_service` on the daily table). All have 0 NULLs. The station-day check also requires
`capacity > 0` on every row, because every per-dock measure divides by it: 0 rows break it (GBFS lists
6 to 53 docks per station).

Nine aggregate reconciliations, each computing one quantity two independent ways, also **PASS**:

| Check | Left | Right |
|---|---|---|
| `trips_enriched` rows = silver trips that started or ended in the study period | 1,668,165 | 1,668,165 |
| Σ `daily.total_trips` = trips that started in the study period | 1,668,078 | 1,668,078 |
| Σ `station_day.departures` = study-period trips with a GBFS start station | 1,584,319 | 1,584,319 |
| Σ `station_day.arrivals` = trips that ended in the study period at a GBFS station | 1,582,251 | 1,582,251 |
| Σ `daily.trips_from_gbfs_stations` = Σ `station_day.departures` | 1,584,319 | 1,584,319 |
| `station_day` rows = Σ over stations of their days in service | 52,886 | 52,886 |
| `station_day` rows outside their station's service window | 0 | 0 |
| Σ `daily.docks_in_service` = Σ `station_day.capacity` | 930,931 | 930,931 |
| `daily` rows = days in the study period | 92 | 92 |

Unique (`station_id`, `trip_date`), no row outside a window and a row count equal to the windows' total
length together prove the station-day grid has no gaps and no duplicates.
**Overall: 27 of 27 checks pass** (13 key checks, 9 reconciliations, 5 source recounts, below).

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
   1,466 classic), 2,555 of them from GBFS stations; 581 stations with 10,225 docks in service that day,
   so 0.25 trips per dock; `Heavy rain`, `Cool (<65F)`, `Weekend/Holiday`.

**Recounted outside the pipeline, on every run.** Step 6 counts the traced gold numbers again straight
from the source system, with plain SQL on PostgreSQL `public.trips` and no Spark or pipeline code:
station codes compared with whitespace removed and upper-cased, a missing end code taken from the
station name by the same rule as Step 4, and probable duplicates subtracted (the gold tables exclude
them; there are none). A mismatch fails the pipeline like any other check. The SQL of each count is
printed in [`step6_record_traces.md`](generated/step6_record_traces.md) §4.

| Counted in PostgreSQL | Gold number | Source | Gold |
|---|---|---|---|
| trips that started at `T32007` on 2026-09-27 | `station_day_weather.departures` | 2 | 2 |
| trips that ended at `T32007` on 2026-09-27 | `station_day_weather.arrivals` | 0 | 0 |
| trips that started anywhere on 2026-09-27 | `daily_weather_ridership.total_trips` | 2,693 | 2,693 |
| trips that started at `T32007` in the study period | Σ `station_day_weather.departures` | 372 | 372 |
| trips that ended at `T32007` in the study period | Σ `station_day_weather.arrivals` | 436 | 436 |

(An earlier version of this section described a one-off recount with a Python script that was not kept;
the audit replaced it with this recount, which runs and is recorded every time.)

## 6.4 The whole pipeline runs in `docker compose up`

[`docker-compose.yml`](../docker-compose.yml) defines `postgres` (PostgreSQL 16) and `mongo` (MongoDB 7),
each with a health check; `floci` (the local AWS emulator for S3, Glue, Athena and STS, health check
built into its image) with its DuckDB sidecar `floci-duck`; and the one-shot `pipeline` container, which
starts only when PostgreSQL, MongoDB and Floci are healthy (`depends_on: condition: service_healthy`).
The pipeline runs [`run_pipeline.sh`](../run_pipeline.sh): preflight → Step 2 (create and **bootstrap
the source systems**) → Steps 3–7. Each step's duration is recorded in
[`docs/generated/pipeline_run_timings.csv`](generated/pipeline_run_timings.csv). Recorded run (the final
test's run 2 below): preflight 1 s, Step 2 12 s, Step 3 25 s, Step 4 199 s, Step 5 66 s, Step 6 103 s,
Step 7 9 s, 6 min 55 s in total.

## Verification status

Every test below started from a **clean environment**: `docker compose down -v` (all four project volumes
removed), the pipeline image deleted, a fresh copy of the repository (only what git tracks: no trip data,
no cached state), `docker compose build --no-cache`, then `docker compose up --exit-code-from pipeline` on
empty volumes (run 1). A plain `docker compose up` followed the same day on the volumes run 1 left behind
(run 2), and Floci's state was then read back through the S3, Glue and Athena APIs. All times 2026-12-12,
UTC.

| Test | Code | Run 1: empty volumes | Run 2: same day, same volumes |
|---|---|---|---|
| Before the audit, 22:28–22:43 | commit `de4e9eb` | exit 0, 19 of 19 checks; Step 2 downloaded the three trip files from the public Bluebikes bucket | exit 0, identical counts and query results |
| Final, 23:22–23:40 | the audited code | exit 0, 27 of 27 checks (image build 3 min 54 s, pipeline 6 min 13 s) | exit 0, 27 of 27 checks, identical counts and query results (6 min 55 s). **This run produced the files in `docs/generated/` and `results/athena/`.** |

In the final test the three trip files were copied into the fresh copy's `data/downloads/` from the files
the first test had downloaded, so Bluebikes was not asked for them again; Step 2 checked all six source
files against their SHA-256 and all matched. The download code is unchanged since the first test, and the
final checksum step also ran on a real download (the October file, fetched once to check how Bluebikes
cut it; see [02_source_systems.md §2.4](02_source_systems.md#24-how-bluebikes-cuts-the-monthly-files-and-the-study-periods-edges)).

**Checked after the final test:**

* **Nothing duplicated by the re-run.** Every `raw/<dataset>/2026-12-12/` prefix holds exactly 2 objects
  (run 2 replaced the 2 that run 1 wrote: `objects_replaced_in_prefix` = 2), Glue lists 6 silver and 3 gold
  tables, and the workgroup holds each of the 6 saved queries once (run 2 updated them in place, with the
  same ids).
* **Identical results.** The six query results and the stored SQL are byte for byte the same in both
  runs. The Step 2–7 evidence differs only where it must: timestamps, MongoDB ObjectIds (Step 2 re-inserts
  the documents, so the JSON Lines MD5s change), Iceberg metadata file names, "created" vs. "updated" for
  the saved queries, and the objects replaced in each prefix. The trip export has the same MD5
  (`2e33a4e2d1653172c7e47bf3ed3d0d6e`) in every run.
* **Same results as the earlier runs.** The final results equal those of the last development run (on
  reused volumes) and of a clean run made just before the last code change, the `capacity > 0` rule,
  which changes no row and no result.
* **Two engines agree.** Every saved query, run again with Spark SQL on the same gold tables, returns
  exactly Athena's (DuckDB's) result, cell by cell: 6 queries, 59 rows.

**What this does not show.** Floci answers the same S3, Glue, Athena and STS API calls as AWS, so these
runs show that the code is correct. They say nothing about speed or cost on real AWS, and Floci's
Athena runs DuckDB rather than Trino. Real AWS was not used. The code only uses standard AWS APIs, so
it should need nothing more than real credentials and no `AWS_ENDPOINT_URL`, but that is untested.

**History.** Before Floci, the pipeline was tested four times with a local S3-compatible server
(SeaweedFS) and Spark SQL standing in for Athena. That test mode was removed once Floci provided S3,
Glue and Athena together. The requirements audit ([08_requirements_audit.md](08_requirements_audit.md))
lists every change made since the first clean test.
