# Step 2 — Source systems

Code: [`pipeline/step2_bootstrap_sources.py`](../pipeline/step2_bootstrap_sources.py). It runs inside
`docker compose up` (first data step after the preflight check), so the source systems are created and
bootstrapped by the same command that runs the rest of the pipeline.
Evidence: [`docs/generated/step2_baseline_counts.md`](generated/step2_baseline_counts.md).

## 2.1 Which system holds which dataset, and why

| Dataset | Published format | Source system → object | Why this system |
|---|---|---|---|
| Bluebikes trip history (provided) | CSV, 13 fixed columns, 1.67 M rows | **PostgreSQL 16** → `bluebikes.public.trips` | Tabular data with a fixed schema belongs in a relational table with typed columns. `COPY … FROM STDIN WITH (FORMAT csv, HEADER MATCH)` bulk-loads 1.67 M rows in seconds, and `HEADER MATCH` makes PostgreSQL reject a file whose header differs from the table's column list instead of loading shifted columns. `COUNT(*)` gives an exact, cheap baseline, and `COPY … TO STDOUT` is a clean extract path for Step 3. |
| GBFS `station_information.json` (provided) + `system_regions.json` (same feed) | Nested JSON: objects (`rental_uris`) and arrays (`rental_methods`, `eightd_station_services`) | **MongoDB 7** → `gbfs.station_information` (one document per station), `gbfs.system_regions` (one per region) | A document store keeps every station exactly as published, nesting included, with no table design up front. Flattening and exploding are transformations, so in an ELT pipeline they belong in Step 4, not in the source system. |
| NOAA GHCN-Daily daily summaries (third dataset) | JSON array, one object per day | **MongoDB 7** (re-used) → `noaa.daily_summaries` | Same format family as GBFS (JSON from a web API), so we re-use MongoDB. The documents are schema-flexible: weather-type flags (`WT01`, `WT03`, …) are present only on days they were observed, and every value is a string, some padded with spaces. MongoDB stores that as is; a relational table would force a column list and type conversions before the data even reaches the source system. |

PostgreSQL `JSONB` could also hold the JSON, but it would mean designing tables for document data. A
document store keeps one document per station or day and needs no schema decisions.

## 2.2 How the bootstrap works

1. **Download once (cached).** Files go to `data/downloads/` and are never requested again once present
   (written to `*.part`, then renamed, so an interrupted download is not mistaken for a complete one).
   * Trip files come from the public `hubway-data` S3 bucket: `202607-bluebikes-tripdata.zip`,
     `202608-bluebikes-tripdata.zip`, `202609-bluebikes-tripdata.csv` (September is published unzipped).
     About 177 MB in total, git-ignored, and downloaded automatically on the first run.
   * Every file's SHA-256 is compared with the copy our results come from (`SOURCE_SHA256` in
     [`pipeline/config.py`](../pipeline/config.py)). A mismatch, e.g. because Bluebikes re-published a month,
     is logged as a warning and shown in the baseline report, since every count downstream would change.
   * The GBFS and NOAA snapshots are small (345 KB, 768 B, 27 KB) and committed to the repository, so a
     grader's run uses exactly the snapshots our numbers come from.
2. **PostgreSQL.** `DROP TABLE IF EXISTS public.trips; CREATE TABLE public.trips (...)` with typed columns
   (`TIMESTAMP` for local wall-clock times, `DOUBLE PRECISION` coordinates, `VARCHAR` codes). Each CSV is then
   streamed from its zip (skipping `__MACOSX/` entries) into `COPY … HEADER MATCH`.
3. **MongoDB.** Each collection is dropped and re-inserted: the `data.stations` array of the GBFS feed
   becomes one document per station, `data.regions` one per region, and every NOAA day one document.
4. **Baseline counts.** `SELECT COUNT(*)` and `countDocuments()` are written to
   `docs/generated/step2_baseline_counts.{md,json}`. These are the numbers Step 3 must reproduce.

Re-running drops and reloads the sources, so they never double-count.

## 2.3 Baseline counts

From [`step2_baseline_counts.md`](generated/step2_baseline_counts.md):

| Dataset | Source system | Object | Count |
|---|---|---|---|
| bluebikes_trips | PostgreSQL 16.16 | `bluebikes.public.trips` | **1,668,165** rows |
| gbfs_station_information | MongoDB 7.0 | `gbfs.station_information` | **596** documents |
| gbfs_system_regions | MongoDB 7.0 | `gbfs.system_regions` | **17** documents |
| noaa_daily_weather | MongoDB 7.0 | `noaa.daily_summaries` | **92** documents |

Trip rows per published file: 530,297 (July), 582,663 (August), 555,205 (September).
GBFS snapshot `last_updated` = 2026-12-12 08:47:20 UTC; NOAA dates 2026-07-01 to 2026-09-30.

The counts were identical in every full pipeline run, including the run from a fresh clone on empty
volumes and its same-day re-run (see [06_validation.md](06_validation.md#verification-status)).

## 2.4 How Bluebikes cuts the monthly files, and the study period's edges

Step 2 records, for every file it loads, how many trips it holds per (start month, end month)
([`step2_baseline_counts.md`](generated/step2_baseline_counts.md)):

| File | Started → ended | Trips | How the file is cut |
|---|---|---|---|
| `202607-bluebikes-tripdata.zip` | June → July | 87 | by **end** month: every trip ended in July |
| | July → July | 530,210 | |
| `202608-bluebikes-tripdata.zip` | July → August | 162 | by **end** month |
| | August → August | 582,501 | |
| `202609-bluebikes-tripdata.csv` | August → September | 84 | by **end** month |
| | September → September | 555,121 | |

Each Q3 file holds the trips that *ended* in its month. Consequences, all handled explicitly:

* **Start edge.** The July file holds 87 trips that started on the evening of 2026-06-30. They stay in
  `silver.trips` (flagged `in_study_period = false`) and in `gold.trips_enriched`, count as **arrivals** on
  July 1, and are not counted as departures, since the study counts a trip on the day it started.
* **End edge.** A trip that started on 2026-09-30 and ended on October 1 would, by the same rule, be in the
  October file. **It is not.** We downloaded `202610-bluebikes-tripdata.zip` once to check (31,339,802 bytes,
  SHA-256 `fc8e9abb37eb…`) and loaded it in a test run. All 571,583 of its trips started on 2026-10-01 or
  later, the first at 00:00:02, and 123 ended in November. Bluebikes cut the October file by **start** month,
  so the trips that crossed midnight from September 30 into October 1 are in neither file. The pipeline
  therefore does not load the October file. It would add 571,583 out-of-scope rows and recover nothing.
* **Size of the gap.** On the other late-September weeknights 26–79 trips started before midnight and ended
  after it (September 22: 75, 23: 40, 28: 26, 29: 79). So September 30, a Wednesday with 0.01 in of rain (a
  light-rain day), is probably short of a few dozen of its 20,703 departures, at most about 0.4 %. Averaged
  over the 9 light-rain weekdays that is under 0.05 % of their mean. It is too small to change any finding,
  and it is listed as a limitation.
