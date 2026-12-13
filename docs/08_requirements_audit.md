# Requirements audit

An independent, critical pass over the whole project, graded the way the course staff would grade it:
every checkbox of the assignment (`26f-project2.pdf`) re-read from scratch, the project run from a clean
environment and then a second time to check idempotency, and the data itself questioned with SQL that
does not use any pipeline code. Every problem found was fixed and the audit was then repeated on the
fixed code. Dates are 2026-12-12 (UTC).

* [How the audit was run](#how-the-audit-was-run)
* [What the audit found and what was changed](#what-the-audit-found-and-what-was-changed)
* [Checklist, item by item](#checklist-item-by-item) (the 32 checkboxes, then the additional details)
* [What is still not perfect](#what-is-still-not-perfect)

## How the audit was run

| Check | How | Result |
|---|---|---|
| Clean environment | `docker compose down -v` (all four project volumes removed), pipeline image deleted, a fresh copy of the repository (tracked files only: no trip data, no cached state), `docker compose build --no-cache`, then `docker compose up --exit-code-from pipeline` | before the fixes (commit `de4e9eb`): exit 0, 19 of 19 checks, the three trip files downloaded from the public bucket. After the fixes: exit 0, 27 of 27 checks; to avoid asking Bluebikes again, the three trip files were copied in from the first test's downloads and matched their SHA-256 |
| Idempotency | a second, plain `docker compose up` the same day on the volumes the first run left behind; afterwards Floci's state read back through the S3, Glue and Athena APIs | before and after the fixes: exit 0, identical counts and query results, no duplicated objects, tables or saved queries |
| Data questions | SQL straight against PostgreSQL `public.trips` and the downloaded files (no Spark, no pipeline code): month boundaries, midnight-crossing trips, near-identical trips, missing station codes, codes absent from GBFS, stations opening mid-quarter, month-by-month demand | findings 1–7 below |
| Two engines | every saved query run again with Spark SQL on the same gold tables and compared with Athena's (DuckDB's) result | all 6 queries identical, cell by cell (59 rows) |

## What the audit found and what was changed

Ordered by how much each problem could mislead a reader of the results.

| # | Finding (before) | Why it matters | Change | Evidence after the change |
|---|---|---|---|---|
| 1 | **Weather effects were confounded with the season.** Demand grows from July to September (dry weekdays averaged 18,842 trips in July, 20,232 in August and 21,896 in September, as students return). All 8 hot dry days fell in July/August, all 3 cool ones and 13 of the 25 wet days in September. The deck compared each weather category with *all* dry days. | The heat effect was overstated (claimed −17 %; the season alone explains part of it) and the light-rain weekday effect understated (−4.8 % instead of −8.5 %). | Every wet or hot day is now compared with the dry (for heat: dry 65–89 °F) days of the **same month and day type**. New saved query `bq1_hot_days_vs_expected` lists every hot day against its expectation. The naive comparison is still shown next to the matched one (`pct_vs_all_dry_days`). | Heat: −13.5 %, driven by July 2–3 (101 °F and 100 °F, the start of the July 4 weekend: −29.9 % and −38.4 %); the other 6 hot days average −6.9 %. The answers now say the size of the heat effect is uncertain. Rain: heavy −37.6 % (weekdays), −65.2 % (weekends). |
| 2 | **The station × day grid zero-filled every station on all 92 days.** 18 stations opened more than a week into the quarter (e.g. M32101 Hastings Square, first trip September 8; six Brookline stations in August) and 1 closed more than a week early (C32039, last trip September 20); `docks_in_service` was a constant 10,279. | Days before a station opened counted as zero-demand days, which dragged down per-dock averages and municipality comparisons for areas where stations were added during the quarter. | `station_day_weather` now covers each station's **service window** (first to last day it was used); docks in service are summed per day from the stations open that day. | 52,886 station-days instead of 53,820 (553 of 585 stations were in service all 92 days); docks in service grow from 9,894 on July 1 to a peak of 10,253. Reconciliations: rows = Σ days in service, 0 rows outside a window, Σ docks per day = Σ station-day capacity. |
| 3 | **The duplicate check could not find anything.** Only trips with identical start *and* end timestamps to the millisecond counted as duplicates: 0 found. | A check that cannot fire says nothing about duplicates. | Added `is_near_duplicate`: the previous trip on the same route, bike type and rider type started *and* ended within 2 s. | 425 near duplicates flagged, 0 identical (probable) duplicates. They look like people riding together, so they stay in the demand counts and are documented; an analyst can exclude them. |
| 4 | **237 trips had an end-station name but no end-station code**, so they failed the GBFS join. | Arrivals were undercounted at the 83 stations those names belong to. | A missing code is restored from the station name when the trip files use that name with exactly one code (`*_station_id_restored` flags). No name maps to several codes. | 237 end codes restored, 0 start codes. Plain SQL on PostgreSQL finds the same 237 trips (end name present, code NULL; all e-bikes); Step 6's arrival recounts apply the same rule in SQL and match gold. |
| 5 | **"The monthly files appear to be split by end time"** was a hypothesis, not a check. | Which trips sit at the study period's edges depends on it. | Step 2 now records, per file, the trips per (start month, end month) and how the file is cut. The October file was downloaded once and tested: Bluebikes cut it by **start** month. | All three Q3 files are cut by end month (the July file holds 87 trips that started June 30). Trips that started on September 30 and ended on October 1 are in **no** published file, so September 30 is probably a few dozen trips short (26–79 crossed midnight on the other late-September weeknights; at most ≈ 0.4 % of its 20,703 departures). Loading the October file would add 571,583 out-of-scope rows and recover nothing, so it is not loaded; the gap is documented ([02_source_systems.md §2.4](02_source_systems.md#24-how-bluebikes-cuts-the-monthly-files-and-the-study-periods-edges)). |
| 6 | **Diacritics were handled by a hand-typed list of 59 letters** (missing e.g. č, ř, ć, ę, Ł, Ő, ů, ğ, ş). | The checklist asks for diacritical marks to be handled; a key with an unlisted letter would not match. | `normalize_key()` maps every accented Latin letter U+00C0–U+024F to its base letter using Unicode's decompositions (276 letters, plus Ø, Ł, Đ, Ħ, … which have none) and removes combining marks. | Tested: "Montréal" → "MONTREAL", "Łódź" → "LODZ"; the trip and GBFS keys are unchanged (they are ASCII). |
| 7 | **Unchecked assumptions.** The weather dimension was not filtered to the configured station, and a NULL precipitation or temperature would have been labelled "Dry" or "Cool". Every per-dock measure divides by the GBFS `capacity`, but nothing checked that it is positive. | Latent (this NOAA file has one station and no gaps in PRCP or TMAX; every GBFS station lists 6 to 53 docks), but a second station, a missing value or a station listed with 0 docks would silently double rows, mislabel days, or rank that station first with an infinite ratio. | Weather filtered to `NOAA_STATION`, NULL values become `Unknown`; Step 6 requires `capacity > 0` on every station-day row and fails the run otherwise. | Key checks: `daily_weather_ridership` has 92 rows and 0 NULL weather fields; 0 station-day rows break `capacity > 0`. |
| 8 | Smaller correctness issues: durations from second-truncated timestamps; `percentile_approx` reported as a "median"; BQ2 ranks with no minimum sample; the rain query printed `-0.0`. | Each one quietly reports something slightly different from what it says. | Durations from millisecond timestamps; exact `median()`; a station needs at least 10 good riding days in service to be ranked; percentages taken from the rounded averages shown. | Spark SQL and Athena results identical; every percentage can be recomputed from the columns next to it. |
| 9 | **Validation evidence:** a hard-coded note ("0 duplicates removed"), and the "by-hand" trace recomputation was a script that was run once and not kept. | Evidence that cannot be re-run cannot be checked. | Notes computed from the Step 4 report. Step 6 now recounts the traced records' gold numbers straight from PostgreSQL with plain SQL (5 counts, SQL printed in the report) and fails the pipeline if one differs. | 27 of 27 checks pass (13 key, 9 reconciliation, 5 source recounts). |
| 10 | **Reproducibility:** floating image tags (`postgres:16`, `mongo:7`, `python:3.11-slim`) and no checksum for the downloaded trip files. | A grader could build different software or read re-published data and get different numbers without being told. | Images pinned to the tested versions (`postgres:16.16`, `mongo:7.0.50`, `python:3.11.18-slim-bookworm`, verified to be the same image digests). Every source file is checked against the SHA-256 of the copy the results come from. The committed snapshots are marked `-text` in `.gitattributes`, so git stores and checks them out byte for byte (it had stored the NOAA file with converted line endings, so a Linux or macOS clone would have failed its checksum). | Clean build from scratch succeeded; checksums match for all 6 files, and the committed snapshots hash to the same values on any platform. |
| 11 | **Documentation:** "four full pipeline runs" in one doc and two in another; counts of saved queries and checks out of date after changes; "light rain barely moves weekday demand" no longer true under the matched comparison; Malden missing from the stations without a region. | Inconsistent documents cost credibility. | Docs, README and deck regenerated or rewritten from the final run. | This document; README "Checklist → evidence". |
| 12 | **The submission zip was stale.** `DS4300-Project-2.zip` had been built from commit `ecfe0c4`, before the rebuilt deck and before every change in this audit. | The zip is what gets graded. | Rebuilt from the audited commit with `git archive --format=zip --prefix=DS4300-Project-2/ -o ../DS4300-Project-2.zip HEAD`. | git writes the commit id into the zip's comment, so the zip names the commit it was built from; it holds only the files git tracks (no trip data, no caches). |

## Checklist, item by item

Status after the fixes. "Before" is given where the first audit found the item only partly met.

### Step 1: Plan

| Requirement (assignment text) | Where | Evidence | Status |
|---|---|---|---|
| Choose one of the dataset pairs | Option 1, Bike share (Boston): Bluebikes trip history + GBFS `station_information.json` ([01_plan.md §1.1](01_plan.md)) | Both are loaded and joined (Steps 2–5) | **Met** |
| Find a third publicly available dataset that joins to at least one of the datasets | NOAA GHCN-Daily, Boston Logan `USW00014739` ([01_plan.md §1.2](01_plan.md)) | 1,668,078 of 1,668,165 trips join to a weather day; the other 87 started on June 30, before the weather window | **Met** |
| Record the third dataset's source, name, and join key | [01_plan.md §1.2](01_plan.md) table (NCEI Access Data Service URL, dataset, station, join key `DATE` = trip date) | — | **Met** |
| Develop 2 business questions that need all three datasets | [01_plan.md §1.3](01_plan.md), slide 3 | Each question lists what each dataset contributes; the gold tables combine all three | **Met** |
| Document initial plans for the pipeline configuration | [01_plan.md §1.4](01_plan.md) | — | **Met** |

### Step 2: Source systems

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Load the provided datasets into a database source system appropriate for their format | `step2_bootstrap_sources.py`: trips → PostgreSQL 16 `public.trips` (`COPY … HEADER MATCH`), GBFS → MongoDB 7 | [step2_baseline_counts.md](generated/step2_baseline_counts.md) | **Met** |
| Document your reason for the system you chose | [02_source_systems.md §2.1](02_source_systems.md), slide 6 | — | **Met** |
| Load your third dataset into an appropriate source system, and document the reason | MongoDB `noaa.daily_summaries`; reason in §2.1 | 92 documents | **Met** |
| Record row or document counts for each dataset as a baseline | `step2_baseline_counts.{md,json}`: 1,668,165 / 596 / 17 / 92, per file, plus how each file is cut by month and each file's SHA-256 | — | **Met** |

### Step 3: Extract and load (bronze)

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Repeatable process in Python that extracts each dataset from its source system with no transformation | `step3_extract_load.py` (`COPY (SELECT * …) TO STDOUT`, `find()` → JSON Lines) | `transformation_applied: none`; the trip export has the same MD5 in every run | **Met** |
| Place it in S3 under `raw/<dataset>/<date_loaded>/` in an appropriate format | Floci S3, `s3://ds4300-bluebikes/raw/<dataset>/2026-12-12/` (gzip CSV, JSON Lines) | Listed through the S3 API after both runs | **Met** |
| Manifest per dataset: source system, extract time, file names, row counts | `_manifest.json` next to each file + [generated/manifests/](generated/manifests/) | Fields: source, query, start/finish time, file, S3 key, bytes, MD5, rows at each stage | **Met** |
| Extracted and loaded counts match Step 2 | Step 3 re-reads every object from S3 and counts it; it stops on a mismatch | [step3_extract_load.md](generated/step3_extract_load.md): 4 of 4 match | **Met** |
| Running twice on the same day does not duplicate data | Prefix cleared, fixed file names, downstream reads only the newest date; Iceberg `CREATE OR REPLACE`; saved queries updated in place | Second run: each prefix had its 2 objects replaced and still holds exactly 2; 6 + 3 Glue tables; 6 saved queries with the same ids | **Met** |

### Step 4: Cleaning

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Read the raw files in S3 with Spark | `step4_clean.py` via `s3a://` | Spark's counts = the manifests (1,668,165 / 596 / 17 / 92) | **Met** |
| Set explicit data types for all attributes | All-string read schemas, then explicit casts; header checked | 0 cast failures in 25 typed columns ([step4_cleaning_report.md](generated/step4_cleaning_report.md)) | **Met** |
| Flatten nested JSON into columns, explode arrays into child tables | `rental_uris` → 2 columns; `rental_methods` → `station_rental_methods` (1,192 rows); `eightd_station_services` → `station_eightd_services` (0 rows: every array is empty) | Key checks on the child table | **Met** |
| Normalize join keys: whitespace, case, diacritics, leading zeros | `normalize_key()` in `spark_utils.py` | `'T32007 '` → `T32007` in both datasets (372 + 436 trip rows, 1 station); 0 numeric-only codes, so no zero-padding is needed | **Met** (before: partly; diacritics from a 59-letter list, finding 6) |
| Check for duplicates, remove or flag them, document counts | `dedupe()` + `is_probable_duplicate` + `is_near_duplicate` | 0 rows removed, 0 probable and 425 near duplicates flagged, all counted | **Met** (before: partly; the check could not fire, finding 3) |
| Write each cleaned dataset as an Iceberg table | `bluebikes_silver`: trips, stations, station_rental_methods, station_eightd_services, regions, weather_daily | Registered in Glue as `ICEBERG` tables | **Met** |

### Step 5: Integration

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Join the three datasets on their normalized keys | `step5_integrate.py`: trips ↔ GBFS on station code, GBFS ↔ regions on `region_id`, trips ↔ NOAA on date | Key checks; reconciliations; 5 source recounts | **Met** |
| Document counts of rows on each side that fail to join and the hypothesized reason | [step5_integration_report.md](generated/step5_integration_report.md), [05_integration.md §5.2](05_integration.md), slide 10 | Both sides of every join counted; the end-month hypothesis is now verified (finding 5) | **Met** |
| Build curated Iceberg tables that answer the business questions | `bluebikes_gold`: trips_enriched, station_day_weather, daily_weather_ridership | Six saved queries read them | **Met** (before: partly; the zero-filled grid biased per-dock results, finding 2) |
| Document what an individual row of each table means | `TABLE_DESCRIPTIONS` in the code, [05_integration.md §5.3](05_integration.md), slide 9 | — | **Met** |

### Step 6: Validation

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Compare row counts raw → clean → curated; document differences | [step6_validation_report.md](generated/step6_validation_report.md) §1, [06_validation.md §6.1](06_validation.md) | Every difference explained with computed numbers | **Met** |
| Join keys in curated tables are not null and unique where expected | 13 key checks | 13 of 13 pass | **Met** |
| By-hand trace of three records from the source system to a curated table | [step6_record_traces.md](generated/step6_record_traces.md), [06_validation.md §6.3](06_validation.md), slide 12 | A trip, its station and that day's weather at every stage; their gold numbers recounted from PostgreSQL with plain SQL (5 of 5 match) | **Met** |
| Run the entire pipeline, including setting up and bootstrapping the source systems, in `docker compose up` | `docker-compose.yml`, `run_pipeline.sh` | Clean environment, exit 0, twice | **Met** |

### Step 7: Serve via Athena

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Register the curated tables in the Glue Data Catalog | Iceberg `GlueCatalog` (Glue on Floci) | `GetTables`: 3 gold + 6 silver tables, `table_type = ICEBERG` | **Met** |
| Three or more Athena views or saved queries that answer the business questions | 6 saved queries (`pipeline/sql/`) | Created or updated in place every run; ids stable across runs | **Met** |
| Include the query results in the final report | Slide 13 (the queries), slides 14–16 (results and charts), Appendix B (full SQL); `results/athena/*.csv` | — | **Met** |
| Answer the business questions with the results | Slides 2, 14–16; [07_serving.md §7.4](07_serving.md); [business_answers.md](generated/business_answers.md) | Every number in the answers comes from a saved-query result | **Met** (before: partly; heat effect overstated, finding 1) |

### Additional details and the final report

| Requirement | Where | Evidence | Status |
|---|---|---|---|
| Don't spam the sources | Downloads cached in `data/downloads/`, never requested twice; GBFS/NOAA snapshots committed | The re-run logs "cached … not requested again" for every file | **Met** |
| Large datasets not in git, but available to the graders | Trip files git-ignored and fetched from the public Bluebikes bucket on the first run; SHA-256 recorded | The first clean-environment test downloaded all three (no account or key needed); every run checks all six source files against their SHA-256 | **Met** |
| Dockerized like the class setup | Docker Compose with PostgreSQL, MongoDB, Floci (S3, Glue, Athena) and the pipeline | Clean build and run | **Met** |
| Submit a zip of the repository | `DS4300-Project-2.zip`, built with `git archive` from the audited commit | The zip's comment is that commit's id; tracked files only | **Met** (before: the zip predated the audit, finding 12) |
| Final report as a slide deck on the template | `report/DS4300_Project2_Bluebikes_ELT.{pptx,pdf}`, generated from the course template by `report/build_report.py` | Rebuilt from the final results | **Met** |

## What is still not perfect

These are properties of the data, not bugs, and each is stated in the report:

* **September 30 is probably a few dozen trips short** (finding 5): the trips that crossed midnight into
  October are in no published file.
* **The GBFS snapshot is from December.** 5.0 % of Q3 trip starts use 37 station codes the snapshot no
  longer lists (most likely seasonal stations removed for the winter); they count in the system-wide
  numbers but cannot be placed in a municipality or normalized per dock.
* **One weather station and daily totals.** Logan's daily precipitation (local standard time) stands in
  for the whole service area, and an evening shower makes the whole day "wet".
* **Few extreme days.** 12 heavy-rain days and 8 hot dry days; single days (a holiday, a heat wave) move
  the averages, so the effects are estimates, not precise elasticities.
* **Floci is not AWS.** The runs show the code is correct against the same APIs; they say nothing about
  speed or cost on real AWS, where the code has not been run.
