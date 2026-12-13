# Step 7 — Serving: Glue Data Catalog, Athena saved queries and the answers

Code: [`pipeline/step7_serve.py`](../pipeline/step7_serve.py) and the six saved queries in
[`pipeline/sql/`](../pipeline/sql/).
Evidence: [`docs/generated/step7_query_results.md`](generated/step7_query_results.md) (Glue inventory,
saved-query ids, Athena execution ids and results), the results as CSV in `results/athena/`, the SQL
exactly as Athena stored it in `results/athena/saved_queries.sql`, and
[`docs/generated/business_answers.md`](generated/business_answers.md).

> **Where Glue and Athena run.** On [Floci](https://github.com/floci-io/floci), the local AWS emulator
> from class, which `docker compose up` starts next to the pipeline. The pipeline makes the same Glue and
> Athena API calls it would make to AWS; only the endpoint (`AWS_ENDPOINT_URL=http://floci:4566`) differs.
> Floci's Athena executes the SQL with DuckDB (in the `floci-duck` container) instead of Trino, so the
> numbers below are real query results over the Iceberg files, while speed and cost say nothing about
> real Athena.

## 7.1 Registering the curated tables in the Glue Data Catalog

Spark's Iceberg catalog `lake` is `org.apache.iceberg.aws.glue.GlueCatalog` with `S3FileIO` and warehouse
`s3://ds4300-bluebikes/warehouse/`, both pointed at Floci (`glue.endpoint`, `s3.endpoint`,
path-style S3 URLs). Creating the namespaces creates the Glue **databases** `bluebikes_silver` and
`bluebikes_gold`. Every `writeTo(...).createOrReplace()` in Steps 4–5 registers or updates the Glue
**table** (`TableType = EXTERNAL_TABLE`, `table_type = ICEBERG`, `metadata_location` = the current
metadata file). Step 7 then lists both databases through the Glue API (`GetTables`), records the
inventory, and fails if any of the three gold tables is missing.

| Glue database | Tables |
|---|---|
| `bluebikes_gold` (curated) | `trips_enriched`, `station_day_weather`, `daily_weather_ridership` |
| `bluebikes_silver` (clean) | `trips`, `stations`, `station_rental_methods`, `station_eightd_services`, `regions`, `weather_daily` |

## 7.2 Athena saved queries

The assignment asks for "three or more Athena views or saved queries". This project uses six **saved
queries** (Athena named queries) because Floci stores saved queries but not views: in our test a
`CREATE VIEW` reported success, yet the view could not be queried afterwards and never appeared in Glue.

For each file in `pipeline/sql/`, Step 7:

1. saves it in the `primary` workgroup with `CreateNamedQuery` (database `bluebikes_gold`). If a saved
   query with that name already exists, it is updated with `UpdateNamedQuery`, so re-runs never create
   duplicates;
2. reads the stored SQL back with `GetNamedQuery` and runs exactly that text with `StartQueryExecution`
   (catalog `AwsDataCatalog`, output `s3://ds4300-bluebikes/athena-results/`);
3. polls `GetQueryExecution`, fetches the rows with `GetQueryResults` and saves them as CSV.

Floci's Athena resolves each table through Glue and reads Iceberg tables with DuckDB's `iceberg_scan` on
the table's `metadata_location`, so the queries read exactly the files Spark wrote. The SQL uses only
standard constructs (CTEs, window functions, `CAST(... AS DOUBLE)`, `ROUND`, `CASE`), which run the same
on Athena's Trino engine and on DuckDB.

| Saved query | BQ | What it returns | Reads |
|---|---|---|---|
| `bq1_ridership_by_precip` | 1 | average daily trips (member/casual) by day type and precipitation category, each compared with the dry days of the same month and day type (and, for contrast, with all dry days) | `daily_weather_ridership` |
| `bq1_ridership_by_temperature` | 1 | dry days only, by daily-high band: average trips against the dry 65–89 °F days of the same month and day type, with the best and worst single day | `daily_weather_ridership` |
| `bq1_hot_days_vs_expected` | 1 | every dry day of 90 °F or more against its same-month, same-day-type expectation, to show which days carry the heat effect | `daily_weather_ridership` |
| `bq1_region_weather_sensitivity` | 1 | per municipality: departures per dock in service on dry, light-rain and heavy-rain days; % change of wet days vs. dry days of the same month and day type; departures lost per wet day | `station_day_weather` |
| `bq2_station_turnover_good_days` | 2 | per station with at least 10 good riding days in service: turnover per dock on good days vs. other days; top 15 by rank | `station_day_weather` |
| `bq2_rebalancing_hotspots_good_days` | 2 | per station (same rule): average departures, arrivals and net flow on good riding days, per dock, with the rebalancing action; top 15 by \|net flow\| per dock | `station_day_weather` |

**Why "same month and day type".** Demand grows from July to September as students return: dry
weekdays averaged 18,842 trips in July, 20,232 in August and 21,896 in September. The weather is not
spread evenly over those months: every hot dry day fell in July or August, and 13 of the 25 wet days in
September. A plain average per weather category would therefore partly measure the month. Each wet or
hot day is compared with the dry (for heat: dry 65–89 °F) days of its own month and day type instead.
The first version of these queries did not do this and overstated the heat effect (−17 % instead of
−13.5 %); see [08_requirements_audit.md](08_requirements_audit.md).

**Client note.** AWS moved Athena's API to a new REST JSON protocol in December 2026, and boto3/botocore
1.44.17 and later send it. Floci 2.6.0 routed those requests to its S3 service in our test, so
`requirements.txt` pins boto3 and botocore to 1.44.16, the last release that uses Athena's JSON 1.1
protocol, which Floci answers.

## 7.3 Query results

From the Athena saved queries on Floci (files in `results/athena/`). As a cross-check, all six queries
were run again with Spark SQL on the same gold tables and compared with Athena's (DuckDB's) results cell
by cell: identical, so the two engines agree on every number below.

**`bq1_ridership_by_precip`** (expected = average dry day of the same month and day type)

| Day type | Precipitation | Days | Avg trips/day | Expected if dry | vs. expected | vs. all dry days | Member vs. expected | Casual vs. expected |
|---|---|---|---|---|---|---|---|---|
| Weekend/Holiday | Dry | 20 | 18,102 | 18,102 | — | — | — | — |
| Weekend/Holiday | Light rain | 4 | 13,876 | 18,728 | −25.9 % | −23.3 % | −24.7 % | −27.4 % |
| Weekend/Holiday | Heavy rain | 4 | 6,991 | 20,081 | **−65.2 %** | −61.4 % | −58.5 % | −73.3 % |
| Weekday | Dry | 47 | 20,190 | 20,190 | — | — | — | — |
| Weekday | Light rain | 9 | 19,220 | 21,002 | −8.5 % | −4.8 % | −7.3 % | −11.4 % |
| Weekday | Heavy rain | 8 | 12,585 | 20,161 | **−37.6 %** | −37.7 % | −34.6 % | −44.4 % |

**`bq1_ridership_by_temperature`** (dry days only; expected = average dry 65–89 °F day of the same month and day type)

| Daily high | Dry days | Months | Avg trips/day | Expected | vs. expected | Single days (worst to best) | Casual share |
|---|---|---|---|---|---|---|---|
| Cool (< 65 °F) | 3 | 2026-09 | 21,901 | 21,337 | +2.6 % | −4.1 % to +15.0 % | 32.4 % |
| Pleasant (65–79 °F) | 25 | 2026-07 to 2026-09 | 19,946 | 19,805 | +0.7 % | −26.1 % to +17.3 % | 35.8 % |
| Warm (80–89 °F) | 31 | 2026-07 to 2026-09 | 19,840 | 19,954 | −0.6 % | −7.8 % to +13.8 % | 33.3 % |
| Hot (≥ 90 °F) | 8 | 2026-07 to 2026-08 | 16,446 | 19,016 | **−13.5 %** | −38.4 % to +0.3 % | 34.6 % |

**`bq1_hot_days_vs_expected`** (every dry day with a high of 90 °F or more)

| Date | Day | Day type | High | Trips | Expected | vs. expected |
|---|---|---|---|---|---|---|
| 2026-07-01 | Wednesday | Weekday | 92 °F | 16,904 | 19,419 | −13.0 % |
| 2026-07-02 | Thursday | Weekday | 101 °F | 13,615 | 19,419 | −29.9 % |
| 2026-07-03 | Friday | Weekend/Holiday | 100 °F | 10,881 | 17,656 | −38.4 % |
| 2026-07-09 | Thursday | Weekday | 93 °F | 18,404 | 19,419 | −5.2 % |
| 2026-07-14 | Tuesday | Weekday | 90 °F | 18,940 | 19,419 | −2.5 % |
| 2026-08-07 | Friday | Weekday | 94 °F | 18,180 | 20,360 | −10.7 % |
| 2026-08-08 | Saturday | Weekend/Holiday | 92 °F | 18,269 | 18,216 | +0.3 % |
| 2026-08-09 | Sunday | Weekend/Holiday | 90 °F | 16,374 | 18,216 | −10.1 % |

**`bq1_region_weather_sensitivity`** (67 dry, 25 wet days; changes compare each wet day with the municipality's dry days of the same month and day type)

| Municipality | Stations | Docks | Dry dep./dock | Heavy-rain dep./dock | Wet vs. dry | Heavy vs. dry | Departures lost per wet day |
|---|---|---|---|---|---|---|---|
| Revere | 9 | 99 | 0.603 | 0.246 | −44.6 % | −58.9 % | 23 |
| Arlington | 11 | 123 | 0.901 | 0.422 | −36.7 % | −55.0 % | 42 |
| Unassigned (no region_id) | 40 | 476 | 0.469 | 0.220 | −36.2 % | −55.0 % | 83 |
| Watertown | 10 | 136 | 0.731 | 0.337 | −35.4 % | −53.1 % | 35 |
| Everett | 14 | 191 | 0.537 | 0.243 | −34.1 % | −54.9 % | 35 |
| Newton | 16 | 208 | 0.320 | 0.160 | −33.1 % | −54.4 % | 23 |
| Boston | 319 | 5,946 | 1.810 | 0.958 | −30.4 % | −48.2 % | 3,353 |
| Brookline | 20 | 329 | 1.843 | 1.017 | −29.5 % | −46.3 % | 166 |
| Somerville | 40 | 712 | 1.623 | 0.931 | −29.1 % | −44.0 % | 341 |
| Chelsea | 6 | 61 | 0.441 | 0.246 | −28.9 % | −41.9 % | 8 |
| Cambridge | 98 | 1,972 | 2.843 | 1.680 | −26.3 % | −43.1 % | 1,518 |

**`bq2_station_turnover_good_days`** (good riding days = dry, high 65–89 °F; stations with at least 10 good days in service; top 15)

| # | Station | Municipality | Docks | Good days | Departures/day | Turnover/dock, good days | Other days |
|---|---|---|---|---|---|---|---|
| 1 | Central Square at Mass Ave / Essex St | Cambridge | 19 | 56 | 244.3 | **25.78** | 20.94 |
| 2 | Harvard Square at Mass Ave/ Dunster | Cambridge | 19 | 56 | 214.8 | 22.82 | 17.45 |
| 3 | Mass Ave/Lafayette Square | Cambridge | 15 | 56 | 147.1 | 19.70 | 15.10 |
| 4 | Massachusetts Ave at Boylston St. | Boston | 24 | 56 | 234.8 | 19.69 | 15.08 |
| 5 | Beacon St at Massachusetts Ave | Boston | 19 | 56 | 184.0 | 19.06 | 14.76 |
| 6 | Charles Circle - Charles St at Cambridge St | Boston | 19 | 56 | 178.7 | 18.75 | 12.22 |
| 7 | Ames St at Main St | Cambridge | 19 | 56 | 147.8 | 17.54 | 14.63 |
| 8 | Commonwealth Ave at Agganis Way | Boston | 15 | 56 | 129.6 | 17.49 | 15.14 |
| 9 | MIT at Mass Ave / Amherst St | Cambridge | 31 | 56 | 273.7 | 17.26 | 14.44 |
| 10 | Forsyth St at Huntington Ave | Boston | 15 | 56 | 124.9 | 16.93 | 15.29 |
| 11 | Boylston St at Fairfield St | Boston | 19 | 56 | 151.4 | 16.03 | 12.25 |
| 12 | Landmark Center - Brookline Ave at Park Dr | Boston | 15 | 56 | 118.6 | 15.82 | 12.38 |
| 13 | Longwood Ave at Binney St | Boston | 15 | 56 | 99.3 | 14.72 | 11.93 |
| 14 | Boylston St at Jersey St | Boston | 15 | 56 | 106.6 | 14.20 | 11.26 |
| 15 | Harvard Square at Brattle St / Eliot St | Cambridge | 15 | 56 | 102.7 | 13.94 | 10.46 |

**`bq2_rebalancing_hotspots_good_days`** (top 15 by |net flow| per dock; net flow = arrivals − departures)

| # | Station | Municipality | Docks | Good days | Departures/day | Arrivals/day | Net flow/day | Net flow/dock | Action |
|---|---|---|---|---|---|---|---|---|---|
| 1 | Ames St at Main St | Cambridge | 19 | 56 | 147.8 | 185.4 | +37.6 | +1.98 | Fills: remove bikes |
| 2 | Longwood Ave at Binney St | Boston | 15 | 56 | 99.3 | 121.5 | +22.2 | +1.48 | Fills: remove bikes |
| 3 | St. Alphonsus St at Tremont St | Boston | 18 | 56 | 68.0 | 57.8 | −10.2 | −0.56 | Empties: deliver bikes |
| 4 | Government Center - Cambridge St at Court St | Boston | 40 | 56 | 66.0 | 47.4 | −18.7 | −0.47 | Empties: deliver bikes |
| 5 | The Overlook at St. Gabriel's | Boston | 19 | 56 | 20.9 | 12.6 | −8.4 | −0.44 | Empties: deliver bikes |
| 6 | Museum of Science | Cambridge | 19 | 56 | 29.3 | 21.1 | −8.2 | −0.43 | Empties: deliver bikes |
| 7 | Newmarket Square T Stop - Massachusetts Ave at Newmarket Square | Boston | 15 | 56 | 36.1 | 42.5 | +6.5 | +0.43 | Fills: remove bikes |
| 8 | Mass Ave at Albany St | Cambridge | 18 | 56 | 109.3 | 101.6 | −7.8 | −0.43 | Empties: deliver bikes |
| 9 | Tremont St at Hamilton Pl | Boston | 19 | 56 | 31.5 | 23.6 | −7.9 | −0.42 | Empties: deliver bikes |
| 10 | MIT at Mass Ave / Amherst St | Cambridge | 31 | 56 | 273.7 | 261.5 | −12.1 | −0.39 | Empties: deliver bikes |
| 11 | One Memorial Drive | Cambridge | 19 | 56 | 30.3 | 23.1 | −7.2 | −0.38 | Empties: deliver bikes |
| 12 | Tremont St at Court St | Boston | 19 | 56 | 67.2 | 60.1 | −7.1 | −0.38 | Empties: deliver bikes |
| 13 | 75 Binney St | Cambridge | 18 | 56 | 44.0 | 37.4 | −6.7 | −0.37 | Empties: deliver bikes |
| 14 | Craigie St at Summer St | Somerville | 19 | 56 | 25.2 | 18.3 | −7.0 | −0.37 | Empties: deliver bikes |
| 15 | Bunker Hill Community College | Boston | 23 | 56 | 26.9 | 18.6 | −8.3 | −0.36 | Empties: deliver bikes |

## 7.4 Answers to the business questions

**BQ1: How much does wet or extreme weather reduce Bluebikes demand, and which municipalities lose the
most rides per dock on wet days compared with dry days?**

* **Rain is the biggest effect.** Compared with dry days of the same month and day type, heavy rain
  (≥ 0.25 in) cuts demand by **38 % on weekdays** (12,585 vs. 20,161 trips/day expected) and **65 % on
  weekends and holidays** (6,991 vs. 20,081). Light rain costs 8.5 % on weekdays (members −7.3 %) and 26 %
  on weekends. Casual riders drop more than members in every wet category (heavy-rain weekdays: −44.4 %
  vs. −34.6 %), so the loss is concentrated in discretionary riding. Compared with all dry days, which
  mixes July with September, the light-rain weekday effect would look like only −4.8 %.
* **Heat costs demand too, but its size is uncertain.** Dry days of 90 °F or more averaged 16,446 trips
  against 19,016 expected (**−13.5 %**, 8 days). Two days carry most of it: July 2 (101 °F, −29.9 %) and
  July 3 (100 °F and the observed July 4 holiday, −38.4 %); the other six hot days average −6.9 %.
  Dry 65–89 °F days scatter by about 7 % (one standard deviation) around their own expectation, so an
  eight-day average is good to roughly ±5 % (95 %): heat clearly costs riders, and the size depends mostly
  on whether the July 2–3 heat wave at the start of the holiday weekend counts: about −14 % with it, about
  −7 % (±6 %) without. (Spread computed from the per-day trip counts, outside the saved queries.)
* **Municipalities.** Every municipality loses demand on wet days. Per dock, the outer municipalities
  are the most sensitive: **Revere (−44.6 %)**, Arlington (−36.7 %), Watertown (−35.4 %), Everett
  (−34.1 %), Newton (−33.1 %). The least sensitive are **Cambridge (−26.3 %)**, Chelsea (−28.9 %),
  Somerville (−29.1 %), Brookline (−29.5 %) and Boston (−30.4 %). Differences of a point or two are
  within day-to-day noise (25 wet days); the gap between Revere and Cambridge is not. In absolute terms
  Boston (≈ 3,353 departures per wet day) and Cambridge (≈ 1,518) lose the most, because they hold most
  of the docks.
* **So:** forecast heavy-rain days are the natural window for maintenance and lighter rebalancing,
  especially in the outer municipalities, where relative demand falls furthest.

**BQ2: On good riding days, which stations are under the most pressure, and should be prioritized
for rebalancing or dock expansion?**

* **Turnover.** On the 56 good riding days (dry, high 65–89 °F) the busiest docks turn over **14–26 times
  a day**, led by **Central Square at Mass Ave / Essex St (25.8×)** and Harvard Square at Mass Ave/ Dunster
  (22.8×). **The top five all sit on Mass Ave.** All 15 run hotter on good days than on other days (e.g.
  25.8 vs. 20.9). These are the candidates for extra docks or valet service.
* **Imbalance.** **Ames St at Main St** (Kendall Square) gains **37.6 bikes a day** (+1.98 per dock) and
  Longwood Ave at Binney St gains 22.2 (+1.48 per dock): bikes must be **removed** there.
  **Government Center - Cambridge St at Court St** loses **18.7 a day**, MIT at Mass Ave / Amherst St 12.1
  and St. Alphonsus St at Tremont St 10.2 (the largest loss per dock, −0.56): bikes must be **delivered**
  there.
* **So:** schedule good-day removals at Ames St and Longwood Ave and deliveries to Government Center, MIT
  and St. Alphonsus St; prioritize dock expansion along the Mass Ave corridor. Daily net flow hides
  intra-day swings (a station can drain in the morning and refill in the evening), so these are lower
  bounds on the rebalancing actually needed.

The same answers, regenerated from the latest query results, are in
[`docs/generated/business_answers.md`](generated/business_answers.md) and on the Findings slides of the
report deck (`report/DS4300_Project2_Bluebikes_ELT.pdf`).
