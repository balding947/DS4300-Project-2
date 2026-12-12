# Step 7 — Serving: Glue Data Catalog, Athena saved queries and the answers

Code: [`pipeline/step7_serve.py`](../pipeline/step7_serve.py) and the five saved queries in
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

The assignment asks for "three or more Athena views or saved queries". This project uses five **saved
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
| `bq1_ridership_by_precip` | 1 | average daily trips (member/casual) by precipitation category, compared with dry days of the same day type | `daily_weather_ridership` |
| `bq1_ridership_by_temperature` | 1 | dry days only: average daily trips by temperature band | `daily_weather_ridership` |
| `bq1_region_weather_sensitivity` | 1 | per municipality: departures per dock on dry, light-rain and heavy-rain days; % change wet vs dry; departures lost per wet day | `station_day_weather` |
| `bq2_station_turnover_good_days` | 2 | per station: turnover per dock on good riding days vs other days; top 15 by rank | `station_day_weather` |
| `bq2_rebalancing_hotspots_good_days` | 2 | per station: average departures, arrivals and net flow on good riding days, per dock, with the rebalancing action; top 15 by \|net flow\| per dock | `station_day_weather` |

**Client note.** AWS moved Athena's API to a new REST JSON protocol in December 2026, and boto3/botocore
1.44.17 and later send it. Floci 2.6.0 routed those requests to its S3 service in our test, so
`requirements.txt` pins boto3 and botocore to 1.44.16, the last release that uses Athena's JSON 1.1
protocol, which Floci answers.

## 7.3 Query results

From the Athena saved queries on Floci (files in `results/athena/`). As a cross-check, every value equals
what Spark SQL computed from the same gold tables in our earlier test runs (compared cell by cell for
all five queries), so DuckDB and Spark agree on every number below.

**`bq1_ridership_by_precip`**

| Day type | Precipitation | Days | Avg trips/day | Member | Casual | vs dry | Member vs dry | Casual vs dry |
|---|---|---|---|---|---|---|---|---|
| Weekday | Dry | 47 | 20,190 | 14,079 | 6,110 | — | — | — |
| Weekday | Light rain | 9 | 19,220 | 13,771 | 5,449 | −4.8 % | −2.2 % | −10.8 % |
| Weekday | Heavy rain | 8 | 12,585 | 9,224 | 3,361 | **−37.7 %** | −34.5 % | −45.0 % |
| Weekend/Holiday | Dry | 20 | 18,102 | 9,955 | 8,148 | — | — | — |
| Weekend/Holiday | Light rain | 4 | 13,876 | 7,746 | 6,130 | −23.3 % | −22.2 % | −24.8 % |
| Weekend/Holiday | Heavy rain | 4 | 6,991 | 4,579 | 2,412 | **−61.4 %** | −54.0 % | −70.4 % |

**`bq1_ridership_by_temperature`** (dry days only)

| Daily high | Dry days | Avg trips/day | Avg weekday trips | Avg weekend/holiday trips | Casual share |
|---|---|---|---|---|---|
| Cool (< 65 °F) | 3 | 21,901 | 21,340 | 23,023 | 32.4 % |
| Pleasant (65–79 °F) | 25 | 19,946 | 20,790 | 18,680 | 35.8 % |
| Warm (80–89 °F) | 31 | 19,840 | 20,333 | 17,784 | 33.3 % |
| Hot (≥ 90 °F) | 8 | 16,446 | 17,209 | 15,175 | 34.6 % |

**`bq1_region_weather_sensitivity`** (67 dry, 25 wet days)

| Municipality | Stations | Docks | Dry dep./dock | Heavy-rain dep./dock | Wet vs dry | Heavy vs dry | Departures lost per wet day |
|---|---|---|---|---|---|---|---|
| Revere | 9 | 99 | 0.515 | 0.210 | −44.4 % | −59.2 % | 23 |
| Watertown | 10 | 136 | 0.731 | 0.337 | −36.0 % | −53.9 % | 36 |
| Arlington | 11 | 123 | 0.901 | 0.422 | −34.8 % | −53.2 % | 39 |
| Everett | 14 | 191 | 0.537 | 0.243 | −33.4 % | −54.6 % | 34 |
| Unassigned (no region_id) | 40 | 476 | 0.460 | 0.217 | −33.3 % | −52.8 % | 73 |
| Chelsea | 6 | 61 | 0.441 | 0.246 | −29.9 % | −44.2 % | 8 |
| Boston | 321 | 5,972 | 1.795 | 0.951 | −28.6 % | −47.0 % | 3,061 |
| Somerville | 40 | 712 | 1.599 | 0.919 | −27.2 % | −42.5 % | 309 |
| Newton | 16 | 208 | 0.306 | 0.153 | −25.8 % | −49.9 % | 16 |
| Brookline | 20 | 329 | 1.595 | 0.872 | −24.4 % | −45.4 % | 128 |
| Cambridge | 98 | 1,972 | 2.800 | 1.657 | −22.9 % | −40.8 % | 1,265 |

**`bq2_station_turnover_good_days`** (56 good riding days; top 15)

| # | Station | Municipality | Docks | Departures/day | Turnover/dock, good days | Other days |
|---|---|---|---|---|---|---|
| 1 | Central Square at Mass Ave / Essex St | Cambridge | 19 | 244.3 | **25.78** | 20.94 |
| 2 | Harvard Square at Mass Ave/ Dunster | Cambridge | 19 | 214.8 | 22.82 | 17.45 |
| 3 | Mass Ave/Lafayette Square | Cambridge | 15 | 147.1 | 19.70 | 15.10 |
| 4 | Massachusetts Ave at Boylston St. | Boston | 24 | 234.8 | 19.69 | 15.08 |
| 5 | Beacon St at Massachusetts Ave | Boston | 19 | 184.0 | 19.06 | 14.76 |
| 6 | Charles Circle - Charles St at Cambridge St | Boston | 19 | 178.7 | 18.75 | 12.22 |
| 7 | Ames St at Main St | Cambridge | 19 | 147.8 | 17.54 | 14.63 |
| 8 | Commonwealth Ave at Agganis Way | Boston | 15 | 129.6 | 17.49 | 15.13 |
| 9 | MIT at Mass Ave / Amherst St | Cambridge | 31 | 273.7 | 17.26 | 14.44 |
| 10 | Forsyth St at Huntington Ave | Boston | 15 | 124.9 | 16.93 | 15.29 |
| 11 | Boylston St at Fairfield St | Boston | 19 | 151.4 | 16.03 | 12.25 |
| 12 | Landmark Center - Brookline Ave at Park Dr | Boston | 15 | 118.6 | 15.82 | 12.38 |
| 13 | Longwood Ave at Binney St | Boston | 15 | 99.3 | 14.72 | 11.93 |
| 14 | Boylston St at Jersey St | Boston | 15 | 106.6 | 14.19 | 11.26 |
| 15 | Harvard Square at Brattle St / Eliot St | Cambridge | 15 | 102.7 | 13.94 | 10.46 |

**`bq2_rebalancing_hotspots_good_days`** (top 15 by |net flow| per dock; net flow = arrivals − departures)

| # | Station | Municipality | Docks | Departures/day | Arrivals/day | Net flow/day | Net flow/dock | Action |
|---|---|---|---|---|---|---|---|---|
| 1 | Ames St at Main St | Cambridge | 19 | 147.8 | 185.4 | **+37.6** | +1.98 | Fills: remove bikes |
| 2 | Longwood Ave at Binney St | Boston | 15 | 99.3 | 121.5 | +22.2 | +1.48 | Fills: remove bikes |
| 3 | St. Alphonsus St at Tremont St | Boston | 18 | 68.0 | 57.8 | −10.2 | −0.56 | Empties: deliver bikes |
| 4 | Government Center - Cambridge St at Court St | Boston | 40 | 66.0 | 47.4 | **−18.7** | −0.47 | Empties: deliver bikes |
| 5 | The Overlook at St. Gabriel's | Boston | 19 | 20.9 | 12.6 | −8.4 | −0.44 | Empties: deliver bikes |
| 6 | Museum of Science | Cambridge | 19 | 29.3 | 21.1 | −8.2 | −0.43 | Empties: deliver bikes |
| 7 | Newmarket Square T Stop - Massachusetts Ave at Newmarket Square | Boston | 15 | 36.1 | 42.5 | +6.5 | +0.43 | Fills: remove bikes |
| 8 | Mass Ave at Albany St | Cambridge | 18 | 109.3 | 101.6 | −7.8 | −0.43 | Empties: deliver bikes |
| 9 | Tremont St at Hamilton Pl | Boston | 19 | 31.5 | 23.5 | −8.0 | −0.42 | Empties: deliver bikes |
| 10 | MIT at Mass Ave / Amherst St | Cambridge | 31 | 273.7 | 261.5 | −12.1 | −0.39 | Empties: deliver bikes |
| 11 | One Memorial Drive | Cambridge | 19 | 30.3 | 23.1 | −7.2 | −0.38 | Empties: deliver bikes |
| 12 | 75 Binney St | Cambridge | 18 | 44.0 | 37.3 | −6.8 | −0.38 | Empties: deliver bikes |
| 13 | Tremont St at Court St | Boston | 19 | 67.2 | 60.1 | −7.1 | −0.38 | Empties: deliver bikes |
| 14 | Craigie St at Summer St | Somerville | 19 | 25.2 | 18.3 | −7.0 | −0.37 | Empties: deliver bikes |
| 15 | Bunker Hill Community College | Boston | 23 | 26.9 | 18.6 | −8.3 | −0.36 | Empties: deliver bikes |

## 7.4 Answers to the business questions

**BQ1: How much does wet or extreme weather reduce Bluebikes demand, and which municipalities lose the
most rides per dock on wet days compared with dry days?**

* **Rain is the biggest effect.** Heavy rain (≥ 0.25 in) cuts demand by **38 % on weekdays**
  (12,585 vs 20,190 trips/day) and **61 % on weekends and holidays** (6,991 vs 18,102). Light rain barely
  moves weekday demand (−4.8 %; members −2.2 %) but costs 23 % on weekends. Casual riders drop more than
  members in every wet category (heavy-rain weekdays: −45.0 % vs −34.5 %), so the loss is concentrated in
  discretionary riding.
* **Heat matters too.** On dry days above 90 °F the system averages 16,446 trips/day, about 17 % below the
  ~19,900 on 65–89 °F dry days. Weekdays alone show the same gap (17,209 vs ~20,500), so the
  weekday/weekend mix does not explain it.
* **Municipalities.** Every municipality loses demand on wet days. Per dock, the outer municipalities are
  the most sensitive: **Revere (−44 %)**, Watertown (−36 %), Arlington (−35 %), Everett (−33 %). The dense
  core is the least sensitive: **Cambridge (−23 %)**, Brookline (−24 %), Newton (−26 %), Somerville (−27 %),
  Boston (−29 %). In absolute terms Boston (≈ 3,061 departures per wet day) and Cambridge (≈ 1,265) lose
  the most, because they hold most of the docks.
* **So:** forecast heavy-rain days are the natural window for maintenance and lighter rebalancing,
  especially in the outer municipalities, where relative demand falls furthest.

**BQ2: On good riding days, which stations are under the most pressure, and should be prioritized
for rebalancing or dock expansion?**

* **Turnover.** On the 56 good riding days (dry, high 65–89 °F) the busiest docks turn over **14–26 times
  a day**, led by **Central Square at Mass Ave / Essex St (25.8×)** and Harvard Square at Mass Ave/ Dunster
  (22.8×). **The top five all sit on Mass Ave.** All 15 run hotter on good days than on other days (e.g.
  25.8 vs 20.9). These are the candidates for extra docks or valet service.
* **Imbalance.** **Ames St at Main St** (Kendall Square) gains **37.6 bikes a day** (+1.98 per dock) and
  Longwood Ave at Binney St gains 22.2 (+1.48 per dock): bikes must be **removed** there.
  **Government Center - Cambridge St at Court St** loses **18.7 a day**, MIT at Mass Ave / Amherst St 12.1
  and St. Alphonsus St at Tremont St 10.2 (the largest loss per dock, −0.56): bikes must be **delivered**
  there.
* **So:** schedule good-day removals at Ames St and Longwood Ave and deliveries to Government Center, MIT
  and St. Alphonsus St; prioritize dock expansion along the Mass Ave corridor.

The same answers, regenerated from the latest query results, are in
[`docs/generated/business_answers.md`](generated/business_answers.md) and on the Findings slides of the
report deck (`report/DS4300_Project2_Bluebikes_ELT.pdf`).
