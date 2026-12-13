# Step 5 — Integration: joins and the curated (gold) layer

Code: [`pipeline/step5_integrate.py`](../pipeline/step5_integrate.py).
Evidence: [`docs/generated/step5_integration_report.md`](generated/step5_integration_report.md).

## 5.1 The joins (all on keys normalized in Step 4)

| Join | Left key | Right key | Type |
|---|---|---|---|
| Trips → GBFS stations (start) | `silver.trips.start_station_id` | `silver.stations.station_short_name` | left |
| Trips → GBFS stations (end) | `silver.trips.end_station_id` | `silver.stations.station_short_name` | left |
| GBFS stations → GBFS regions | `silver.stations.region_id` | `silver.regions.region_id` | left |
| Trips → NOAA weather | `silver.trips.trip_date` (local date of `started_at`) | `silver.weather_daily.weather_date` | left |

Left joins keep every trip; boolean flags `start_station_matched`, `end_station_matched` and
`weather_matched` record which joins succeeded, so failed joins can be counted and filtered rather than
silently dropped. For station-day arrivals the trip's *end* date is used (a trip that starts at 23:50
arrives the next day).

**Study scope.** Gold keeps the trips that started *or* ended between 2026-07-01 and 2026-09-30: all
1,668,165 trips of the three Q3 files. 87 of them started on the evening of June 30 (Bluebikes files a
trip under the month it ended); they count as July 1 arrivals but not as departures. A trip outside the
scope would be counted in the Step 5 report and left out of gold; the Q3 files contain none.

## 5.2 Rows that fail to join, on each side, and hypotheses

| Join | Side | Rows that fail | Detail (from the data) | Hypothesis |
|---|---|---|---|---|
| Trips → GBFS (start) | trips | **1,012** of 1,668,165 | `start_station_id` is NULL; all 1,012 are e-bikes, all have start coordinates | E-bikes can be unlocked anywhere (dockless), so the trip has no start station. |
| Trips → GBFS (start) | trips | **82,750** | 37 station codes absent from the GBFS snapshot. Largest: A32046 Canal St at Causeway St (10,237), B32000 Newbury St at Hereford St (9,505), D32081 Boylston T Stop (6,678) | The GBFS snapshot is from December, the trips from July–September. Most of the 37 are likely seasonal stations removed for the winter (or retired/renumbered since). Two are not public stations: X32999 "18 Dorrance Warehouse" (102 trips, staff moving bikes) and BCBS01 "BCBS Hingham" (2 trips, probably a private/event station). |
| Trips → GBFS (start) | GBFS stations | **11** of 596 | never used as a start station in Q3, e.g. M32102–M32105 (Cambridge), A320469 100 South Campus Dr, C602635 Oxford Park, T32012 Salem MBTA - Lower Level | Opened after September (new Cambridge stations), or not in public service yet. Z32999 looks like a placeholder/test code. |
| Trips → GBFS (end) | trips | **3,279** | `end_station_id` is NULL: 2,105 e-bikes, 1,174 classic bikes; 1,145 have no end coordinates either. (237 more e-bike trips had an end-station name but no code; Step 4 restored their codes from the name: 221 now join, 16 point to codes missing from the December snapshot.) | E-bikes can be parked off-dock. Classic bikes cannot, so those are most likely lost, stolen or force-ended trips (the missing coordinates point the same way). |
| Trips → GBFS (end) | trips | **82,635** | the same 37 missing codes | as above |
| Trips → NOAA | trips | **87** | `trip_date` 2026-06-30 for all 87; every one ended on 2026-07-01 | Verified, not just hypothesized: Bluebikes files a trip under the month it *ended* (Step 2 records each file's start and end months; [02_source_systems.md §2.4](02_source_systems.md#24-how-bluebikes-cuts-the-monthly-files-and-the-study-periods-edges)). The study period (and the weather download) starts on July 1, so these trips have no weather day by design; they stay in `trips_enriched`, count as July 1 arrivals, and are not counted as departures. |
| Trips → NOAA | weather days | **0** of 92 | every study day has trips | — |
| GBFS stations → regions | stations | **42** of 596 | `region_id` is NULL, e.g. Derby Street, Hawthorne Boulevard, Haines Square, Hormel Stadium; by code letter: 18 `T` (Salem), 15 `F` (Medford), 6 `G` (Malden), 3 others | Stations in newer service areas without a region assigned in the feed. Kept, labeled `Unassigned (no region_id)`. |
| GBFS stations → regions | stations | **0** | `region_id` not found in `system_regions` | — |
| GBFS stations → regions | regions | **7** of 17 | region ids with no stations: Unassigned, Lyft, Motivate, 8D, Quincy, Hingham (two ids) | Operator, legacy or placeholder regions, plus areas with no docked stations in the snapshot. |

Overall: 95.0 % of trips match a GBFS start station (1,584,403) and 94.9 % an end station (1,582,251);
99.995 % match a weather day (1,668,078). A December GBFS snapshot is the largest source of failed joins.
The fix is to snapshot the feed during the study period (see Limitations in the report).

## 5.3 Curated (gold) Iceberg tables and what one row represents

Namespace `bluebikes_gold` (a Glue database). All three tables are rebuilt with
`CREATE OR REPLACE` on every run.

### `bluebikes_gold.trips_enriched` — 1,668,165 rows

**One row = one Bluebikes trip** (unique `ride_id`) from the Q3 2026 trip files, with the GBFS
attributes of its start and end stations (current GBFS station name, municipality, dock capacity) and
the Boston Logan weather of the trip's calendar day (`prcp_in`, `tmax_f`, `tmin_f`, `precip_category`,
`temp_band`, `is_wet_day`, `is_good_riding_day`, `day_of_week`, `day_type`), plus the match flags
`start_station_matched`, `end_station_matched`, `weather_matched` and the Step 4 quality flags
(`is_duration_outlier`, `in_study_period`, `ended_in_study_period`, `is_probable_duplicate`,
`is_near_duplicate`, `start_station_id_restored`, `end_station_id_restored`). It is the integrated,
row-level table: all three datasets meet here.

### `bluebikes_gold.station_day_weather` — 52,886 rows

**One row = one GBFS station on one calendar day of its service window**: the days from the first to
the last day the station was used (as a start or an end station) in the study period, *including days
in that window with zero trips*, so averages are not biased toward busy days. 553 of the 585 stations
were in service all 92 days. 18 opened more than a week into the quarter (e.g. Hastings Square on
September 8, six Brookline stations in August) and 1 closed more than a week early. A full 585 × 92
grid (53,820 rows, the first version of this table) counted the 934 days before a station existed as
zero-demand days and pulled per-dock averages down where stations were added. The service-window bounds
are in the columns `first_active_date`, `last_active_date` and `days_in_service`. Columns: departures (trips that started there that day; member,
casual and e-bike splits), arrivals (trips that ended there that day), `net_flow = arrivals − departures`,
per-dock metrics (`departures_per_dock`, `arrivals_per_dock`, `turnover_per_dock = (departures +
arrivals) / capacity`, `net_flow_per_dock`), the station's municipality and capacity, and the day's
weather categories. Unique key (`station_id`, `trip_date`). Used by BQ1 (municipalities per dock) and
BQ2 (turnover, imbalance).

### `bluebikes_gold.daily_weather_ridership` — 92 rows

**One row = one calendar day of the study period**: system-wide trips (every trip that started that day,
including dockless starts and stations missing from GBFS), member/casual and classic/e-bike counts and
shares, trips from GBFS stations, average and exact median duration (outliers > 24 h excluded), the
stations and docks in service that day (the capacity of the stations in their service window: 9,894 docks
on July 1, up to 10,253), trips per dock in service, near-duplicate trips, and the day's weather
(`prcp_in`, `tmax_f`, `precip_category`, `temp_band`, `is_wet_day`, `is_good_riding_day`, `day_of_week`,
`day_type`). Unique key `trip_date`. Used by BQ1.

### Business rules (in [`config.py`](../pipeline/config.py))

| Rule | Definition |
|---|---|
| Wet day | precipitation ≥ 0.01 in |
| Precipitation category | Dry (< 0.01 in) · Light rain (0.01–0.24 in) · Heavy rain (≥ 0.25 in) |
| Temperature band (daily high) | Cool < 65 °F · Pleasant 65–79 °F · Warm 80–89 °F · Hot ≥ 90 °F |
| Good riding day | dry **and** daily high 65–89 °F (56 of the 92 days) |
| Day type | Weekend/Holiday = Saturday, Sunday, 2026-07-03 (Independence Day observed), 2026-09-07 (Labor Day); otherwise Weekday |
| Duration outlier | trip longer than 24 h or negative; excluded from duration averages, still counted as demand |
| Per-dock measures | divide by the station's GBFS `capacity`, so every station must list at least one dock; Step 6 checks `capacity > 0` on every station-day row and fails the run otherwise (this snapshot: 6 to 53 docks per station) |
| Weather comparison (saved queries) | a wet or hot day is compared with the dry (for heat: dry 65–89 °F) days of the **same month and day type**, because demand grows from July to September and the weather is not spread evenly over the months |
