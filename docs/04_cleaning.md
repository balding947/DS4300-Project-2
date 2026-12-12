# Step 4 — Cleaning with Spark: the silver layer (Iceberg)

Code: [`pipeline/step4_clean.py`](../pipeline/step4_clean.py) and helpers in
[`pipeline/spark_utils.py`](../pipeline/spark_utils.py).
Evidence: [`docs/generated/step4_cleaning_report.md`](generated/step4_cleaning_report.md).

## 4.1 Reading the raw files in S3

PySpark 3.5 (local mode inside the pipeline container) reads the newest `date_loaded` folder of each
dataset straight from S3 (Floci's S3 at `http://floci:4566`) through the S3A connector
(`s3a://ds4300-bluebikes/raw/<dataset>/<date_loaded>/…`):
`spark.read.csv(...)` for `trips.csv.gz` and `spark.read.json(...)` for the JSON Lines files. Nothing is
copied to local disk first. The row counts Spark reads equal the manifests (1,668,165 / 596 / 17 / 92);
Step 6 checks this again.

## 4.2 Explicit data types for every attribute

Every file is read with an **explicit, all-string schema**, so Spark never infers or silently converts a
value at read time. For the trip CSV, `enforceSchema=false` makes Spark check the file header against the
schema. Every column is then cast explicitly:

| Silver table | Typed columns |
|---|---|
| `trips` | `ride_id`, `rideable_type`, `member_casual`, station names and ids: STRING · `started_at`, `ended_at`: TIMESTAMP_NTZ (local Boston wall-clock time, as published) · `start_lat/lng`, `end_lat/lng`, `duration_minutes`: DOUBLE · `trip_date`, `end_date`, `bronze_date_loaded`: DATE · `start_hour`: INT · `is_duration_outlier`, `in_study_period`, `is_probable_duplicate`: BOOLEAN |
| `stations` | codes, names, URIs: STRING · `lat`, `lon`: DOUBLE · `capacity`, `rental_method_count`, `eightd_service_count`: INT · `has_kiosk`, `electric_bike_surcharge_waiver`, `eightd_has_key_dispenser`: BOOLEAN |
| `station_rental_methods` | `station_short_name`, `rental_method`: STRING |
| `station_eightd_services` | `station_short_name`, `service_json`: STRING |
| `regions` | `region_id`, `region_name`: STRING |
| `weather_daily` | `weather_date`: DATE · `prcp_in`, `snow_in`, `avg_wind_mph`, wind speeds, `latitude`, `longitude`, `elevation_m`: DOUBLE · `tmax_f`, `tmin_f`, wind directions: INT · `wt_fog`, `wt_heavy_fog`, `wt_thunder`, `wt_smoke_haze`: BOOLEAN (true if the NOAA flag is present that day) |

NOAA pads its values with spaces (`"  230"`); they are trimmed before casting (92 of 92 documents had
padded values). A failed cast would leave a NULL where the raw value was present, so the step counts
those for every typed column. Result: **0 cast failures** across 25 typed columns. A schema-drift check
also compares the fields Spark would infer against the explicit schemas. Result: no unexpected fields.

## 4.3 Flattening nested JSON and exploding arrays

| GBFS field | Shape | Silver result |
|---|---|---|
| `rental_uris {android, ios}` | nested object | flattened into `stations.rental_uri_android`, `stations.rental_uri_ios` |
| `rental_methods [...]` | array | exploded into child table **`station_rental_methods`**: one row per station × method, **1,192 rows** (596 stations × 2 methods) |
| `eightd_station_services [...]` | array | exploded into child table **`station_eightd_services`**: **0 rows** (the array is empty for every station in this snapshot; the table exists so the pipeline still works if the feed fills it) |

The array lengths are also kept on the parent row (`rental_method_count`, `eightd_service_count`), and
each child row carries `station_short_name`, the parent's join key.

## 4.4 Normalizing the join keys

`normalize_key()` in `spark_utils.py`: strip diacritical marks (`translate` of accented letters to
plain ones), remove all whitespace, upper-case, and turn empty strings into NULL. It is applied to every
join key: trip `start_station_id` / `end_station_id` / `ride_id`, GBFS `short_name` and `region_id`, the
regions' `region_id`, and the NOAA station id. Display text (names) only gets whitespace trimmed and
collapsed.

| Dataset | Key | Rows changed by normalization |
|---|---|---|
| bluebikes_trips | start_station_id | 372 |
| bluebikes_trips | end_station_id | 436 |
| bluebikes_trips | ride_id | 0 |
| gbfs_station_information | short_name → station_short_name | 1 |
| gbfs_station_information | region_id | 0 |

All changes come from the same code: `"T32007 "` (Salem State University) has a trailing space in both
the trip files and the GBFS feed. Without normalization those 372 + 436 trip rows would still match,
but only by accident, and any trip written without the space would not.

**Leading zeros.** Keys are always read and kept as strings, so no zeros can be lost. 0 of the 622
distinct station codes are purely numeric, so no zero-padding is needed, and the NOAA station
`USW00014739` stays text.

## 4.5 Duplicates: checked, removed or flagged, counted

| Dataset | Key | NULL-key rows dropped | Exact duplicate rows | Duplicate-key rows removed | Clean rows |
|---|---|---|---|---|---|
| trips | `ride_id` | 0 | 0 | 0 | 1,668,165 |
| stations | `station_short_name` | 0 | 0 | 0 | 596 |
| regions | `region_id` | 0 | 0 | 0 | 17 |
| weather_daily | (`weather_station_id`, `weather_date`) | 0 | 0 | 0 | 92 |

Method: rows whose key is NULL are dropped and counted; exact duplicate rows are counted with
`dropDuplicates()`; for each key only the first row (`row_number() = 1`) is kept and the rest are
counted as removed. **Logical trip duplicates**, meaning the same start and end timestamps to the
millisecond, stations, bike type and rider type under a different `ride_id`, are *flagged*
(`is_probable_duplicate`) rather than deleted, because two friends can start together: **0 flagged**.
`Hingham` is the name of two different region ids; that is not a duplicate (different keys) and is
reported, not removed.

Other flags on `silver.trips` (kept, never deleted):

| Flag | Rows | Used later |
|---|---|---|
| `is_duration_outlier` (> 24 h or negative) | 1,154 | excluded from duration averages, still counted as demand |
| `in_study_period = false` (started 2026-06-30, inside the July file) | 87 | excluded from day-level metrics |
| `start_station_id IS NULL` (e-bike unlocked away from a dock) | 1,012 | kept in `trips_enriched`, no station join |
| `end_station_id IS NULL` | 3,516 | kept in `trips_enriched`, no station join |

## 4.6 Silver Iceberg tables

Written with `DataFrame.writeTo(...).using("iceberg").createOrReplace()`, format-version 2,
Parquet/Snappy files (readable by Athena), into the `bluebikes_silver` namespace, a **Glue database**
created and filled by Iceberg's `GlueCatalog` (data under `s3://ds4300-bluebikes/warehouse/`).

| Table | Rows | One row = |
|---|---|---|
| `bluebikes_silver.trips` | 1,668,165 | one trip |
| `bluebikes_silver.stations` | 596 | one GBFS station |
| `bluebikes_silver.station_rental_methods` | 1,192 | one station × rental method |
| `bluebikes_silver.station_eightd_services` | 0 | one station × 8D service |
| `bluebikes_silver.regions` | 17 | one GBFS region id |
| `bluebikes_silver.weather_daily` | 92 | one weather station × day |

Every silver row keeps its lineage: `bronze_date_loaded` (which raw folder it came from) and, for the
MongoDB datasets, `source_document_id` (the MongoDB `_id`).
