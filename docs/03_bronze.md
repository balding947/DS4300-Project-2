# Step 3 — Extract and load: the bronze layer in S3

Code: [`pipeline/step3_extract_load.py`](../pipeline/step3_extract_load.py), plain Python (psycopg, pymongo,
boto3), run by `docker compose up` after Step 2.
Evidence: [`docs/generated/step3_extract_load.md`](generated/step3_extract_load.md) and one manifest per
dataset in [`docs/generated/manifests/`](generated/manifests/).

## 3.1 Extract with no transformation

| Dataset | Extract | Bronze object | Format and why |
|---|---|---|---|
| bluebikes_trips | `COPY (SELECT * FROM public.trips) TO STDOUT WITH (FORMAT csv, HEADER true)` | `raw/bluebikes_trips/<date_loaded>/trips.csv.gz` | CSV is the dataset's native format; gzip shrinks the export to about 62 MB and Spark reads `.csv.gz` directly. The gzip header time is fixed (`mtime=0`), so the same data always gives the same bytes (same MD5). |
| gbfs_station_information | `db.station_information.find({}).sort({_id: 1})` | `raw/gbfs_station_information/<date_loaded>/station_information.jsonl` | JSON Lines: one MongoDB document per line, written with MongoDB's relaxed Extended JSON, so nested objects and arrays are untouched. Spark reads JSON Lines line by line, in parallel. |
| gbfs_system_regions | `db.system_regions.find({}).sort({_id: 1})` | `raw/gbfs_system_regions/<date_loaded>/system_regions.jsonl` | as above |
| noaa_daily_weather | `db.daily_summaries.find({}).sort({_id: 1})` | `raw/noaa_daily_weather/<date_loaded>/daily_summaries.jsonl` | as above; values stay space-padded strings, exactly as stored |

`<date_loaded>` is the UTC date of the run (`LOAD_DATE` in [`config.py`](../pipeline/config.py); it can
be overridden with the `LOAD_DATE` environment variable). The bucket lives in Floci's S3 (the local AWS
emulator that `docker compose up` starts); boto3 reaches it at `http://floci:4566` with path-style URLs.
The bucket layout after a run:

```
s3://ds4300-bluebikes/
  raw/bluebikes_trips/2026-12-12/            trips.csv.gz                  + _manifest.json
  raw/gbfs_station_information/2026-12-12/   station_information.jsonl     + _manifest.json
  raw/gbfs_system_regions/2026-12-12/        system_regions.jsonl          + _manifest.json
  raw/noaa_daily_weather/2026-12-12/         daily_summaries.jsonl         + _manifest.json
  warehouse/                                 Iceberg silver and gold tables (Steps 4-5)
  athena-results/                            Athena query output (Step 7)
```

Floci keeps its state in the `flocidata` Docker volume (`FLOCI_STORAGE_MODE=persistent`), so the bucket
survives between runs and a second run really meets the first run's objects.

## 3.2 Manifest per dataset

Every load writes `_manifest.json` next to the data file in S3; a copy goes to
`docs/generated/manifests/<dataset>.json`. Fields:

* `source_system`, `source_object`, `extract_query`, `transformation_applied` ("none")
* `extract_started_at_utc`, `extract_finished_at_utc`, `date_loaded`, `s3_prefix`
* `files[]`: `file_name`, `s3_key`, `format`, `bytes`, `md5`, `rows`
* `row_count_step2_baseline`, `row_count_in_source_at_extract`, `row_count_extracted`, `row_count_in_s3`,
  `counts_match_baseline`, `objects_replaced_in_prefix`

Example ([`manifests/bluebikes_trips.json`](generated/manifests/bluebikes_trips.json); timestamps
shortened):

```json
{
  "dataset": "bluebikes_trips",
  "source_system": "PostgreSQL 16",
  "source_object": "database bluebikes, table public.trips",
  "extract_query": "COPY (SELECT * FROM public.trips) TO STDOUT WITH (FORMAT csv, HEADER true)",
  "transformation_applied": "none (values exported exactly as stored in the source system)",
  "extract_started_at_utc": "2026-12-12T…", "extract_finished_at_utc": "2026-12-12T…",
  "date_loaded": "2026-12-12",
  "files": [{"file_name": "trips.csv.gz", "s3_key": "raw/bluebikes_trips/2026-12-12/trips.csv.gz",
             "format": "CSV with header row, gzip-compressed", "bytes": 61858467,
             "md5": "2e33a4e2d1653172c7e47bf3ed3d0d6e", "rows": 1668165}],
  "row_count_step2_baseline": 1668165, "row_count_in_source_at_extract": 1668165,
  "row_count_extracted": 1668165, "row_count_in_s3": 1668165,
  "counts_match_baseline": true, "objects_replaced_in_prefix": 2
}
```

## 3.3 Loaded counts match Step 2

`row_count_in_s3` is not taken from the extract. After the upload the step reads each object back from S3
and counts it again: CSV rows minus the header for the trips, lines for the JSON Lines files. If any
count differs from the Step 2 baseline, the step exits with an error and the pipeline stops.

| Dataset | Step 2 baseline | In source at extract | Rows in S3 | Match |
|---|---|---|---|---|
| bluebikes_trips | 1,668,165 | 1,668,165 | 1,668,165 | yes |
| gbfs_station_information | 596 | 596 | 596 | yes |
| gbfs_system_regions | 17 | 17 | 17 | yes |
| noaa_daily_weather | 92 | 92 | 92 | yes |

Step 4 confirms the same counts again when Spark reads the raw files (see
[06_validation.md](06_validation.md)).

## 3.4 Safe to run twice on the same day

How:

1. Before writing, the step deletes everything under `raw/<dataset>/<date_loaded>/`.
2. It writes fixed file names (`trips.csv.gz`, `station_information.jsonl`, …), then `_manifest.json`.
3. Downstream steps read only the newest `date_loaded` folder that has a manifest, so an older day's copy
   is never read twice, and the Iceberg tables are rebuilt with `CREATE OR REPLACE`.

A second run on the same day therefore replaces the day's objects instead of adding to them.

Evidence. Two full `docker compose up` runs on 2026-12-12 against Floci's S3, the first on empty
volumes, the second on the volume the first one left behind:

| Run | Objects already in each prefix (replaced) | Objects in each prefix afterwards | Rows in S3 |
|---|---|---|---|
| 1 (empty volumes) | 0 | 2 | 1,668,165 / 596 / 17 / 92 |
| 2 (same day) | 2 | 2 | 1,668,165 / 596 / 17 / 92 |

After run 2 we listed the bucket directly through the S3 API: every `raw/<dataset>/2026-12-12/` prefix
holds exactly 2 objects (the data file and `_manifest.json`).

* `trips.csv.gz` has the same MD5 (`2e33a4e2d1653172c7e47bf3ed3d0d6e`) in both runs, and the same as in
  our earlier test runs.
* The JSON Lines files have different MD5s from run to run. Step 2 re-inserts the MongoDB documents on
  every run, so MongoDB assigns them new `_id` ObjectIds, and the `_id` is part of each exported line.
  Row counts, every silver and gold count, and every query result were identical in both runs.
