"""Central configuration for the Bluebikes ELT pipeline.

Anything that differs between machines (endpoint, bucket, credentials, hosts) comes from environment
variables (set in docker-compose.yml). Anything that defines *what* the project analyses
(study period, source files, table names) is a constant in this file.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timezone
from pathlib import Path

# --------------------------------------------------------------------------------------
# AWS services (S3, Glue Data Catalog, Athena, STS)
#   The pipeline uses the normal AWS APIs (boto3, Iceberg's GlueCatalog). docker compose points
#   every client at Floci, a local AWS emulator, with AWS_ENDPOINT_URL=http://floci:4566, so no
#   AWS account is needed. The endpoint URL is the only thing that would change for real AWS.
# --------------------------------------------------------------------------------------
AWS_ENDPOINT_URL = os.getenv("AWS_ENDPOINT_URL", "").strip() or None
AWS_TARGET = f"Floci (local AWS emulator) at {AWS_ENDPOINT_URL}" if AWS_ENDPOINT_URL else "Amazon Web Services"

S3_BUCKET = os.getenv("S3_BUCKET", "").strip()
AWS_REGION = (os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1").strip()
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "").strip() or "primary"

# Bronze partition raw/<dataset>/<LOAD_DATE>/ = UTC calendar date of the run (overridable).
LOAD_DATE = os.getenv("LOAD_DATE", "").strip() or datetime.now(timezone.utc).date().isoformat()

# --------------------------------------------------------------------------------------
# Source systems
# --------------------------------------------------------------------------------------
PG_CONN = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "dbname": os.getenv("PGDATABASE", "bluebikes"),
    "user": os.getenv("PGUSER", "bluebikes"),
    "password": os.getenv("PGPASSWORD", "bluebikes"),
}
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")

# --------------------------------------------------------------------------------------
# Folders inside the container (bind-mounted from the repository)
# --------------------------------------------------------------------------------------
APP_DIR = Path(__file__).resolve().parent.parent
DOWNLOAD_DIR = APP_DIR / "data" / "downloads"
GENERATED_DIR = APP_DIR / "docs" / "generated"
RESULTS_DIR = APP_DIR / "results"
SQL_DIR = Path(__file__).resolve().parent / "sql"

# --------------------------------------------------------------------------------------
# Study period: the most recent complete calendar quarter when the project was built
# --------------------------------------------------------------------------------------
STUDY_START = date(2026, 7, 1)
STUDY_END = date(2026, 9, 30)
# Federal holidays inside the study period; treated like weekend days ("Weekend/Holiday").
HOLIDAYS = {"2026-07-03": "Independence Day (observed)", "2026-09-07": "Labor Day"}

# Business rules used by the curated layer (documented in docs/05_integration.md)
LIGHT_RAIN_MIN_IN = 0.01      # precipitation >= 0.01" -> at least "Light rain" (wet day)
HEAVY_RAIN_MIN_IN = 0.25      # precipitation >= 0.25" -> "Heavy rain"
GOOD_DAY_TMAX_MIN_F = 65      # good riding day = dry AND 65 <= daily high <= 89 F
GOOD_DAY_TMAX_MAX_F = 89
OUTLIER_TRIP_SECONDS = 24 * 3600  # trips longer than a day are flagged (lost/unreturned bikes)
NEAR_DUPLICATE_SECONDS = 2    # same stations, bike and rider type, start AND end this close -> flagged
MIN_GOOD_DAYS_TO_RANK = 10    # BQ2 ranks only stations in service on at least this many good riding days

# --------------------------------------------------------------------------------------
# Public sources (downloaded once into data/downloads and cached)
# --------------------------------------------------------------------------------------
TRIP_BASE_URL = "https://s3.amazonaws.com/hubway-data/"
# Each Q3 file holds the trips that ENDED in its month: the July file includes 87 trips that started on
# 2026-06-30, and no trip in the September file ends after 2026-09-30 (Step 2 records each file's start
# and end months). The October file does not hold the trips that started on 2026-09-30 and ended in
# October: Bluebikes cut it by START month (checked once, see docs/02_source_systems.md), so those trips
# are in no file and are not loaded. Trips that started before the study period stay in silver, flagged.
TRIP_FILES = [
    "202607-bluebikes-tripdata.zip",
    "202608-bluebikes-tripdata.zip",
    "202609-bluebikes-tripdata.csv",  # Bluebikes published September unzipped
]
TRIP_COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]

GBFS_STATION_INFO_FILE = "gbfs_station_information.json"
GBFS_STATION_INFO_URL = "https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json"
GBFS_REGIONS_FILE = "gbfs_system_regions.json"
GBFS_REGIONS_URL = "https://gbfs.lyft.com/gbfs/1.1/bos/en/system_regions.json"

NOAA_STATION = "USW00014739"  # Boston Logan International Airport, MA
NOAA_FILE = f"noaa_daily_summaries_{NOAA_STATION}_{STUDY_START}_{STUDY_END}.json"
NOAA_URL = (
    "https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries"
    f"&stations={NOAA_STATION}&startDate={STUDY_START}&endDate={STUDY_END}"
    "&format=json&units=standard&includeStationName=true&includeStationLocation=1"
)

# SHA-256 of the exact files the documented results come from. Step 2 checks every source file
# against them and warns if one differs (for example because Bluebikes re-published a month), since
# every count in docs/generated/ would then change too.
SOURCE_SHA256 = {
    "202607-bluebikes-tripdata.zip": "77a447f9b8cbe364175d9157b3a583085d7497537f8aa4a626373dc705cd3f18",
    "202608-bluebikes-tripdata.zip": "bbefb7b2d77bcd9ccaad50d1228a7226ab434c19006357a415a86f5b2dc18c23",
    "202609-bluebikes-tripdata.csv": "291694b1c66e62eeafa6f458a7188e5f3b5aaa8f035b68e9d8702fde6fc71ce3",
    GBFS_STATION_INFO_FILE: "c49675d840fea973fa93e59a1e9421783807a0ad6aabf6a5b8caf334cae4acb1",
    GBFS_REGIONS_FILE: "cc1ee42921f15aa9554074a33e8aa952b9d78770a7b7eb18fab41febd2346ba8",
    NOAA_FILE: "4805c19c172bfb2cb2f10966da0ece9ce636363ecf722307744ba119a2540c40",
}

# --------------------------------------------------------------------------------------
# Bronze datasets: where each one lives in the source systems and its file name in S3
# --------------------------------------------------------------------------------------
DATASETS = {
    "bluebikes_trips": {
        "system": "PostgreSQL 16", "location": "database bluebikes, table public.trips",
        "file": "trips.csv.gz", "format": "CSV with header row, gzip-compressed",
    },
    "gbfs_station_information": {
        "system": "MongoDB 7", "db": "gbfs", "collection": "station_information",
        "location": "database gbfs, collection station_information",
        "file": "station_information.jsonl", "format": "JSON Lines (MongoDB Extended JSON, one document per line)",
    },
    "gbfs_system_regions": {
        "system": "MongoDB 7", "db": "gbfs", "collection": "system_regions",
        "location": "database gbfs, collection system_regions",
        "file": "system_regions.jsonl", "format": "JSON Lines (MongoDB Extended JSON, one document per line)",
    },
    "noaa_daily_weather": {
        "system": "MongoDB 7", "db": "noaa", "collection": "daily_summaries",
        "location": "database noaa, collection daily_summaries",
        "file": "daily_summaries.jsonl", "format": "JSON Lines (MongoDB Extended JSON, one document per line)",
    },
}

# --------------------------------------------------------------------------------------
# Lakehouse (Iceberg) names
# --------------------------------------------------------------------------------------
CATALOG = "lake"                 # Spark catalog name (Iceberg GlueCatalog)
SILVER_DB = "bluebikes_silver"   # cleaned tables  (Glue database)
GOLD_DB = "bluebikes_gold"       # curated tables  (Glue database; the Athena saved queries read it)
ATHENA_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"


def check_storage_config() -> None:
    """Stop early with an actionable message if the AWS settings are missing."""
    problems = []
    if not S3_BUCKET:
        problems.append("S3_BUCKET is not set (docker-compose.yml sets it)")
    if not (os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY")):
        problems.append("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY are not set (docker-compose.yml sets them for Floci)")
    if problems:
        raise SystemExit("Configuration error:\n  - " + "\n  - ".join(problems))
