"""Central configuration for the Bluebikes ELT pipeline.

Anything that differs between machines (bucket, credentials, hosts) comes from environment
variables (.env / docker compose). Anything that defines *what* the project analyses
(study period, source files, table names) is a constant in this file.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timezone
from pathlib import Path

# --------------------------------------------------------------------------------------
# Run mode
#   "aws"   -> Amazon S3 + AWS Glue Data Catalog + Amazon Athena   (the graded configuration)
#   "local" -> local S3-compatible store + Iceberg Hadoop catalog + Spark SQL (offline test)
# --------------------------------------------------------------------------------------
MODE = os.getenv("PIPELINE_MODE", "aws").strip().lower()
IS_AWS = MODE == "aws"

S3_BUCKET = os.getenv("S3_BUCKET", "").strip()
AWS_REGION = (os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1").strip()
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "").strip() or None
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

# --------------------------------------------------------------------------------------
# Public sources (downloaded once into data/downloads and cached)
# --------------------------------------------------------------------------------------
TRIP_BASE_URL = "https://s3.amazonaws.com/hubway-data/"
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
CATALOG = "lake"                 # Spark catalog name (GlueCatalog in AWS mode)
SILVER_DB = "bluebikes_silver"   # cleaned tables  (Glue database)
GOLD_DB = "bluebikes_gold"       # curated tables  (Glue database, Athena views live here)
ATHENA_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"


def check_storage_config() -> None:
    """Stop early with an actionable message if the S3 settings are missing."""
    problems = []
    if not S3_BUCKET or "CHANGE-ME" in S3_BUCKET:
        problems.append("S3_BUCKET is not set (copy .env.example to .env and choose a bucket name)")
    if MODE not in ("aws", "local"):
        problems.append(f"PIPELINE_MODE must be 'aws' or 'local', got {MODE!r}")
    if IS_AWS and not (os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY")):
        problems.append("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY are not set in .env")
    if not IS_AWS and not S3_ENDPOINT_URL:
        problems.append("local mode needs S3_ENDPOINT_URL (use docker-compose.local.yml)")
    if problems:
        raise SystemExit("Configuration error:\n  - " + "\n  - ".join(problems))
