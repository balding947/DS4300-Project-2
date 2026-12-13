"""Step 4 - Clean the bronze files with Spark and write Iceberg *silver* tables.

For every dataset:
  * read the raw file from S3 with Spark using an explicit all-string schema (no type inference,
    so nothing such as leading zeros can be silently lost) and check for unexpected fields;
  * cast every attribute to an explicit type and count values that fail to cast;
  * flatten nested JSON objects into columns and explode arrays into child tables;
  * normalize join keys (strip diacritics, remove whitespace, upper-case; strings keep zeros);
  * check duplicates (exact rows, natural key, logical key) and remove or flag them;
  * write the result as an Iceberg table in the `bluebikes_silver` namespace.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline import config
from pipeline.common import latest_load_date, log, md_table, run_header, s3_client, write_json, write_markdown
from pipeline.spark_utils import (
    build_spark, clean_text, create_namespace, normalize_key, raw_uri, tbl, write_iceberg,
)

SILVER = config.SILVER_DB


def strings(*names: str) -> list[T.StructField]:
    return [T.StructField(n, T.StringType()) for n in names]


OID = T.StructType(strings("$oid"))
TRIP_SCHEMA = T.StructType(strings(*config.TRIP_COLUMNS))
STATION_SCHEMA = T.StructType([
    T.StructField("_id", OID),
    *strings("station_id", "name", "short_name", "lat", "lon", "region_id", "capacity", "legacy_id",
             "external_id", "has_kiosk", "station_type", "electric_bike_surcharge_waiver",
             "eightd_has_key_dispenser"),
    T.StructField("rental_uris", T.StructType(strings("android", "ios"))),   # nested object
    T.StructField("rental_methods", T.ArrayType(T.StringType())),             # array
    T.StructField("eightd_station_services", T.ArrayType(T.StringType())),    # array
])
REGION_SCHEMA = T.StructType([T.StructField("_id", OID), *strings("region_id", "name")])
WEATHER_FIELDS = ["STATION", "NAME", "LATITUDE", "LONGITUDE", "ELEVATION", "DATE", "PRCP", "SNOW",
                  "TMAX", "TMIN", "AWND", "WDF2", "WDF5", "WSF2", "WSF5", "WT01", "WT02", "WT03", "WT08"]
WEATHER_SCHEMA = T.StructType([T.StructField("_id", OID), *strings(*WEATHER_FIELDS)])


# ------------------------------------------------------------------------------ helpers
def cast_failures(df: DataFrame, pairs: dict[str, tuple[str, str]]) -> dict[str, int]:
    """{column: (typed_col, raw_col)} -> rows where the raw string had a value but the typed value is NULL."""
    exprs = [
        F.sum(F.when(F.col(raw).isNotNull() & (F.trim(F.col(raw)) != "") & F.col(typed).isNull(), 1)
              .otherwise(0)).alias(name)
        for name, (typed, raw) in pairs.items()
    ]
    row = df.agg(*exprs).collect()[0].asDict()
    return {k: int(v or 0) for k, v in row.items()}


def changed_by_normalization(df: DataFrame, pairs: dict[str, tuple[str, str]]) -> dict[str, int]:
    """{key: (normalized_col, raw_col)} -> rows whose normalized key differs from the raw value."""
    exprs = [
        F.sum(F.when(F.col(raw).isNotNull() & ~F.col(raw).eqNullSafe(F.col(norm)), 1).otherwise(0)).alias(name)
        for name, (norm, raw) in pairs.items()
    ]
    row = df.agg(*exprs).collect()[0].asDict()
    return {k: int(v or 0) for k, v in row.items()}


def unexpected_fields(spark: SparkSession, path: str, schema: T.StructType) -> list[str]:
    """Top-level JSON fields present in the raw file but not in our explicit schema."""
    return sorted(set(spark.read.json(path).columns) - set(schema.fieldNames()))


def dedupe(df: DataFrame, key: list[str], order: list[str]) -> tuple[DataFrame, dict]:
    """Drop NULL keys, count exact duplicate rows, keep the first row per natural key."""
    null_keys = df.filter(" OR ".join(f"{k} IS NULL" for k in key)).count()
    df = df.dropna(subset=key)
    rows = df.count()
    exact = rows - df.dropDuplicates().count()
    ranked = df.withColumn("_rn", F.row_number().over(Window.partitionBy(*key).orderBy(*order)))
    removed = ranked.filter("_rn > 1").count()
    return ranked.filter("_rn = 1").drop("_rn"), {
        "null_key_rows_dropped": null_keys,
        "exact_duplicate_rows": exact,
        "natural_key": key,
        "duplicate_key_rows_removed": removed,
    }


# ------------------------------------------------------------------------------ trips
def clean_trips(spark: SparkSession, s3) -> dict:
    ds = "bluebikes_trips"
    load_date = latest_load_date(s3, ds)
    raw = (spark.read.option("header", True)
           .option("enforceSchema", False)        # header must match our column list
           .schema(TRIP_SCHEMA)
           .csv(raw_uri(ds, load_date, "*.csv.gz")))
    raw = raw.select([F.col(c).alias(f"raw_{c}") for c in raw.columns])

    typed = raw.select(
        "*",
        normalize_key("raw_ride_id").alias("ride_id"),
        F.lower(clean_text("raw_rideable_type")).alias("rideable_type"),
        F.lower(clean_text("raw_member_casual")).alias("member_casual"),
        # session time zone is UTC, so these keep the published local wall-clock values
        F.to_timestamp("raw_started_at").alias("_started"),
        F.to_timestamp("raw_ended_at").alias("_ended"),
        clean_text("raw_start_station_name").alias("start_station_name"),
        normalize_key("raw_start_station_id").alias("start_station_id"),
        clean_text("raw_end_station_name").alias("end_station_name"),
        normalize_key("raw_end_station_id").alias("end_station_id"),
        F.col("raw_start_lat").cast("double").alias("start_lat"),
        F.col("raw_start_lng").cast("double").alias("start_lng"),
        F.col("raw_end_lat").cast("double").alias("end_lat"),
        F.col("raw_end_lng").cast("double").alias("end_lng"),
    ).persist()
    cached = typed
    raw_rows = typed.count()
    failures = cast_failures(typed, {
        "started_at": ("_started", "raw_started_at"), "ended_at": ("_ended", "raw_ended_at"),
        "start_lat": ("start_lat", "raw_start_lat"), "start_lng": ("start_lng", "raw_start_lng"),
        "end_lat": ("end_lat", "raw_end_lat"), "end_lng": ("end_lng", "raw_end_lng"),
    })
    changed = changed_by_normalization(typed, {
        "ride_id": ("ride_id", "raw_ride_id"),
        "start_station_id": ("start_station_id", "raw_start_station_id"),
        "end_station_id": ("end_station_id", "raw_end_station_id"),
    })
    examples = [r.raw_start_station_id for r in typed.filter(
        F.col("raw_start_station_id").isNotNull() & ~F.col("raw_start_station_id").eqNullSafe(F.col("start_station_id"))
    ).select("raw_start_station_id").distinct().limit(5).collect()]

    # Restore missing station codes. Some e-bike trips carry a station *name* but no code. The trip files
    # themselves say which code each name belongs to; a name used with exactly one code gives that code back.
    pairs = (typed.select(F.col("start_station_name").alias("nm"), F.col("start_station_id").alias("code"))
             .union(typed.select(F.col("end_station_name").alias("nm"), F.col("end_station_id").alias("code")))
             .dropna().distinct())
    name_to_code = (pairs.groupBy("nm").agg(F.countDistinct("code").alias("codes"), F.min("code").alias("code"))
                    .filter("codes = 1").select("nm", "code"))
    ambiguous_names = pairs.groupBy("nm").agg(F.countDistinct("code").alias("codes")).filter("codes > 1").count()
    for side in ("start", "end"):
        lookup = F.broadcast(name_to_code.select(F.col("nm").alias(f"_{side}_nm"), F.col("code").alias(f"_{side}_code")))
        typed = typed.join(lookup, F.col(f"{side}_station_name") == F.col(f"_{side}_nm"), "left")
        restored = F.col(f"{side}_station_id").isNull() & F.col(f"_{side}_code").isNotNull()
        typed = (typed.withColumn(f"{side}_station_id_restored", restored)
                 .withColumn(f"{side}_station_id", F.coalesce(f"{side}_station_id", f"_{side}_code"))
                 .drop(f"_{side}_nm", f"_{side}_code"))

    # Duration from the millisecond timestamps (unix_timestamp() would drop the milliseconds).
    duration = F.col("_ended").cast("double") - F.col("_started").cast("double")
    df = typed.select(
        "ride_id", "rideable_type", "member_casual",
        F.col("_started").cast("timestamp_ntz").alias("started_at"),
        F.col("_ended").cast("timestamp_ntz").alias("ended_at"),
        F.to_date("_started").alias("trip_date"),
        F.to_date("_ended").alias("end_date"),
        F.hour("_started").alias("start_hour"),
        F.round(duration / 60.0, 2).alias("duration_minutes"),
        "start_station_id", "start_station_name", "start_lat", "start_lng",
        "end_station_id", "end_station_name", "end_lat", "end_lng",
        "start_station_id_restored", "end_station_id_restored",
        ((duration > config.OUTLIER_TRIP_SECONDS) | (duration < 0)).alias("is_duration_outlier"),
        F.to_date("_started").between(F.lit(config.STUDY_START), F.lit(config.STUDY_END)).alias("in_study_period"),
        F.to_date("_ended").between(F.lit(config.STUDY_START), F.lit(config.STUDY_END)).alias("ended_in_study_period"),
        F.lit(load_date).cast("date").alias("bronze_date_loaded"),
        F.col("_started").cast("double").alias("_start_s"),   # helpers for the near-duplicate check
        F.col("_ended").cast("double").alias("_end_s"),
    )
    df, dup = dedupe(df, ["ride_id"], ["started_at", "ended_at"])
    # Logical duplicates: same timestamps (ms precision), stations, bike and rider type but a
    # different ride_id. Flag (keep) them so analysts can exclude them from demand counts.
    logical = ["started_at", "ended_at", "start_station_id", "end_station_id", "rideable_type", "member_casual"]
    df = df.withColumn("is_probable_duplicate",
                       F.row_number().over(Window.partitionBy(*logical).orderBy("ride_id")) > 1)
    # Near duplicates: the previous trip on the same route, bike and rider type started AND ended within
    # NEAR_DUPLICATE_SECONDS. Most look like friends riding together, so they stay in the demand counts;
    # the flag lets an analyst exclude them.
    route = Window.partitionBy("start_station_id", "end_station_id", "rideable_type", "member_casual") \
        .orderBy("_start_s", "ride_id")
    close = F.lit(config.NEAR_DUPLICATE_SECONDS)
    df = (df.withColumn("is_near_duplicate", F.coalesce(
              (F.abs(F.col("_start_s") - F.lag("_start_s").over(route)) <= close)
              & (F.abs(F.col("_end_s") - F.lag("_end_s").over(route)) <= close)
              & ~F.col("is_probable_duplicate"), F.lit(False)))
          .drop("_start_s", "_end_s"))

    clean_rows = write_iceberg(df, SILVER, "trips")
    t = spark.table(tbl(SILVER, "trips"))
    flags = t.agg(
        F.sum(F.col("is_probable_duplicate").cast("int")).alias("probable_duplicates_flagged"),
        F.sum(F.col("is_near_duplicate").cast("int")).alias("near_duplicates_flagged"),
        F.sum(F.col("is_duration_outlier").cast("int")).alias("duration_outliers_flagged"),
        F.sum((F.col("is_duration_outlier") & F.col("end_station_id").isNull()).cast("int"))
         .alias("duration_outliers_without_end_station"),
        F.sum((~F.col("in_study_period")).cast("int")).alias("rows_outside_study_period"),
        F.sum((F.col("trip_date") < F.lit(config.STUDY_START)).cast("int")).alias("rows_started_before_study_period"),
        F.sum((F.col("trip_date") > F.lit(config.STUDY_END)).cast("int")).alias("rows_started_after_study_period"),
        F.sum((F.col("in_study_period") & ~F.col("ended_in_study_period")).cast("int"))
         .alias("rows_started_in_period_ended_after"),
        F.sum((~F.col("in_study_period") & ~F.col("ended_in_study_period")).cast("int"))
         .alias("rows_outside_study_scope"),
        F.sum(F.col("start_station_id_restored").cast("int")).alias("start_station_ids_restored"),
        F.sum(F.col("end_station_id_restored").cast("int")).alias("end_station_ids_restored"),
        F.sum(F.col("start_station_id").isNull().cast("int")).alias("rows_without_start_station"),
        F.sum(F.col("end_station_id").isNull().cast("int")).alias("rows_without_end_station"),
    ).collect()[0].asDict()
    codes = (t.select(F.col("start_station_id").alias("c")).union(t.select(F.col("end_station_id").alias("c")))
             .dropna().distinct())
    numeric_codes = codes.filter(F.col("c").rlike("^[0-9]+$")).count()
    cached.unpersist()
    log(f"silver.trips: {raw_rows:,} raw -> {clean_rows:,} clean")
    return {
        "table": tbl(SILVER, "trips"), "bronze_date_loaded": load_date, "raw_rows": raw_rows,
        **dup, **{k: int(v or 0) for k, v in flags.items()},
        "near_duplicate_seconds": config.NEAR_DUPLICATE_SECONDS,
        "keys_changed_by_normalization": changed, "example_raw_keys_changed": examples,
        "station_names_with_several_codes": ambiguous_names,
        "distinct_station_codes": codes.count(), "numeric_only_station_codes": numeric_codes,
        "cast_failures": failures, "clean_rows": clean_rows,
    }


# ------------------------------------------------------------------------------ GBFS stations
def clean_stations(spark: SparkSession, s3) -> dict:
    ds = "gbfs_station_information"
    load_date = latest_load_date(s3, ds)
    path = raw_uri(ds, load_date, "*.jsonl")
    extra = unexpected_fields(spark, path, STATION_SCHEMA)
    raw = spark.read.schema(STATION_SCHEMA).json(path).persist()
    raw_rows = raw.count()

    typed = raw.select(
        "short_name", "lat", "lon", "capacity", "has_kiosk", "electric_bike_surcharge_waiver",
        "eightd_has_key_dispenser", "region_id",
        normalize_key("short_name").alias("station_short_name"),          # join key to trip files
        clean_text("station_id").alias("gbfs_station_id"),
        clean_text("name").alias("station_name"),
        F.col("lat").cast("double").alias("lat_d"),
        F.col("lon").cast("double").alias("lon_d"),
        F.col("capacity").cast("int").alias("capacity_i"),
        normalize_key("region_id").alias("region_key"),
        F.lower(clean_text("station_type")).alias("station_type"),
        F.col("has_kiosk").cast("boolean").alias("has_kiosk_b"),
        F.col("electric_bike_surcharge_waiver").cast("boolean").alias("ebike_surcharge_waiver_b"),
        F.col("eightd_has_key_dispenser").cast("boolean").alias("eightd_key_dispenser_b"),
        clean_text("legacy_id").alias("legacy_id"),
        clean_text("external_id").alias("external_id"),
        # flatten the nested rental_uris object into columns
        clean_text(F.col("rental_uris").getField("android")).alias("rental_uri_android"),
        clean_text(F.col("rental_uris").getField("ios")).alias("rental_uri_ios"),
        F.size("rental_methods").alias("rental_method_count"),
        F.size("eightd_station_services").alias("eightd_service_count"),
        F.col("_id").getField("$oid").alias("source_document_id"),
    )
    failures = cast_failures(typed, {
        "lat": ("lat_d", "lat"), "lon": ("lon_d", "lon"), "capacity": ("capacity_i", "capacity"),
        "has_kiosk": ("has_kiosk_b", "has_kiosk"),
        "electric_bike_surcharge_waiver": ("ebike_surcharge_waiver_b", "electric_bike_surcharge_waiver"),
        "eightd_has_key_dispenser": ("eightd_key_dispenser_b", "eightd_has_key_dispenser"),
    })
    changed = changed_by_normalization(typed, {
        "station_short_name (from short_name)": ("station_short_name", "short_name"),
        "region_id": ("region_key", "region_id"),
    })
    examples = [r.short_name for r in typed.filter(~F.col("short_name").eqNullSafe(F.col("station_short_name")))
                .select("short_name").limit(5).collect()]

    stations = typed.select(
        "station_short_name", "gbfs_station_id", "station_name",
        F.col("lat_d").alias("lat"), F.col("lon_d").alias("lon"), F.col("capacity_i").alias("capacity"),
        F.col("region_key").alias("region_id"), "station_type",
        F.col("has_kiosk_b").alias("has_kiosk"),
        F.col("ebike_surcharge_waiver_b").alias("electric_bike_surcharge_waiver"),
        F.col("eightd_key_dispenser_b").alias("eightd_has_key_dispenser"),
        "legacy_id", "external_id", "rental_uri_android", "rental_uri_ios",
        "rental_method_count", "eightd_service_count", "source_document_id",
        F.lit(load_date).cast("date").alias("bronze_date_loaded"),
    )
    stations, dup = dedupe(stations, ["station_short_name"], ["gbfs_station_id"])
    clean_rows = write_iceberg(stations, SILVER, "stations")
    kept = spark.table(tbl(SILVER, "stations")).select("station_short_name", "source_document_id")

    # explode arrays into child tables (one row per station x array element)
    methods = (raw.select(F.col("_id").getField("$oid").alias("source_document_id"),
                          F.explode("rental_methods").alias("m"))
               .join(kept, "source_document_id")
               .select("station_short_name", F.upper(clean_text("m")).alias("rental_method"))
               .dropDuplicates())
    method_rows = write_iceberg(methods, SILVER, "station_rental_methods")
    services = (raw.select(F.col("_id").getField("$oid").alias("source_document_id"),
                           F.explode("eightd_station_services").alias("service_json"))
                .join(kept, "source_document_id")
                .select("station_short_name", "service_json"))
    service_rows = write_iceberg(services, SILVER, "station_eightd_services")
    raw.unpersist()
    log(f"silver.stations: {raw_rows:,} raw -> {clean_rows:,} clean (+{method_rows:,} rental-method rows)")
    return {
        "table": tbl(SILVER, "stations"), "bronze_date_loaded": load_date, "raw_rows": raw_rows,
        "unexpected_raw_fields": extra, **dup,
        "keys_changed_by_normalization": changed, "example_raw_keys_changed": examples,
        "cast_failures": failures, "clean_rows": clean_rows,
        "child_tables": {tbl(SILVER, "station_rental_methods"): method_rows,
                         tbl(SILVER, "station_eightd_services"): service_rows},
        "flattened_columns": ["rental_uris.android -> rental_uri_android", "rental_uris.ios -> rental_uri_ios"],
    }


# ------------------------------------------------------------------------------ GBFS regions
def clean_regions(spark: SparkSession, s3) -> dict:
    ds = "gbfs_system_regions"
    load_date = latest_load_date(s3, ds)
    path = raw_uri(ds, load_date, "*.jsonl")
    extra = unexpected_fields(spark, path, REGION_SCHEMA)
    raw = spark.read.schema(REGION_SCHEMA).json(path)
    raw_rows = raw.count()
    regions = raw.select(
        normalize_key("region_id").alias("region_id"),
        clean_text("name").alias("region_name"),
        F.col("_id").getField("$oid").alias("source_document_id"),
        F.lit(load_date).cast("date").alias("bronze_date_loaded"),
    )
    regions, dup = dedupe(regions, ["region_id"], ["source_document_id"])
    clean_rows = write_iceberg(regions, SILVER, "regions")
    dup_names = [r.region_name for r in spark.table(tbl(SILVER, "regions")).groupBy("region_name").count()
                 .filter("count > 1").collect()]
    log(f"silver.regions: {raw_rows:,} raw -> {clean_rows:,} clean")
    return {"table": tbl(SILVER, "regions"), "bronze_date_loaded": load_date, "raw_rows": raw_rows,
            "unexpected_raw_fields": extra, **dup, "region_names_used_by_several_ids": dup_names,
            "cast_failures": {}, "clean_rows": clean_rows}


# ------------------------------------------------------------------------------ NOAA weather
def clean_weather(spark: SparkSession, s3) -> dict:
    ds = "noaa_daily_weather"
    load_date = latest_load_date(s3, ds)
    path = raw_uri(ds, load_date, "*.jsonl")
    extra = unexpected_fields(spark, path, WEATHER_SCHEMA)
    raw = spark.read.schema(WEATHER_SCHEMA).json(path).persist()
    raw_rows = raw.count()
    # Spark column names are case-insensitive: prefix the raw NOAA fields so e.g. LATITUDE does
    # not collide with the typed `latitude` column.
    raw_cols = [F.col(f).alias(f"raw_{f}") for f in WEATHER_FIELDS]

    def num(field: str, typ: str):
        return F.trim(F.col(field)).cast(typ)          # NOAA pads values: "  230" -> 230

    def flag(field: str):
        return F.coalesce(F.trim(F.col(field)) == "1", F.lit(False))  # absent -> False

    typed = raw.select(
        *raw_cols,
        normalize_key("STATION").alias("weather_station_id"),
        clean_text("NAME").alias("weather_station_name"),
        F.to_date(F.trim(F.col("DATE")), "yyyy-MM-dd").alias("weather_date"),
        num("LATITUDE", "double").alias("latitude"),
        num("LONGITUDE", "double").alias("longitude"),
        num("ELEVATION", "double").alias("elevation_m"),
        num("PRCP", "double").alias("prcp_in"),
        num("SNOW", "double").alias("snow_in"),
        num("TMAX", "int").alias("tmax_f"),
        num("TMIN", "int").alias("tmin_f"),
        num("AWND", "double").alias("avg_wind_mph"),
        num("WDF2", "int").alias("fastest_2min_wind_dir_deg"),
        num("WSF2", "double").alias("fastest_2min_wind_mph"),
        num("WDF5", "int").alias("fastest_5sec_wind_dir_deg"),
        num("WSF5", "double").alias("fastest_5sec_wind_mph"),
        flag("WT01").alias("wt_fog"),
        flag("WT02").alias("wt_heavy_fog"),
        flag("WT03").alias("wt_thunder"),
        flag("WT08").alias("wt_smoke_haze"),
        F.col("_id").getField("$oid").alias("source_document_id"),
        F.lit(load_date).cast("date").alias("bronze_date_loaded"),
    )
    failures = cast_failures(typed, {c: (c, f"raw_{r}") for c, r in [
        ("weather_date", "DATE"), ("latitude", "LATITUDE"), ("longitude", "LONGITUDE"),
        ("elevation_m", "ELEVATION"), ("prcp_in", "PRCP"), ("snow_in", "SNOW"), ("tmax_f", "TMAX"),
        ("tmin_f", "TMIN"), ("avg_wind_mph", "AWND"), ("fastest_2min_wind_dir_deg", "WDF2"),
        ("fastest_2min_wind_mph", "WSF2"), ("fastest_5sec_wind_dir_deg", "WDF5"), ("fastest_5sec_wind_mph", "WSF5"),
    ]})
    any_padded = F.lit(False)
    for field in WEATHER_FIELDS:
        c = F.col(f"raw_{field}")
        any_padded = any_padded | F.coalesce(c != F.trim(c), F.lit(False))
    padded = typed.filter(any_padded).count()
    weather = typed.drop(*[f"raw_{f}" for f in WEATHER_FIELDS])
    weather, dup = dedupe(weather, ["weather_station_id", "weather_date"], ["source_document_id"])
    clean_rows = write_iceberg(weather, SILVER, "weather_daily")
    raw.unpersist()
    log(f"silver.weather_daily: {raw_rows:,} raw -> {clean_rows:,} clean")
    return {"table": tbl(SILVER, "weather_daily"), "bronze_date_loaded": load_date, "raw_rows": raw_rows,
            "unexpected_raw_fields": extra, **dup, "rows_with_space_padded_values_trimmed": padded,
            "cast_failures": failures, "clean_rows": clean_rows}


# ------------------------------------------------------------------------------ report
def write_report(report: dict) -> None:
    # probable / near duplicates are trip-level checks; "-" marks the datasets they do not apply to
    summary = [[name, r["table"], r["raw_rows"], r["null_key_rows_dropped"], r["exact_duplicate_rows"],
                r["duplicate_key_rows_removed"], r.get("probable_duplicates_flagged", "-"),
                r.get("near_duplicates_flagged", "-"), r["clean_rows"]]
               for name, r in report.items()]
    trips, st, rg, wx = (report[k] for k in ("bluebikes_trips", "gbfs_station_information",
                                             "gbfs_system_regions", "noaa_daily_weather"))
    casts = [[name, col, n] for name, r in report.items() for col, n in r["cast_failures"].items()]
    md = (
        run_header("Step 4 - Cleaning report (bronze -> silver)")
        + "\n## Row counts and duplicates\n\n"
        + md_table(["dataset", "silver table", "raw rows", "NULL-key rows dropped", "exact duplicate rows",
                    "duplicate-key rows removed", "probable duplicates flagged", "near duplicates flagged",
                    "clean rows"], summary)
        + f"\n\nDuplicate keys: trips `ride_id`; stations `station_short_name`; regions `region_id`; "
          f"weather (`weather_station_id`, `weather_date`). Three levels of trip duplicates:\n\n"
          f"* **Same key** (`ride_id` repeated): removed, keeping the first row.\n"
          f"* **Probable duplicates** (`is_probable_duplicate`): identical start and end timestamps to the "
          f"millisecond, stations, bike type and rider type under a different `ride_id`, i.e. the same trip "
          f"written twice. Flagged and excluded from the demand counts in Step 5.\n"
          f"* **Near duplicates** (`is_near_duplicate`): the previous trip on the same route, bike type and rider "
          f"type started *and* ended within {trips['near_duplicate_seconds']} s. These look like people riding "
          f"together (two bikes undocked and docked side by side), so they are flagged but kept as demand.\n"
        + "\n## Other flags on silver.trips (kept, not removed)\n\n"
        + md_table(["flag", "rows"], [
            ["is_duration_outlier (trip > 24 h or negative)", trips["duration_outliers_flagged"]],
            ["... of which have no end station (lost, stolen or force-ended bikes)",
             trips["duration_outliers_without_end_station"]],
            [f"started before {config.STUDY_START} (in the July file because they ended in July)",
             trips["rows_started_before_study_period"]],
            [f"started after {config.STUDY_END}", trips["rows_started_after_study_period"]],
            [f"started in the study period, ended after {config.STUDY_END}", trips["rows_started_in_period_ended_after"]],
            ["neither started nor ended in the study period (left out of gold in Step 5)",
             trips["rows_outside_study_scope"]],
            ["start_station_id restored from the start station name", trips["start_station_ids_restored"]],
            ["end_station_id restored from the end station name", trips["end_station_ids_restored"]],
            ["start_station_id is NULL (trip started away from a dock)", trips["rows_without_start_station"]],
            ["end_station_id is NULL (trip ended away from a dock)", trips["rows_without_end_station"]],
        ])
        + f"\n\nStation codes are restored only from names that the trip files use with exactly one code; "
          f"{trips['station_names_with_several_codes']} station name(s) appear with more than one code and are never "
          f"used for restoring.\n"
        + "\n\n## Join-key normalization\n\n"
        + "`normalize_key()` = strip diacritical marks (every accented Latin letter U+00C0-U+024F mapped to its "
          "base letter using Unicode's decompositions, and combining marks removed), remove all whitespace, "
          "upper-case, empty -> NULL. Keys are always read as strings, so no leading zeros can be lost "
          "(e.g. NOAA station `USW00014739`).\n\n"
        + md_table(["dataset", "key column", "rows changed by normalization"],
                   [[n, c, v] for n, r in report.items() for c, v in r.get("keys_changed_by_normalization", {}).items()])
        + f"\n\nExamples of raw station codes changed: trips {trips['example_raw_keys_changed']}, "
          f"GBFS {st['example_raw_keys_changed']}. Station codes that are purely numeric (would need "
          f"zero-padding): **{trips['numeric_only_station_codes']}** of {trips['distinct_station_codes']} "
          f"-> no leading-zero restoration required. NOAA values padded with spaces that were trimmed before "
          f"casting: {wx['rows_with_space_padded_values_trimmed']} of {wx['raw_rows']} documents.\n"
        + "\n## Explicit types: values that failed to cast (raw value present, typed value NULL)\n\n"
        + md_table(["dataset", "typed column", "cast failures"], casts)
        + "\n\n## Nested JSON\n\n"
        + f"* Flattened: {', '.join(st['flattened_columns'])}.\n"
        + "".join(f"* Child table `{k}`: {v:,} rows (one per station x array element).\n"
                  for k, v in st["child_tables"].items())
        + f"* Unexpected raw JSON fields not covered by the explicit schemas: stations {st['unexpected_raw_fields']}, "
          f"regions {rg['unexpected_raw_fields']}, weather {wx['unexpected_raw_fields']}.\n"
        + f"* GBFS region names shared by several region ids (not duplicates - different keys): "
          f"{rg['region_names_used_by_several_ids']}.\n"
    )
    write_markdown("step4_cleaning_report.md", md)
    write_json("step4_cleaning_report.json", report)


def main() -> None:
    config.check_storage_config()
    s3 = s3_client()
    spark = build_spark("step4_clean")
    create_namespace(spark, SILVER)
    report = {
        "bluebikes_trips": clean_trips(spark, s3),
        "gbfs_station_information": clean_stations(spark, s3),
        "gbfs_system_regions": clean_regions(spark, s3),
        "noaa_daily_weather": clean_weather(spark, s3),
    }
    write_report(report)
    spark.stop()
    log("step 4 complete")


if __name__ == "__main__":
    main()
