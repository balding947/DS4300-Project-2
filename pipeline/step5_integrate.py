"""Step 5 - Integrate the three datasets on their normalized keys and build the curated (*gold*)
Iceberg tables that answer the business questions.

Joins (all on keys normalized in Step 4):
  trips.start_station_id / end_station_id  = stations.station_short_name   (Bluebikes <-> GBFS)
  stations.region_id                       = regions.region_id             (GBFS <-> GBFS regions)
  trips.trip_date                          = weather_daily.weather_date    (Bluebikes <-> NOAA)

Study scope: trips that started or ended between STUDY_START and STUDY_END. Bluebikes files a trip under
the month it ended, so the July file also holds trips that started the day before the study period: they
count as arrivals on its first day, not as departures. A trip outside the scope (none in the Q3 files) would
be counted and left out of gold.

Gold tables:
  trips_enriched           one row per in-scope trip, with start/end station attributes and that day's weather
  station_day_weather      one row per GBFS station x day it was in service (first to last day it was used
                           in the study period), zero-filled demand + weather
  daily_weather_ridership  one row per study day (system-wide ridership, docks in service that day, weather)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config
from pipeline.common import log, md_table, run_header, write_json, write_markdown
from pipeline.spark_utils import build_spark, create_namespace, tbl, write_iceberg

SILVER, GOLD = config.SILVER_DB, config.GOLD_DB

TABLE_DESCRIPTIONS = {
    "trips_enriched": (
        "One row = one Bluebikes trip (unique `ride_id`) that started or ended in the study period "
        f"({config.STUDY_START} to {config.STUDY_END}), enriched with the GBFS attributes (municipality/region, dock "
        "capacity, current station name) of its start and end stations and the Boston Logan weather of the calendar "
        "day it started. Left joins keep every trip; the `*_matched` flags show which joins succeeded."
    ),
    "station_day_weather": (
        "One row = one GBFS station on one calendar day on which it was in service, i.e. between the first and the "
        "last day it was used (as a start or end station) in the study period - including days in that window with "
        "zero trips - with that day's departures, arrivals, net flow, per-dock demand metrics (using the station's "
        "GBFS capacity) and the day's weather classification. Unique key (`station_id`, `trip_date`)."
    ),
    "daily_weather_ridership": (
        "One row = one calendar day of the study period: system-wide trip counts (every trip that started that "
        "day, including dockless starts and stations missing from GBFS), member/casual and bike-type mix, the "
        "stations and docks in service that day, trips per dock, and the day's weather. Unique key `trip_date`."
    ),
}


# ------------------------------------------------------------------------------ dimensions
def weather_dimension(weather: DataFrame) -> DataFrame:
    """Daily weather plus the business categories used by both questions (unknown values stay 'Unknown')."""
    p, t = F.col("prcp_in"), F.col("tmax_f")
    return weather.filter(F.col("weather_station_id") == config.NOAA_STATION).select(
        "weather_date", "tmax_f", "tmin_f", "prcp_in", "snow_in", "avg_wind_mph", "wt_thunder", "wt_fog",
        F.when(p.isNull(), "Unknown").when(p >= config.HEAVY_RAIN_MIN_IN, "Heavy rain")
         .when(p >= config.LIGHT_RAIN_MIN_IN, "Light rain").otherwise("Dry").alias("precip_category"),
        F.when(p.isNull(), 9).when(p >= config.HEAVY_RAIN_MIN_IN, 3).when(p >= config.LIGHT_RAIN_MIN_IN, 2)
         .otherwise(1).alias("precip_order"),
        F.when(t.isNull(), "Unknown").when(t >= 90, "Hot (90F+)").when(t >= 80, "Warm (80-89F)")
         .when(t >= 65, "Pleasant (65-79F)").otherwise("Cool (<65F)").alias("temp_band"),
        F.when(t.isNull(), 9).when(t >= 90, 4).when(t >= 80, 3).when(t >= 65, 2).otherwise(1).alias("temp_band_order"),
        F.coalesce(p >= config.LIGHT_RAIN_MIN_IN, F.lit(False)).alias("is_wet_day"),
        F.coalesce((p < config.LIGHT_RAIN_MIN_IN) & t.between(config.GOOD_DAY_TMAX_MIN_F, config.GOOD_DAY_TMAX_MAX_F),
                   F.lit(False)).alias("is_good_riding_day"),
        F.date_format("weather_date", "yyyy-MM").alias("trip_month"),
        F.date_format("weather_date", "EEEE").alias("day_of_week"),
        F.when(F.dayofweek("weather_date").isin(1, 7) | F.col("weather_date").cast("string").isin(list(config.HOLIDAYS)),
               "Weekend/Holiday").otherwise("Weekday").alias("day_type"),
    )


def station_dimension(stations: DataFrame, regions: DataFrame) -> DataFrame:
    """GBFS stations with the municipality (region) name attached."""
    joined = stations.join(regions.select("region_id", "region_name"), "region_id", "left")
    return joined.select(
        "station_short_name", "station_name", "capacity", "lat", "lon", "region_id",
        F.when(F.col("region_id").isNull(), "Unassigned (no region_id)")
         .when(F.col("region_name").isNull(), "Unknown region_id")
         .otherwise(F.col("region_name")).alias("region_name"),
    )


def in_scope(trips: DataFrame) -> DataFrame:
    """Trips that started or ended in the study period."""
    return trips.filter(F.col("in_study_period") | F.col("ended_in_study_period"))


# ------------------------------------------------------------------------------ join analysis
def top_unmatched_codes(trips: DataFrame, keys: DataFrame, side: str, n: int = 40) -> list[dict]:
    col = f"{side}_station_id"
    rows = (trips.filter(F.col(col).isNotNull())
            .join(keys, F.col(col) == F.col("k"), "left_anti")
            .groupBy(col).agg(F.count("*").alias("trips"), F.first(f"{side}_station_name", True).alias("name_in_trip_file"))
            .orderBy(F.desc("trips"), col).limit(n).collect())
    return [{"station_code": r[col], "name_in_trip_file": r["name_in_trip_file"], "trips": r["trips"]} for r in rows]


def join_analysis(trips: DataFrame, st: DataFrame, stations: DataFrame, regions: DataFrame,
                  wx: DataFrame) -> dict:
    keys = st.select(F.col("station_short_name").alias("k"))
    out: dict = {"total_trips": trips.count(), "gbfs_stations": st.count()}
    for side in ("start", "end"):
        col = f"{side}_station_id"
        null_rows = trips.filter(F.col(col).isNull())
        unmatched = trips.filter(F.col(col).isNotNull()).join(keys, F.col(col) == F.col("k"), "left_anti")
        used = trips.select(F.col(col).alias("k")).dropna().distinct()
        never_used = keys.join(used, "k", "left_anti").join(
            st.select(F.col("station_short_name").alias("k"), "station_name", "region_name"), "k")
        out[f"trips_to_gbfs_{side}"] = {
            "trip_rows_matched": trips.join(keys, F.col(col) == F.col("k"), "left_semi").count(),
            "trip_rows_null_station_id": null_rows.count(),
            "trip_rows_null_station_id_by_bike_type": {r["rideable_type"]: r["count"] for r in
                                                       null_rows.groupBy("rideable_type").count().collect()},
            "trip_rows_null_station_id_missing_coordinates": null_rows.filter(F.col(f"{side}_lat").isNull()).count(),
            "trip_rows_station_id_restored": trips.filter(F.col(f"{side}_station_id_restored")).count(),
            "trip_rows_code_not_in_gbfs": unmatched.count(),
            "distinct_codes_not_in_gbfs": unmatched.select(col).distinct().count(),
            "top_codes_not_in_gbfs": top_unmatched_codes(trips, keys, side),
            "gbfs_stations_with_no_trip_rows": never_used.count(),
            "gbfs_stations_with_no_trip_rows_list": [r.asDict() for r in never_used.orderBy("k").collect()],
        }
    # trips <-> weather (calendar date of the start)
    days = wx.select(F.col("weather_date").alias("d"))
    no_wx = trips.join(days, trips.trip_date == days.d, "left_anti")
    out["trips_to_weather"] = {
        "trip_rows_matched": trips.join(days, trips.trip_date == days.d, "left_semi").count(),
        "trip_rows_without_weather_day": no_wx.count(),
        "unmatched_by_trip_date": {str(r["trip_date"]): r["count"] for r in no_wx.groupBy("trip_date").count().collect()},
        "unmatched_by_end_date": {str(r["end_date"]): r["count"] for r in no_wx.groupBy("end_date").count().collect()},
        "weather_days_without_trips": days.join(trips.select(F.col("trip_date").alias("d")).distinct(), "d", "left_anti").count(),
        "weather_days": days.count(),
    }
    # GBFS stations <-> GBFS regions
    region_keys = regions.select(F.col("region_id").alias("r"))
    no_region = stations.filter(F.col("region_id").isNull())
    out["stations_to_regions"] = {
        "stations_matched": stations.join(region_keys, stations.region_id == region_keys.r, "left_semi").count(),
        "stations_null_region_id": no_region.count(),
        "stations_null_region_id_sample": [r.station_name for r in no_region.orderBy("station_name").limit(15).collect()],
        "stations_null_region_id_by_code_letter": {r["letter"]: r["count"] for r in no_region.groupBy(
            F.substring("station_short_name", 1, 1).alias("letter")).count().orderBy(F.desc("count")).collect()},
        "stations_region_id_not_in_regions": stations.filter(F.col("region_id").isNotNull())
            .join(region_keys, stations.region_id == region_keys.r, "left_anti").count(),
        "regions_with_no_stations": [r.region_name for r in regions.join(
            stations.select(F.col("region_id").alias("x")).dropna().distinct(),
            regions.region_id == F.col("x"), "left_anti").orderBy("region_id").collect()],
    }
    return out


# ------------------------------------------------------------------------------ gold tables
def build_trips_enriched(trips: DataFrame, st: DataFrame, wx: DataFrame) -> DataFrame:
    def side(prefix: str) -> DataFrame:
        return st.select(
            F.col("station_short_name").alias(f"{prefix}_station_id"),
            F.col("station_name").alias(f"{prefix}_gbfs_station_name"),
            F.col("region_name").alias(f"{prefix}_region"),
            F.col("capacity").alias(f"{prefix}_capacity"),
            F.lit(True).alias(f"{prefix}_station_matched"),
        )

    w = wx.withColumnRenamed("weather_date", "trip_date").withColumn("weather_matched", F.lit(True))
    te = (trips.join(side("start"), "start_station_id", "left")
          .join(side("end"), "end_station_id", "left")
          .join(w, "trip_date", "left"))
    return te.select(
        "ride_id", "trip_date", "end_date", "started_at", "ended_at", "start_hour", "duration_minutes",
        "rideable_type", "member_casual",
        "start_station_id", "start_station_name", "start_gbfs_station_name", "start_region", "start_capacity",
        F.coalesce("start_station_matched", F.lit(False)).alias("start_station_matched"), "start_station_id_restored",
        "end_station_id", "end_station_name", "end_gbfs_station_name", "end_region", "end_capacity",
        F.coalesce("end_station_matched", F.lit(False)).alias("end_station_matched"), "end_station_id_restored",
        "trip_month", "day_of_week", "day_type", "tmax_f", "tmin_f", "prcp_in", "precip_category", "temp_band",
        "is_wet_day", "is_good_riding_day",
        F.coalesce("weather_matched", F.lit(False)).alias("weather_matched"),
        "is_duration_outlier", "in_study_period", "ended_in_study_period", "is_probable_duplicate", "is_near_duplicate",
    )


def build_station_day_weather(te: DataFrame, st: DataFrame, wx: DataFrame) -> DataFrame:
    """Station x day grid over each station's days in service, with departures, arrivals and weather.

    A station is in service from the first to the last day it was used in the study period. Days before a
    station opened (or after it closed) are left out instead of being counted as zero-demand days, which
    would understate per-dock demand early in the quarter for the stations that opened mid-quarter.
    """
    usable = te.filter(~F.col("is_probable_duplicate"))
    days = wx.filter(F.col("weather_date").between(config.STUDY_START, config.STUDY_END)).withColumnRenamed("weather_date", "trip_date")
    dep = (usable.filter(F.col("in_study_period") & F.col("start_station_matched"))
           .groupBy(F.col("start_station_id").alias("station_id"), "trip_date")
           .agg(F.count("*").alias("departures"),
                F.sum((F.col("member_casual") == "member").cast("int")).alias("member_departures"),
                F.sum((F.col("member_casual") == "casual").cast("int")).alias("casual_departures"),
                F.sum((F.col("rideable_type") == "electric_bike").cast("int")).alias("ebike_departures")))
    arr = (usable.filter(F.col("ended_in_study_period") & F.col("end_station_matched"))
           .groupBy(F.col("end_station_id").alias("station_id"), F.col("end_date").alias("trip_date"))
           .agg(F.count("*").alias("arrivals")))
    window = (dep.select("station_id", "trip_date").union(arr.select("station_id", "trip_date"))
              .groupBy("station_id").agg(F.min("trip_date").alias("first_active_date"),
                                         F.max("trip_date").alias("last_active_date")))
    grid = (st.withColumnRenamed("station_short_name", "station_id").join(window, "station_id")
            .join(days, F.col("trip_date").between(F.col("first_active_date"), F.col("last_active_date"))))
    counts = ["departures", "member_departures", "casual_departures", "ebike_departures", "arrivals"]
    sdw = (grid.join(dep, ["station_id", "trip_date"], "left")
           .join(arr, ["station_id", "trip_date"], "left")
           .fillna(0, subset=counts))
    cap = F.col("capacity").cast("double")
    return sdw.select(
        "station_id", "station_name", "region_name", "capacity", "lat", "lon",
        "first_active_date", "last_active_date",
        (F.datediff("last_active_date", "first_active_date") + 1).alias("days_in_service"),
        "trip_date", "trip_month", "day_of_week", "day_type",
        *[F.col(c).cast("int").alias(c) for c in counts],
        (F.col("arrivals") - F.col("departures")).cast("int").alias("net_flow"),
        F.round(F.col("departures") / cap, 4).alias("departures_per_dock"),
        F.round(F.col("arrivals") / cap, 4).alias("arrivals_per_dock"),
        F.round((F.col("departures") + F.col("arrivals")) / cap, 4).alias("turnover_per_dock"),
        F.round((F.col("arrivals") - F.col("departures")) / cap, 4).alias("net_flow_per_dock"),
        "tmax_f", "tmin_f", "prcp_in", "precip_category", "precip_order", "temp_band", "temp_band_order",
        "is_wet_day", "is_good_riding_day",
    )


def build_daily(te: DataFrame, wx: DataFrame, docks: DataFrame) -> DataFrame:
    """One row per study day. `docks` = stations and docks in service per day (from station_day_weather)."""
    usable = te.filter(F.col("in_study_period") & ~F.col("is_probable_duplicate"))
    is_ = lambda c, v: (F.col(c) == v).cast("int")  # noqa: E731
    normal_duration = F.when(~F.col("is_duration_outlier"), F.col("duration_minutes"))
    daily = usable.groupBy("trip_date").agg(
        F.count("*").alias("total_trips"),
        F.sum(is_("member_casual", "member")).alias("member_trips"),
        F.sum(is_("member_casual", "casual")).alias("casual_trips"),
        F.sum(is_("rideable_type", "electric_bike")).alias("ebike_trips"),
        F.sum(is_("rideable_type", "classic_bike")).alias("classic_trips"),
        F.sum(F.col("start_station_matched").cast("int")).alias("trips_from_gbfs_stations"),
        F.sum(F.col("is_near_duplicate").cast("int")).alias("near_duplicate_trips"),
        F.round(F.avg(normal_duration), 2).alias("avg_duration_minutes"),
        F.round(F.median(normal_duration), 2).alias("median_duration_minutes"),    # exact median
    )
    days = wx.filter(F.col("weather_date").between(config.STUDY_START, config.STUDY_END)).withColumnRenamed("weather_date", "trip_date")
    counts = ["total_trips", "member_trips", "casual_trips", "ebike_trips", "classic_trips",
              "trips_from_gbfs_stations", "near_duplicate_trips", "stations_in_service", "docks_in_service"]
    joined = (days.join(daily, "trip_date", "left").join(docks, "trip_date", "left").fillna(0, subset=counts))
    return joined.select(
        "trip_date", "trip_month", "day_of_week", "day_type",
        *[F.col(c).cast("int").alias(c) for c in counts],
        F.round(F.col("casual_trips") / F.col("total_trips"), 4).alias("casual_share"),
        F.round(F.col("ebike_trips") / F.col("total_trips"), 4).alias("ebike_share"),
        "avg_duration_minutes", "median_duration_minutes",
        F.round(F.col("trips_from_gbfs_stations") / F.col("docks_in_service"), 4).alias("trips_per_dock"),
        "tmax_f", "tmin_f", "prcp_in", "snow_in", "avg_wind_mph", "wt_thunder", "precip_category", "precip_order",
        "temp_band", "temp_band_order", "is_wet_day", "is_good_riding_day",
    )


def service_windows(sdw: DataFrame) -> dict:
    """Stations whose days in service do not cover the whole study period (opened or closed mid-quarter)."""
    n_days = (config.STUDY_END - config.STUDY_START).days + 1
    per = (sdw.groupBy("station_id", "station_name", "region_name", "capacity", "first_active_date", "last_active_date",
                       "days_in_service").agg(F.sum("departures").alias("departures"), F.sum("arrivals").alias("arrivals")))
    partial = per.filter(F.col("days_in_service") < n_days)
    clearly = partial.filter((F.col("first_active_date") > F.date_add(F.lit(config.STUDY_START), 7))
                             | (F.col("last_active_date") < F.date_sub(F.lit(config.STUDY_END), 7)))
    return {
        "stations": per.count(),
        "full_period_stations": per.filter(F.col("days_in_service") == n_days).count(),
        "partial_period_stations": partial.count(),
        "opened_or_closed_more_than_a_week_inside_the_period": clearly.count(),
        "station_days": sdw.count(),
        "station_days_if_zero_filled": per.count() * n_days,
        "partial_list": [r.asDict() for r in clearly.orderBy(F.desc("first_active_date"), "last_active_date",
                                                             "station_id").collect()],
    }


# ------------------------------------------------------------------------------ report
def write_report(j: dict, counts: dict, sw: dict, docks: dict, scope: dict) -> None:
    sections = []
    for side in ("start", "end"):
        s = j[f"trips_to_gbfs_{side}"]
        sections.append(
            f"### Trips `{side}_station_id` -> GBFS `station_short_name`\n\n"
            + md_table(["side of join", "rows that fail to join", "of", "detail"], [
                ["trips (left)", s["trip_rows_null_station_id"], j["total_trips"],
                 f"NULL {side} station id; by bike type {s['trip_rows_null_station_id_by_bike_type']}; "
                 f"{s['trip_rows_null_station_id_missing_coordinates']} also have no {side} coordinates"],
                ["trips (left)", s["trip_rows_code_not_in_gbfs"], j["total_trips"],
                 f"{s['distinct_codes_not_in_gbfs']} station codes absent from the GBFS snapshot"],
                ["GBFS stations (right)", s["gbfs_stations_with_no_trip_rows"], j["gbfs_stations"],
                 f"stations never used as a {side} station by the in-scope trips"],
            ])
            + f"\n\nMatched trip rows: {s['trip_rows_matched']:,} (including {s['trip_rows_station_id_restored']:,} "
              f"whose {side} station code Step 4 restored from the station name).\n\nTop codes not in GBFS:\n\n"
            + md_table(["station code", "name in trip file", "trip rows"],
                       [[r["station_code"], r["name_in_trip_file"], r["trips"]] for r in s["top_codes_not_in_gbfs"]])
            + "\n\nGBFS stations with no trips:\n\n"
            + md_table(["code", "GBFS name", "region"],
                       [[r["k"], r["station_name"], r["region_name"]] for r in s["gbfs_stations_with_no_trip_rows_list"]])
            + "\n"
        )
    w, r = j["trips_to_weather"], j["stations_to_regions"]
    md = (
        run_header("Step 5 - Integration: join results and curated tables")
        + "\n## Study scope\n\n"
        + md_table(["silver.trips rows", "in scope (started or ended in the study period)",
                    "out of scope (neither)", f"started before {config.STUDY_START}, ended in it",
                    f"started in it, ended after {config.STUDY_END}"],
                   [[scope["silver_trips"], scope["in_scope"], scope["out_of_scope"], scope["started_before_period"],
                     scope["started_in_period_ended_after"]]])
        + "\n\nBluebikes files a trip under the month it *ended*, so the July file also holds the trips that started "
          f"the evening before {config.STUDY_START}: they stay in scope as arrivals on {config.STUDY_START} and are not "
          "counted as departures. Trips that started on the last study day and ended the next month are in no published "
          "file (the October file is cut by start month; see docs/02_source_systems.md).\n"
        + "\n## Join failures (counts on each side, in-scope trips)\n\n" + "\n".join(sections)
        + "\n### Trips `trip_date` -> NOAA `weather_date`\n\n"
        + md_table(["side of join", "rows that fail to join", "of", "detail"], [
            ["trips (left)", w["trip_rows_without_weather_day"], j["total_trips"],
             f"by trip_date {w['unmatched_by_trip_date']}; their end dates {w['unmatched_by_end_date']}"],
            ["weather days (right)", w["weather_days_without_trips"], w["weather_days"], "days without any trip"],
        ])
        + f"\n\nMatched trip rows: {w['trip_rows_matched']:,}.\n"
        + "\n### GBFS stations `region_id` -> GBFS regions `region_id`\n\n"
        + md_table(["side of join", "rows that fail to join", "detail"], [
            ["stations (left)", r["stations_null_region_id"],
             f"NULL region_id, e.g. {r['stations_null_region_id_sample']}; by first letter of the station code "
             f"{r['stations_null_region_id_by_code_letter']}"],
            ["stations (left)", r["stations_region_id_not_in_regions"], "region_id not found in system_regions"],
            ["regions (right)", len(r["regions_with_no_stations"]), f"regions without stations: {r['regions_with_no_stations']}"],
        ])
        + f"\n\nMatched stations: {r['stations_matched']:,}. Stations without a region are kept with "
          "region_name = 'Unassigned (no region_id)'.\n"
        + "\n## Station service windows\n\n"
          f"A station is in service from the first to the last day it was used in the study period. "
          f"{sw['stations']:,} stations were used; {sw['full_period_stations']:,} were in service on every day and "
          f"{sw['partial_period_stations']:,} for part of the period. The station-day table has {sw['station_days']:,} "
          f"rows instead of the {sw['station_days_if_zero_filled']:,} a full station x day grid would have: the "
          "difference is the days before a station opened or after it closed, which are not zero-demand days. "
          f"Stations that opened or closed more than a week inside the period ({sw['opened_or_closed_more_than_a_week_inside_the_period']}):\n\n"
        + md_table(["station", "name", "municipality", "docks", "first day used", "last day used", "days",
                    "departures", "arrivals"],
                   [[x["station_id"], x["station_name"], x["region_name"], x["capacity"], x["first_active_date"],
                     x["last_active_date"], x["days_in_service"], x["departures"], x["arrivals"]] for x in sw["partial_list"]])
        + f"\n\nDocks in service per day (sum of GBFS capacity over the stations in service that day): "
          f"{docks['first']:,} on {config.STUDY_START}, {docks['last']:,} on {config.STUDY_END} "
          f"(min {docks['min']:,}, max {docks['max']:,}).\n"
        + "\n## Curated (gold) tables\n\n"
        + md_table(["table", "rows", "what one row represents"],
                   [[tbl(GOLD, k), counts[k], TABLE_DESCRIPTIONS[k]] for k in TABLE_DESCRIPTIONS])
        + "\n\nBusiness rules: wet day = precipitation >= 0.01 in; heavy rain >= 0.25 in; good riding day = dry and "
          "daily high 65-89 F; Weekend/Holiday = Sat, Sun, 2026-07-03, 2026-09-07; duration outliers (> 24 h) are "
          "excluded from duration averages but still count as demand; probable duplicates are excluded from all "
          "counts; near duplicates are counted (likely group rides).\n"
    )
    write_markdown("step5_integration_report.md", md)
    write_json("step5_integration_report.json", {"scope": scope, "joins": j, "gold_row_counts": counts,
                                                  "service_windows": sw, "docks_in_service": docks,
                                                  "table_descriptions": TABLE_DESCRIPTIONS})


def main() -> None:
    config.check_storage_config()
    spark: SparkSession = build_spark("step5_integrate")
    create_namespace(spark, GOLD)
    silver_trips = spark.table(tbl(SILVER, "trips"))
    stations = spark.table(tbl(SILVER, "stations"))
    regions = spark.table(tbl(SILVER, "regions"))
    weather = spark.table(tbl(SILVER, "weather_daily"))

    trips = in_scope(silver_trips).persist()
    st = station_dimension(stations, regions).persist()
    wx = weather_dimension(weather).persist()
    scope = {"silver_trips": silver_trips.count(), "in_scope": trips.count(),
             "started_before_period": trips.filter(F.col("trip_date") < F.lit(config.STUDY_START)).count(),
             "started_in_period_ended_after": trips.filter(F.col("in_study_period")
                                                           & ~F.col("ended_in_study_period")).count()}
    scope["out_of_scope"] = scope["silver_trips"] - scope["in_scope"]

    joins = join_analysis(trips, st, stations, regions, wx)
    log("join analysis done")

    counts = {"trips_enriched": write_iceberg(build_trips_enriched(trips, st, wx), GOLD, "trips_enriched")}
    te = spark.table(tbl(GOLD, "trips_enriched"))
    counts["station_day_weather"] = write_iceberg(build_station_day_weather(te, st, wx), GOLD, "station_day_weather")
    sdw = spark.table(tbl(GOLD, "station_day_weather"))
    per_day = sdw.groupBy("trip_date").agg(F.count("*").alias("stations_in_service"),
                                           F.sum("capacity").alias("docks_in_service"))
    counts["daily_weather_ridership"] = write_iceberg(build_daily(te, wx, per_day), GOLD, "daily_weather_ridership")
    for name, n in counts.items():
        log(f"gold.{name}: {n:,} rows")

    d = {r["trip_date"]: r["docks_in_service"] for r in per_day.collect()}
    docks = {"first": int(d.get(config.STUDY_START, 0)), "last": int(d.get(config.STUDY_END, 0)),
             "min": int(min(d.values())), "max": int(max(d.values()))}
    write_report(joins, counts, service_windows(sdw), docks, scope)
    trips.unpersist()
    spark.stop()
    log("step 5 complete")


if __name__ == "__main__":
    main()
