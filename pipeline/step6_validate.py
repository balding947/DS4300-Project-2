"""Step 6 - Validation.

1. Row-count reconciliation: source system -> raw (bronze) -> clean (silver) -> curated (gold).
2. Join-key checks in silver and gold tables: NOT NULL, and UNIQUE where expected.
3. Aggregate reconciliation between gold tables and their inputs.
4. A three-record trace (one trip, its start station, the weather of its day) from the source
   systems through bronze and silver to the curated tables.
The step fails (non-zero exit) if any check fails.
"""
from __future__ import annotations

import gzip
import json
from datetime import date, datetime

from bson import ObjectId, json_util
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config
from pipeline.common import (
    latest_load_date, log, md_table, mongo_client, pg_connect, raw_prefix, read_json, read_manifest,
    run_header, s3_client, write_json, write_markdown,
)
from pipeline.spark_utils import build_spark, raw_uri, tbl

SILVER, GOLD = config.SILVER_DB, config.GOLD_DB


# ------------------------------------------------------------------------------ 1. counts
def count_reconciliation(spark: SparkSession, s3) -> list[dict]:
    baseline = read_json("step2_baseline_counts.json")["datasets"]
    man = {ds: read_manifest(s3, ds, latest_load_date(s3, ds)) for ds in config.DATASETS}
    t = lambda db, name: spark.table(tbl(db, name))  # noqa: E731

    def spark_raw(ds: str, pattern: str, csv: bool = False) -> int:
        d = latest_load_date(s3, ds)
        reader = spark.read.option("header", True) if csv else spark.read
        return (reader.csv if csv else reader.json)(raw_uri(ds, d, pattern)).count()

    te, sdw, daily = t(GOLD, "trips_enriched"), t(GOLD, "station_day_weather"), t(GOLD, "daily_weather_ridership")
    sums = daily.agg(F.sum("total_trips")).collect()[0][0]
    dep = sdw.agg(F.sum("departures")).collect()[0][0]
    clean = read_json("step4_cleaning_report.json")["bluebikes_trips"]
    rows = []

    def add(ds, stage, n, note=""):
        rows.append({"dataset": ds, "stage": stage, "count": int(n), "note": note})

    ds = "bluebikes_trips"
    silver_trips = t(SILVER, "trips")
    n_silver, n_te = silver_trips.count(), te.count()
    removed = clean["null_key_rows_dropped"] + clean["duplicate_key_rows_removed"]
    add(ds, "1 source: PostgreSQL public.trips", baseline[ds]["count"],
        f"{len(baseline[ds]['per_file'])} monthly files; each holds the trips that ended in its month")
    add(ds, "2 raw: S3 trips.csv.gz (manifest)", man[ds]["row_count_in_s3"])
    add(ds, "2 raw: rows read by Spark", spark_raw(ds, "*.csv.gz", csv=True))
    add(ds, "3 clean: silver.trips", n_silver,
        f"{removed} rows removed (NULL or repeated ride_id); {clean['probable_duplicates_flagged']} probable and "
        f"{clean['near_duplicates_flagged']} near duplicates flagged, not removed")
    in_period = te.filter(F.col("in_study_period"))
    dups = in_period.filter(F.col("is_probable_duplicate")).count()
    started_before = te.filter(F.col("trip_date") < F.lit(config.STUDY_START)).count()
    add(ds, "4 curated: gold.trips_enriched", n_te,
        f"silver minus {n_silver - n_te:,} trips that neither started nor ended in the study period; "
        "left joins keep every other trip")
    add(ds, "4 curated: SUM(gold.daily_weather_ridership.total_trips)", sums,
        f"trips that started in the study period: trips_enriched minus {started_before} that started before "
        f"{config.STUDY_START} (they ended in it) and {dups} probable duplicates")
    add(ds, "4 curated: SUM(gold.station_day_weather.departures)", dep,
        "only study-period trips whose start station exists in the GBFS snapshot")

    ds = "gbfs_station_information"
    add(ds, "1 source: MongoDB gbfs.station_information", baseline[ds]["count"])
    add(ds, "2 raw: S3 station_information.jsonl (manifest)", man[ds]["row_count_in_s3"])
    add(ds, "2 raw: rows read by Spark", spark_raw(ds, "*.jsonl"))
    add(ds, "3 clean: silver.stations", t(SILVER, "stations").count())
    add(ds, "3 clean: silver.station_rental_methods (child)", t(SILVER, "station_rental_methods").count(),
        "exploded array: one row per station x rental method")
    add(ds, "4 curated: distinct stations in gold.station_day_weather", sdw.select("station_id").distinct().count(),
        "GBFS stations used by at least one study-period trip (the others had no trips)")

    ds = "gbfs_system_regions"
    add(ds, "1 source: MongoDB gbfs.system_regions", baseline[ds]["count"])
    add(ds, "2 raw: S3 system_regions.jsonl (manifest)", man[ds]["row_count_in_s3"])
    add(ds, "2 raw: rows read by Spark", spark_raw(ds, "*.jsonl"))
    add(ds, "3 clean: silver.regions", t(SILVER, "regions").count())
    add(ds, "4 curated: distinct region_name in gold.station_day_weather", sdw.select("region_name").distinct().count(),
        "regions that have active stations, plus 'Unassigned (no region_id)'")

    ds = "noaa_daily_weather"
    add(ds, "1 source: MongoDB noaa.daily_summaries", baseline[ds]["count"])
    add(ds, "2 raw: S3 daily_summaries.jsonl (manifest)", man[ds]["row_count_in_s3"])
    add(ds, "2 raw: rows read by Spark", spark_raw(ds, "*.jsonl"))
    add(ds, "3 clean: silver.weather_daily", t(SILVER, "weather_daily").count())
    add(ds, "4 curated: gold.daily_weather_ridership rows", daily.count(), "one row per study day")
    return rows


# ------------------------------------------------------------------------------ 2. key checks
def key_checks(spark: SparkSession) -> list[dict]:
    checks = []

    def check(table: str, cols: list[str], unique: bool = True, where: str | None = None, note: str = "",
              rule: str | None = None):
        """`rule`: an extra condition every row must meet; the rows that break it are counted in the note."""
        df = spark.table(table)
        if where:
            df = df.filter(where)
        total = df.count()
        nulls = df.filter(" OR ".join(f"{c} IS NULL" for c in cols)).count()
        dupes = total - df.select(*cols).distinct().count() if unique else None
        broken = df.filter(f"NOT ({rule})").count() if rule else 0
        ok = nulls == 0 and broken == 0 and (dupes == 0 if unique else True)
        if rule:
            note = f"{note}; rows breaking `{rule}`: {broken}"
        checks.append({"table": table, "key": ", ".join(cols), "filter": where or "", "rows": total,
                       "null_keys": nulls, "duplicate_keys": dupes, "unique_expected": unique,
                       "rule": rule or "", "rule_violations": broken,
                       "result": "PASS" if ok else "FAIL", "note": note})

    check(tbl(SILVER, "trips"), ["ride_id"])
    check(tbl(SILVER, "stations"), ["station_short_name"])
    check(tbl(SILVER, "station_rental_methods"), ["station_short_name", "rental_method"])
    check(tbl(SILVER, "regions"), ["region_id"])
    check(tbl(SILVER, "weather_daily"), ["weather_station_id", "weather_date"])
    check(tbl(GOLD, "trips_enriched"), ["ride_id"])
    check(tbl(GOLD, "trips_enriched"), ["trip_date"], unique=False, note="every trip has a date (many trips per date)")
    check(tbl(GOLD, "trips_enriched"), ["start_station_id"], unique=False, where="start_station_matched",
          note="station key present on every row that joined to GBFS")
    check(tbl(GOLD, "trips_enriched"), ["trip_date"], unique=False, where="weather_matched",
          note="date key present on every row that joined to NOAA")
    check(tbl(GOLD, "station_day_weather"), ["station_id", "trip_date"])
    check(tbl(GOLD, "station_day_weather"), ["capacity", "region_name", "precip_category", "first_active_date"],
          unique=False, rule="capacity > 0",
          note="attributes brought in by the joins are never NULL, and every station has docks (per-dock measures divide by capacity)")
    check(tbl(GOLD, "daily_weather_ridership"), ["trip_date"])
    check(tbl(GOLD, "daily_weather_ridership"), ["precip_category", "tmax_f", "trip_month", "docks_in_service"],
          unique=False, note="weather and docks in service present for every day")
    return checks


# ------------------------------------------------------------------------------ 3. reconciliation
def reconciliation(spark: SparkSession) -> list[dict]:
    silver = spark.table(tbl(SILVER, "trips"))
    te_all = spark.table(tbl(GOLD, "trips_enriched"))
    te = te_all.filter(~F.col("is_probable_duplicate"))
    sdw = spark.table(tbl(GOLD, "station_day_weather"))
    daily = spark.table(tbl(GOLD, "daily_weather_ridership"))
    in_period = F.col("trip_date").between(config.STUDY_START, config.STUDY_END)
    end_in_period = F.col("end_date").between(config.STUDY_START, config.STUDY_END)
    n_days = (config.STUDY_END - config.STUDY_START).days + 1
    total = lambda df, c: df.agg(F.sum(c)).collect()[0][0] or 0  # noqa: E731
    windows = sdw.select("station_id", "days_in_service").distinct()
    pairs = [
        ("trips_enriched rows = silver trips that started or ended in the study period",
         te_all.count(), silver.filter(F.col("in_study_period") | F.col("ended_in_study_period")).count()),
        ("SUM(daily.total_trips) = trips that started in the study period",
         total(daily, "total_trips"), te.filter(in_period).count()),
        ("SUM(station_day.departures) = study-period trips with a GBFS start station",
         total(sdw, "departures"), te.filter(in_period & F.col("start_station_matched")).count()),
        ("SUM(station_day.arrivals) = trips ending in the study period at a GBFS station",
         total(sdw, "arrivals"), te.filter(end_in_period & F.col("end_station_matched")).count()),
        ("SUM(daily.trips_from_gbfs_stations) = SUM(station_day.departures)",
         total(daily, "trips_from_gbfs_stations"), total(sdw, "departures")),
        ("station_day rows = SUM over stations of their days in service (no gaps, no duplicates)",
         sdw.count(), total(windows, "days_in_service")),
        ("station_day rows outside their station's service window = 0",
         sdw.filter((F.col("trip_date") < F.col("first_active_date"))
                    | (F.col("trip_date") > F.col("last_active_date"))).count(), 0),
        ("SUM(daily.docks_in_service) = SUM(station_day.capacity)",
         total(daily, "docks_in_service"), total(sdw, "capacity")),
        ("daily rows = days in study period", daily.count(), n_days),
    ]
    return [{"check": c, "left": int(a), "right": int(b), "result": "PASS" if a == b else "FAIL"} for c, a, b in pairs]


# ------------------------------------------------------------------------------ 4. record trace
def jsonable(v):
    if isinstance(v, (datetime, date)):
        return v.isoformat(sep=" ") if isinstance(v, datetime) else v.isoformat()
    if isinstance(v, ObjectId):
        return str(v)
    return v


def row_dict(df: DataFrame) -> dict | None:
    rows = df.limit(2).collect()
    return {k: jsonable(v) for k, v in rows[0].asDict().items()} if rows else None


# Station codes compared the way Step 4 normalizes them (codes are ASCII: whitespace removed, upper-cased).
PG_CODE = "upper(regexp_replace({c}, '\\s', '', 'g'))"
PG_NAME = "btrim(regexp_replace({c}, '\\s+', ' ', 'g'))"


def pick_trace_records() -> dict:
    """A GBFS station whose raw code has stray whitespace (shows key normalization; any station with trips
    if none has), the first trip from it on the wettest study day that has one, and that day's weather."""
    client = mongo_client()
    odd = list(client.gbfs.station_information.find({"short_name": {"$regex": r"^\s|\s$"}}).sort("short_name", 1))
    rest = client.gbfs.station_information.find({"_id": {"$nin": [s["_id"] for s in odd]}}).sort("short_name", 1)
    weather_docs = list(client.noaa.daily_summaries.find())
    wettest = sorted(weather_docs, key=lambda d: (-float(str(d.get("PRCP", "0")).strip() or 0), d["DATE"]))
    trip = station = None
    with pg_connect() as conn, conn.cursor() as cur:
        for cand in [*odd, *rest]:
            code = "".join(str(cand.get("short_name", "")).split()).upper()
            cur.execute(f"SELECT DISTINCT started_at::date FROM public.trips WHERE {PG_CODE.format(c='start_station_id')} = %s "
                        "AND started_at::date BETWEEN %s AND %s", (code, config.STUDY_START, config.STUDY_END))
            used = {r[0].isoformat() for r in cur.fetchall()}
            day = next((d["DATE"] for d in wettest if d["DATE"] in used), None)
            if day:
                cur.execute(f"SELECT * FROM public.trips WHERE {PG_CODE.format(c='start_station_id')} = %s "
                            "AND started_at::date = %s ORDER BY started_at, ride_id LIMIT 1", (code, day))
                trip, station = dict(zip([c.name for c in cur.description], cur.fetchone())), cand
                break
    if trip is None:
        raise SystemExit("record trace: no GBFS station has a trip in the study period")
    weather = next(d for d in weather_docs if d["DATE"] == trip["started_at"].date().isoformat())
    client.close()
    return {"trip": trip, "station": station, "weather": weather}


def source_recomputation(spark: SparkSession, code: str, day: str) -> list[dict]:
    """Recompute the traced gold numbers straight from the PostgreSQL source with plain SQL (a second engine
    and no pipeline code), then compare. Probable duplicates are subtracted, as the gold tables exclude them."""
    silver = spark.table(tbl(SILVER, "trips")).filter(F.col("is_probable_duplicate"))
    dups = {
        "dep": silver.filter((F.col("start_station_id") == code) & (F.col("trip_date") == day)).count(),
        "arr": silver.filter((F.col("end_station_id") == code) & (F.col("end_date") == day)).count(),
        "day": silver.filter(F.col("trip_date") == day).count(),
        "qtr": silver.filter((F.col("start_station_id") == code)
                             & F.col("trip_date").between(config.STUDY_START, config.STUDY_END)).count(),
        "qarr": silver.filter((F.col("end_station_id") == code)
                              & F.col("end_date").between(config.STUDY_START, config.STUDY_END)).count(),
    }
    # names the trip files use with exactly one code -> that code (the Step 4 rule for restoring a missing code)
    names = (f"WITH pairs AS (SELECT {PG_NAME.format(c='start_station_name')} AS nm, {PG_CODE.format(c='start_station_id')} "
             "AS code FROM public.trips WHERE start_station_id IS NOT NULL AND start_station_name IS NOT NULL "
             f"UNION SELECT {PG_NAME.format(c='end_station_name')}, {PG_CODE.format(c='end_station_id')} FROM public.trips "
             "WHERE end_station_id IS NOT NULL AND end_station_name IS NOT NULL), "
             "uniq AS (SELECT nm, MIN(code) AS code FROM pairs GROUP BY nm HAVING COUNT(DISTINCT code) = 1) ")
    sql = {
        "dep": (f"SELECT COUNT(*) FROM public.trips WHERE {PG_CODE.format(c='start_station_id')} = %(code)s "
                "AND started_at::date = %(day)s"),
        "arr": (names + "SELECT COUNT(*) FROM public.trips t LEFT JOIN uniq u ON t.end_station_id IS NULL "
                f"AND u.nm = {PG_NAME.format(c='t.end_station_name')} WHERE t.ended_at::date = %(day)s AND "
                f"COALESCE({PG_CODE.format(c='t.end_station_id')}, u.code) = %(code)s"),
        "day": "SELECT COUNT(*) FROM public.trips WHERE started_at::date = %(day)s",
        "qtr": (f"SELECT COUNT(*) FROM public.trips WHERE {PG_CODE.format(c='start_station_id')} = %(code)s "
                "AND started_at::date BETWEEN %(start)s AND %(end)s"),
        "qarr": (names + "SELECT COUNT(*) FROM public.trips t LEFT JOIN uniq u ON t.end_station_id IS NULL "
                 f"AND u.nm = {PG_NAME.format(c='t.end_station_name')} WHERE t.ended_at::date BETWEEN %(start)s "
                 f"AND %(end)s AND COALESCE({PG_CODE.format(c='t.end_station_id')}, u.code) = %(code)s"),
    }
    params = {"code": code, "day": day, "start": config.STUDY_START, "end": config.STUDY_END}
    with pg_connect() as conn, conn.cursor() as cur:
        src = {}
        for k, q in sql.items():
            cur.execute(q, params)
            src[k] = cur.fetchone()[0]
    sdw = spark.table(tbl(GOLD, "station_day_weather")).filter(F.col("station_id") == code)
    day_row = sdw.filter(F.col("trip_date") == day).collect()
    gold = {
        "dep": day_row[0]["departures"] if day_row else 0,
        "arr": day_row[0]["arrivals"] if day_row else 0,
        "day": spark.table(tbl(GOLD, "daily_weather_ridership")).filter(F.col("trip_date") == day)
                    .collect()[0]["total_trips"],
        "qtr": sdw.agg(F.sum("departures")).collect()[0][0] or 0,
        "qarr": sdw.agg(F.sum("arrivals")).collect()[0][0] or 0,
    }
    what = {
        "dep": f"trips that started at {code} on {day}  vs  gold.station_day_weather.departures",
        "arr": f"trips that ended at {code} on {day}  vs  gold.station_day_weather.arrivals",
        "day": f"trips that started anywhere on {day}  vs  gold.daily_weather_ridership.total_trips",
        "qtr": f"trips that started at {code} in the study period  vs  SUM(gold.station_day_weather.departures)",
        "qarr": f"trips that ended at {code} in the study period  vs  SUM(gold.station_day_weather.arrivals)",
    }
    out = []
    for k in sql:
        expected = src[k] - dups[k]
        out.append({"check": what[k], "postgresql_sql": " ".join(sql[k].split()), "source_count": int(src[k]),
                    "probable_duplicates": int(dups[k]), "gold": int(gold[k]),
                    "result": "PASS" if expected == gold[k] else "FAIL"})
    return out


def find_raw_line(s3, dataset: str, needle: str) -> str | None:
    d = latest_load_date(s3, dataset)
    key = raw_prefix(dataset, d) + config.DATASETS[dataset]["file"]
    body = s3.get_object(Bucket=config.S3_BUCKET, Key=key)["Body"]
    stream = gzip.open(body, "rt", encoding="utf-8") if key.endswith(".gz") else \
        (line.decode("utf-8") for line in body.iter_lines())
    for line in stream:
        if needle in line:
            return f"s3://{config.S3_BUCKET}/{key}\n{line.rstrip()}"
    return None


def record_traces(spark: SparkSession, s3) -> dict:
    rec = pick_trace_records()
    trip, station, weather = rec["trip"], rec["station"], rec["weather"]
    ride_id = trip["ride_id"]
    station_oid, weather_oid = str(station["_id"]), str(weather["_id"])
    trip_date = trip["started_at"].date().isoformat()
    t = lambda db, name: spark.table(tbl(db, name))  # noqa: E731

    silver_station = row_dict(t(SILVER, "stations").filter(F.col("source_document_id") == station_oid))
    key = silver_station["station_short_name"]
    return {
        "chosen": {"ride_id": ride_id, "station_short_name_raw": station["short_name"],
                   "station_short_name_clean": key, "date": trip_date},
        "source_recomputation": source_recomputation(spark, key, trip_date),
        "trip": {
            "source_postgresql": {k: jsonable(v) for k, v in trip.items()},
            "raw_s3_line": find_raw_line(s3, "bluebikes_trips", ride_id + ","),
            "silver_trips": row_dict(t(SILVER, "trips").filter(F.col("ride_id") == ride_id)),
            "gold_trips_enriched": row_dict(t(GOLD, "trips_enriched").filter(F.col("ride_id") == ride_id)),
        },
        "station": {
            "source_mongodb": json.loads(json_util.dumps(station)),
            "raw_s3_line": find_raw_line(s3, "gbfs_station_information", station_oid),
            "silver_stations": silver_station,
            "silver_station_rental_methods": [r.rental_method for r in t(SILVER, "station_rental_methods")
                                              .filter(F.col("station_short_name") == key).orderBy("rental_method").collect()],
            "gold_station_day_weather": row_dict(t(GOLD, "station_day_weather").filter(
                (F.col("station_id") == key) & (F.col("trip_date") == trip_date))),
        },
        "weather": {
            "source_mongodb": json.loads(json_util.dumps(weather)),
            "raw_s3_line": find_raw_line(s3, "noaa_daily_weather", weather_oid),
            "silver_weather_daily": row_dict(t(SILVER, "weather_daily").filter(F.col("source_document_id") == weather_oid)),
            "gold_daily_weather_ridership": row_dict(t(GOLD, "daily_weather_ridership").filter(F.col("trip_date") == trip_date)),
        },
    }


def trace_markdown(tr: dict) -> str:
    c = tr["chosen"]

    def block(title: str, obj) -> str:
        body = obj if isinstance(obj, str) else json.dumps(obj, indent=2, ensure_ascii=False, default=str)
        return f"**{title}**\n\n```\n{body}\n```\n\n"

    out = [run_header("Step 6 - Record traces (source -> bronze -> silver -> gold)"),
           f"\nTraced records: trip `{c['ride_id']}`, its start station GBFS short_name `{c['station_short_name_raw']!r}` "
           f"(normalized to `{c['station_short_name_clean']}`), and the NOAA weather for `{c['date']}`. All three meet "
           "in the curated tables.\n"]
    for name, stages in (("1. Trip (Bluebikes trip history)", tr["trip"]),
                         ("2. Station (GBFS station_information)", tr["station"]),
                         ("3. Weather day (NOAA GHCN-Daily)", tr["weather"])):
        out.append(f"\n## {name}\n\n")
        out += [block(stage, value) for stage, value in stages.items()]
    out.append("\n## 4. The traced gold numbers, recomputed from the source system\n\n"
               "Plain SQL on PostgreSQL `public.trips` (no Spark, no pipeline code; station codes compared with "
               "whitespace removed and upper-cased, a missing end code taken from the station name as in Step 4). "
               "Probable duplicates are subtracted because the gold tables exclude them.\n\n")
    out.append(md_table(["check", "PostgreSQL count", "probable duplicates", "gold", "result"],
                        [[r["check"], r["source_count"], r["probable_duplicates"], r["gold"], r["result"]]
                         for r in tr["source_recomputation"]]))
    out.append("\n\nSQL used:\n\n" + "".join(f"* `{r['postgresql_sql']}`\n" for r in tr["source_recomputation"]))
    return "".join(out)


# ------------------------------------------------------------------------------ main
def main() -> None:
    config.check_storage_config()
    s3 = s3_client()
    spark = build_spark("step6_validate")

    counts = count_reconciliation(spark, s3)
    log("count reconciliation done")
    keys = key_checks(spark)
    log("key checks done")
    recon = reconciliation(spark)
    log("aggregate reconciliation done")
    traces = record_traces(spark, s3)
    log(f"record trace done (ride_id {traces['chosen']['ride_id']})")

    recompute = traces["source_recomputation"]
    failed = ([k for k in keys if k["result"] != "PASS"] + [r for r in recon if r["result"] != "PASS"]
              + [r for r in recompute if r["result"] != "PASS"])
    n_checks = len(keys) + len(recon) + len(recompute)
    md = (
        run_header("Step 6 - Validation report")
        + "\n## 1. Row counts: source -> raw -> clean -> curated\n\n"
        + md_table(["dataset", "stage", "count", "difference explained"],
                   [[r["dataset"], r["stage"], r["count"], r["note"]] for r in counts])
        + "\n\n## 2. Join keys: NOT NULL and UNIQUE where expected\n\n"
        + md_table(["table", "key", "filter", "rows", "NULL keys", "duplicate keys", "result", "note"],
                   [[k["table"], k["key"], k["filter"], k["rows"], k["null_keys"],
                     "n/a (not unique by design)" if k["duplicate_keys"] is None else k["duplicate_keys"],
                     k["result"], k["note"]] for k in keys])
        + "\n\n## 3. Aggregate reconciliation\n\n"
        + md_table(["check", "left", "right", "result"], [[r["check"], r["left"], r["right"], r["result"]] for r in recon])
        + f"\n\n## 4. Record traces\n\nSee `step6_record_traces.md` (ride_id `{traces['chosen']['ride_id']}`). "
          "The traced records' gold numbers recomputed from the PostgreSQL source with plain SQL:\n\n"
        + md_table(["check", "PostgreSQL count", "probable duplicates", "gold", "result"],
                   [[r["check"], r["source_count"], r["probable_duplicates"], r["gold"], r["result"]] for r in recompute])
        + f"\n\n**Overall: {'PASS' if not failed else 'FAIL'}** ({n_checks - len(failed)} of {n_checks} checks passed).\n"
    )
    write_markdown("step6_validation_report.md", md)
    write_markdown("step6_record_traces.md", trace_markdown(traces))
    write_json("step6_validation_report.json", {"counts": counts, "key_checks": keys, "reconciliation": recon,
                                                 "source_recomputation": recompute, "traces": traces,
                                                 "checks_total": n_checks, "failed": failed})
    spark.stop()
    if failed:
        raise SystemExit(f"{len(failed)} validation check(s) failed - see docs/generated/step6_validation_report.md")
    log("step 6 complete")


if __name__ == "__main__":
    main()
