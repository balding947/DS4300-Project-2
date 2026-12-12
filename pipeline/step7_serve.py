"""Step 7 - Serve the curated tables.

AWS mode (graded configuration):
  * The Iceberg tables were registered in the AWS Glue Data Catalog when Spark wrote them through
    Iceberg's GlueCatalog (databases bluebikes_silver / bluebikes_gold). This step lists them from
    Glue as evidence.
  * Creates the Athena views in pipeline/sql/ (CREATE OR REPLACE VIEW bluebikes_gold.<view>), runs a
    SELECT against each view and saves the results to results/athena/ for the report.

Local mode (offline test):
  * Glue/Athena are not available, so the *same* view SQL is executed with Spark SQL against the
    local Iceberg tables and saved to results/spark_local/ - clearly labelled as not-Athena.
"""
from __future__ import annotations

import csv
import time

import boto3

from pipeline import config
from pipeline.common import log, md_table, run_header, write_json, write_markdown

VIEWS = [
    {"name": "v_bq1_ridership_by_precip", "bq": "BQ1",
     "title": "Average daily trips by precipitation category vs. dry days of the same day type",
     "result_query": "SELECT * FROM {view} ORDER BY day_type DESC, precip_order"},
    {"name": "v_bq1_ridership_by_temperature", "bq": "BQ1",
     "title": "Dry days only: average daily trips by temperature band",
     "result_query": "SELECT * FROM {view} ORDER BY temp_band_order"},
    {"name": "v_bq1_region_weather_sensitivity", "bq": "BQ1",
     "title": "Departures per dock on dry vs. wet days, by municipality (GBFS region)",
     "result_query": "SELECT * FROM {view} ORDER BY pct_change_wet_vs_dry"},
    {"name": "v_bq2_station_turnover_good_days", "bq": "BQ2",
     "title": "Top 15 stations by dock turnover on good riding days",
     "result_query": "SELECT * FROM {view} WHERE turnover_rank <= 15 ORDER BY turnover_rank, station_id"},
    {"name": "v_bq2_rebalancing_hotspots_good_days", "bq": "BQ2",
     "title": "Top 15 stations by daily net imbalance per dock on good riding days",
     "result_query": "SELECT * FROM {view} WHERE imbalance_rank <= 15 ORDER BY imbalance_rank, station_id"},
]


def view_body(name: str, gold_ref: str) -> str:
    """View SQL with the gold database reference filled in and full-line comments removed."""
    text = (config.SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("--")]
    return "\n".join(lines).replace("{gold}", gold_ref).strip().rstrip(";")


def save_csv(path, headers, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(rows)


# ------------------------------------------------------------------------------ AWS: Glue + Athena
def athena_run(athena, sql: str) -> str:
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": config.GOLD_DB},
        ResultConfiguration={"OutputLocation": config.ATHENA_OUTPUT},
        WorkGroup=config.ATHENA_WORKGROUP,
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return qid
        if status["State"] in ("FAILED", "CANCELLED"):
            raise SystemExit(f"Athena query {qid} {status['State']}: {status.get('StateChangeReason')}\n{sql}")
        time.sleep(1)


def athena_results(athena, qid: str) -> tuple[list[str], list[list[str]]]:
    headers, rows = None, []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        result = page["ResultSet"]
        data = result["Rows"]
        if headers is None:
            headers = [c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"]]
            data = data[1:]  # first row of a SELECT result is the header
        rows += [[cell.get("VarCharValue", "") for cell in r["Data"]] for r in data]
    return headers, rows


def glue_inventory() -> list[dict]:
    glue = boto3.client("glue", region_name=config.AWS_REGION)
    out = []
    for db in (config.SILVER_DB, config.GOLD_DB):
        for page in glue.get_paginator("get_tables").paginate(DatabaseName=db):
            for t in page["TableList"]:
                params = t.get("Parameters", {})
                out.append({
                    "database": db, "table": t["Name"], "glue_table_type": t.get("TableType"),
                    "table_type": params.get("table_type", ""),
                    "location": t.get("StorageDescriptor", {}).get("Location", ""),
                    "metadata_location": params.get("metadata_location", ""),
                })
    return out


def serve_aws() -> tuple[str, list[dict], list[dict]]:
    inventory = glue_inventory()
    gold_tables = {t["table"] for t in inventory if t["database"] == config.GOLD_DB}
    missing = {"trips_enriched", "station_day_weather", "daily_weather_ridership"} - gold_tables
    if missing:
        raise SystemExit(f"Curated tables missing from the Glue Data Catalog: {sorted(missing)}")
    log(f"Glue Data Catalog: {len(inventory)} tables registered in {config.SILVER_DB} / {config.GOLD_DB}")

    athena = boto3.client("athena", region_name=config.AWS_REGION)
    results, ddl = [], []
    for v in VIEWS:
        body = view_body(v["name"], config.GOLD_DB)
        statement = f"CREATE OR REPLACE VIEW {config.GOLD_DB}.{v['name']} AS\n{body}"
        athena_run(athena, statement)
        ddl.append(statement)
        query = v["result_query"].format(view=f"{config.GOLD_DB}.{v['name']}")
        qid = athena_run(athena, query)
        headers, rows = athena_results(athena, qid)
        save_csv(config.RESULTS_DIR / "athena" / f"{v['name']}.csv", headers, rows)
        results.append({**v, "query": query, "query_execution_id": qid, "headers": headers, "rows": rows})
        log(f"Athena view {config.GOLD_DB}.{v['name']}: {len(rows)} result rows (query {qid})")
    (config.RESULTS_DIR / "athena" / "views.sql").write_text(";\n\n".join(ddl) + ";\n", encoding="utf-8")
    return "Amazon Athena (engine v3) over Iceberg tables in the AWS Glue Data Catalog", results, inventory


# ------------------------------------------------------------------------------ local: Spark SQL
def serve_local() -> tuple[str, list[dict], list[dict]]:
    from pipeline.spark_utils import build_spark

    spark = build_spark("step7_serve_local")
    gold_ref = f"{config.CATALOG}.{config.GOLD_DB}"
    inventory = [{"database": db, "table": r.tableName, "glue_table_type": "n/a (local Hadoop catalog)",
                  "table_type": "ICEBERG", "location": "", "metadata_location": ""}
                 for db in (config.SILVER_DB, config.GOLD_DB)
                 for r in spark.sql(f"SHOW TABLES IN {config.CATALOG}.{db}").collect()]
    results = []
    for v in VIEWS:
        spark.sql(view_body(v["name"], gold_ref)).createOrReplaceTempView(v["name"])
        query = v["result_query"].format(view=v["name"])
        df = spark.sql(query)
        headers = df.columns
        rows = [["" if x is None else str(x) for x in r] for r in df.collect()]
        save_csv(config.RESULTS_DIR / "spark_local" / f"{v['name']}.csv", headers, rows)
        results.append({**v, "query": query, "query_execution_id": "", "headers": headers, "rows": rows})
        log(f"Spark SQL view {v['name']}: {len(rows)} result rows")
    spark.stop()
    return "Spark SQL (LOCAL TEST MODE - not Athena) over the local Iceberg tables", results, inventory


# ------------------------------------------------------------------------------ main
def main() -> None:
    config.check_storage_config()
    engine, results, inventory = serve_aws() if config.IS_AWS else serve_local()

    parts = [run_header("Step 7 - Serving: catalog registration and query results"),
             f"\nQuery engine: **{engine}**\n",
             "\n## Tables in the catalog\n\n",
             md_table(["database", "table", "Glue table type", "table_type", "location"],
                      [[t["database"], t["table"], t["glue_table_type"], t["table_type"], t["location"]] for t in inventory]),
             "\n\n## Views and their results\n"]
    for r in results:
        parts.append(f"\n### {r['bq']} - `{r['name']}`: {r['title']}\n\n"
                     f"Query: `{r['query']}`" + (f" (Athena id `{r['query_execution_id']}`)" if r["query_execution_id"] else "")
                     + "\n\n" + md_table(r["headers"], r["rows"]) + "\n")
    write_markdown("step7_query_results.md", "".join(parts))
    write_json("step7_query_results.json", {"engine": engine, "mode": config.MODE, "catalog": inventory,
                                             "views": [{k: r[k] for k in ("name", "bq", "title", "query",
                                                        "query_execution_id", "headers", "rows")} for r in results]})
    log("step 7 complete")


if __name__ == "__main__":
    main()
