"""Step 7 - Serve the curated tables through the Glue Data Catalog and Athena.

* The Iceberg tables were registered in the Glue Data Catalog when Spark wrote them through
  Iceberg's GlueCatalog (databases bluebikes_silver / bluebikes_gold). This step lists them through
  the Glue API as evidence and fails if a curated table is missing.
* Each business query in pipeline/sql/ is stored as an Athena **saved query** (CreateNamedQuery, or
  UpdateNamedQuery when it already exists, so re-runs never duplicate it). The SQL Athena stored is
  then executed with StartQueryExecution and its result is saved to results/athena/ for the report.

docker compose runs this against Floci, the local AWS emulator, whose Athena executes the SQL with
DuckDB over the same Iceberg files. Saved queries are used rather than CREATE VIEW because Floci
does not store views (a CREATE VIEW succeeds but the view cannot be queried afterwards).
"""
from __future__ import annotations

import csv
import time

from pipeline import config
from pipeline.common import aws_client, log, md_table, run_header, write_json, write_markdown

QUERIES = [
    {"name": "bq1_ridership_by_precip", "bq": "BQ1",
     "title": "Average daily trips by precipitation category vs. dry days of the same month and day type"},
    {"name": "bq1_ridership_by_temperature", "bq": "BQ1",
     "title": "Dry days only: average daily trips by temperature band vs. 65-89 F days of the same month and day type"},
    {"name": "bq1_hot_days_vs_expected", "bq": "BQ1",
     "title": "Each dry 90 F+ day vs. the average dry 65-89 F day of the same month and day type"},
    {"name": "bq1_region_weather_sensitivity", "bq": "BQ1",
     "title": "Departures per dock on wet vs. dry days of the same month and day type, by municipality (GBFS region)"},
    {"name": "bq2_station_turnover_good_days", "bq": "BQ2",
     "title": "Top 15 stations by dock turnover on good riding days"},
    {"name": "bq2_rebalancing_hotspots_good_days", "bq": "BQ2",
     "title": "Top 15 stations by daily net imbalance per dock on good riding days"},
]
CURATED_TABLES = {"trips_enriched", "station_day_weather", "daily_weather_ridership"}


def query_sql(name: str) -> str:
    """Saved-query SQL: the file with its parameters filled in and full-line comments removed."""
    text = (config.SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("--")]
    sql = "\n".join(lines).strip().rstrip(";")
    return sql.replace("{gold}", config.GOLD_DB).replace("{min_good_days}", str(config.MIN_GOOD_DAYS_TO_RANK))


def save_csv(path, headers, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(rows)


# ------------------------------------------------------------------------------ Glue
def glue_inventory() -> list[dict]:
    glue = aws_client("glue")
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


# ------------------------------------------------------------------------------ Athena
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


def saved_query_ids(athena) -> dict[str, str]:
    """Name -> NamedQueryId of the saved queries already in the workgroup."""
    ids = []
    for page in athena.get_paginator("list_named_queries").paginate(WorkGroup=config.ATHENA_WORKGROUP):
        ids += page["NamedQueryIds"]
    names = {}
    for i in range(0, len(ids), 50):
        for q in athena.batch_get_named_query(NamedQueryIds=ids[i:i + 50])["NamedQueries"]:
            names[q["Name"]] = q["NamedQueryId"]
    return names


def save_query(athena, existing: dict[str, str], q: dict, sql: str) -> tuple[str, str]:
    """Create the saved query, or update it if a saved query with that name exists (idempotent)."""
    if q["name"] in existing:
        nqid = existing[q["name"]]
        athena.update_named_query(NamedQueryId=nqid, Name=q["name"], Description=q["title"], QueryString=sql)
        return nqid, "updated"
    nqid = athena.create_named_query(Name=q["name"], Description=q["title"], Database=config.GOLD_DB,
                                     QueryString=sql, WorkGroup=config.ATHENA_WORKGROUP)["NamedQueryId"]
    return nqid, "created"


def serve() -> tuple[list[dict], list[dict]]:
    inventory = glue_inventory()
    missing = CURATED_TABLES - {t["table"] for t in inventory if t["database"] == config.GOLD_DB}
    if missing:
        raise SystemExit(f"Curated tables missing from the Glue Data Catalog: {sorted(missing)}")
    log(f"Glue Data Catalog: {len(inventory)} tables registered in {config.SILVER_DB} / {config.GOLD_DB}")

    athena = aws_client("athena")
    existing = saved_query_ids(athena)
    results = []
    for q in QUERIES:
        nqid, action = save_query(athena, existing, q, query_sql(q["name"]))
        saved = athena.get_named_query(NamedQueryId=nqid)["NamedQuery"]
        qid = athena_run(athena, saved["QueryString"])  # run exactly the SQL Athena stored
        headers, rows = athena_results(athena, qid)
        save_csv(config.RESULTS_DIR / "athena" / f"{q['name']}.csv", headers, rows)
        results.append({**q, "named_query_id": nqid, "saved_query_action": action, "sql": saved["QueryString"],
                        "query_execution_id": qid, "headers": headers, "rows": rows})
        log(f"Athena saved query {q['name']} ({action}, id {nqid}): {len(rows)} result rows (execution {qid})")
    (config.RESULTS_DIR / "athena" / "saved_queries.sql").write_text(
        "".join(f"-- {r['bq']} - {r['name']}: {r['title']}\n-- saved query id {r['named_query_id']}\n{r['sql']};\n\n"
                for r in results), encoding="utf-8")
    return results, inventory


# ------------------------------------------------------------------------------ main
def main() -> None:
    config.check_storage_config()
    results, inventory = serve()
    engine = (f"Athena saved queries on {config.AWS_TARGET}; Floci runs Athena SQL with DuckDB"
              if config.AWS_ENDPOINT_URL else "Amazon Athena (engine v3)")
    parts = [run_header("Step 7 - Serving: Glue Data Catalog and Athena saved queries"),
             f"\nQuery engine: **{engine}**, over the Iceberg tables in the Glue Data Catalog\n",
             "\n## Tables in the Glue Data Catalog\n\n",
             md_table(["database", "table", "Glue table type", "table_type", "location"],
                      [[t["database"], t["table"], t["glue_table_type"], t["table_type"], t["location"]] for t in inventory]),
             f"\n\n## Saved queries (workgroup `{config.ATHENA_WORKGROUP}`) and their results\n"]
    for r in results:
        parts.append(f"\n### {r['bq']} - `{r['name']}`: {r['title']}\n\n"
                     f"Saved query id `{r['named_query_id']}` ({r['saved_query_action']}), "
                     f"Athena execution id `{r['query_execution_id']}`. SQL: `pipeline/sql/{r['name']}.sql`\n\n"
                     + md_table(r["headers"], r["rows"]) + "\n")
    write_markdown("step7_query_results.md", "".join(parts))
    write_json("step7_query_results.json", {
        "engine": engine, "aws_target": config.AWS_TARGET, "endpoint": config.AWS_ENDPOINT_URL,
        "workgroup": config.ATHENA_WORKGROUP, "catalog": inventory,
        "queries": [{k: r[k] for k in ("name", "bq", "title", "named_query_id", "saved_query_action", "sql",
                                       "query_execution_id", "headers", "rows")} for r in results]})
    log("step 7 complete")


if __name__ == "__main__":
    main()
