"""Helpers shared by all steps: logging, S3 access, source-system connections, evidence files."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from pipeline import config


# ------------------------------------------------------------------------------ logging
def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ------------------------------------------------------------------------------ AWS clients
def aws_client(service: str):
    """boto3 client for s3, glue, athena or sts. With AWS_ENDPOINT_URL set (docker compose sets
    http://floci:4566) every request goes to the Floci emulator instead of *.amazonaws.com."""
    kwargs = {"region_name": config.AWS_REGION}
    if config.AWS_ENDPOINT_URL:
        kwargs["endpoint_url"] = config.AWS_ENDPOINT_URL
        if service == "s3":  # path-style URLs: http://floci:4566/<bucket>/<key>
            kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client(service, **kwargs)


def s3_client():
    return aws_client("s3")


def ensure_bucket(s3) -> None:
    """Create the bucket if it does not exist yet (retries while the S3 endpoint is starting)."""
    bucket = config.S3_BUCKET
    for attempt in range(30):
        try:
            s3.head_bucket(Bucket=bucket)
            return
        except EndpointConnectionError:
            log(f"S3 endpoint not reachable yet (attempt {attempt + 1}), retrying ...")
            time.sleep(2)
        except ClientError as err:
            code = str(err.response.get("Error", {}).get("Code"))
            if code in ("404", "NoSuchBucket", "NotFound"):
                kwargs = {"Bucket": bucket}
                if config.AWS_REGION != "us-east-1":
                    kwargs["CreateBucketConfiguration"] = {"LocationConstraint": config.AWS_REGION}
                s3.create_bucket(**kwargs)
                log(f"created bucket s3://{bucket}")
                return
            if code in ("403", "Forbidden", "AccessDenied"):
                raise SystemExit(f"Access denied for bucket '{bucket}' - check the AWS credentials.") from err
            raise
    raise SystemExit(f"Could not reach S3 endpoint for bucket {bucket}")


def list_keys(s3, prefix: str) -> list[dict]:
    """All objects under a prefix (handles pagination)."""
    out = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config.S3_BUCKET, Prefix=prefix):
        out.extend(page.get("Contents", []))
    return out


def delete_prefix(s3, prefix: str) -> int:
    """Delete every object under a prefix; returns how many were deleted."""
    keys = [{"Key": o["Key"]} for o in list_keys(s3, prefix)]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=config.S3_BUCKET, Delete={"Objects": keys[i:i + 1000], "Quiet": True})
    return len(keys)


def raw_prefix(dataset: str, load_date: str) -> str:
    return f"raw/{dataset}/{load_date}/"


def latest_load_date(s3, dataset: str) -> str:
    """Newest raw/<dataset>/<date_loaded>/ folder that has a manifest (a completed load)."""
    resp = s3.list_objects_v2(Bucket=config.S3_BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    dates = sorted(p["Prefix"].rstrip("/").split("/")[-1] for p in resp.get("CommonPrefixes", []))
    for d in reversed(dates):
        if list_keys(s3, f"raw/{dataset}/{d}/_manifest.json"):
            return d
    raise SystemExit(f"No completed bronze load found for {dataset}; run step 3 first.")


def read_manifest(s3, dataset: str, load_date: str) -> dict:
    obj = s3.get_object(Bucket=config.S3_BUCKET, Key=raw_prefix(dataset, load_date) + "_manifest.json")
    return json.loads(obj["Body"].read())


# ------------------------------------------------------------------------------ sources
def pg_connect():
    import psycopg

    last = None
    for _ in range(30):
        try:
            return psycopg.connect(**config.PG_CONN)
        except psycopg.OperationalError as err:  # database still starting
            last = err
            time.sleep(2)
    raise SystemExit(f"Cannot connect to PostgreSQL: {last}")


def mongo_client():
    from pymongo import MongoClient

    client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=60000)
    client.admin.command("ping")
    return client


# ------------------------------------------------------------------------------ evidence files
def generated_path(name: str) -> Path:
    path = config.GENERATED_DIR / name
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def write_json(name: str, obj) -> Path:
    path = generated_path(name)
    path.write_text(json.dumps(obj, indent=2, default=str, ensure_ascii=False) + "\n", encoding="utf-8")
    return path


def read_json(name: str):
    return json.loads(generated_path(name).read_text(encoding="utf-8"))


def write_markdown(name: str, text: str) -> Path:
    path = generated_path(name)
    path.write_text(text.rstrip() + "\n", encoding="utf-8")
    log(f"wrote {path.relative_to(config.APP_DIR)}")
    return path


def fmt(value) -> str:
    """Human-friendly cell formatting for markdown tables."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.4f}".rstrip("0").rstrip(".") if abs(value) < 1000 else f"{value:,.1f}"
    return str(value).replace("|", "\\|").replace("\n", " ")


def md_table(headers: list[str], rows: list) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(fmt(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def run_header(title: str) -> str:
    return (
        f"# {title}\n\n"
        f"_Generated by the pipeline at {utc_now_iso()} (AWS services: **{config.AWS_TARGET}**, "
        f"bucket: `{config.S3_BUCKET}`). Do not edit by hand - re-run the pipeline._\n"
    )
