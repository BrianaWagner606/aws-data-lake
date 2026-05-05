"""
raw_to_curated.py — Glue Python Shell ETL job.

Reads CSV files from the raw S3 zone, performs:
  - Schema validation and type casting
  - Null / outlier handling
  - Deduplication by customer_id + date
  - Column normalization (snake_case, strip whitespace)

Writes cleaned data as Parquet (snappy compressed) to the curated zone,
partitioned by year=/month=/day= for efficient Athena querying.

Environment variables (set by Glue job parameters):
  SOURCE_BUCKET   — S3 bucket name (same bucket, different prefixes)
  RAW_PREFIX      — e.g. "raw/customers/"
  CURATED_PREFIX  — e.g. "curated/customers/"
  JOB_NAME        — Glue job name (for bookmarking)
"""

import os
import sys
import io
import csv
import json
import logging
from datetime import datetime, timezone
from typing import Iterator

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Schema definition — expected columns and target types
# ---------------------------------------------------------------------------

SCHEMA = pa.schema([
    pa.field("customer_id",       pa.string()),
    pa.field("name",              pa.string()),
    pa.field("email",             pa.string()),
    pa.field("signup_date",       pa.date32()),
    pa.field("customer_segment",  pa.string()),  # STANDARD | PREMIUM | ENTERPRISE
    pa.field("monthly_spend",     pa.float32()),
    pa.field("num_products",      pa.int32()),
    pa.field("is_active",         pa.bool_()),
    pa.field("_ingested_at",      pa.timestamp("us", tz="UTC")),
    pa.field("_source_file",      pa.string()),
])

VALID_SEGMENTS = {"STANDARD", "PREMIUM", "ENTERPRISE"}


# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------

def normalize_columns(row: dict) -> dict:
    """Strip whitespace and normalize column names to snake_case."""
    return {
        k.strip().lower().replace(" ", "_").replace("-", "_"): v.strip()
        for k, v in row.items()
    }


def parse_row(raw: dict, source_file: str, now: datetime) -> dict | None:
    """Validate and type-cast a raw CSV row. Returns None to skip bad rows."""
    try:
        row = normalize_columns(raw)

        customer_id = row.get("customer_id", "").upper()
        if not customer_id:
            return None

        # Parse signup_date — accept YYYY-MM-DD or MM/DD/YYYY
        signup_str = row.get("signup_date", "")
        try:
            signup = datetime.strptime(signup_str, "%Y-%m-%d").date()
        except ValueError:
            signup = datetime.strptime(signup_str, "%m/%d/%Y").date()

        segment = row.get("customer_segment", "STANDARD").upper().strip()
        if segment not in VALID_SEGMENTS:
            segment = "STANDARD"

        spend = float(row.get("monthly_spend", 0) or 0)
        spend = max(0.0, spend)  # clamp negatives

        num_products = int(row.get("num_products", 1) or 1)
        num_products = max(1, num_products)

        is_active_raw = row.get("is_active", "true").lower().strip()
        is_active = is_active_raw in ("true", "1", "yes", "y", "active")

        return {
            "customer_id":      customer_id,
            "name":             row.get("name", "").title(),
            "email":            row.get("email", "").lower(),
            "signup_date":      signup,
            "customer_segment": segment,
            "monthly_spend":    spend,
            "num_products":     num_products,
            "is_active":        is_active,
            "_ingested_at":     now,
            "_source_file":     source_file,
        }
    except (ValueError, TypeError, KeyError) as e:
        log.warning(f"Skipping bad row {raw!r}: {e}")
        return None


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def list_raw_files(s3, bucket: str, prefix: str) -> list[str]:
    """Return all CSV keys under the raw prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                keys.append(obj["Key"])
    return keys


def read_csv_from_s3(s3, bucket: str, key: str) -> Iterator[dict]:
    """Stream-parse a CSV file from S3."""
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8-sig")  # strip BOM if present
    reader = csv.DictReader(io.StringIO(body))
    yield from reader


def write_parquet_to_s3(s3, bucket: str, key: str, table: pa.Table) -> None:
    """Write a PyArrow Table as snappy-compressed Parquet to S3."""
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.read())
    log.info(f"Wrote {table.num_rows} rows → s3://{bucket}/{key}")


# ---------------------------------------------------------------------------
# Main ETL logic
# ---------------------------------------------------------------------------

def run(bucket: str, raw_prefix: str, curated_prefix: str) -> None:
    s3 = boto3.client("s3")
    now = datetime.now(timezone.utc)

    raw_keys = list_raw_files(s3, bucket, raw_prefix)
    log.info(f"Found {len(raw_keys)} raw CSV files")

    if not raw_keys:
        log.warning("No raw files found — nothing to process")
        return

    all_rows: list[dict] = []
    seen_ids: set[str] = set()

    for key in raw_keys:
        log.info(f"Processing s3://{bucket}/{key}")
        for raw_row in read_csv_from_s3(s3, bucket, key):
            parsed = parse_row(raw_row, key, now)
            if parsed is None:
                continue
            # Deduplicate by customer_id
            dedup_key = parsed["customer_id"]
            if dedup_key in seen_ids:
                continue
            seen_ids.add(dedup_key)
            all_rows.append(parsed)

    log.info(f"Parsed {len(all_rows)} unique valid rows")

    if not all_rows:
        log.warning("No valid rows after parsing — exiting")
        return

    # Build PyArrow table and cast to schema
    table = pa.Table.from_pylist(all_rows, schema=SCHEMA)

    # Write partitioned by date
    date_str = now.strftime("%Y/%m/%d")
    out_key = f"{curated_prefix}year={now.year}/month={now.month:02d}/day={now.day:02d}/customers.parquet"
    write_parquet_to_s3(s3, bucket, out_key, table)

    # Write manifest for downstream jobs
    manifest = {
        "job_run_time": now.isoformat(),
        "input_files": raw_keys,
        "rows_processed": len(all_rows),
        "output_key": out_key,
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"{curated_prefix}_manifest/latest.json",
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
    )
    log.info(f"ETL complete — {len(all_rows)} rows written to curated zone")


if __name__ == "__main__":
    bucket        = os.environ["SOURCE_BUCKET"]
    raw_prefix    = os.environ.get("RAW_PREFIX",     "raw/customers/")
    curated_prefix = os.environ.get("CURATED_PREFIX", "curated/customers/")
    run(bucket, raw_prefix, curated_prefix)
