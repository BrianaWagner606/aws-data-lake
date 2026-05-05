"""
curated_to_processed.py — Glue Python Shell ETL job.

Reads curated Parquet files, computes aggregated business metrics,
and writes analytics-ready Parquet to the processed zone.

Aggregations produced:
  - customer_metrics: segment-level summary (count, avg spend, active rate)
  - customer_ltv: per-customer lifetime value estimate (monthly_spend * tenure_months)
  - segment_cohort: signup cohort analysis by quarter

Environment variables:
  SOURCE_BUCKET       — S3 bucket name
  CURATED_PREFIX      — e.g. "curated/customers/"
  PROCESSED_PREFIX    — e.g. "processed/"
"""

import os
import io
import json
import logging
from datetime import datetime, timezone, date
from collections import defaultdict

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def list_parquet_files(s3, bucket: str, prefix: str) -> list[str]:
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])
    return keys


def read_parquet_from_s3(s3, bucket: str, key: str) -> pa.Table:
    obj = s3.get_object(Bucket=bucket, Key=key)
    buf = io.BytesIO(obj["Body"].read())
    return pq.read_table(buf)


def write_parquet_to_s3(s3, bucket: str, key: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.read())
    log.info(f"Wrote {table.num_rows} rows → s3://{bucket}/{key}")


# ---------------------------------------------------------------------------
# Aggregation: segment-level metrics
# ---------------------------------------------------------------------------

def compute_segment_metrics(table: pa.Table) -> pa.Table:
    """GROUP BY customer_segment — count, avg spend, active rate."""
    segments = table.column("customer_segment").to_pylist()
    spends   = table.column("monthly_spend").to_pylist()
    actives  = table.column("is_active").to_pylist()

    agg: dict[str, dict] = defaultdict(lambda: {"count": 0, "total_spend": 0.0, "active_count": 0})
    for seg, spend, active in zip(segments, spends, actives):
        agg[seg]["count"] += 1
        agg[seg]["total_spend"] += (spend or 0.0)
        agg[seg]["active_count"] += (1 if active else 0)

    rows = []
    for seg, stats in sorted(agg.items()):
        rows.append({
            "customer_segment": seg,
            "customer_count":   stats["count"],
            "avg_monthly_spend": round(stats["total_spend"] / stats["count"], 2) if stats["count"] else 0.0,
            "active_rate":      round(stats["active_count"] / stats["count"], 4) if stats["count"] else 0.0,
            "total_monthly_revenue": round(stats["total_spend"], 2),
        })

    return pa.Table.from_pylist(rows, schema=pa.schema([
        pa.field("customer_segment",     pa.string()),
        pa.field("customer_count",       pa.int64()),
        pa.field("avg_monthly_spend",    pa.float64()),
        pa.field("active_rate",          pa.float64()),
        pa.field("total_monthly_revenue", pa.float64()),
    ]))


# ---------------------------------------------------------------------------
# Aggregation: per-customer LTV estimate
# ---------------------------------------------------------------------------

def compute_customer_ltv(table: pa.Table) -> pa.Table:
    """
    Simple LTV = monthly_spend * tenure_months.
    tenure_months = months since signup_date.
    """
    today = date.today()
    ids      = table.column("customer_id").to_pylist()
    segments = table.column("customer_segment").to_pylist()
    spends   = table.column("monthly_spend").to_pylist()
    signups  = table.column("signup_date").to_pylist()
    actives  = table.column("is_active").to_pylist()

    rows = []
    for cid, seg, spend, signup, active in zip(ids, segments, spends, signups, actives):
        if signup is None:
            continue
        # signup may be a date object or int (days since epoch) from Parquet
        if isinstance(signup, int):
            from datetime import timedelta
            signup = date(1970, 1, 1) + timedelta(days=signup)
        tenure_months = max(1, (today.year - signup.year) * 12 + (today.month - signup.month))
        ltv = round((spend or 0.0) * tenure_months, 2)
        rows.append({
            "customer_id":      cid,
            "customer_segment": seg,
            "monthly_spend":    float(spend or 0.0),
            "tenure_months":    tenure_months,
            "estimated_ltv":    ltv,
            "is_active":        bool(active),
        })

    return pa.Table.from_pylist(rows, schema=pa.schema([
        pa.field("customer_id",      pa.string()),
        pa.field("customer_segment", pa.string()),
        pa.field("monthly_spend",    pa.float64()),
        pa.field("tenure_months",    pa.int32()),
        pa.field("estimated_ltv",    pa.float64()),
        pa.field("is_active",        pa.bool_()),
    ]))


# ---------------------------------------------------------------------------
# Aggregation: signup cohort by quarter
# ---------------------------------------------------------------------------

def compute_cohort_analysis(table: pa.Table) -> pa.Table:
    """GROUP BY signup quarter — cohort size, avg spend, retention proxy."""
    signups  = table.column("signup_date").to_pylist()
    spends   = table.column("monthly_spend").to_pylist()
    actives  = table.column("is_active").to_pylist()

    cohorts: dict[str, dict] = defaultdict(lambda: {"count": 0, "total_spend": 0.0, "active": 0})
    for signup, spend, active in zip(signups, spends, actives):
        if signup is None:
            continue
        if isinstance(signup, int):
            from datetime import timedelta
            signup = date(1970, 1, 1) + timedelta(days=signup)
        quarter = f"{signup.year}-Q{(signup.month - 1) // 3 + 1}"
        cohorts[quarter]["count"] += 1
        cohorts[quarter]["total_spend"] += (spend or 0.0)
        cohorts[quarter]["active"] += (1 if active else 0)

    rows = []
    for cohort, stats in sorted(cohorts.items()):
        rows.append({
            "signup_cohort":     cohort,
            "cohort_size":       stats["count"],
            "avg_monthly_spend": round(stats["total_spend"] / stats["count"], 2),
            "retention_rate":    round(stats["active"] / stats["count"], 4),
        })

    return pa.Table.from_pylist(rows, schema=pa.schema([
        pa.field("signup_cohort",     pa.string()),
        pa.field("cohort_size",       pa.int64()),
        pa.field("avg_monthly_spend", pa.float64()),
        pa.field("retention_rate",    pa.float64()),
    ]))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(bucket: str, curated_prefix: str, processed_prefix: str) -> None:
    s3 = boto3.client("s3")
    now = datetime.now(timezone.utc)

    curated_keys = list_parquet_files(s3, bucket, curated_prefix)
    log.info(f"Found {len(curated_keys)} curated Parquet files")

    if not curated_keys:
        log.warning("No curated files found — run raw_to_curated first")
        return

    # Merge all curated files into one table
    tables = [read_parquet_from_s3(s3, bucket, k) for k in curated_keys]
    full_table = pa.concat_tables(tables)
    log.info(f"Loaded {full_table.num_rows} total rows from curated zone")

    run_date = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"

    # 1. Segment metrics
    segment_table = compute_segment_metrics(full_table)
    write_parquet_to_s3(s3, bucket, f"{processed_prefix}segment_metrics/{run_date}/data.parquet", segment_table)

    # 2. Customer LTV
    ltv_table = compute_customer_ltv(full_table)
    write_parquet_to_s3(s3, bucket, f"{processed_prefix}customer_ltv/{run_date}/data.parquet", ltv_table)

    # 3. Cohort analysis
    cohort_table = compute_cohort_analysis(full_table)
    write_parquet_to_s3(s3, bucket, f"{processed_prefix}cohort_analysis/{run_date}/data.parquet", cohort_table)

    # Manifest
    manifest = {
        "job_run_time": now.isoformat(),
        "input_rows": full_table.num_rows,
        "segment_rows": segment_table.num_rows,
        "ltv_rows": ltv_table.num_rows,
        "cohort_rows": cohort_table.num_rows,
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"{processed_prefix}_manifest/latest.json",
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
    )
    log.info("Curated → processed ETL complete")


if __name__ == "__main__":
    bucket           = os.environ["SOURCE_BUCKET"]
    curated_prefix   = os.environ.get("CURATED_PREFIX",   "curated/customers/")
    processed_prefix = os.environ.get("PROCESSED_PREFIX", "processed/")
    run(bucket, curated_prefix, processed_prefix)
