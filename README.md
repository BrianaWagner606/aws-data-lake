# aws-data-lake

Three-zone S3 data lake with **AWS Glue ETL**, **Glue Data Catalog**, and **Athena** for serverless SQL analytics — all provisioned via Terraform.

---

## Architecture

```
Raw Zone (S3: /raw/)          ← landing zone for unprocessed source files
       │
       ▼
Glue ETL Job (Python)         ← validate, clean, type-cast, deduplicate
       │
       ▼
Curated Zone (S3: /curated/)  ← cleaned Parquet, partitioned by date
       │
       ▼
Glue ETL Job (Python)         ← aggregate, join, compute derived metrics
       │
       ▼
Processed Zone (S3: /processed/) ← analytics-ready Parquet, query-optimized
       │
       ▼
Glue Data Catalog              ← auto-cataloged by Glue Crawler
       │
       ▼
Athena Workgroup               ← serverless SQL over S3; results to /athena-results/
```

---

## S3 Zone Design

| Zone | Path | Purpose | Retention |
|---|---|---|---|
| Raw | `s3://bucket/raw/` | Exact copy of source data, never modified | 90 days |
| Curated | `s3://bucket/curated/` | Cleaned Parquet, partitioned by `year=/month=/day=` | 1 year |
| Processed | `s3://bucket/processed/` | Aggregated, analytics-ready | Indefinite |
| Athena Results | `s3://bucket/athena-results/` | Query output cache | 30 days |

---

## Stack

| Layer | Technology |
|---|---|
| Storage | S3 (4 zones, KMS encrypted, versioning on curated/processed) |
| ETL | AWS Glue Python Shell jobs (no Spark cluster required) |
| Catalog | Glue Data Catalog (database + tables auto-discovered by Crawler) |
| Analytics | Athena workgroup with per-query data scanned limits |
| IaC | Terraform |

---

## Repository Structure

```
aws-data-lake/
├── glue/
│   ├── raw_to_curated.py      # ETL job: clean + convert CSV → Parquet
│   └── curated_to_processed.py # ETL job: aggregate + compute metrics
├── sample_data/
│   └── customers.csv          # Sample raw data for testing
├── terraform/
│   ├── providers.tf
│   ├── variables.tf
│   ├── main.tf                # S3, Glue jobs, Crawler, Athena, IAM
│   └── outputs.tf
├── README.md
└── .gitignore
```

---

## Deployment

```bash
cd terraform/
terraform init
terraform apply -var="alert_email=your@email.com"
```

### Upload Sample Data and Run ETL
```bash
# Upload raw data
aws s3 cp sample_data/customers.csv \
  s3://$(terraform output -raw lake_bucket)/raw/customers/2026/05/05/customers.csv

# Trigger raw → curated ETL job
aws glue start-job-run --job-name $(terraform output -raw raw_to_curated_job)

# After job completes, trigger curated → processed
aws glue start-job-run --job-name $(terraform output -raw curated_to_processed_job)

# Run Crawler to update Glue Catalog
aws glue start-crawler --name $(terraform output -raw crawler_name)

# Query with Athena
aws athena start-query-execution \
  --query-string "SELECT customer_segment, COUNT(*) as count, AVG(monthly_spend) as avg_spend FROM processed.customer_metrics GROUP BY customer_segment" \
  --work-group $(terraform output -raw athena_workgroup) \
  --result-configuration "OutputLocation=s3://$(terraform output -raw lake_bucket)/athena-results/"
```

---

## Why Parquet + Partitioning?

- **Parquet** uses columnar storage — Athena scans only the columns you SELECT, not full rows. For a 1 TB CSV dataset, a targeted SELECT on 3 columns scans ~30 GB → 97% cost reduction.
- **Date partitioning** (`year=/month=/day=`) means `WHERE date = '2026-05-05'` skips all other partitions entirely — no full table scan.
- Combined, these two patterns typically cut Athena query costs by 90%+.

---

## Architecture Decisions

- **Glue Python Shell over Spark** — Python shell jobs start in ~15 seconds vs. 5–10 minutes for a Spark cluster. For moderate-scale CSV/Parquet workloads (< 50M rows), Python shell with PyArrow is faster end-to-end and costs less.
- **Three-zone pattern** — raw zone is immutable (never modified, 90-day retention). This means you can always reprocess from source if a bug is found in the ETL logic.
- **KMS encryption on all zones** — S3 SSE-KMS with a customer-managed key ensures data is encrypted at rest with audit-able key usage in CloudTrail.
- **Athena workgroup with data scan limits** — prevents runaway queries from scanning the entire lake; enforces cost discipline at the query level.
