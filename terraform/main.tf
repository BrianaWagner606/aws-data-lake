locals {
  account_id = data.aws_caller_identity.current.account_id
  prefix     = "${var.project_name}-${var.environment}"
}

# ── KMS key — encrypts all lake zones ────────────────────────────────────────

resource "aws_kms_key" "lake" {
  description             = "Data lake encryption key"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}
resource "aws_kms_alias" "lake" {
  name          = "alias/${local.prefix}-lake"
  target_key_id = aws_kms_key.lake.key_id
}

# ── S3 — four-zone data lake bucket ──────────────────────────────────────────

resource "aws_s3_bucket" "lake" {
  bucket        = "${local.prefix}-${local.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lake.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  # Raw zone — expire after 90 days (source of truth is upstream system)
  rule {
    id     = "raw-expiry"
    status = "Enabled"
    filter { prefix = "raw/" }
    expiration { days = 90 }
  }

  # Curated zone — move to IA after 90 days, expire after 1 year
  rule {
    id     = "curated-tiering"
    status = "Enabled"
    filter { prefix = "curated/" }
    transition { days = 90; storage_class = "STANDARD_IA" }
    expiration { days = 365 }
  }

  # Athena results — expire after 30 days (cache only)
  rule {
    id     = "athena-results-expiry"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 30 }
  }
}

# ── Glue scripts bucket — separate from data ──────────────────────────────────

resource "aws_s3_bucket" "scripts" {
  bucket        = "${local.prefix}-scripts-${local.account_id}"
  force_destroy = true
}
resource "aws_s3_bucket_public_access_block" "scripts" {
  bucket                  = aws_s3_bucket.scripts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Upload Glue ETL scripts to S3
resource "aws_s3_object" "raw_to_curated_script" {
  bucket = aws_s3_bucket.scripts.id
  key    = "glue/raw_to_curated.py"
  source = "${path.root}/../glue/raw_to_curated.py"
  etag   = filemd5("${path.root}/../glue/raw_to_curated.py")
}
resource "aws_s3_object" "curated_to_processed_script" {
  bucket = aws_s3_bucket.scripts.id
  key    = "glue/curated_to_processed.py"
  source = "${path.root}/../glue/curated_to_processed.py"
  etag   = filemd5("${path.root}/../glue/curated_to_processed.py")
}

# ── IAM — Glue execution role ─────────────────────────────────────────────────

resource "aws_iam_role" "glue" {
  name = "${local.prefix}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_kms" {
  name = "lake-s3-kms"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket"]
        Resource = [
          aws_s3_bucket.lake.arn,
          "${aws_s3_bucket.lake.arn}/*",
          aws_s3_bucket.scripts.arn,
          "${aws_s3_bucket.scripts.arn}/*",
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:GenerateDataKey","kms:Decrypt","kms:DescribeKey"]
        Resource = aws_kms_key.lake.arn
      }
    ]
  })
}

# ── Glue Data Catalog — database ──────────────────────────────────────────────

resource "aws_glue_catalog_database" "lake" {
  name        = replace(local.prefix, "-", "_")
  description = "Data lake catalog — curated and processed zones"
}

# ── Glue ETL Jobs ─────────────────────────────────────────────────────────────

resource "aws_glue_job" "raw_to_curated" {
  name         = "${local.prefix}-raw-to-curated"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "3.0"

  command {
    name            = "pythonshell"               # no Spark cluster — fast startup
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue/raw_to_curated.py"
  }

  default_arguments = {
    "--SOURCE_BUCKET"    = aws_s3_bucket.lake.bucket
    "--RAW_PREFIX"       = "raw/customers/"
    "--CURATED_PREFIX"   = "curated/customers/"
    "--job-language"     = "python"
    "--extra-py-files"   = ""
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"   = "true"
  }

  max_capacity       = 0.0625   # 1 DPU = $0.44/hr; 0.0625 DPU ≈ $0.027/hr
  timeout            = 30       # minutes
  number_of_workers  = null
  worker_type        = null

  depends_on = [aws_s3_object.raw_to_curated_script]
}

resource "aws_glue_job" "curated_to_processed" {
  name         = "${local.prefix}-curated-to-processed"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "3.0"

  command {
    name            = "pythonshell"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue/curated_to_processed.py"
  }

  default_arguments = {
    "--SOURCE_BUCKET"      = aws_s3_bucket.lake.bucket
    "--CURATED_PREFIX"     = "curated/customers/"
    "--PROCESSED_PREFIX"   = "processed/"
    "--job-language"       = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"     = "true"
  }

  max_capacity      = 0.0625
  timeout           = 30
  number_of_workers = null
  worker_type       = null

  depends_on = [aws_s3_object.curated_to_processed_script]
}

# ── Glue Crawler — auto-catalog processed zone ────────────────────────────────

resource "aws_glue_crawler" "processed" {
  name          = "${local.prefix}-processed-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.lake.name
  description   = "Crawls processed zone to update Glue Catalog table schemas"

  s3_target {
    path = "s3://${aws_s3_bucket.lake.bucket}/processed/"
  }

  configuration = jsonencode({
    Version = 1.0
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}

# ── Athena Workgroup ──────────────────────────────────────────────────────────

resource "aws_athena_workgroup" "lake" {
  name        = local.prefix
  description = "Data lake analytics — enforces per-query scan limits"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824  # 1 GB per query limit

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key           = aws_kms_key.lake.arn
      }
    }
  }
}

# ── SNS — Glue job failure alerts ────────────────────────────────────────────

resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}
resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ── CloudWatch — Glue job failure alarms ─────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "raw_to_curated_failed" {
  alarm_name          = "${local.prefix}-raw-to-curated-failed"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "raw_to_curated Glue job has failed tasks"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  dimensions          = { JobName = aws_glue_job.raw_to_curated.name }
}
