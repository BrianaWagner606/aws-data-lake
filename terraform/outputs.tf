output "lake_bucket"              { value = aws_s3_bucket.lake.bucket }
output "scripts_bucket"           { value = aws_s3_bucket.scripts.bucket }
output "raw_to_curated_job"       { value = aws_glue_job.raw_to_curated.name }
output "curated_to_processed_job" { value = aws_glue_job.curated_to_processed.name }
output "crawler_name"             { value = aws_glue_crawler.processed.name }
output "glue_database"            { value = aws_glue_catalog_database.lake.name }
output "athena_workgroup"         { value = aws_athena_workgroup.lake.name }
output "kms_key_arn"              { value = aws_kms_key.lake.arn }
