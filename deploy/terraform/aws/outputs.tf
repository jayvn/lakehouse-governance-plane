output "warehouse_bucket_name" {
  description = "S3 bucket storing governed Apache Iceberg v2 data and metadata."
  value       = aws_s3_bucket.warehouse.bucket
}

output "warehouse_bucket_arn" {
  description = "ARN of the Iceberg warehouse S3 bucket."
  value       = aws_s3_bucket.warehouse.arn
}

output "kms_key_arn" {
  description = "ARN of the customer-managed KMS encryption key."
  value       = aws_kms_key.lakehouse.arn
}

output "glue_database_name" {
  description = "AWS Glue catalog database name for governed Iceberg tables."
  value       = aws_glue_catalog_database.governed.name
}

output "worker_irsa_role_arn" {
  description = "IAM role ARN to annotate on the Kubernetes ServiceAccount via Helm values."
  value       = aws_iam_role.worker_irsa.arn
}

output "snowflake_external_volume_role_arn" {
  description = "Read-only IAM role ARN for Snowflake CREATE EXTERNAL VOLUME."
  value       = aws_iam_role.snowflake_external_volume.arn
}
