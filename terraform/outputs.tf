output "raw_bucket_name" {
  description = "S3 raw zone bucket name"
  value       = module.s3_data_lake.raw_bucket_name
}

output "curated_bucket_name" {
  description = "S3 curated zone bucket name"
  value       = module.s3_data_lake.curated_bucket_name
}

output "refined_bucket_name" {
  description = "S3 refined zone bucket name"
  value       = module.s3_data_lake.refined_bucket_name
}

output "redshift_endpoint" {
  description = "Redshift cluster endpoint"
  value       = module.redshift.cluster_endpoint
  sensitive   = true
}

output "redshift_jdbc_url" {
  description = "Redshift JDBC connection URL"
  value       = module.redshift.jdbc_url
  sensitive   = true
}

output "step_functions_arn" {
  description = "Step Functions state machine ARN"
  value       = module.step_functions.state_machine_arn
}

output "kms_key_arn" {
  description = "KMS key ARN for data pipeline encryption"
  value       = aws_kms_key.data_pipeline.arn
}

output "pipeline_alert_topic_arn" {
  description = "SNS topic ARN for pipeline failure alerts"
  value       = aws_sns_topic.pipeline_alerts.arn
}
