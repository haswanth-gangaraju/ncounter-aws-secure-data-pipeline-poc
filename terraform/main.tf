terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    bucket         = "terraform-state-data-pipeline"
    key            = "ncounter/data-pipeline/terraform.tfstate"
    region         = "eu-west-2"
    encrypt        = true
    dynamodb_table = "terraform-state-locks"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "ncounter-data-pipeline"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}

# ---------------------------------------------------------------------------
# S3 Data Lake Buckets
# ---------------------------------------------------------------------------
module "s3_data_lake" {
  source      = "./modules/s3_data_lake"
  environment = var.environment
  kms_key_arn = aws_kms_key.data_pipeline.arn
}

# ---------------------------------------------------------------------------
# AWS Glue — Data Catalog, Crawlers, ETL Jobs
# ---------------------------------------------------------------------------
module "glue" {
  source          = "./modules/glue"
  environment     = var.environment
  raw_bucket_arn  = module.s3_data_lake.raw_bucket_arn
  raw_bucket_name = module.s3_data_lake.raw_bucket_name
  curated_bucket_name  = module.s3_data_lake.curated_bucket_name
  refined_bucket_name  = module.s3_data_lake.refined_bucket_name
  glue_scripts_bucket  = module.s3_data_lake.scripts_bucket_name
  kms_key_arn          = aws_kms_key.data_pipeline.arn
}

# ---------------------------------------------------------------------------
# Amazon Redshift Cluster
# ---------------------------------------------------------------------------
module "redshift" {
  source              = "./modules/redshift"
  environment         = var.environment
  vpc_id              = var.vpc_id
  subnet_ids          = var.private_subnet_ids
  kms_key_arn         = aws_kms_key.data_pipeline.arn
  redshift_secret_arn = aws_secretsmanager_secret.redshift_credentials.arn
}

# ---------------------------------------------------------------------------
# Step Functions — Pipeline Orchestration
# ---------------------------------------------------------------------------
module "step_functions" {
  source               = "./modules/step_functions"
  environment          = var.environment
  ingest_job_name      = module.glue.ingest_job_name
  transform_job_name   = module.glue.transform_job_name
  load_job_name        = module.glue.load_job_name
  alert_topic_arn      = aws_sns_topic.pipeline_alerts.arn
}

# ---------------------------------------------------------------------------
# KMS Key — Data encryption at rest
# ---------------------------------------------------------------------------
resource "aws_kms_key" "data_pipeline" {
  description             = "KMS key for data pipeline encryption (S3, Redshift, Glue)"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Enable IAM User Permissions"
        Effect = "Allow"
        Principal = { AWS = "arn:aws:iam::${var.aws_account_id}:root" }
        Action   = "kms:*"
        Resource = "*"
      },
      {
        Sid    = "Allow Glue and Redshift"
        Effect = "Allow"
        Principal = {
          Service = ["glue.amazonaws.com", "redshift.amazonaws.com"]
        }
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_kms_alias" "data_pipeline" {
  name          = "alias/ncounter-data-pipeline-${var.environment}"
  target_key_id = aws_kms_key.data_pipeline.key_id
}

# ---------------------------------------------------------------------------
# Secrets Manager — Redshift credentials
# ---------------------------------------------------------------------------
resource "aws_secretsmanager_secret" "redshift_credentials" {
  name                    = "ncounter/redshift/${var.environment}/credentials"
  description             = "Redshift master credentials for data pipeline"
  kms_key_id              = aws_kms_key.data_pipeline.key_id
  recovery_window_in_days = 7
}

# ---------------------------------------------------------------------------
# SNS Topic — Pipeline failure alerts
# ---------------------------------------------------------------------------
resource "aws_sns_topic" "pipeline_alerts" {
  name              = "data-pipeline-alerts-${var.environment}"
  kms_master_key_id = aws_kms_key.data_pipeline.key_id
}

resource "aws_sns_topic_subscription" "pipeline_alerts_email" {
  topic_arn = aws_sns_topic.pipeline_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ---------------------------------------------------------------------------
# CloudTrail — API audit logging
# ---------------------------------------------------------------------------
resource "aws_cloudtrail" "data_pipeline_audit" {
  name                          = "data-pipeline-audit-${var.environment}"
  s3_bucket_name                = module.s3_data_lake.audit_bucket_name
  include_global_service_events = true
  is_multi_region_trail         = false
  enable_log_file_validation    = true
  kms_key_id                    = aws_kms_key.data_pipeline.arn

  event_selector {
    read_write_type           = "All"
    include_management_events = true

    data_resource {
      type   = "AWS::S3::Object"
      values = ["arn:aws:s3:::"]
    }
  }
}
