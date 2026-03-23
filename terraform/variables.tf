variable "aws_region" {
  description = "AWS region for deployment"
  type        = string
  default     = "eu-west-2"
}

variable "aws_account_id" {
  description = "AWS Account ID"
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev/staging/prod)"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "vpc_id" {
  description = "VPC ID for Redshift cluster placement"
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnet IDs for Redshift cluster"
  type        = list(string)
}

variable "alert_email" {
  description = "Email address for pipeline failure SNS alerts"
  type        = string
}
