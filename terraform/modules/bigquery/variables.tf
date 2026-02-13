variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region for BigQuery datasets"
  type        = string
  default     = "US"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "raw_dataset_id" {
  description = "Dataset ID for raw layer"
  type        = string
  default     = "raw_layer"
}

variable "clean_dataset_id" {
  description = "Dataset ID for clean layer"
  type        = string
  default     = "clean_layer"
}

variable "analytics_dataset_id" {
  description = "Dataset ID for analytics layer"
  type        = string
  default     = "analytics_layer"
}

variable "service_account_email" {
  description = "Service account email for dataset access"
  type        = string
}

variable "raw_table_expiration_ms" {
  description = "Default table expiration for raw layer (90 days in ms)"
  type        = number
  default     = 7776000000 # 90 days
}

variable "clean_table_expiration_ms" {
  description = "Default table expiration for clean layer (365 days in ms)"
  type        = number
  default     = 31536000000 # 365 days
}
