variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region for resources"
  type        = string
  default     = "us-central1"
}

variable "bigquery_location" {
  description = "BigQuery location (US, EU, etc.)"
  type        = string
  default     = "US"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

# Service Account Configuration
variable "service_account_id" {
  description = "Service account ID"
  type        = string
  default     = "pipeline-dev"
}

variable "service_account_display_name" {
  description = "Service account display name"
  type        = string
  default     = "Pipeline Development Service Account"
}

variable "create_service_account_key" {
  description = "Whether to create a service account key"
  type        = bool
  default     = false
}

# Storage Configuration
variable "force_destroy_buckets" {
  description = "Allow destruction of non-empty buckets (dev only)"
  type        = bool
  default     = true
}

variable "raw_data_retention_days" {
  description = "Days to retain raw data"
  type        = number
  default     = 90
}

# BigQuery Configuration
variable "raw_dataset_id" {
  description = "Raw layer dataset ID"
  type        = string
  default     = "raw_layer"
}

variable "clean_dataset_id" {
  description = "Clean layer dataset ID"
  type        = string
  default     = "clean_layer"
}

variable "analytics_dataset_id" {
  description = "Analytics layer dataset ID"
  type        = string
  default     = "analytics_layer"
}

# Secret Manager Configuration
variable "secrets" {
  description = "Secrets to create in Secret Manager"
  type        = map(string)
  default = {
    "postgres-password" = "PostgreSQL database password"
    "api-keys"          = "External API keys"
  }
}
