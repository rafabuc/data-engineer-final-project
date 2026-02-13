variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region for buckets"
  type        = string
  default     = "us-central1"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "raw_bucket_name" {
  description = "Name suffix for raw data bucket"
  type        = string
  default     = "raw-data"
}

variable "bronze_bucket_name" {
  description = "Name suffix for bronze data bucket"
  type        = string
  default     = "bronze-data"
}

variable "silver_bucket_name" {
  description = "Name suffix for silver data bucket"
  type        = string
  default     = "silver-data"
}

variable "gold_bucket_name" {
  description = "Name suffix for gold data bucket"
  type        = string
  default     = "gold-data"
}

variable "force_destroy" {
  description = "Allow destruction of non-empty buckets"
  type        = bool
  default     = true
}

variable "enable_versioning" {
  description = "Enable object versioning"
  type        = bool
  default     = false
}

variable "raw_retention_days" {
  description = "Number of days to retain raw data before deletion"
  type        = number
  default     = 90
}
