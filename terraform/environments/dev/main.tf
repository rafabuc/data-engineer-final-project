# Development Environment Configuration
# Orchestrates all infrastructure modules

terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }

  # Uncomment for remote state storage
  # backend "gcs" {
  #   bucket = "your-terraform-state-bucket"
  #   prefix = "terraform/state/dev"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# IAM Module - Create service account first
module "iam" {
  source = "../../modules/iam"

  project_id                   = var.project_id
  service_account_id           = var.service_account_id
  service_account_display_name = var.service_account_display_name
  create_key                   = var.create_service_account_key
}

# GCS Buckets Module
module "gcs_buckets" {
  source = "../../modules/gcs_buckets"

  project_id      = var.project_id
  region          = var.region
  environment     = var.environment
  force_destroy   = var.force_destroy_buckets
  raw_retention_days = var.raw_data_retention_days
}

# BigQuery Datasets Module
module "bigquery" {
  source = "../../modules/bigquery"

  project_id            = var.project_id
  region                = var.bigquery_location
  environment           = var.environment
  service_account_email = module.iam.service_account_email

  raw_dataset_id       = var.raw_dataset_id
  clean_dataset_id     = var.clean_dataset_id
  analytics_dataset_id = var.analytics_dataset_id
}

# Secret Manager Module
module "secret_manager" {
  source = "../../modules/secret_manager"

  project_id  = var.project_id
  environment = var.environment
  secrets     = var.secrets
}
