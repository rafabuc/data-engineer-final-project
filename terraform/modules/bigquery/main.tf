# BigQuery Datasets Module
# Creates datasets for raw, clean, and analytics layers

resource "google_bigquery_dataset" "raw_layer" {
  dataset_id    = var.raw_dataset_id
  friendly_name = "Raw Layer - Unprocessed Data"
  description   = "Bronze layer containing raw transaction data as-is from source files"
  location      = var.region
  project       = var.project_id

  default_table_expiration_ms = var.raw_table_expiration_ms

  labels = {
    environment = var.environment
    layer       = "raw"
    managed_by  = "terraform"
  }

  access {
    role          = "OWNER"
    user_by_email = var.service_account_email
  }

  access {
    role          = "READER"
    special_group = "projectReaders"
  }

  access {
    role          = "WRITER"
    special_group = "projectWriters"
  }
}

resource "google_bigquery_dataset" "clean_layer" {
  dataset_id    = var.clean_dataset_id
  friendly_name = "Clean Layer - Validated Data"
  description   = "Silver layer containing cleaned, validated, and enriched transaction data"
  location      = var.region
  project       = var.project_id

  default_table_expiration_ms = var.clean_table_expiration_ms

  labels = {
    environment = var.environment
    layer       = "clean"
    managed_by  = "terraform"
  }

  access {
    role          = "OWNER"
    user_by_email = var.service_account_email
  }

  access {
    role          = "READER"
    special_group = "projectReaders"
  }

  access {
    role          = "WRITER"
    special_group = "projectWriters"
  }
}

resource "google_bigquery_dataset" "analytics_layer" {
  dataset_id    = var.analytics_dataset_id
  friendly_name = "Analytics Layer - Business-Ready Data"
  description   = "Gold layer containing dimensional models and aggregated reports"
  location      = var.region
  project       = var.project_id

  # Analytics data retained indefinitely
  default_table_expiration_ms = null

  labels = {
    environment = var.environment
    layer       = "analytics"
    managed_by  = "terraform"
  }

  access {
    role          = "OWNER"
    user_by_email = var.service_account_email
  }

  access {
    role          = "READER"
    special_group = "projectReaders"
  }

  access {
    role          = "WRITER"
    special_group = "projectWriters"
  }
}
