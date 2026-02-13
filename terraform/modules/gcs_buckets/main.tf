# GCS Buckets Module for Medallion Architecture
# Creates storage buckets for raw, bronze, silver, and gold data layers

resource "google_storage_bucket" "raw_data" {
  name          = "${var.project_id}-${var.raw_bucket_name}"
  location      = var.region
  force_destroy = var.force_destroy

  uniform_bucket_level_access = true

  versioning {
    enabled = var.enable_versioning
  }

  lifecycle_rule {
    condition {
      age = var.raw_retention_days
    }
    action {
      type = "Delete"
    }
  }

  labels = {
    environment = var.environment
    layer       = "raw"
    managed_by  = "terraform"
  }
}

resource "google_storage_bucket" "bronze_data" {
  name          = "${var.project_id}-${var.bronze_bucket_name}"
  location      = var.region
  force_destroy = var.force_destroy

  uniform_bucket_level_access = true

  versioning {
    enabled = var.enable_versioning
  }

  labels = {
    environment = var.environment
    layer       = "bronze"
    managed_by  = "terraform"
  }
}

resource "google_storage_bucket" "silver_data" {
  name          = "${var.project_id}-${var.silver_bucket_name}"
  location      = var.region
  force_destroy = var.force_destroy

  uniform_bucket_level_access = true

  versioning {
    enabled = var.enable_versioning
  }

  labels = {
    environment = var.environment
    layer       = "silver"
    managed_by  = "terraform"
  }
}

resource "google_storage_bucket" "gold_data" {
  name          = "${var.project_id}-${var.gold_bucket_name}"
  location      = var.region
  force_destroy = var.force_destroy

  uniform_bucket_level_access = true

  versioning {
    enabled = var.enable_versioning
  }

  labels = {
    environment = var.environment
    layer       = "gold"
    managed_by  = "terraform"
  }
}
