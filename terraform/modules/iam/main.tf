# IAM Module
# Defines service account and permissions for the pipeline

resource "google_service_account" "pipeline_sa" {
  account_id   = var.service_account_id
  display_name = var.service_account_display_name
  description  = "Service account for data pipeline operations"
  project      = var.project_id
}

resource "google_project_iam_member" "bigquery_admin" {
  project = var.project_id
  role    = "roles/bigquery.admin"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "storage_admin" {
  project = var.project_id
  role    = "roles/storage.admin"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "secret_manager_admin" {
  project = var.project_id
  role    = "roles/secretmanager.admin"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "compute_viewer" {
  project = var.project_id
  role    = "roles/compute.viewer"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# Optional: Create service account key (for local development)
# In production, use Workload Identity instead
resource "google_service_account_key" "pipeline_sa_key" {
  count              = var.create_key ? 1 : 0
  service_account_id = google_service_account.pipeline_sa.name
}
