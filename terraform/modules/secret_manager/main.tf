# Secret Manager Module
# Creates secrets for credential storage

resource "google_secret_manager_secret" "pipeline_secrets" {
  for_each = var.secrets

  secret_id = each.key
  project   = var.project_id

  replication {
    auto {}
  }

  labels = {
    environment = var.environment
    managed_by  = "terraform"
  }
}

# Note: Secret values should be added manually or via secure CI/CD
# This module only creates the secret placeholders
