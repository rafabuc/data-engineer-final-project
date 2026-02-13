output "service_account_email" {
  description = "Service account email"
  value       = google_service_account.pipeline_sa.email
}

output "service_account_name" {
  description = "Service account name"
  value       = google_service_account.pipeline_sa.name
}

output "service_account_id" {
  description = "Service account ID"
  value       = google_service_account.pipeline_sa.account_id
}

output "service_account_key" {
  description = "Service account private key (base64 encoded, sensitive)"
  value       = var.create_key ? google_service_account_key.pipeline_sa_key[0].private_key : null
  sensitive   = true
}
