output "secret_ids" {
  description = "Map of secret IDs"
  value       = { for k, v in google_secret_manager_secret.pipeline_secrets : k => v.secret_id }
}

output "secret_names" {
  description = "Map of secret resource names"
  value       = { for k, v in google_secret_manager_secret.pipeline_secrets : k => v.name }
}
