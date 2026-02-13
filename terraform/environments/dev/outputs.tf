# Infrastructure Outputs

# Service Account
output "service_account_email" {
  description = "Pipeline service account email"
  value       = module.iam.service_account_email
}

output "service_account_name" {
  description = "Pipeline service account name"
  value       = module.iam.service_account_name
}

# GCS Buckets
output "raw_bucket_name" {
  description = "Raw data bucket name"
  value       = module.gcs_buckets.raw_bucket_name
}

output "bronze_bucket_name" {
  description = "Bronze data bucket name"
  value       = module.gcs_buckets.bronze_bucket_name
}

output "silver_bucket_name" {
  description = "Silver data bucket name"
  value       = module.gcs_buckets.silver_bucket_name
}

output "gold_bucket_name" {
  description = "Gold data bucket name"
  value       = module.gcs_buckets.gold_bucket_name
}

# BigQuery Datasets
output "raw_dataset_id" {
  description = "Raw layer dataset ID"
  value       = module.bigquery.raw_dataset_id
}

output "clean_dataset_id" {
  description = "Clean layer dataset ID"
  value       = module.bigquery.clean_dataset_id
}

output "analytics_dataset_id" {
  description = "Analytics layer dataset ID"
  value       = module.bigquery.analytics_dataset_id
}

# Secret Manager
output "secret_ids" {
  description = "Created secret IDs"
  value       = module.secret_manager.secret_ids
}

# Usage Instructions
output "next_steps" {
  description = "Next steps after infrastructure creation"
  value       = <<-EOT
    Infrastructure created successfully!

    Next steps:
    1. Update .env file with:
       - GCP_PROJECT_ID=${var.project_id}
       - Service account email: ${module.iam.service_account_email}

    2. Download service account key:
       gcloud iam service-accounts keys create service-account-key.json \
         --iam-account=${module.iam.service_account_email}

    3. Set bucket names in environment:
       - Raw: ${module.gcs_buckets.raw_bucket_name}
       - Bronze: ${module.gcs_buckets.bronze_bucket_name}
       - Silver: ${module.gcs_buckets.silver_bucket_name}
       - Gold: ${module.gcs_buckets.gold_bucket_name}
  EOT
}
