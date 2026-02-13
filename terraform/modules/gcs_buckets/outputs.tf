output "raw_bucket_name" {
  description = "Name of the raw data bucket"
  value       = google_storage_bucket.raw_data.name
}

output "bronze_bucket_name" {
  description = "Name of the bronze data bucket"
  value       = google_storage_bucket.bronze_data.name
}

output "silver_bucket_name" {
  description = "Name of the silver data bucket"
  value       = google_storage_bucket.silver_data.name
}

output "gold_bucket_name" {
  description = "Name of the gold data bucket"
  value       = google_storage_bucket.gold_data.name
}

output "raw_bucket_url" {
  description = "URL of the raw data bucket"
  value       = google_storage_bucket.raw_data.url
}

output "bronze_bucket_url" {
  description = "URL of the bronze data bucket"
  value       = google_storage_bucket.bronze_data.url
}

output "silver_bucket_url" {
  description = "URL of the silver data bucket"
  value       = google_storage_bucket.silver_data.url
}

output "gold_bucket_url" {
  description = "URL of the gold data bucket"
  value       = google_storage_bucket.gold_data.url
}
