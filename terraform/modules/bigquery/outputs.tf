output "raw_dataset_id" {
  description = "Raw layer dataset ID"
  value       = google_bigquery_dataset.raw_layer.dataset_id
}

output "clean_dataset_id" {
  description = "Clean layer dataset ID"
  value       = google_bigquery_dataset.clean_layer.dataset_id
}

output "analytics_dataset_id" {
  description = "Analytics layer dataset ID"
  value       = google_bigquery_dataset.analytics_layer.dataset_id
}

output "raw_dataset_location" {
  description = "Raw layer dataset location"
  value       = google_bigquery_dataset.raw_layer.location
}

output "clean_dataset_location" {
  description = "Clean layer dataset location"
  value       = google_bigquery_dataset.clean_layer.location
}

output "analytics_dataset_location" {
  description = "Analytics layer dataset location"
  value       = google_bigquery_dataset.analytics_layer.location
}
