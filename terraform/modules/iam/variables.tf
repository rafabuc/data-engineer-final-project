variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "service_account_id" {
  description = "Service account ID"
  type        = string
  default     = "pipeline-dev"
}

variable "service_account_display_name" {
  description = "Service account display name"
  type        = string
  default     = "Pipeline Development Service Account"
}

variable "create_key" {
  description = "Whether to create a service account key (use false in production)"
  type        = bool
  default     = false
}
