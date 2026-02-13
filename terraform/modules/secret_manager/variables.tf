variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "secrets" {
  description = "Map of secret names to create"
  type        = map(string)
  default = {
    "postgres-password" = "PostgreSQL database password"
    "api-keys"          = "External API keys"
  }
}
