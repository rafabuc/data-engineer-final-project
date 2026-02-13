# Terraform Infrastructure

This directory contains Terraform configurations for provisioning GCP infrastructure for the Financial Transaction Anomaly Detection Pipeline.

## Structure

```
terraform/
├── modules/               # Reusable Terraform modules
│   ├── gcs_buckets/      # Cloud Storage buckets (raw/bronze/silver/gold)
│   ├── bigquery/         # BigQuery datasets (raw/clean/analytics)
│   ├── iam/              # Service accounts and permissions
│   └── secret_manager/   # Secret storage
└── environments/
    └── dev/              # Development environment configuration
```

## Prerequisites

1. Install Terraform >= 1.6.0
2. Install gcloud CLI
3. Authenticate with GCP: `gcloud auth login && gcloud auth application-default login`
4. Create or select a GCP project

## Quick Start

### 1. Configure Variables

```bash
cd terraform/environments/dev
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your project_id
```

### 2. Initialize Terraform

```bash
terraform init
```

### 3. Plan Infrastructure

```bash
terraform plan -out=tfplan
```

### 4. Apply Infrastructure

```bash
terraform apply tfplan
```

## What Gets Created

- **Service Account**: `pipeline-dev@{project-id}.iam.gserviceaccount.com`
  - Roles: bigquery.admin, storage.admin, secretmanager.admin, compute.viewer

- **GCS Buckets** (4 buckets for medallion architecture):
  - `{project-id}-raw-data` (90-day retention)
  - `{project-id}-bronze-data`
  - `{project-id}-silver-data`
  - `{project-id}-gold-data`

- **BigQuery Datasets** (3 datasets):
  - `raw_layer` (90-day table expiration)
  - `clean_layer` (365-day table expiration)
  - `analytics_layer` (no expiration)

- **Secret Manager Secrets**:
  - `postgres-password`
  - `api-keys`

## Post-Deployment

After infrastructure creation, you'll need to:

1. **Download Service Account Key** (for local development):
   ```bash
   gcloud iam service-accounts keys create ../../service-account-key.json \
     --iam-account=pipeline-dev@{project-id}.iam.gserviceaccount.com
   ```

2. **Update .env file** with infrastructure outputs:
   ```bash
   terraform output -json > outputs.json
   # Copy values to ../../.env
   ```

3. **Verify Infrastructure**:
   ```bash
   # List buckets
   gsutil ls

   # List BigQuery datasets
   bq ls --project_id={project-id}
   ```

## Cleanup

To destroy all infrastructure:

```bash
terraform destroy
```

**Warning**: This will delete all data in the buckets and datasets!

## Modules

### gcs_buckets

Creates Cloud Storage buckets for the medallion architecture.

**Inputs**:
- `project_id`: GCP project ID
- `region`: Bucket region
- `force_destroy`: Allow deletion of non-empty buckets
- `raw_retention_days`: Days to retain raw data

**Outputs**:
- Bucket names and URLs for all 4 layers

### bigquery

Creates BigQuery datasets for data layers.

**Inputs**:
- `project_id`: GCP project ID
- `region`: BigQuery location
- `service_account_email`: SA for dataset access
- Dataset IDs for each layer

**Outputs**:
- Dataset IDs and locations

### iam

Creates service account with required permissions.

**Inputs**:
- `project_id`: GCP project ID
- `service_account_id`: SA identifier
- `create_key`: Whether to create SA key (dev only)

**Outputs**:
- Service account email, name, ID
- SA key (if created, sensitive)

### secret_manager

Creates Secret Manager secrets for credentials.

**Inputs**:
- `project_id`: GCP project ID
- `secrets`: Map of secret names

**Outputs**:
- Secret IDs and resource names

## Best Practices

1. **Never commit `terraform.tfvars`** - it may contain sensitive values
2. **Use remote state** in production (GCS backend)
3. **Enable state locking** for team collaboration
4. **Set `create_key = false`** in production (use Workload Identity)
5. **Review plan output** before applying changes
6. **Tag resources** with labels for cost tracking

## Troubleshooting

### "Project not found"
- Verify project_id is correct
- Ensure you have access: `gcloud projects list`

### "API not enabled"
- Enable required APIs:
  ```bash
  gcloud services enable bigquery.googleapis.com
  gcloud services enable storage.googleapis.com
  gcloud services enable secretmanager.googleapis.com
  ```

### "Insufficient permissions"
- Ensure your user has `Owner` or `Editor` role on the project

## Cost Estimation

- **GCS**: ~$0.02/GB/month (Standard storage)
- **BigQuery**: $5/TB scanned (free tier: 1TB/month)
- **Secret Manager**: $0.06/secret/month + $0.03/10K access operations
- **Estimated monthly cost** (dev): < $5/month
