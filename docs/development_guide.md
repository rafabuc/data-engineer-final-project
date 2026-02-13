# Development Guide

This guide covers local setup, development workflow, testing procedures, and contribution guidelines for the Financial Transaction Anomaly Detection Pipeline.

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.11 | Spark jobs, validation scripts, tests |
| Docker | >= 24.0 | Local PostgreSQL, Spark, Kestra |
| Docker Compose | >= 2.20 | Service orchestration |
| Google Cloud SDK | >= 450 | GCP authentication, BigQuery access |
| Terraform | >= 1.5 | GCP infrastructure provisioning |
| dbt | 1.7.x | BigQuery transformations |
| Java | 11 or 17 | Required by PySpark locally |

---

## Local Environment Setup

### 1. Clone the repository

```bash
git clone <repo-url>
cd data-engineer-final-project
```

### 2. Python virtual environment

```bash
python3.11 -m venv .venv
source .venv/bin/activate        # Linux/macOS
# .venv\Scripts\activate         # Windows

pip install -r requirements.txt
```

### 3. Environment variables

```bash
cp .env.example .env
```

Edit `.env` with your configuration:

```bash
# Required
GCP_PROJECT_ID=your-gcp-project-id
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account-key.json

# PostgreSQL (used by Docker Compose)
POSTGRES_DB=pipeline
POSTGRES_USER=pipeline
POSTGRES_PASSWORD=pipeline_dev_password

# Optional overrides
GCS_RAW_BUCKET=your-raw-bucket
GCS_SILVER_BUCKET=your-silver-bucket
```

> **Security**: Never commit `.env` or `*.json` service account keys. These are excluded by `.gitignore` and `.dockerignore`.

### 4. Start Docker services

```bash
cd docker
docker-compose up -d

# Verify services are healthy
docker-compose ps
```

Services started:
- **PostgreSQL** on `localhost:5432` — staging database
- **Spark Master** on `localhost:8080` — Spark UI / job submission
- **Spark Worker** on `localhost:8081`
- **Kestra** on `localhost:8080` (if included in compose)

### 5. GCP authentication

```bash
gcloud auth login
gcloud config set project $GCP_PROJECT_ID
gcloud auth application-default login

# Or using service account:
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account-key.json
```

### 6. Provision GCP infrastructure

```bash
cd terraform
terraform init
terraform workspace new dev  # or 'staging'
terraform plan -var-file=environments/dev.tfvars
terraform apply -var-file=environments/dev.tfvars
```

This creates:
- BigQuery datasets: `raw_layer`, `clean_layer`, `analytics_layer`
- GCS buckets for raw and processed data
- IAM bindings for the service account

---

## Project Layout

```
spark_jobs/          PySpark batch jobs
  ingestion/           CSV → PostgreSQL → BigQuery bronze
  processing/          Cleaning and anomaly detection
dbt_project/         dbt models (BigQuery adapter)
  models/staging/      Source views
  models/core/         Dimension and fact tables
  models/marts/        Report tables
  tests/               Custom SQL data tests
kestra_flows/        Orchestration workflow YAML files
validation/          Pre-ingestion CSV validation
config/              Validation schemas, currency rates
tests/
  unit/              Pure Python / PySpark tests
  contract/          Schema contract tests (offline)
  integration/       Full pipeline tests (requires cloud)
terraform/           Infrastructure as code
docker/              Compose file and Dockerfiles
data/raw/            Sample CSV files (not for production)
docs/                Documentation
specs/               Feature specifications
```

---

## Development Workflow

### Running a Spark job locally

Spark jobs are designed to run inside the Docker container using `spark-submit`. The container has PySpark, the JDBC driver, and BigQuery connector pre-installed.

```bash
# From the project root
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit \
    --master local[4] \
    --conf spark.executor.memory=2g \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id dev_$(date +%Y%m%d_%H%M%S) \
    --postgres-host postgres \
    --postgres-db pipeline
```

### Running dbt models

```bash
cd dbt_project

# Run all models
dbt run --profiles-dir . --vars '{"gcp_project_id": "your-project"}'

# Run a specific selector
dbt run --profiles-dir . --select staging
dbt run --profiles-dir . --select core
dbt run --profiles-dir . --select marts

# Run tests
dbt test --profiles-dir .

# Generate docs
dbt docs generate --profiles-dir .
dbt docs serve
```

### Full pipeline dry-run

```bash
# 1. Validate CSV
python3 validation/csv_validator.py \
    --config config/validation_schema.yaml \
    --input-path data/raw/transactions_small.csv

# 2. Ingest to staging
docker-compose -f docker/docker-compose.yml exec -T spark-master \
    spark-submit /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id test_batch_001

# 3. Load to BigQuery bronze
docker-compose -f docker/docker-compose.yml exec -T spark-master \
    spark-submit /app/spark_jobs/ingestion/staging_to_bronze.py \
    --project-id $GCP_PROJECT_ID --batch-id test_batch_001

# 4. Clean data
docker-compose -f docker/docker-compose.yml exec -T spark-master \
    spark-submit /app/spark_jobs/processing/data_cleaning.py \
    --project-id $GCP_PROJECT_ID --processing-batch-id test_batch_001

# 5. Detect anomalies
docker-compose -f docker/docker-compose.yml exec -T spark-master \
    spark-submit /app/spark_jobs/processing/anomaly_detection.py \
    --project-id $GCP_PROJECT_ID --processing-batch-id test_batch_001

# 6. Run dbt
cd dbt_project && dbt run --profiles-dir . && dbt test --profiles-dir .
```

---

## Testing

### Test categories

| Category | Location | Requirements | Run command |
|----------|----------|-------------|-------------|
| Unit | `tests/unit/` | Python + PySpark (`local[2]`) | `pytest tests/unit/ -v` |
| Contract (offline) | `tests/contract/` | Python only | `pytest tests/contract/ -v` |
| Contract (live BQ) | `tests/contract/` | GCP credentials | `pytest tests/contract/ -v -m bigquery_live` |
| Integration | `tests/integration/` | Docker + GCP | `INTEGRATION_TESTS_ENABLED=true pytest tests/integration/ -v` |
| Kestra (offline) | `tests/integration/test_kestra_workflows.py` | Python + PyYAML | `pytest tests/integration/test_kestra_workflows.py -v` |
| Kestra (live) | `tests/integration/test_kestra_workflows.py` | Running Kestra | `KESTRA_TESTS_ENABLED=true pytest ...` |

### Running all offline tests

```bash
# No Docker or GCP required
pytest tests/unit/ tests/contract/ tests/integration/test_kestra_workflows.py -v
```

### Running with coverage

```bash
pip install pytest-cov
pytest tests/unit/ tests/contract/ --cov=spark_jobs --cov-report=html
open htmlcov/index.html
```

### Writing unit tests

Unit tests for PySpark use a local Spark session. Follow the pattern in `tests/unit/test_anomaly_detection.py`:

```python
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row

@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder \
        .master("local[2]") \
        .appName("test") \
        .getOrCreate()

def test_my_function(spark):
    df = spark.createDataFrame([Row(amount=100.0, user_id="u1")])
    result = my_function(df)
    assert result.count() == 1
```

---

## Code Style

### Python

- Follow PEP 8 conventions
- Use type hints for function signatures
- Docstrings for public functions
- Run linting: `ruff check spark_jobs/ validation/ tests/`

### SQL (dbt)

- Lowercase keywords
- One clause per line for readability
- Use `{{ ref() }}` and `{{ source() }}` — never hardcode table paths
- All models must have a corresponding `schema.yml` entry with a description

### YAML (Kestra flows)

- 2-space indentation
- Descriptive task IDs (snake_case)
- Variables for all non-literal values
- Always define an `errors` handler

---

## Adding a New Spark Job

1. Create the file in the appropriate subdirectory of `spark_jobs/`
2. Follow the CLI pattern used by existing jobs (`argparse`, `--project-id`, `--batch-id`)
3. Add lineage fields (`source_file_name`, `processing_batch_id`, `processing_timestamp`)
4. Write unit tests in `tests/unit/`
5. Add a task to `kestra_flows/daily_batch_pipeline.yml` if it is part of the daily pipeline
6. Document the job's output table in `docs/data_dictionary.md`

## Adding a New dbt Model

1. Create the SQL file in the appropriate `models/` subdirectory
2. Use `{{ config(materialized='incremental', ...) }}` for production models
3. Implement `{% if is_incremental() %}` filter with `incremental_lookback_days` var
4. Add the model to the corresponding `schema.yml` with a description and tests
5. Run `dbt run --select <model>` and `dbt test --select <model>` to verify

---

## Secrets Management

- All secrets (GCP credentials, passwords) must be passed via environment variables — never hardcoded
- `.env` files are gitignored and dockerignored
- Service account JSON keys are gitignored (`*.json` in secrets paths)
- Use `{{ env.VAR_NAME }}` syntax in Kestra flows for secrets
- Use `env_var('VAR_NAME')` in dbt `profiles.yml`

---

## Troubleshooting

### Spark job fails with "Connection refused" to PostgreSQL

PostgreSQL may not be ready. Wait 30 seconds after `docker-compose up -d` and retry. Check with:
```bash
docker-compose -f docker/docker-compose.yml ps
```

### BigQuery permission denied

Ensure the service account has these roles:
- `roles/bigquery.dataEditor`
- `roles/bigquery.jobUser`

### dbt profile not found

Ensure you run `dbt` with `--profiles-dir .` from inside `dbt_project/`, or set `DBT_PROFILES_DIR`:
```bash
export DBT_PROFILES_DIR=/path/to/dbt_project
```

### PySpark not found locally

PySpark requires Java 11 or 17. Check with `java -version`. Alternatively, run all Spark commands inside the Docker container as shown in the workflow above.
