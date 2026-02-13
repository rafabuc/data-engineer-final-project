# Financial Transaction Anomaly Detection Pipeline

A production-grade batch data engineering pipeline that ingests financial transaction CSV files, processes them through a medallion architecture (Bronze → Silver → Gold), detects anomalies using rule-based logic, and makes analytics-ready data available in BigQuery.

## Architecture Overview

```
CSV Files (GCS)
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│  INGESTION LAYER (PySpark)                                   │
│  csv_to_staging.py  ──►  PostgreSQL (raw_transactions_staging)│
└─────────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│  BRONZE LAYER  ──  BigQuery: raw_layer.raw_transactions      │
│  staging_to_bronze.py  (with lineage + batch metadata)       │
└─────────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│  SILVER LAYER  ──  BigQuery: clean_layer                     │
│  data_cleaning.py    ──►  clean_transactions                 │
│  anomaly_detection.py ──►  detected_anomalies                │
└─────────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│  GOLD LAYER  ──  BigQuery: analytics_layer  (dbt)            │
│  fact_transactions  +  dim_users / dim_merchants / dim_date  │
│  rpt_daily_summary  +  rpt_anomalies                         │
└─────────────────────────────────────────────────────────────┘
     │
     ▼
  Looker Studio / BI Tools
```

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Batch processing | PySpark 3.5 |
| Staging database | PostgreSQL 15 (Docker) |
| Data warehouse | Google BigQuery |
| Transformations | dbt 1.7 (BigQuery adapter) |
| Orchestration | Kestra 0.15 |
| Infrastructure | Terraform (GCP) |
| Containerisation | Docker / Docker Compose |
| Testing | pytest 7 |
| Python | 3.11 |

## Project Structure

```
.
├── spark_jobs/
│   ├── ingestion/
│   │   ├── csv_to_staging.py        # CSV → PostgreSQL staging
│   │   └── staging_to_bronze.py     # PostgreSQL → BigQuery raw_layer
│   └── processing/
│       ├── data_cleaning.py         # bronze → clean_layer.clean_transactions
│       └── anomaly_detection.py     # clean → clean_layer.detected_anomalies
├── dbt_project/
│   ├── models/
│   │   ├── staging/                 # Views over clean_layer
│   │   ├── core/                    # Dimensions + fact table
│   │   └── marts/                   # Business-facing reports
│   └── tests/                       # Custom SQL data tests
├── kestra_flows/
│   ├── daily_batch_pipeline.yml     # Nightly scheduled pipeline
│   ├── backfill_pipeline.yml        # Date-range backfill
│   └── validation_only.yml         # Read-only quality checks
├── validation/
│   └── csv_validator.py             # Pre-ingestion CSV validation
├── terraform/                       # GCP infrastructure as code
├── docker/                          # Docker Compose for local dev
├── config/                          # Validation schemas and rules
├── tests/
│   ├── unit/                        # PySpark unit tests (no cloud)
│   ├── contract/                    # Schema contract tests
│   └── integration/                 # End-to-end pipeline tests
├── data/
│   └── raw/                         # Sample CSV files
└── docs/
    ├── runbook.md                   # Operations guide
    ├── data_dictionary.md           # Table/column definitions
    └── development_guide.md        # Developer setup guide
```

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.11
- Google Cloud SDK (`gcloud`) with a GCP project
- Terraform >= 1.5

### 1. Clone and configure

```bash
git clone https://github.com/rafabuc/data-engineer-final-project.git
cd data-engineer-final-project
cp .env.example .env
# Edit .env with your GCP project ID and credentials path
```

### 2. Provision GCP infrastructure

```bash
cd terraform
terraform init
terraform apply -var-file=environments/dev.tfvars


1. Update .env file with:
   - GCP_PROJECT_ID=
   - Service account email: pipeline-data-engineer-sa

2. Download service account key:
   gcloud iam service-accounts keys create service-account-key.json \
     --iam-account=pipeline-data-engineer-sa@data-engineer-project-XXXXX.iam.gserviceaccount.com

3. Set bucket names in environment:
   - Raw: data-engineer-project--raw-data
   - Bronze: data-engineer-project--bronze-data
   - Silver: data-engineer-project--silver-data
   - Gold: data-engineer-project--gold-data

```

### 3. Start local services

```bash
cd docker
docker-compose up -d
# Wait for services: PostgreSQL on :5432, Spark Master on :8080, Kestra on :8080
```

### 4. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 5. Run the pipeline manually

```bash
# Validate source CSV
python3 validation/csv_validator.py \
    --config config/validation_schema.yaml \
    --input-path data/raw/transactions_small.csv
# Ingest to staging (runs inside Spark Docker container)
docker compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id batch_$(date +%Y%m%d)

# Run dbt transformations
cd dbt_project
dbt run --profiles-dir . --select staging core marts
dbt test --profiles-dir .
```

### 6. Run tests

```bash
# Unit tests (no cloud required)
pytest tests/unit/ -v

# Contract tests (offline schema validation)
pytest tests/contract/ -v

# Integration tests (requires Docker + GCP)
INTEGRATION_TESTS_ENABLED=true GCP_PROJECT_ID=your-project \
    pytest tests/integration/ -v
```




## End-to-End Pipeline Execution

### Pipeline Architecture
```
CSV File
 → [1] csv_to_staging       → PostgreSQL staging
 → [2] staging_to_bronze    → BigQuery raw_layer (Bronze)
 → [3] data_cleaning        → BigQuery clean_layer (Silver)
 → [4] anomaly_detection    → BigQuery detected_anomalies (Silver)
 → [5] dbt run/test         → BigQuery analytics_layer (Gold)
```

### Step-by-Step Execution

#### Step 1: CSV → Staging (PostgreSQL)
```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id batch_$(date +%Y%m%d)
```
**What it does:** Reads CSV file → writes to PostgreSQL `raw_transactions_staging`

#### Step 2: Staging → Bronze (BigQuery)
```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/staging_to_bronze.py \
    --batch-id batch_$(date +%Y%m%d)
```
**What it does:** Reads PostgreSQL `raw_transactions_staging` → writes to BigQuery `raw_layer.raw_transactions`

#### Step 3: Cleaning Bronze → Silver
```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/data_cleaning.py \
    --batch-id batch_$(date +%Y%m%d)
```
**What it does:** Deduplication, normalization, temporal enrichment, quality scoring → `clean_layer.clean_transactions`

#### Step 4: Anomaly Detection
```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/anomaly_detection.py \
    --batch-id batch_$(date +%Y%m%d)
```
**What it does:** Applies rules (high amount, frequency, inconsistent balance) → `clean_layer.detected_anomalies`

#### Step 5: dbt Transformations (Gold Layer)
```bash
# From container or with dbt installed locally
cd dbt_project
dbt run --select staging
dbt run --select core
dbt run --select marts
dbt test
```
**What it does:** Builds staging views → fact/dim tables → reports (`rpt_daily_summary`, `rpt_anomalies`)

### Complete Pipeline Execution (Single Script)
```bash
# Set batch ID
BATCH_ID="batch_$(date +%Y%m%d)"

# Step 1: CSV to Staging
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id $BATCH_ID

# Step 2: Staging to Bronze
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/staging_to_bronze.py \
    --batch-id $BATCH_ID

# Step 3: Data Cleaning
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/data_cleaning.py \
    --processing-batch-id  $BATCH_ID

# Step 4: Anomaly Detection
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/anomaly_detection.py \
    --processing-batch-id $BATCH_ID

# Step 5: dbt Transformations
docker-compose -f docker/docker-compose.yml exec spark-master bash -c "
    cd /app/dbt_project && \
    dbt run --profiles-dir . --select staging && \
    dbt run --profiles-dir . --select core && \
    dbt run --profiles-dir . --select marts && \
    dbt test --profiles-dir .
"
```

### Verification Commands

#### Check PostgreSQL Staging
```bash
docker-compose -f docker/docker-compose.yml exec postgres \
    psql -U pipeline -d pipeline -c \
    "SELECT COUNT(*) FROM raw_transactions_staging;"
```

#### Check BigQuery Bronze Layer
```bash
bq query --use_legacy_sql=false \
    "SELECT COUNT(*) FROM \`${GCP_PROJECT_ID}.raw_layer.raw_transactions\`"
```

#### Check BigQuery Silver Layer
```bash
bq query --use_legacy_sql=false \
    "SELECT COUNT(*) FROM \`${GCP_PROJECT_ID}.clean_layer.clean_transactions\`"
```

#### Check Anomalies
```bash
bq query --use_legacy_sql=false \
    "SELECT anomaly_type, COUNT(*) as count 
     FROM \`${GCP_PROJECT_ID}.clean_layer.detected_anomalies\`
     GROUP BY anomaly_type"
```

#### Check Gold Layer (Analytics)
```bash
bq query --use_legacy_sql=false \
    "SELECT * FROM \`${GCP_PROJECT_ID}.analytics_layer.rpt_daily_summary\`
     ORDER BY report_date DESC LIMIT 10"
```

### Data Quality Checks
```bash
# View dbt test results
cd dbt_project
dbt test --profiles-dir . --store-failures

# Query failed tests
bq query --use_legacy_sql=false \
    "SELECT * FROM \`${GCP_PROJECT_ID}.analytics_layer.dbt_test_failures\`"
```

### Monitoring

#### Service UIs
- **Kestra UI**: http://localhost:8082 (Workflow orchestration)
- **Spark Master UI**: http://localhost:8080 (Job monitoring)
- **Spark Worker UI**: http://localhost:8081 (Worker metrics)
- **pgAdmin**: http://localhost:5050 (Database management)

#### Spark Jobs Monitoring
Monitor active jobs, stages, and tasks at http://localhost:8080. View executor metrics and logs for performance debugging.

#### Database Status
```bash
# PostgreSQL metadata
docker-compose -f docker/docker-compose.yml exec postgres \
    psql -U pipeline -d pipeline -c \
    "SELECT * FROM ingestion_metadata ORDER BY ingestion_timestamp DESC LIMIT 5;"

# BigQuery datasets
bq ls --project_id=${GCP_PROJECT_ID}

# BigQuery table info
bq show --format=prettyjson \
    ${GCP_PROJECT_ID}:analytics_layer.fact_transactions
```

### Orchestration with Kestra

The file `kestra_flows/daily_batch_pipeline.yml` orchestrates all 5 steps automatically.

**Access Kestra UI**: http://localhost:8082

**Features**:
- Scheduled execution (daily batch processing)
- Error handling and retry policies
- Email/Slack notifications
- Execution history and logs
- Manual trigger capability

**Example Schedule Configuration**:
```yaml
triggers:
  - id: daily_schedule
    type: io.kestra.core.models.triggers.types.Schedule
    cron: "0 2 * * *"  # Run at 2 AM daily
```

### Cleanup (Development)
```bash
# Drop all BigQuery datasets
bq rm -r -f -d ${GCP_PROJECT_ID}:raw_layer
bq rm -r -f -d ${GCP_PROJECT_ID}:clean_layer
bq rm -r -f -d ${GCP_PROJECT_ID}:analytics_layer

# Clear PostgreSQL staging
docker-compose -f docker/docker-compose.yml exec postgres \
    psql -U pipeline -d pipeline -c "TRUNCATE TABLE raw_transactions_staging;"

# Reset dbt artifacts
cd dbt_project
rm -rf target/ dbt_packages/ logs/
```

### Production Deployment Checklist

1. **Kestra Orchestration**: Configure `kestra_flows/daily_batch_pipeline.yml` with production settings
2. **Scheduling**: Set up cron-based triggers for automated execution
3. **Monitoring**: Enable Kestra notifications (email/Slack) for pipeline failures
4. **Error Handling**: Configure retry policies with exponential backoff
5. **Data Quality**: Set up dbt test failures as pipeline blockers
6. **Security**: Use service accounts with minimal required permissions
7. **Cost Optimization**: Implement BigQuery slot reservations for predictable costs
8. **Backup Strategy**: Configure automated snapshots of critical datasets
9. **Alerting**: Set up monitoring dashboards for pipeline health metrics
10. **Documentation**: Maintain runbooks for common operational procedures

### Troubleshooting

#### Pipeline Failures
```bash
# Check Spark job logs
docker-compose -f docker/docker-compose.yml logs spark-master

# Check Kestra execution logs
# Access via UI: http://localhost:8082 → Executions → View logs

# Verify service health
docker-compose -f docker/docker-compose.yml ps
```

#### Data Quality Issues
```bash
# Run specific dbt tests
cd dbt_project
dbt test --select fact_transactions

# Check validation errors in staging
docker-compose -f docker/docker-compose.yml exec postgres \
    psql -U pipeline -d pipeline -c \
    "SELECT * FROM raw_transactions_staging WHERE load_timestamp > NOW() - INTERVAL '1 day';"
```

#### Performance Optimization
```bash
# Analyze BigQuery query performance
bq query --use_legacy_sql=false --dry_run \
    "SELECT * FROM \`${GCP_PROJECT_ID}.analytics_layer.fact_transactions\` 
     WHERE date_key = CURRENT_DATE()"

# View Spark job execution plan
# Check UI at http://localhost:8080 → Completed Applications → SQL tab
```













## Data Layers

| Layer | Location | Description |
|-------|----------|-------------|
| **Staging** | PostgreSQL `raw_transactions_staging` | Raw CSV, minimal validation |
| **Bronze** | `raw_layer.raw_transactions` | BigQuery, partitioned by ingestion date |
| **Silver** | `clean_layer.clean_transactions` | Cleaned, enriched, quality-scored |
| **Silver** | `clean_layer.detected_anomalies` | Flagged anomalies with severity |
| **Gold** | `analytics_layer.fact_transactions` | Star schema fact table |
| **Gold** | `analytics_layer.dim_*` | User, merchant, date dimensions |
| **Gold** | `analytics_layer.rpt_*` | Business-facing daily summaries |

## Anomaly Detection Rules

| Rule | Threshold | Severity |
|------|-----------|----------|
| High amount | > $50,000 | Critical |
| High amount | $10,000–$50,000 | High |
| High frequency | > 20 transactions per hour per user | High |
| High frequency | > 100 transactions per 24h per user | High |
| Balance inconsistency | `|after - before - amount| > 1%` | High |
| Zero/negative amount | amount <= 0 on non-withdrawal | Medium |

## Pipeline Orchestration

Three Kestra flows manage the pipeline lifecycle:

| Flow | Trigger | Purpose |
|------|---------|---------|
| `daily_batch_pipeline` | Cron `0 2 * * *` | Nightly batch for previous day |
| `backfill_pipeline` | Manual (date range inputs) | Process historical date ranges |
| `validation_only` | Manual (target date input) | Read-only quality checks |

All flows use Docker task runners, exponential backoff retries, and structured error handling.

## Key Design Decisions

- **Idempotency**: All Spark jobs support `--skip-if-processed` to prevent duplicate loads.
- **Incremental processing**: dbt models use `is_incremental()` with a 3-day lookback window for late arrivals.
- **Data lineage**: Every record carries `source_file_name`, `ingestion_batch_id`, and `processing_batch_id`.
- **Quality scoring**: Each cleaned transaction gets a `data_quality_score` (0.0–1.0) based on field completeness and consistency.
- **Partitioning**: BigQuery tables are partitioned by date and clustered by high-cardinality keys for query cost control.

## Documentation

- [Operations Runbook](docs/runbook.md) — Daily operations, backfill procedures, incident response
- [Data Dictionary](docs/data_dictionary.md) — All tables, columns, and business definitions
- [Development Guide](docs/development_guide.md) — Local setup, dev workflow, contribution guidelines
