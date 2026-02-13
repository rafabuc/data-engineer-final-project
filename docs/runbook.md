# Pipeline Operations Runbook

**Project**: Financial Transaction Anomaly Detection Pipeline
**Version**: 1.0.0

---

## Table of Contents

1. [Daily Pipeline Execution](#1-daily-pipeline-execution)
2. [Incremental vs Full-Refresh Processing](#2-incremental-vs-full-refresh-processing)
3. [Backfill Process](#3-backfill-process)
4. [Troubleshooting Guide](#4-troubleshooting-guide)
5. [Monitoring](#5-monitoring)
6. [Incident Response](#6-incident-response)

---

## 1. Daily Pipeline Execution

### Automatic (Scheduled)

The pipeline runs automatically at **02:00 UTC daily** via Kestra.

```
Kestra UI: http://localhost:8081
Flow:       transaction-pipeline / daily_batch_pipeline
Namespace:  transaction-pipeline
```

### Manual Trigger

```bash
# Trigger from Kestra CLI
kestra flow trigger transaction-pipeline daily_batch_pipeline \
  --inputs processing_date=$(date +%Y-%m-%d)

# Or via Kestra UI:
#   1. Navigate to Flows → transaction-pipeline → daily_batch_pipeline
#   2. Click "Execute"
#   3. Optionally override processing_date
```

### Pipeline Stages

| Stage | Task ID | Script | Target |
|-------|---------|--------|--------|
| 1. CSV Validation | `csv_validation` | `validation/csv_validator.py` | GCS raw bucket |
| 2. Ingestion | `csv_to_staging` | `spark_jobs/ingestion/csv_to_staging.py` | PostgreSQL |
| 3. Bronze Load | `staging_to_bronze` | `spark_jobs/ingestion/staging_to_bronze.py` | BigQuery `raw_layer` |
| 4. Data Cleaning | `data_cleaning` | `spark_jobs/processing/data_cleaning.py` | BigQuery `clean_layer` |
| 5. Anomaly Detection | `anomaly_detection` | `spark_jobs/processing/anomaly_detection.py` | BigQuery `clean_layer` |
| 6. dbt Run | `dbt_run` | `dbt run --select staging core marts` | BigQuery `analytics_layer` |
| 7. dbt Tests | `dbt_test` | `dbt test --select staging core marts` | BigQuery `analytics_layer` |

---

## 2. Incremental vs Full-Refresh Processing

### Strategy Overview

The pipeline uses **incremental processing by default** to reduce cost and execution time.

| Component | Mode | Key Flag / Mechanism |
|-----------|------|----------------------|
| `csv_to_staging.py` | Skip-if-processed | `--skip-if-processed` checks `ingestion_metadata` table |
| `data_cleaning.py` | Date-filtered | `--incremental` + `--processing-date YYYY-MM-DD` |
| `anomaly_detection.py` | Date-filtered | `--processing-date YYYY-MM-DD` |
| dbt `dim_users`, `dim_merchants` | Merge | `is_incremental()` macro, `unique_key` merge strategy |
| dbt `fact_transactions` | Merge | `is_incremental()` macro, partitioned by `date_key` |
| dbt `rpt_daily_summary` | Merge | `is_incremental()` macro, `unique_key = report_date` |
| dbt `rpt_anomalies` | Merge | `is_incremental()` macro, composite unique key |

### When to Use Incremental (default)

- **Daily batch runs**: Normal production operation
- **Small backfills** (1-7 days): Use backfill_pipeline with `full_refresh: false`
- **Anomaly re-detection**: Re-run anomaly_detection.py with specific `--processing-date`

```bash
# Run data_cleaning for a specific date (incremental)
docker-compose exec spark-master spark-submit \
  spark_jobs/processing/data_cleaning.py \
  --project-id $GCP_PROJECT_ID \
  --processing-date 2026-02-10 \
  --incremental

# Run anomaly detection for a specific date
docker-compose exec spark-master spark-submit \
  spark_jobs/processing/anomaly_detection.py \
  --project-id $GCP_PROJECT_ID \
  --processing-date 2026-02-10

# Run dbt incrementally (default)
cd dbt_project && dbt run \
  --profiles-dir . \
  --vars '{"gcp_project_id": "'$GCP_PROJECT_ID'"}'
```

### When to Use Full-Refresh

Use full-refresh when:

1. **Schema changes**: A new column was added to a dbt model
2. **Data corrections**: Source data was retroactively corrected
3. **Logic changes**: Detection thresholds or cleaning rules were changed
4. **Initial setup**: First-time pipeline run on a new environment

```bash
# Full-refresh data cleaning (reprocess all bronze data)
docker-compose exec spark-master spark-submit \
  spark_jobs/processing/data_cleaning.py \
  --project-id $GCP_PROJECT_ID \
  --write-mode overwrite
  # NOTE: omit --incremental and --processing-date

# Full-refresh dbt (rebuilds all tables from scratch)
cd dbt_project && dbt run \
  --profiles-dir . \
  --full-refresh \
  --vars '{"gcp_project_id": "'$GCP_PROJECT_ID'"}'

# Full-refresh via Kestra backfill
# Set full_refresh: true in backfill_pipeline inputs
```

### Performance Benchmarks (Target)

| Scenario | Expected Duration |
|----------|-------------------|
| Daily incremental (100K txns) | < 30 minutes |
| Full-refresh (1M txns) | < 2 hours |
| Incremental speedup vs full-refresh | ≥ 70% reduction |

---

## 3. Backfill Process

### When to Backfill

- Missing data for historical dates (late-arriving files)
- Pipeline failure causing missed daily runs
- New detection rules that need back-applied
- Data quality correction requiring reprocessing

### Backfill via Kestra

```
Flow: transaction-pipeline / backfill_pipeline

Inputs:
  start_date:    2026-01-01
  end_date:      2026-01-31
  full_refresh:  false       # set true only for schema changes
  skip_validation: false
```

### Backfill via CLI

```bash
# Backfill a single date manually
export DATE=2026-01-15

# Step 1: Ingest CSV
docker-compose exec spark-master spark-submit \
  spark_jobs/ingestion/csv_to_staging.py \
  --source-file "gs://${GCS_RAW_BUCKET}/transactions/2026/01/15/*.csv" \
  --batch-id "backfill_20260115"

# Step 2: Load bronze
docker-compose exec spark-master spark-submit \
  spark_jobs/ingestion/staging_to_bronze.py \
  --project-id $GCP_PROJECT_ID \
  --batch-id "backfill_20260115"

# Step 3: Clean
docker-compose exec spark-master spark-submit \
  spark_jobs/processing/data_cleaning.py \
  --project-id $GCP_PROJECT_ID \
  --processing-date $DATE \
  --incremental

# Step 4: Detect anomalies
docker-compose exec spark-master spark-submit \
  spark_jobs/processing/anomaly_detection.py \
  --project-id $GCP_PROJECT_ID \
  --processing-date $DATE

# Step 5: Rebuild dbt (with extended lookback window)
cd dbt_project && dbt run \
  --profiles-dir . \
  --vars '{"gcp_project_id": "'$GCP_PROJECT_ID'", "incremental_lookback_days": 30}'
```

---

## 4. Troubleshooting Guide

### Common Issues

#### Pipeline fails at CSV validation

```
Symptom: csv_validation task fails in Kestra
```

Check:
1. GCS raw bucket contains files matching the date pattern
2. CSV has required columns: `transaction_id, user_id, amount, transaction_timestamp`
3. Service account has `roles/storage.objectViewer` on the bucket

```bash
# Check files exist
gsutil ls "gs://${GCS_RAW_BUCKET}/transactions/$(date +%Y/%m/%d)/"

# Run validator manually
python3 validation/csv_validator.py \
  --config config/validation_schema.yaml \
  --input-pattern "data/raw/transactions_small.csv"
```

#### Spark job fails with BigQuery connector error

```
Symptom: staging_to_bronze or data_cleaning fails with BigQuery error
```

Check:
1. `GOOGLE_APPLICATION_CREDENTIALS` env variable points to valid key file
2. BigQuery datasets exist: `bq ls $GCP_PROJECT_ID`
3. Service account has `roles/bigquery.dataEditor` on the datasets

```bash
# Check BigQuery connectivity
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) FROM \`${GCP_PROJECT_ID}.raw_layer.raw_transactions\`"
```

#### dbt run fails with "relation does not exist"

```
Symptom: dbt cannot find source tables in clean_layer
```

Check:
1. Spark processing jobs have completed successfully
2. Clean layer tables exist: `bq ls $GCP_PROJECT_ID:clean_layer`
3. `dbt_project/profiles.yml` has correct project_id and dataset names

```bash
# Verify clean layer tables
bq ls "${GCP_PROJECT_ID}:clean_layer"
```

#### dbt tests fail

```
Symptom: dbt test reports FAIL for uniqueness or not_null tests
```

Resolution path:
1. Check which test failed: `dbt test --select <model_name>`
2. Query the failing table to inspect duplicates or nulls
3. If caused by processing bug: re-run the Spark job for the affected date
4. If schema drift: run `dbt run --full-refresh` after fixing the model

#### PostgreSQL staging table not found

```
Symptom: csv_to_staging fails with "table does not exist"
```

Fix:
```bash
# Re-run init SQL to create tables
docker-compose exec postgres psql -U pipeline -d pipeline \
  -f /docker-entrypoint-initdb.d/init.sql
```

---

## 5. Monitoring

### Kestra Execution Dashboard

- **URL**: http://localhost:8081
- Check: Flows → Executions → Filter by namespace `transaction-pipeline`
- Review task-level logs for each pipeline stage

### BigQuery Row Count Verification

```sql
-- Daily transaction counts by layer
SELECT
  'bronze' as layer,
  DATE(ingestion_timestamp) as date,
  COUNT(*) as row_count
FROM `PROJECT.raw_layer.raw_transactions`
GROUP BY date

UNION ALL

SELECT
  'silver' as layer,
  transaction_date,
  COUNT(*) as row_count
FROM `PROJECT.clean_layer.clean_transactions`
GROUP BY transaction_date

ORDER BY date DESC, layer;

-- Anomaly rate by day
SELECT
  report_date,
  total_transactions,
  anomaly_count,
  ROUND(anomaly_rate * 100, 2) as anomaly_rate_pct
FROM `PROJECT.analytics_layer.rpt_daily_summary`
ORDER BY report_date DESC
LIMIT 7;
```

### Key Metrics to Monitor

| Metric | Target | Alert Threshold |
|--------|--------|-----------------|
| Daily transaction count | 50K-500K | < 1K or > 1M |
| Anomaly rate | 3-7% | > 15% |
| Pipeline duration | < 30 min | > 90 min |
| Data quality score avg | > 0.90 | < 0.80 |
| dbt test pass rate | 100% | Any failure |

---

## 6. Incident Response

### Pipeline Stuck / Timeout

```bash
# Check running Spark jobs
docker-compose exec spark-master spark-submit --status all

# Kill stuck execution in Kestra
kestra execution kill <execution-id>

# Restart services if needed
docker-compose restart spark-master
```

### Data Corruption

If incorrect data was written to BigQuery:

1. **Identify scope**: Determine which batch IDs are affected
   ```sql
   SELECT DISTINCT ingestion_batch_id, DATE(ingestion_timestamp)
   FROM `PROJECT.raw_layer.raw_transactions`
   WHERE ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
   ORDER BY 2 DESC;
   ```

2. **Delete affected partitions** (use with caution):
   ```bash
   bq rm -f --table "${GCP_PROJECT_ID}:clean_layer.clean_transactions\$20260210"
   ```

3. **Reprocess via backfill** using `full_refresh: true`

### Emergency Full-Refresh

To completely rebuild all analytics layer tables:

```bash
cd dbt_project && dbt run \
  --profiles-dir . \
  --full-refresh \
  --vars '{"gcp_project_id": "'$GCP_PROJECT_ID'"}' \
  --select staging core marts

dbt test --profiles-dir . --vars '{"gcp_project_id": "'$GCP_PROJECT_ID'"}'
```

> **Warning**: Full-refresh on large datasets can take 1-2 hours and incurs
> additional BigQuery scan costs. Use only when necessary.
