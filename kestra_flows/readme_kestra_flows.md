# Kestra Flows: Transaction Pipeline Orchestration

This directory contains all Kestra workflow definitions that orchestrate the end-to-end transaction data pipeline. Kestra automates the execution of PySpark jobs and dbt transformations, handles retries, and coordinates the full Medallion architecture pipeline.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Flow Inventory](#flow-inventory)
- [Execution Flow Diagrams](#execution-flow-diagrams)
  - [Daily Batch Pipeline](#daily-batch-pipeline)
  - [Backfill Pipeline](#backfill-pipeline)
  - [Validation Only](#validation-only)
- [Flow Reference](#flow-reference)
  - [daily_batch_pipeline.yml](#daily_batch_pipelineyml)
  - [backfill_pipeline.yml](#backfill_pipelineyml)
  - [validation_only.yml](#validation_onlyyml)
- [Storage Objects Touched](#storage-objects-touched)
- [Running Flows](#running-flows)
- [Configuration](#configuration)
- [Docker Environment](#docker-environment)

---

## Architecture Overview

Kestra sits at the top of the orchestration stack. It does not process data itself — it schedules and sequences the Spark jobs and dbt commands that do.

```
Kestra Scheduler / Manual Trigger
        │
        ▼
┌───────────────────────────────────────────────────┐
│  Kestra Flow                                      │
│  namespace: transaction-pipeline                  │
│  host: http://kestra:8080  (UI: localhost:8082)   │
└──┬────────────────────────────────────────────────┘
   │
   │  Executes (in order):
   │
   ├─▶ Python validator   (csv_validator.py)
   ├─▶ spark-submit       (csv_to_staging.py)
   ├─▶ spark-submit       (staging_to_bronze.py)
   ├─▶ spark-submit       (data_cleaning.py)
   ├─▶ spark-submit       (anomaly_detection.py)
   ├─▶ dbt run
   └─▶ dbt test
```

All flows share the same Docker network (`pipeline-network`) so Kestra can reach Spark Master and PostgreSQL by service name.

---

## Flow Inventory

| Flow File | ID | Trigger | Purpose |
|---|---|---|---|
| `daily_batch_pipeline.yml` | `daily_batch_pipeline` | Scheduled — daily 02:00 UTC | Automated end-to-end daily processing |
| `backfill_pipeline.yml` | `backfill_pipeline` | Manual (date range inputs) | Historical reprocessing over a date range |
| `validation_only.yml` | `validation_only` | Manual (date input + flags) | Quality checks without data modification |

---

## Execution Flow Diagrams

### Daily Batch Pipeline

```
 TRIGGER: Cron  0 2 * * *  (02:00 UTC every day)
 BATCH_ID: daily_{{ processing_date }}_{{ execution.id[:8] }}

 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 1 — csv_validation                                     │
 │  Tool: Python 3.11 (csv_validator.py --report-only)         │
 │  Input:  GCS bucket  gs://${GCS_RAW_BUCKET}/raw/*.csv       │
 │  Output: Validation report (JSON, /app/data/validation/)    │
 │  On fail: Pipeline halts                                     │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 2 — csv_to_staging                                     │
 │  Tool: spark-submit  ingestion/csv_to_staging.py            │
 │  Input:  CSV file from GCS                                  │
 │  Output: PostgreSQL  raw_transactions_staging               │
 │          PostgreSQL  ingestion_metadata                     │
 │  Flags:  --skip-if-processed                                │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 3 — staging_to_bronze                                  │
 │  Tool: spark-submit  ingestion/staging_to_bronze.py         │
 │  Input:  PostgreSQL  raw_transactions_staging               │
 │  Output: BigQuery    raw_layer.raw_transactions             │
 │          Partition:  ingestion_date (DAY)                   │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 4 — data_cleaning                                      │
 │  Tool: spark-submit  processing/data_cleaning.py            │
 │  Input:  BigQuery    raw_layer.raw_transactions             │
 │  Output: BigQuery    clean_layer.clean_transactions         │
 │          Partition:  transaction_date (DAY)                 │
 │          Cluster:    user_id, merchant_category, txn_type   │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 5 — anomaly_detection                                  │
 │  Tool: spark-submit  processing/anomaly_detection.py        │
 │  Input:  BigQuery    clean_layer.clean_transactions         │
 │  Output: BigQuery    clean_layer.detected_anomalies         │
 │          BigQuery    clean_layer.data_lineage_metadata      │
 │          Partition:  detection_timestamp (DAY)              │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 6 — dbt_run                                            │
 │  Tool: dbt run  (staging → core → marts)                    │
 │  Input:  clean_layer.clean_transactions                     │
 │          clean_layer.detected_anomalies                     │
 │  Output: analytics_layer.stg_transactions  (view)          │
 │          analytics_layer.stg_anomalies     (view)          │
 │          analytics_layer.dim_date          (table)         │
 │          analytics_layer.dim_users         (table)         │
 │          analytics_layer.dim_merchants     (table)         │
 │          analytics_layer.dim_anomaly_types (table)         │
 │          analytics_layer.fact_transactions (table)         │
 │          analytics_layer.rpt_daily_summary (table)         │
 │          analytics_layer.rpt_anomalies     (table)         │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  TASK 7 — dbt_test                                           │
 │  Tool: dbt test                                              │
 │  Validates: schema tests + custom SQL tests                 │
 │  On fail:   Pipeline halts, bad data does not proceed       │
 └─────────────────────────────┬────────────────────────────────┘
                               │ success
                               ▼
                    PIPELINE COMPLETE ✓
                    Looker Studio / BI reads analytics_layer
```

---

### Backfill Pipeline

```
 TRIGGER: Manual — inputs required
   • start_date      (YYYY-MM-DD)
   • end_date        (YYYY-MM-DD)
   • full_refresh    (boolean, default: false)
   • skip_validation (boolean, default: false)

 ┌──────────────────────────────────────────────────────────────┐
 │  EachSequential loop over [ start_date … end_date ]         │
 │  BATCH_ID per date: backfill_{{ date | replace('-','') }}   │
 │                                                              │
 │  For each date:                                              │
 │                                                              │
 │  ┌─────────────────────────────────────────────────────┐    │
 │  │  [optional] csv_validation  (if skip_validation=F)  │    │
 │  └──────────────────────────────┬──────────────────────┘    │
 │                                 │                            │
 │  ┌──────────────────────────────▼──────────────────────┐    │
 │  │  csv_to_staging   → PostgreSQL staging              │    │
 │  └──────────────────────────────┬──────────────────────┘    │
 │                                 │                            │
 │  ┌──────────────────────────────▼──────────────────────┐    │
 │  │  staging_to_bronze → BigQuery raw_layer             │    │
 │  └──────────────────────────────┬──────────────────────┘    │
 │                                 │                            │
 │  ┌──────────────────────────────▼──────────────────────┐    │
 │  │  data_cleaning    → BigQuery clean_layer            │    │
 │  └──────────────────────────────┬──────────────────────┘    │
 │                                 │                            │
 │  ┌──────────────────────────────▼──────────────────────┐    │
 │  │  anomaly_detection → BigQuery detected_anomalies    │    │
 │  └──────────────────────────────┬──────────────────────┘    │
 │                                 │                            │
 │              next date ◄────────┘                            │
 └──────────────────────────────────────────────────────────────┘
                               │  all dates done
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  dbt_run  (once, covering full date range)                   │
 │  If full_refresh=true:  dbt run --full-refresh              │
 │  If full_refresh=false: dbt run  (incremental)              │
 └─────────────────────────────┬────────────────────────────────┘
                               │
                               ▼
 ┌──────────────────────────────────────────────────────────────┐
 │  dbt_test  (validates full backfilled period)               │
 └──────────────────────────────────────────────────────────────┘
```

---

### Validation Only

```
 TRIGGER: Manual — inputs required
   • target_date       (YYYY-MM-DD, default: today)
   • validate_source_csv  (boolean, default: true)
   • validate_bigquery    (boolean, default: true)
   • validate_silver      (boolean, default: false)

 ┌─────────────────────────────────────────────────────────────┐
 │  [if validate_source_csv=true]                              │
 │  validate_csv_files                                         │
 │  Tool: csv_validator.py --report-only                       │
 │  Output: /app/data/validation/reports/  (JSON)             │
 │  READ-ONLY — no data written to staging                    │
 └──────────────────────────────┬──────────────────────────────┘
                                │
 ┌──────────────────────────────▼──────────────────────────────┐
 │  [if validate_silver=true]                                  │
 │  validate_silver_layer                                      │
 │  Tool: spark-submit (quality check against                  │
 │        clean_layer.clean_transactions)                      │
 │  Output: /app/data/validation/silver/  (JSON report)       │
 │  READ-ONLY — no data modified                              │
 └──────────────────────────────┬──────────────────────────────┘
                                │
 ┌──────────────────────────────▼──────────────────────────────┐
 │  [if validate_bigquery=true]                                │
 │  dbt_tests                                                  │
 │  Tool: dbt test  (read-only, no model rebuilds)            │
 │  Validates: analytics_layer schema + custom SQL tests       │
 └──────────────────────────────┬──────────────────────────────┘
                                │
 ┌──────────────────────────────▼──────────────────────────────┐
 │  validation_summary                                         │
 │  Logs: date validated, flags used, completion status        │
 └─────────────────────────────────────────────────────────────┘
```

---

## Flow Reference

### daily_batch_pipeline.yml

| Property | Value |
|---|---|
| ID | `daily_batch_pipeline` |
| Namespace | `transaction-pipeline` |
| Trigger | Cron `0 2 * * *` (02:00 UTC daily) |
| Retry policy | Exponential backoff, max 3 attempts, 1–10 min intervals |
| Spark master | `spark://spark-master:7077` |
| Executor memory | 2 GB |

**Flow variables:**

| Variable | Source | Example |
|---|---|---|
| `environment` | hardcoded | `dev` |
| `gcp_project_id` | env var `GCP_PROJECT_ID` | `my-project` |
| `gcs_raw_bucket` | env var `GCS_RAW_BUCKET` | `gs://my-raw-bucket` |
| `gcs_silver_bucket` | env var `GCS_SILVER_BUCKET` | `gs://my-silver-bucket` |
| `processing_date` | trigger date or `now()` | `2026-02-12` |
| `batch_id` | derived | `daily_20260212_a1b2c3d4` |

**Task sequence:**

| # | Task ID | Tool | Halts on failure |
|---|---|---|---|
| 1 | `csv_validation` | Python `csv_validator.py` | Yes |
| 2 | `csv_to_staging` | `spark-submit csv_to_staging.py` | Yes |
| 3 | `staging_to_bronze` | `spark-submit staging_to_bronze.py` | Yes |
| 4 | `data_cleaning` | `spark-submit data_cleaning.py` | Yes |
| 5 | `anomaly_detection` | `spark-submit anomaly_detection.py` | Yes |
| 6 | `dbt_run` | `dbt run` | Yes |
| 7 | `dbt_test` | `dbt test` | Yes |

---

### backfill_pipeline.yml

| Property | Value |
|---|---|
| ID | `backfill_pipeline` |
| Namespace | `transaction-pipeline` |
| Trigger | Manual only |

**Input parameters:**

| Input | Type | Required | Default | Description |
|---|---|---|---|---|
| `start_date` | string (YYYY-MM-DD) | Yes | — | First date to reprocess (inclusive) |
| `end_date` | string (YYYY-MM-DD) | Yes | — | Last date to reprocess (inclusive) |
| `full_refresh` | boolean | No | `false` | Pass `--full-refresh` to dbt |
| `skip_validation` | boolean | No | `false` | Skip CSV validation per date |

**Execution model:** `EachSequential` — dates are processed one at a time in order, not in parallel. This prevents write conflicts on shared BigQuery partitions.

**Use cases:**
- Historical data load for a new date range
- Re-running after a bug fix in a Spark job
- Applying new anomaly detection rules retroactively
- Schema migrations requiring `--full-refresh`

---

### validation_only.yml

| Property | Value |
|---|---|
| ID | `validation_only` |
| Namespace | `transaction-pipeline` |
| Trigger | Manual only |

**Input parameters:**

| Input | Type | Default | Description |
|---|---|---|---|
| `target_date` | string (YYYY-MM-DD) | today | Date to validate |
| `validate_source_csv` | boolean | `true` | Run CSV file validation |
| `validate_bigquery` | boolean | `true` | Run dbt tests against analytics_layer |
| `validate_silver` | boolean | `false` | Run Spark quality check on clean_layer |

**Important:** This flow is fully read-only. It does not write to any database or BigQuery table.

**Use cases:**
- Pre-deployment quality gate
- Monitoring data freshness without triggering a full pipeline run
- Debugging data quality issues on a specific date
- Scheduled data quality reporting

---

## Storage Objects Touched

The table below shows which storage objects each flow reads from or writes to.

### PostgreSQL

| Object | daily_batch | backfill | validation_only |
|---|---|---|---|
| `raw_transactions_staging` | WRITE | WRITE | — |
| `ingestion_metadata` | WRITE | WRITE | — |

### BigQuery `raw_layer` (Bronze)

| Object | daily_batch | backfill | validation_only |
|---|---|---|---|
| `raw_transactions` | WRITE | WRITE | — |

### BigQuery `clean_layer` (Silver)

| Object | daily_batch | backfill | validation_only |
|---|---|---|---|
| `clean_transactions` | WRITE | WRITE | READ |
| `detected_anomalies` | WRITE | WRITE | — |
| `data_lineage_metadata` | WRITE | WRITE | — |

### BigQuery `analytics_layer` (Gold)

| Object | daily_batch | backfill | validation_only |
|---|---|---|---|
| `stg_transactions` (view) | WRITE | WRITE | READ |
| `stg_anomalies` (view) | WRITE | WRITE | READ |
| `dim_date` | WRITE | WRITE | READ |
| `dim_users` | WRITE | WRITE | READ |
| `dim_merchants` | WRITE | WRITE | READ |
| `dim_anomaly_types` | WRITE | WRITE | READ |
| `fact_transactions` | WRITE | WRITE | READ |
| `rpt_daily_summary` | WRITE | WRITE | READ |
| `rpt_anomalies` | WRITE | WRITE | READ |

### File System (container)

| Path | Written By | Content |
|---|---|---|
| `/app/data/validation/reports/` | `csv_validation`, `validation_only` | CSV validation JSON reports |
| `/app/data/validation/silver/` | `validation_only` | Silver layer quality JSON reports |

---

## Running Flows

### Option A — Kestra UI

1. Open `http://localhost:8082`
2. Navigate to **Flows** → `transaction-pipeline` namespace
3. Select the desired flow
4. Click **Execute** (for manual flows, fill in the input parameters)

### Option B — Kestra API (curl)

**Trigger daily_batch_pipeline manually:**

```bash
curl -X POST http://localhost:8082/api/v1/executions/trigger/transaction-pipeline/daily_batch_pipeline
```

**Trigger backfill_pipeline with inputs:**

```bash
curl -X POST http://localhost:8082/api/v1/executions/trigger/transaction-pipeline/backfill_pipeline \
  -H "Content-Type: application/json" \
  -d '{
    "inputs": {
      "start_date": "2026-02-01",
      "end_date":   "2026-02-10",
      "full_refresh": false,
      "skip_validation": false
    }
  }'
```

**Trigger validation_only:**

```bash
curl -X POST http://localhost:8082/api/v1/executions/trigger/transaction-pipeline/validation_only \
  -H "Content-Type: application/json" \
  -d '{
    "inputs": {
      "target_date": "2026-02-12",
      "validate_source_csv": true,
      "validate_bigquery": true,
      "validate_silver": false
    }
  }'
```

### Option C — Deploy flows to Kestra

To upload or update a flow definition:

```bash
curl -X PUT http://localhost:8082/api/v1/flows \
  -H "Content-Type: application/x-yaml" \
  --data-binary @kestra_flows/daily_batch_pipeline.yml
```

---

## Configuration

### Orchestration settings in `config/pipeline_config.yaml`

| Setting | Value |
|---|---|
| Kestra URL | `http://kestra:8080` |
| Namespace | `transaction-pipeline` |
| Daily schedule | `0 2 * * *` UTC |
| Hourly incremental | `0 * * * *` UTC |

### Retry policy (all flows)

| Setting | Value |
|---|---|
| Max attempts | 3 |
| Initial delay | 60 seconds |
| Backoff multiplier | 2.0× |
| Max delay | 10 minutes |

### Environment variables used by flows

| Variable | Purpose |
|---|---|
| `GCP_PROJECT_ID` | Google Cloud project |
| `GCP_REGION` | GCS / BigQuery region |
| `GOOGLE_APPLICATION_CREDENTIALS` | Path to service account key |
| `GCS_RAW_BUCKET` | GCS bucket for raw CSV input |
| `GCS_SILVER_BUCKET` | GCS bucket for silver layer exports |
| `POSTGRES_HOST` | PostgreSQL hostname (`postgres` inside Docker) |
| `POSTGRES_DB` | Database name (`pipeline`) |
| `POSTGRES_USER` | Database user (`pipeline`) |
| `POSTGRES_PASSWORD` | Database password |

---

## Docker Environment

Kestra runs as a container and depends on both PostgreSQL and Spark Master being healthy.

```yaml
kestra:
  image: kestra/kestra:latest
  ports:
    - "8082:8080"          # UI available at http://localhost:8082
  depends_on:
    postgres:  { condition: service_healthy }
    spark-master: { condition: service_started }
  volumes:
    - ./kestra_flows:/app/kestra_flows        # flow definitions
    - ./data:/app/data                         # shared data directory
    - ./service-account-key.json:/app/...      # GCP credentials
    - kestra_data:/app/storage                 # Kestra internal state
  networks:
    - pipeline-network
```

All services reachable by Kestra inside `pipeline-network`:

| Service name | Port | Used for |
|---|---|---|
| `postgres` | 5432 | Kestra state storage + staging DB |
| `spark-master` | 7077 | Spark job submission |
| `spark-master` | 8080 | Spark UI |

Start the full environment:

```bash
docker-compose -f docker/docker-compose.yml up -d
```

Check Kestra logs:

```bash
docker-compose -f docker/docker-compose.yml logs -f kestra
```
