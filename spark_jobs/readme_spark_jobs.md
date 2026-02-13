# Spark Jobs: Transaction Pipeline

This directory contains all PySpark jobs responsible for ingesting, transforming, and enriching transaction data. These jobs implement the **Bronze → Silver** portion of the Medallion architecture, feeding the dbt Gold layer.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Data Flow Diagram](#data-flow-diagram)
- [Job Reference](#job-reference)
  - [csv_to_staging](#1-csv_to_staging)
  - [staging_to_bronze](#2-staging_to_bronze)
  - [data_cleaning](#3-data_cleaning)
  - [anomaly_detection](#4-anomaly_detection)
- [Utilities](#utilities)
- [Storage Objects Created](#storage-objects-created)
- [Running the Jobs](#running-the-jobs)
- [Configuration](#configuration)
- [Docker Environment](#docker-environment)

---

## Architecture Overview

The Spark jobs sit in the middle of the full pipeline:

```
Raw CSV files
  → [Job 1] csv_to_staging      → PostgreSQL  (staging layer)
  → [Job 2] staging_to_bronze   → BigQuery    raw_layer    (Bronze)
  → [Job 3] data_cleaning       → BigQuery    clean_layer  (Silver)
  → [Job 4] anomaly_detection   → BigQuery    clean_layer  (Silver)
  → [dbt]   transformations     → BigQuery    analytics_layer (Gold)
```

Each job is self-contained, idempotent, and driven by `config/pipeline_config.yaml`.

---

## Data Flow Diagram

```
 ┌─────────────────────────────────────────────────────────────────────┐
 │  INPUT: CSV file (local path or GCS)                                │
 │  /app/data/raw/transactions_*.csv                                   │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  JOB 1 — csv_to_staging.py                                          │
 │                                                                     │
 │  1. Read CSV with enforced schema (DecimalType(18,2) for amounts)   │
 │  2. Validate:                                                       │
 │     • Required fields: transaction_id, user_id, amount,            │
 │       transaction_timestamp                                         │
 │     • Allowed currencies: USD EUR GBP JPY CAD AUD MXN CHF BRL      │
 │     • Allowed statuses / types / categories                        │
 │     • Null checks, amount range checks (> 0)                       │
 │  3. Split into valid_df / invalid_df                                │
 │  4. Abort if error rate > 5%                                        │
 │  5. Add metadata: source_file, load_timestamp, ingestion_batch_id  │
 │  6. Write valid_df → PostgreSQL raw_transactions_staging (append)   │
 │  7. Write invalid_df → JSON error report                            │
 │  8. Write batch record → PostgreSQL ingestion_metadata              │
 │                                                                     │
 │  Flag: --skip-if-processed  (idempotent re-run protection)         │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  PostgreSQL: raw_transactions_staging                               │
 │  PostgreSQL: ingestion_metadata                                     │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  JOB 2 — staging_to_bronze.py                                       │
 │                                                                     │
 │  1. Read unprocessed rows from raw_transactions_staging             │
 │     (optional batch_id filter or last_load_timestamp incremental)  │
 │  2. Add Bronze metadata:                                            │
 │     • ingestion_batch_id, ingestion_timestamp, ingestion_date      │
 │     • source_file_name, pipeline_version                           │
 │     • ingestion_year / month / day  (partition columns)            │
 │  3. Write → BigQuery raw_layer.raw_transactions                     │
 │     Partition: ingestion_date (DAY), mode: append                  │
 │  4. Verify row count: staging count == bronze count                 │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  BigQuery: raw_layer.raw_transactions         (Bronze)              │
 │  Partition: ingestion_date (DAY)                                    │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  JOB 3 — data_cleaning.py                                           │
 │                                                                     │
 │  1. Read raw_layer.raw_transactions                                 │
 │  2. Deduplication (window by transaction_id, keep earliest          │
 │     ingestion_timestamp)                                            │
 │  3. Remove rows with null critical fields                           │
 │  4. Type casting: amounts → DECIMAL(18,2), strings trimmed,        │
 │     country_code → UPPERCASE, categoricals → lowercase             │
 │  5. Temporal enrichment:                                            │
 │     • transaction_date, transaction_hour, transaction_day_of_week  │
 │     • is_weekend, is_business_day                                  │
 │  6. Balance calculations:                                           │
 │     • balance_change = balance_after - balance_before              │
 │     • is_balance_consistent (1% tolerance)                         │
 │  7. Currency conversion → amount_usd                               │
 │     (fixed rates: EUR, GBP, JPY, CAD, AUD, MXN, CHF, BRL, USD)   │
 │  8. Data quality score (0.0–1.0) from 8 optional field checks      │
 │  9. Add metadata: processing_batch_id, processing_timestamp,       │
 │     processing_version                                             │
 │  10. Write → BigQuery clean_layer.clean_transactions               │
 │      Partition: transaction_date (DAY)                             │
 │      Cluster:   user_id, merchant_category, transaction_type       │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  BigQuery: clean_layer.clean_transactions     (Silver)              │
 │  Partition: transaction_date (DAY)                                  │
 │  Cluster:   user_id, merchant_category, transaction_type           │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  JOB 4 — anomaly_detection.py                                       │
 │                                                                     │
 │  1. Read clean_layer.clean_transactions (optional date filter)      │
 │  2. Apply 4 detection rules in parallel:                            │
 │                                                                     │
 │     Rule T063 — High Amount                                         │
 │       amount_usd > $10,000   → severity: high                      │
 │       amount_usd > $50,000   → severity: critical                  │
 │                                                                     │
 │     Rule T064 — High Frequency                                      │
 │       > 10 transactions / user / 1h  rolling window → high         │
 │       > 50 transactions / user / 24h rolling window → high         │
 │                                                                     │
 │     Rule T065 — Balance Inconsistency                               │
 │       is_balance_consistent == False → high                        │
 │                                                                     │
 │     Rule T066 — Zero / Negative Amount                              │
 │       purchase or withdrawal with amount <= 0 → medium             │
 │                                                                     │
 │  3. Union all anomaly results                                       │
 │  4. Add investigation workflow fields:                              │
 │     investigation_status (default: 'new'), investigation_notes,    │
 │     resolved_by, resolved_timestamp                                │
 │  5. Add metadata: processing_batch_id, detection_date              │
 │  6. Write → BigQuery clean_layer.detected_anomalies                │
 │     Partition: detection_timestamp (DAY)                           │
 │     Cluster:   anomaly_type, severity, investigation_status        │
 │  7. Write lineage record → clean_layer.data_lineage_metadata       │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │  BigQuery: clean_layer.detected_anomalies     (Silver)              │
 │  Partition: detection_timestamp (DAY)                               │
 │  Cluster:   anomaly_type, severity, investigation_status           │
 │                                                                     │
 │  BigQuery: clean_layer.data_lineage_metadata                        │
 └──────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
                   [dbt transformations — Gold layer]
                   see dbt_project/readme_dbt_project.md
```

---

## Job Reference

### 1. csv_to_staging

**File:** `ingestion/csv_to_staging.py`
**Input:** CSV file (local or GCS)
**Output:** PostgreSQL `raw_transactions_staging`, `ingestion_metadata`

**What it does:**

| Step | Action |
|---|---|
| Schema enforcement | Reads CSV with a strict Spark schema; amounts cast to `DecimalType(18,2)` |
| Null validation | Rejects rows missing `transaction_id`, `user_id`, `amount`, or `transaction_timestamp` |
| Value validation | Checks currencies, transaction types, statuses, and amount ranges |
| Error threshold | Aborts the job if more than **5%** of rows are invalid |
| Metadata | Attaches `source_file`, `load_timestamp`, `ingestion_batch_id` |
| Idempotency | `--skip-if-processed` flag queries `ingestion_metadata` to skip already-loaded batches |
| Error report | Invalid rows written as JSON to the validation reports directory |

**Key arguments:**

```
--source-file       Path to the CSV file (local or gs://)
--batch-id          Unique batch identifier (e.g. batch_20260212)
--skip-if-processed Flag to skip already-processed batches
```

---

### 2. staging_to_bronze

**File:** `ingestion/staging_to_bronze.py`
**Input:** PostgreSQL `raw_transactions_staging`
**Output:** BigQuery `raw_layer.raw_transactions`

**What it does:**

| Step | Action |
|---|---|
| Incremental read | Reads only rows not yet promoted (filtered by `last_load_timestamp` or `batch_id`) |
| Bronze metadata | Adds `ingestion_batch_id`, `ingestion_timestamp`, `ingestion_date`, `source_file_name`, `pipeline_version` |
| Partition columns | Derives `ingestion_year`, `ingestion_month`, `ingestion_day` |
| Write | Appends to BigQuery partitioned table (daily partition on `ingestion_date`) |
| Row count check | Verifies staging count equals bronze count; raises error on mismatch |

**Key arguments:**

```
--batch-id          Batch to promote (optional; promotes all pending if omitted)
```

---

### 3. data_cleaning

**File:** `processing/data_cleaning.py`
**Input:** BigQuery `raw_layer.raw_transactions`
**Output:** BigQuery `clean_layer.clean_transactions`

**Transformations applied:**

| Transformation | Detail |
|---|---|
| Deduplication | Window over `transaction_id`, keep row with earliest `ingestion_timestamp` |
| Null removal | Drop rows where critical fields (`transaction_id`, `user_id`, `amount`) are null |
| Type normalization | Amounts → `DECIMAL(18,2)`, strings trimmed, `country_code` → uppercase, categoricals → lowercase |
| Temporal enrichment | `transaction_date`, `transaction_hour`, `transaction_day_of_week`, `is_weekend`, `is_business_day` |
| Balance calculations | `balance_change = balance_after − balance_before`; `is_balance_consistent` (1% tolerance) |
| Currency conversion | `amount_usd` using fixed exchange rates for 9 currencies |
| Quality score | 0.0–1.0 score based on completeness of 8 optional fields |
| Processing metadata | `processing_batch_id`, `processing_timestamp`, `processing_version` |

**Supported currencies and fixed rates:**

| Currency | Rate to USD |
|---|---|
| USD | 1.00 |
| EUR | 1.08 |
| GBP | 1.27 |
| JPY | 0.0067 |
| CAD | 0.74 |
| AUD | 0.65 |
| MXN | 0.058 |
| CHF | 1.13 |
| BRL | 0.20 |

**Key arguments:**

```
--batch-id          Processing batch identifier
--date              Optional date filter for incremental processing (YYYY-MM-DD)
```

---

### 4. anomaly_detection

**File:** `processing/anomaly_detection.py`
**Input:** BigQuery `clean_layer.clean_transactions`
**Output:** BigQuery `clean_layer.detected_anomalies`, `clean_layer.data_lineage_metadata`

**Detection rules:**

| Rule ID | Name | Condition | Severity |
|---|---|---|---|
| T063 | High Amount | `amount_usd > $10,000` | high |
| T063 | High Amount (Critical) | `amount_usd > $50,000` | critical |
| T064 | High Frequency (1h) | `> 10 transactions / user / 1h rolling window` | high |
| T064 | High Frequency (24h) | `> 50 transactions / user / 24h rolling window` | high |
| T065 | Balance Inconsistency | `is_balance_consistent == False` | high |
| T066 | Zero / Negative Amount | `purchase or withdrawal with amount <= 0` | medium |

**Output fields per anomaly record:**

- `anomaly_id` (UUID), `transaction_id`, `user_id`
- `anomaly_type`, `anomaly_rule`, `severity`
- `rule_threshold`, `actual_value`, `rule_parameters`
- `detection_timestamp`, `detection_date`
- `amount`, `currency`, `merchant_name`, `country_code`
- `investigation_status` (default: `new`), `investigation_notes`, `resolved_by`, `resolved_timestamp`
- `processing_batch_id`

**Key arguments:**

```
--batch-id          Processing batch identifier
--date              Optional date filter (YYYY-MM-DD)
```

---

## Utilities

### utils/spark_session.py

| Function | Purpose |
|---|---|
| `get_spark_session()` | Creates a configured `SparkSession` with BigQuery connector, GCP credentials, and temp GCS bucket |
| `stop_spark_session()` | Gracefully stops the session |
| `get_spark_config_value()` | Retrieves nested values from `config/spark_config.yaml` |

Config loaded from: `config/spark_config.yaml`
- Executor memory: **4 GB**, Driver memory: **2 GB**, Cores per executor: **2**
- Adaptive query execution enabled
- BigQuery write method: direct, data format: Arrow

---

### utils/validation.py

| Function | Purpose |
|---|---|
| `validate_schema()` | Schema validation in strict / fields / subset modes |
| `check_nulls()` | Detects nulls in required fields; optionally removes rows |
| `check_duplicates()` | Finds duplicate records by key fields; optionally removes them |
| `validate_value_ranges()` | Checks numeric ranges and allowed enumerated values |
| `run_all_validations()` | Runs all checks above in sequence; returns cleaned DataFrame + `ValidationReport` |
| `ValidationReport` | Tracks PASS / FAIL / WARN results per check with row counts |

---

### utils/bigquery_connector.py

| Function | Purpose |
|---|---|
| `write_to_bigquery()` | Writes a DataFrame to BigQuery with partition and cluster support |
| `read_from_bigquery()` | Reads a full table or executes an arbitrary SQL query |
| `create_bigquery_table_if_not_exists()` | Creates a table from a DataFrame schema if it does not exist |
| `_spark_type_to_bigquery_type()` | Internal helper mapping Spark types to BigQuery column types |

---

## Storage Objects Created

### PostgreSQL (staging layer)

| Table | Written By | Purpose |
|---|---|---|
| `raw_transactions_staging` | `csv_to_staging.py` | Valid CSV rows pending Bronze promotion |
| `ingestion_metadata` | `csv_to_staging.py` | Batch tracking for idempotency |

### BigQuery `raw_layer` (Bronze)

| Table | Written By | Partition | Purpose |
|---|---|---|---|
| `raw_transactions` | `staging_to_bronze.py` | `ingestion_date` (DAY) | Immutable raw copy with full lineage |

### BigQuery `clean_layer` (Silver)

| Table | Written By | Partition | Cluster | Purpose |
|---|---|---|---|---|
| `clean_transactions` | `data_cleaning.py` | `transaction_date` (DAY) | `user_id`, `merchant_category`, `transaction_type` | Deduplicated, enriched, quality-scored records |
| `detected_anomalies` | `anomaly_detection.py` | `detection_timestamp` (DAY) | `anomaly_type`, `severity`, `investigation_status` | Flagged anomaly records with investigation workflow |
| `data_lineage_metadata` | `anomaly_detection.py` | — | — | Processing run lineage log |

---

## Running the Jobs

All jobs run inside the `spark-master` container using `spark-submit`.

### Job 1 — CSV to Staging

```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id batch_$(date +%Y%m%d)
```

Add `--skip-if-processed` to make the run idempotent:

```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id batch_$(date +%Y%m%d) \
    --skip-if-processed
```

### Job 2 — Staging to Bronze

```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/staging_to_bronze.py \
    --batch-id batch_$(date +%Y%m%d)
```

### Job 3 — Data Cleaning

```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/data_cleaning.py \
    --batch-id batch_$(date +%Y%m%d)
```

Optional date filter (incremental):

```bash
    --date $(date +%Y-%m-%d)
```

### Job 4 — Anomaly Detection

```bash
docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/anomaly_detection.py \
    --batch-id batch_$(date +%Y%m%d)
```

### Full pipeline (sequential)

```bash
BATCH_ID=batch_$(date +%Y%m%d)

docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/csv_to_staging.py \
    --source-file /app/data/raw/transactions_small.csv \
    --batch-id $BATCH_ID

docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/ingestion/staging_to_bronze.py \
    --batch-id $BATCH_ID

docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/data_cleaning.py \
    --batch-id $BATCH_ID

docker-compose -f docker/docker-compose.yml exec spark-master \
    spark-submit --master local[4] \
    /app/spark_jobs/processing/anomaly_detection.py \
    --batch-id $BATCH_ID
```

---

## Configuration

### config/pipeline_config.yaml

| Section | Key Settings |
|---|---|
| GCP | `project_id`, `region`, `service_account` path |
| PostgreSQL | `host`, `port`, `database`, staging and metadata table names |
| BigQuery datasets | `raw_layer`, `clean_layer`, `analytics_layer` dataset names |
| Data quality | Required fields, allowed value sets, error threshold (5%) |
| Anomaly detection | Per-rule thresholds (`high_amount`: $10k/$50k, `high_frequency`: 10/hr 50/24hr, balance tolerance: 1%) |
| Processing | Batch size: 10 000, parallelism: 10, incremental mode: enabled |
| Retry | Max retries: 3, delay: 60s, backoff multiplier: 2.0 |

### config/spark_config.yaml

| Setting | Value |
|---|---|
| Executor memory | 4 GB |
| Driver memory | 2 GB |
| Cores per executor | 2 |
| Shuffle partitions | Adaptive |
| BigQuery write method | direct |
| Data format | Arrow |

### Environment Variables

| Variable | Used By | Purpose |
|---|---|---|
| `GCP_PROJECT_ID` | All jobs | Google Cloud project |
| `GCP_REGION` | All jobs | GCS / BigQuery region |
| `GOOGLE_APPLICATION_CREDENTIALS` | All jobs | Path to service account key |
| `GCS_RAW_BUCKET` | `csv_to_staging` | Source bucket for GCS-hosted CSVs |
| `POSTGRES_HOST` | Jobs 1 & 2 | PostgreSQL hostname |
| `POSTGRES_PASSWORD` | Jobs 1 & 2 | PostgreSQL password |

---

## Docker Environment

The local development environment runs all services via `docker/docker-compose.yml`.

| Service | Image | Ports | Role |
|---|---|---|---|
| `postgres` | postgres:15 | 5432 | Staging database |
| `pgadmin` | pgadmin4 | 5050 | PostgreSQL web UI |
| `spark-master` | custom Dockerfile | 7077, 8080, 4040 | Spark cluster manager + job submission |
| `spark-worker` | custom Dockerfile | 8081 | Spark executor (2 cores, 4 GB) |
| `kestra` | kestra/kestra | 8082 | Workflow orchestration |

All Spark containers mount:
- `/app/spark_jobs` — job source code
- `/app/data` — raw CSV data directory
- `/app/config` — pipeline and Spark config files
- `/app/service-account-key.json` — GCP credentials

Start the environment:

```bash
docker-compose -f docker/docker-compose.yml up -d
```

Access UIs:
- Spark Master: `http://localhost:8080`
- Spark Job UI: `http://localhost:4040`
- pgAdmin: `http://localhost:5050`
- Kestra: `http://localhost:8082`
