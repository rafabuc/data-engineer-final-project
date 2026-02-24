# dbt Project: Transaction Pipeline

This dbt project implements the **Gold (Analytics) layer** of the transaction pipeline. It reads from the Silver layer tables produced by PySpark jobs and builds a dimensional model optimized for dashboards and business reporting.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Data Flow Diagram](#data-flow-diagram)
- [Layer Reference](#layer-reference)
  - [Sources (Silver Layer)](#sources-silver-layer)
  - [Staging Layer](#staging-layer)
  - [Core Layer](#core-layer)
  - [Marts Layer](#marts-layer)
- [Object Inventory](#object-inventory)
- [Running the Project](#running-the-project)
- [Testing](#testing)
- [Configuration](#configuration)

---

## Architecture Overview

The dbt project sits at the end of the Medallion architecture pipeline:

```
Raw CSV
  → [Spark] csv_to_staging        → PostgreSQL (raw_transactions_staging)
  → [Spark] staging_to_bronze     → BigQuery: raw_layer        (Bronze)
  → [Spark] data_cleaning         → BigQuery: clean_layer      (Silver)
  → [Spark] anomaly_detection     → BigQuery: clean_layer      (Silver)
  → [dbt]   staging + core + marts→ BigQuery: analytics_layer  (Gold)
```

dbt reads from `clean_layer` and writes everything to `analytics_layer`.

---

## Data Flow Diagram

```
┌──────────────────────────────────────────────────────────────────────────┐
│                        BigQuery: clean_layer  (Silver)                   │
│                                                                          │
│   clean_transactions                detected_anomalies                   │
└──────────────────────┬──────────────────────┬────────────────────────────┘
                       │                      │
                       ▼                      ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                    STAGING LAYER  (views)                                │
│                                                                          │
│   stg_transactions (view)          stg_anomalies (view)                  │
│   • Rename transaction_id          • Normalize severity                  │
│     → transaction_key              • Cast detection_date                 │
│   • coalesce() safe defaults       • Add investigation defaults          │
└──────────────────────┬──────────────────────┬────────────────────────────┘
                       │                      │
          ┌────────────┼──────────────────────┤
          ▼            ▼                      ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                      CORE LAYER  (tables)                                │
│                                                                          │
│  dim_date            dim_users               dim_merchants               │
│  (table)             (incremental)           (incremental)               │
│  Static calendar     Aggregated from         Aggregated from             │
│  2020 – 2030         stg_transactions        stg_transactions            │
│  4 018 rows          + stg_anomalies         + stg_anomalies             │
│                      risk_level derived      anomaly_count               │
│                                                                          │
│  dim_anomaly_types                                                       │
│  (table)                                                                 │
│  4-row static ref                                                        │
│  for anomaly rules                                                       │
│                                                                          │
│  fact_transactions                                                       │
│  (incremental, partitioned by date_key, clustered by                     │
│   user_key / merchant_key / is_anomaly)                                  │
│  • Joins stg_transactions ← stg_anomalies                                │
│  • is_anomaly flag + anomaly_count per transaction                       │
└──────────────────────┬───────────────────────────────────────────────────┘
                       │
          ┌────────────┴────────────┐
          ▼                         ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                      MARTS LAYER  (tables)                               │
│                                                                          │
│  rpt_daily_summary                 rpt_anomalies                         │
│  (incremental, key: report_date)   (incremental, key:                    │
│  30+ daily metrics:                 report_date + anomaly_type           │
│  • volumes, amounts                 + severity)                          │
│  • unique users / merchants        • anomaly counts by rule              │
│  • anomaly counts by type          • investigation status breakdown      │
│  • txn counts by status/type       • affected users / merchants          │
│  • avg data quality score          • avg / max actual_value              │
│  • anomaly_rate (derived)                                                │
└──────────────────────────────────────────────────────────────────────────┘
                       │
                       ▼
            Looker Studio / BI Tools
```

---

## Layer Reference

### Sources (Silver Layer)

Defined in `models/staging/stg_transactions.yml` under `sources`.

| Source Table | BigQuery Dataset | Written By |
|---|---|---|
| `clean_transactions` | `clean_layer` | `spark_jobs/processing/data_cleaning.py` |
| `detected_anomalies` | `clean_layer` | `spark_jobs/processing/anomaly_detection.py` |

---

### Staging Layer

**Materialization:** `view` — zero storage cost, always reads fresh data from Silver.

| Model | Type | Description |
|---|---|---|
| `stg_transactions` | view | Thin wrapper over `clean_transactions`. Renames `transaction_id` → `transaction_key`, applies `coalesce()` defaults for nulls. |
| `stg_anomalies` | view | Thin wrapper over `detected_anomalies`. Normalizes severity, casts `detection_date`, defaults `investigation_status` → `'new'`. |

---

### Core Layer

**Materialization:** incremental (merge) for dimensions and fact table; full table for static references.

| Model | Type | Grain | Unique Key | Partitioning / Clustering |
|---|---|---|---|---|
| `dim_date` | table | 1 row / calendar date | `date_key` | — |
| `dim_users` | incremental | 1 row / user_id | `user_id` | — |
| `dim_merchants` | incremental | 1 row / merchant_id | `merchant_id` | — |
| `dim_anomaly_types` | table | 1 row / anomaly type (4 rows) | `anomaly_type_key` | — |
| `fact_transactions` | incremental | 1 row / transaction_id | `transaction_id` | Partition: `date_key` (day) / Cluster: `user_key`, `merchant_key`, `is_anomaly` |

#### dim_date
Pre-populated calendar covering **2020-01-01 through 2030-12-31** (4 018 rows). Generated from a BigQuery date spine. Attributes include year, quarter, month, week, day names, `is_weekend`, and `is_business_day` flags. Full table refresh on every `dbt run`.

#### dim_users
Aggregated from `stg_transactions` and `stg_anomalies`. Tracks lifetime transaction counts, total amount (USD), anomaly count, and a derived `risk_level` (`low` / `medium` / `high`). `is_active` is `true` if the user transacted within the last 90 days. SCD Type 1 (updates in place).

#### dim_merchants
Aggregated from `stg_transactions` and `stg_anomalies`. Tracks merchant name, category, transaction history, and anomaly count. SCD Type 1.

#### dim_anomaly_types
Static reference with one row per detection rule:

| anomaly_type | category | default_severity | priority |
|---|---|---|---|
| `high_amount` | financial | critical | 1 |
| `high_frequency` | behavioral | high | 2 |
| `balance_inconsistency` | data_quality | high | 2 |
| `zero_negative_amount` | data_quality | medium | 3 |

#### fact_transactions
Central fact table joining `stg_transactions` with anomaly data. Key fields: `is_anomaly`, `anomaly_count`, `anomaly_types`, all transaction attributes, and foreign keys to all four dimensions. Partitioned by `date_key` and clustered by `user_key / merchant_key / is_anomaly` for query cost efficiency.

---

### Marts Layer

**Materialization:** incremental (merge).

| Model | Type | Grain | Unique Key |
|---|---|---|---|
| `rpt_daily_summary` | incremental | 1 row / report_date | `report_date` |
| `rpt_anomalies` | incremental | 1 row / (report_date, anomaly_type, severity) | composite |

#### rpt_daily_summary
Aggregates `fact_transactions` by date. Exposes 30+ metrics for dashboards:
- Volume: `total_transactions`, `total_amount_usd`, `avg/max/min_transaction_amount`
- Coverage: `unique_users`, `unique_merchants`
- Anomalies: `anomaly_count`, `anomaly_rate`, counts per anomaly type
- Status: `completed_count`, `pending_count`, `failed_count`, `cancelled_count`
- Type: `purchase_count`, `withdrawal_count`, `deposit_count`, `transfer_count`
- Quality: `avg_data_quality_score`

#### rpt_anomalies
Aggregates `stg_anomalies` joined with `stg_transactions` by (date, anomaly_type, severity). Drives the investigation queue:
- `total_anomalies`, `unique_transactions`, `unique_users_affected`, `unique_merchants_involved`
- Investigation breakdown: `new_count`, `in_progress_count`, `resolved_count`, `false_positive_count`
- Rule stats: `avg_actual_value`, `max_actual_value`

---

## Object Inventory

```
analytics_layer (BigQuery dataset)
├── views
│   ├── stg_transactions
│   └── stg_anomalies
└── tables
    ├── dim_date
    ├── dim_users
    ├── dim_merchants
    ├── dim_anomaly_types
    ├── fact_transactions
    ├── rpt_daily_summary
    └── rpt_anomalies
```

---

## Running the Project

### Prerequisites

- dbt-bigquery installed (`pip install dbt-bigquery`)
- Environment variables set (see [Configuration](#configuration))
- `profiles.yml` in `~/.dbt/` or in the project root

Auxiliar commands to run  with env files
- export $(cat .env | xargs) && dbt run
- export $(grep -v '^#' .env | grep -v '^$' | xargs) && dbt run

### Full run (all layers in dependency order)

```bash
cd dbt_project
dbt run
```

dbt resolves the DAG automatically:
`sources → stg_* → dim_* / fact_* → rpt_*`

### Run by layer

```bash
# Staging views only
dbt run --select staging

# Core dimensional models only
dbt run --select core

# Marts / reports only
dbt run --select marts
```

### Run a single model

```bash
dbt run --select fact_transactions
dbt run --select rpt_daily_summary
```

### Full refresh (rebuild all incremental tables from scratch)

```bash
dbt run --full-refresh
```

Use this after schema changes or to reprocess historical data.

### Incremental run with custom lookback

```bash
dbt run --vars '{"incremental_lookback_days": 7}'
```

Default lookback is **3 days** to catch late-arriving records.

---

## Testing

dbt tests run at two levels: schema tests (defined in `schema.yml`) and custom SQL tests (in `tests/`).

### Run all tests

```bash
dbt test
```

### Run tests for a specific model

```bash
dbt test --select fact_transactions
dbt test --select stg_anomalies
```

### Schema tests (auto-generated from `schema.yml`)

| Test | Applied To |
|---|---|
| `unique` | All primary keys |
| `not_null` | All primary/foreign keys and critical metrics |
| `accepted_values` | `transaction_type`, `transaction_status`, `currency`, `severity`, `risk_level`, `anomaly_type`, etc. |
| `relationships` | `fact_transactions.date_key → dim_date`, `user_key → dim_users`, `merchant_key → dim_merchants` |

### Custom SQL tests (`tests/`)

| Test File | What It Validates |
|---|---|
| `no_future_dates.sql` | No `fact_transactions` row has `date_key > current_date()` |
| `fact_totals_match_dimensions.sql` | `COUNT(*)` in `fact_transactions` matches `SUM(total_transactions)` in `dim_users` (within 1% tolerance) |
| `anomaly_severity_consistency.sql` | Severity levels follow business rules: `high_amount > $50k` must be `critical`; `zero_negative_amount` must not be `high` or `critical` |

---

## Configuration

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `GCP_PROJECT_ID` | `your-project-id` | Google Cloud project |
| `GCP_REGION` | `US` | BigQuery dataset location |
| `BIGQUERY_RAW_DATASET` | `raw_layer` | Bronze layer dataset |
| `BIGQUERY_CLEAN_DATASET` | `clean_layer` | Silver layer dataset (dbt source) |
| `BIGQUERY_ANALYTICS_DATASET` | `analytics_layer` | Gold layer dataset (dbt output) |
| `GOOGLE_APPLICATION_CREDENTIALS` | `/app/service-account-key.json` | Path to GCP service account key |

### dbt Profiles

Two profiles are defined in `profiles.yml`:

| Profile | Threads | Priority | Max Bytes Billed |
|---|---|---|---|
| `dev` | 4 | interactive | 1 GB |
| `staging` | 8 | batch | 10 GB |

Switch profiles with `dbt run --target staging`.

### Project Variables (`dbt_project.yml`)

| Variable | Default | Description |
|---|---|---|
| `incremental_lookback_days` | `3` | Days of data to reprocess on incremental runs |

Override at runtime: `dbt run --vars '{"incremental_lookback_days": 7}'`
