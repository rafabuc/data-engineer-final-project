# Data Dictionary

This document describes all tables, columns, and business definitions used in the Financial Transaction Anomaly Detection Pipeline.

---

## Table of Contents

1. [Staging Layer (PostgreSQL)](#staging-layer)
2. [Bronze Layer — raw_layer (BigQuery)](#bronze-layer)
3. [Silver Layer — clean_layer (BigQuery)](#silver-layer)
4. [Gold Layer — analytics_layer (BigQuery)](#gold-layer)
5. [Business Definitions](#business-definitions)

---

## Staging Layer

### `raw_transactions_staging` (PostgreSQL)

Transient landing table for raw CSV data. Rows are processed per batch and may be truncated after successful promotion to BigQuery.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `transaction_id` | VARCHAR | NOT NULL | Source system transaction identifier |
| `user_id` | VARCHAR | NOT NULL | Source system user identifier |
| `amount` | NUMERIC | NOT NULL | Transaction amount in source currency |
| `currency` | VARCHAR(3) | YES | ISO 4217 currency code (e.g., USD, EUR) |
| `transaction_timestamp` | TIMESTAMP | NOT NULL | When the transaction occurred |
| `merchant_id` | VARCHAR | YES | Source system merchant identifier |
| `merchant_name` | VARCHAR | YES | Human-readable merchant name |
| `merchant_category` | VARCHAR | YES | Merchant category code / description |
| `transaction_type` | VARCHAR | YES | One of: purchase, withdrawal, deposit, transfer |
| `transaction_status` | VARCHAR | YES | One of: completed, pending, failed |
| `country_code` | VARCHAR(2) | YES | ISO 3166-1 alpha-2 country code |
| `balance_before` | NUMERIC | YES | Account balance immediately before transaction |
| `balance_after` | NUMERIC | YES | Account balance immediately after transaction |
| `_ingested_at` | TIMESTAMP | NOT NULL | When row was written to staging |
| `_batch_id` | VARCHAR | NOT NULL | Ingestion batch identifier |
| `_source_file` | VARCHAR | NOT NULL | Originating CSV file name |

### `ingestion_metadata` (PostgreSQL)

Tracks batch processing status for idempotency checks.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `batch_id` | VARCHAR | NOT NULL (PK) | Unique batch identifier |
| `source_file` | VARCHAR | NOT NULL | CSV file path or name |
| `status` | VARCHAR | NOT NULL | One of: started, completed, failed |
| `row_count` | INTEGER | YES | Number of rows ingested |
| `started_at` | TIMESTAMP | NOT NULL | Batch start time |
| `completed_at` | TIMESTAMP | YES | Batch completion time |
| `error_message` | TEXT | YES | Error detail if status = failed |

---

## Bronze Layer

### `raw_layer.raw_transactions` (BigQuery)

**Partition**: `DATE(ingestion_timestamp)` — daily partitions
**Cluster**: `user_id, merchant_id, transaction_type`
**Description**: Immutable copy of raw CSV data. No transformations applied beyond type casting. Serves as the system of record.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `transaction_id` | STRING | NOT NULL | Source system transaction identifier |
| `user_id` | STRING | NOT NULL | Source system user identifier |
| `amount` | FLOAT64 | NOT NULL | Transaction amount in source currency (raw, unmodified) |
| `currency` | STRING | YES | ISO 4217 currency code |
| `transaction_timestamp` | TIMESTAMP | NOT NULL | Transaction occurrence time (UTC) |
| `merchant_id` | STRING | YES | Merchant identifier |
| `merchant_name` | STRING | YES | Merchant name |
| `merchant_category` | STRING | YES | Merchant category |
| `transaction_type` | STRING | YES | Transaction type |
| `transaction_status` | STRING | YES | Transaction status |
| `country_code` | STRING | YES | ISO country code |
| `balance_before` | FLOAT64 | YES | Balance before transaction |
| `balance_after` | FLOAT64 | YES | Balance after transaction |
| `source_file_name` | STRING | NOT NULL | Originating CSV file name (lineage) |
| `ingestion_timestamp` | TIMESTAMP | NOT NULL | When row was written to BigQuery |
| `ingestion_batch_id` | STRING | NOT NULL | Batch ID used for this ingestion |

---

## Silver Layer

### `clean_layer.clean_transactions` (BigQuery)

**Partition**: `transaction_date` — daily partitions
**Cluster**: `user_id, merchant_id, transaction_type`
**Description**: Cleaned and enriched transactions. Deduplication applied, null critical fields dropped, currency amounts normalised to USD, temporal features added, and data quality scored.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `transaction_id` | STRING | NOT NULL | Transaction identifier (deduped, canonical) |
| `user_id` | STRING | NOT NULL | User identifier |
| `amount` | NUMERIC | NOT NULL | Original amount in source currency |
| `amount_usd` | NUMERIC | NOT NULL | Amount normalised to USD using exchange rates |
| `currency` | STRING | NOT NULL | Normalised currency code (default: USD) |
| `transaction_date` | DATE | NOT NULL | Date portion of transaction timestamp |
| `transaction_timestamp` | TIMESTAMP | NOT NULL | Full transaction timestamp (UTC) |
| `transaction_hour` | INT64 | NOT NULL | Hour of day (0–23) for time-based analysis |
| `transaction_day_of_week` | STRING | NOT NULL | Day name (Monday–Sunday) |
| `is_business_day` | BOOLEAN | NOT NULL | True if Monday–Friday |
| `merchant_id` | STRING | YES | Merchant identifier |
| `merchant_name` | STRING | YES | Normalised merchant name |
| `merchant_category` | STRING | YES | Merchant category |
| `transaction_type` | STRING | NOT NULL | Normalised transaction type |
| `transaction_status` | STRING | NOT NULL | Normalised transaction status |
| `country_code` | STRING | YES | ISO country code |
| `balance_before` | NUMERIC | YES | Balance before transaction |
| `balance_after` | NUMERIC | YES | Balance after transaction |
| `balance_change` | NUMERIC | YES | `balance_after - balance_before` |
| `is_balance_consistent` | BOOLEAN | NOT NULL | True if `|balance_change - amount| <= 1%` |
| `data_quality_score` | FLOAT64 | NOT NULL | 0.0–1.0 composite quality score (see Business Definitions) |
| `source_file_name` | STRING | NOT NULL | Source CSV file (lineage) |
| `ingestion_timestamp` | TIMESTAMP | NOT NULL | Bronze layer ingestion time |
| `processing_timestamp` | TIMESTAMP | NOT NULL | When this silver record was created |
| `processing_batch_id` | STRING | NOT NULL | Cleaning job batch ID |

---

### `clean_layer.detected_anomalies` (BigQuery)

**Partition**: `DATE(detection_timestamp)` — daily partitions
**Cluster**: `user_id, anomaly_type, severity`
**Description**: One row per anomaly detection event. A single transaction may appear multiple times if it triggers multiple rules.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `anomaly_id` | STRING | NOT NULL | UUID for this anomaly record |
| `transaction_id` | STRING | NOT NULL | FK → `clean_transactions.transaction_id` |
| `user_id` | STRING | NOT NULL | FK → `clean_transactions.user_id` |
| `anomaly_type` | STRING | NOT NULL | Rule that fired (see Anomaly Types below) |
| `anomaly_rule` | STRING | NOT NULL | Human-readable rule description |
| `severity` | STRING | NOT NULL | One of: critical, high, medium, low |
| `detection_timestamp` | TIMESTAMP | NOT NULL | When the anomaly was detected |
| `rule_threshold` | FLOAT64 | YES | Threshold value that was exceeded |
| `actual_value` | FLOAT64 | YES | Actual value that triggered the rule |
| `rule_parameters` | STRING | YES | JSON-encoded rule configuration |
| `investigation_status` | STRING | NOT NULL | One of: open, investigating, closed_confirmed, closed_false_positive |

---

## Gold Layer

### `analytics_layer.fact_transactions` (BigQuery)

**Partition**: `date_key` — daily partitions
**Cluster**: `user_key, merchant_key, is_anomaly`
**Description**: Central fact table in the star schema. One row per transaction. Joins dimension keys and anomaly summary.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `transaction_key` | STRING | NOT NULL | Surrogate key (= transaction_id) |
| `transaction_id` | STRING | NOT NULL | Natural key from source |
| `date_key` | DATE | NOT NULL | FK → `dim_date.date_key` |
| `user_key` | STRING | NOT NULL | FK → `dim_users.user_key` |
| `merchant_key` | STRING | NOT NULL | FK → `dim_merchants.merchant_key` |
| `transaction_timestamp` | TIMESTAMP | NOT NULL | Full transaction timestamp |
| `amount` | FLOAT64 | NOT NULL | Original currency amount |
| `amount_usd` | NUMERIC | NOT NULL | USD-normalised amount |
| `currency` | STRING | NOT NULL | Currency code |
| `transaction_type` | STRING | NOT NULL | purchase / withdrawal / deposit / transfer |
| `transaction_status` | STRING | NOT NULL | completed / pending / failed |
| `is_anomaly` | BOOLEAN | NOT NULL | True if any anomaly was detected for this transaction |
| `anomaly_count` | INT64 | NOT NULL | Number of anomaly rules triggered (0 if clean) |
| `data_quality_score` | FLOAT64 | NOT NULL | Inherited from silver layer |

---

### `analytics_layer.dim_users` (BigQuery)

**Description**: Slowly-changing dimension (Type 1 overwrite) for users. Aggregated statistics updated incrementally.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `user_key` | STRING | NOT NULL | Surrogate key (= user_id) |
| `user_id` | STRING | NOT NULL | Natural key |
| `first_transaction_date` | DATE | YES | Earliest transaction date |
| `last_transaction_date` | DATE | YES | Most recent transaction date |
| `total_transactions` | INT64 | YES | Lifetime transaction count |
| `total_amount_usd` | NUMERIC | YES | Lifetime USD spend |
| `anomaly_count` | INT64 | YES | Total anomalies detected |
| `risk_level` | STRING | YES | low / medium / high (based on anomaly count) |
| `is_active` | BOOLEAN | NOT NULL | True if last transaction within 90 days |
| `last_updated` | TIMESTAMP | NOT NULL | When this dimension row was last refreshed |

**Risk Level Logic**:
- `low`: 0 anomalies
- `medium`: 1–2 anomalies
- `high`: > 2 anomalies

---

### `analytics_layer.dim_merchants` (BigQuery)

**Description**: Merchant dimension. Aggregated statistics updated incrementally.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `merchant_key` | STRING | NOT NULL | Surrogate key (= merchant_id, or 'UNKNOWN') |
| `merchant_id` | STRING | NOT NULL | Natural key |
| `merchant_name` | STRING | NOT NULL | Merchant name (or 'Unknown Merchant') |
| `merchant_category` | STRING | YES | Merchant category |
| `first_transaction_date` | DATE | YES | Earliest transaction date |
| `last_transaction_date` | DATE | YES | Most recent transaction date |
| `total_transactions` | INT64 | YES | Lifetime transaction count |
| `total_amount_usd` | NUMERIC | YES | Total USD volume processed |
| `anomaly_count` | INT64 | YES | Total anomalies involving this merchant |
| `is_active` | BOOLEAN | NOT NULL | True if active in last 90 days |
| `last_updated` | TIMESTAMP | NOT NULL | When this row was last refreshed |

---

### `analytics_layer.dim_date` (BigQuery)

**Description**: Static date dimension spanning 2020-01-01 to 2030-12-31. Used for time-based analytics.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `date_key` | DATE | NOT NULL | Primary key — the date itself |
| `year` | INT64 | NOT NULL | Calendar year (e.g., 2024) |
| `quarter` | INT64 | NOT NULL | Quarter of year (1–4) |
| `month` | INT64 | NOT NULL | Month number (1–12) |
| `month_name` | STRING | NOT NULL | Month name (January–December) |
| `week_of_year` | INT64 | NOT NULL | ISO week number (1–53) |
| `day_of_month` | INT64 | NOT NULL | Day within month (1–31) |
| `day_of_week` | INT64 | NOT NULL | ISO day of week (1=Monday, 7=Sunday) |
| `day_name` | STRING | NOT NULL | Day name (Monday–Sunday) |
| `is_weekend` | BOOLEAN | NOT NULL | True for Saturday and Sunday |
| `is_business_day` | BOOLEAN | NOT NULL | True for Monday–Friday |

---

### `analytics_layer.rpt_daily_summary` (BigQuery)

**Description**: Pre-aggregated daily summary for dashboarding. One row per calendar day.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `report_date` | DATE | NOT NULL | Reporting date |
| `total_transactions` | INT64 | YES | Transaction count |
| `total_amount_usd` | NUMERIC | YES | Total USD value |
| `avg_amount_usd` | FLOAT64 | YES | Average transaction value |
| `max_amount_usd` | NUMERIC | YES | Maximum single transaction |
| `min_amount_usd` | NUMERIC | YES | Minimum single transaction |
| `unique_users` | INT64 | YES | Distinct users transacting |
| `unique_merchants` | INT64 | YES | Distinct merchants |
| `anomaly_count` | INT64 | YES | Total anomalies detected |
| `anomaly_rate` | FLOAT64 | YES | `anomaly_count / total_transactions` |
| `high_amount_anomalies` | INT64 | YES | Count of high-amount anomalies |
| `high_frequency_anomalies` | INT64 | YES | Count of high-frequency anomalies |
| `balance_inconsistency_anomalies` | INT64 | YES | Count of balance inconsistencies |
| `zero_negative_anomalies` | INT64 | YES | Count of zero/negative amount anomalies |
| `completed_transactions` | INT64 | YES | Count with status = completed |
| `pending_transactions` | INT64 | YES | Count with status = pending |
| `failed_transactions` | INT64 | YES | Count with status = failed |
| `avg_data_quality_score` | FLOAT64 | YES | Average data quality score |

---

### `analytics_layer.rpt_anomalies` (BigQuery)

**Description**: Anomaly summary by date, type, and severity. Used for monitoring and alerting.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `report_date` | DATE | NOT NULL | Detection date |
| `anomaly_type` | STRING | NOT NULL | high_amount / high_frequency / balance_inconsistency / zero_negative_amount |
| `severity` | STRING | NOT NULL | critical / high / medium / low |
| `total_anomalies` | INT64 | YES | Count of anomaly events |
| `unique_transactions` | INT64 | YES | Distinct transactions flagged |
| `unique_users` | INT64 | YES | Distinct users involved |
| `unique_merchants` | INT64 | YES | Distinct merchants involved |
| `open_investigations` | INT64 | YES | Count with status = open |
| `confirmed_fraud` | INT64 | YES | Count with status = closed_confirmed |
| `false_positives` | INT64 | YES | Count with status = closed_false_positive |
| `avg_actual_value` | FLOAT64 | YES | Average `actual_value` for this rule |
| `max_actual_value` | FLOAT64 | YES | Maximum `actual_value` |

---

## Business Definitions

### Data Quality Score

Composite score (0.0–1.0) computed during the cleaning job. Deductions applied for:

| Issue | Deduction |
|-------|-----------|
| Missing `merchant_id` | -0.10 |
| Missing `merchant_name` | -0.05 |
| Missing `country_code` | -0.05 |
| Missing `balance_before` or `balance_after` | -0.10 |
| Balance inconsistency detected | -0.20 |
| Non-standard currency | -0.05 |
| Unusual transaction amount (< $0.01) | -0.05 |

### Anomaly Types

| `anomaly_type` | Category | Default Severity | Description |
|---------------|----------|-----------------|-------------|
| `high_amount` | financial | high / critical | Amount exceeds threshold ($10k or $50k) |
| `high_frequency` | behavioral | high | User exceeded transaction frequency limit |
| `balance_inconsistency` | data_quality | high | Balance change does not match amount |
| `zero_negative_amount` | data_quality | medium | Amount is zero or negative for non-withdrawal |

### Currency Normalisation

Amounts are converted to USD using static exchange rates defined in `config/currency_rates.json`. The conversion is applied during the cleaning stage and stored in `amount_usd`. The original `amount` and `currency` are preserved.

### Investigation Status Lifecycle

```
open  ──►  investigating  ──►  closed_confirmed      (fraud confirmed)
                          └──►  closed_false_positive  (benign)
```

New anomalies are created with `investigation_status = 'open'`. Status updates are applied by the downstream fraud review system (out of scope for this pipeline).

### Incremental Processing Lookback

All dbt incremental models use a **3-day lookback window** (`incremental_lookback_days` variable). This ensures late-arriving transactions (e.g., delayed ingestion of T-1 or T-2 data) are captured in dimension and fact table refreshes.

The backfill pipeline overrides this to **30 days** when reprocessing historical data.
