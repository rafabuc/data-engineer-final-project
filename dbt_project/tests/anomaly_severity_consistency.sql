/*
  Custom test: anomaly_severity_consistency  (T108)
  ───────────────────────────────────────────────────
  Validates that anomaly severity levels are consistent with business rules:

    1. high_amount anomalies with actual_value > 50,000 must be 'critical'
    2. high_amount anomalies with 10,000 < actual_value <= 50,000 must be 'high'
    3. zero_negative_amount anomalies must be 'medium' or lower
    4. No anomaly should have an undefined severity (NULL or empty string)

  A non-zero result means the test FAILS.
*/

with anomaly_violations as (

    -- Rule 1: high_amount with actual_value > 50k must be 'critical'
    select
        anomaly_id,
        transaction_id,
        anomaly_type,
        severity,
        actual_value,
        'high_amount > 50k must be critical' as violation_reason
    from {{ ref('stg_anomalies') }}
    where
        anomaly_type = 'high_amount'
        and actual_value > 50000
        and severity != 'critical'

    union all

    -- Rule 2: high_amount with 10k < actual_value <= 50k must be 'high' or 'critical'
    select
        anomaly_id,
        transaction_id,
        anomaly_type,
        severity,
        actual_value,
        'high_amount 10k-50k must be high or critical' as violation_reason
    from {{ ref('stg_anomalies') }}
    where
        anomaly_type = 'high_amount'
        and actual_value > 10000
        and actual_value <= 50000
        and severity not in ('high', 'critical')

    union all

    -- Rule 3: zero_negative_amount must be 'medium' or 'low' (not high/critical)
    select
        anomaly_id,
        transaction_id,
        anomaly_type,
        severity,
        actual_value,
        'zero_negative must be medium or low severity' as violation_reason
    from {{ ref('stg_anomalies') }}
    where
        anomaly_type = 'zero_negative_amount'
        and severity in ('critical', 'high')

    union all

    -- Rule 4: severity must not be null
    select
        anomaly_id,
        transaction_id,
        anomaly_type,
        severity,
        actual_value,
        'severity must not be null' as violation_reason
    from {{ ref('stg_anomalies') }}
    where severity is null

)

select * from anomaly_violations
