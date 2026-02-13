{{
  config(
    materialized = 'table',
    tags         = ['core', 'dimension', 'reference']
  )
}}

/*
  dim_anomaly_types
  ──────────────────
  Static reference table for anomaly type classification.
  Defines the four detection rules implemented in anomaly_detection.py.

  Grain: One row per anomaly type.
  Materialization: Full table refresh (static reference data).
*/

select
    anomaly_type                    as anomaly_type_key,
    anomaly_type,
    anomaly_category,
    display_name,
    description,
    default_severity,
    cast(investigation_priority as int64) as investigation_priority,
    true                            as is_active

from (
    values
        (
            'high_amount',
            'financial',
            'High Amount Transaction',
            'Transaction USD amount exceeds the configured threshold ($10,000 default). Critical if > $50,000.',
            'critical',
            1
        ),
        (
            'high_frequency',
            'behavioral',
            'Unusual Transaction Frequency',
            'User exceeded the transaction count threshold within a 1-hour or 24-hour rolling window.',
            'high',
            2
        ),
        (
            'balance_inconsistency',
            'data_quality',
            'Balance Inconsistency',
            'Account balance before + transaction amount does not equal balance after (within 1% tolerance).',
            'high',
            2
        ),
        (
            'zero_negative_amount',
            'data_quality',
            'Invalid Transaction Amount',
            'Purchase or withdrawal transaction with amount <= 0.',
            'medium',
            3
        )
) as t(
    anomaly_type,
    anomaly_category,
    display_name,
    description,
    default_severity,
    investigation_priority
)
