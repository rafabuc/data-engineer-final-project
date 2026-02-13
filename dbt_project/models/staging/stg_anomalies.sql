{{
  config(
    materialized = 'view',
    tags         = ['staging', 'anomalies']
  )
}}

/*
  stg_anomalies
  ──────────────
  Staging view over clean_layer.detected_anomalies (Silver layer).
  Normalises anomaly records for use in dimensional models.

  Source: clean_layer.detected_anomalies (written by spark_jobs/processing/anomaly_detection.py)
  Target: analytics_layer.stg_anomalies (view)
*/

with source as (

    select * from {{ source('clean_layer', 'detected_anomalies') }}

),

staged as (

    select
        anomaly_id,
        transaction_id,
        user_id,

        -- Classification
        anomaly_type,
        anomaly_rule,
        coalesce(severity, 'low')                               as severity,

        -- Detection metadata
        detection_timestamp,
        cast(date(detection_timestamp) as date)                 as detection_date,

        -- Rule values
        rule_threshold,
        actual_value,
        rule_parameters,

        -- Transaction context
        amount,
        currency,
        transaction_date,
        transaction_timestamp,
        merchant_name,
        country_code,

        -- Investigation workflow
        coalesce(investigation_status, 'new')                   as investigation_status,
        investigation_notes,
        resolved_by,
        resolved_timestamp,

        -- Lineage
        processing_batch_id

    from source

)

select * from staged
