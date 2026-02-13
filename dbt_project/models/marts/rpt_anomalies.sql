{{
  config(
    materialized      = 'incremental',
    unique_key        = ['report_date', 'anomaly_type', 'severity'],
    incremental_strategy = 'merge',
    tags              = ['marts', 'report', 'anomalies']
  )
}}

/*
  rpt_anomalies
  ──────────────
  Daily anomaly summary aggregated by date, type, and severity.
  Drives the anomaly dashboard and investigation prioritisation views.

  Grain: One row per (report_date, anomaly_type, severity).
*/

with anomaly_detail as (

    select
        a.detection_date                                        as report_date,
        a.anomaly_type,
        a.severity,

        -- Volume metrics
        count(*)                                                as total_anomalies,
        sum(a.amount)                                           as total_amount,
        count(distinct a.transaction_id)                        as unique_transactions,
        count(distinct a.user_id)                               as unique_users_affected,

        -- Merchant involvement (join through stg_transactions)
        count(distinct t.merchant_id)                           as unique_merchants_involved,

        -- Investigation status breakdown
        sum(case when a.investigation_status = 'new'            then 1 else 0 end) as new_count,
        sum(case when a.investigation_status = 'in_progress'    then 1 else 0 end) as in_progress_count,
        sum(case when a.investigation_status = 'resolved'       then 1 else 0 end) as resolved_count,
        sum(case when a.investigation_status = 'false_positive' then 1 else 0 end) as false_positive_count,

        -- Rule value stats
        avg(a.actual_value)                                     as avg_actual_value,
        max(a.actual_value)                                     as max_actual_value,

        current_timestamp()                                     as report_generated_at

    from {{ ref('stg_anomalies') }} a
    left join {{ ref('stg_transactions') }} t using (transaction_id)

    {% if is_incremental() %}
    where a.detection_date >= date_sub(current_date(), interval {{ var('incremental_lookback_days', 3) }} day)
    {% endif %}

    group by
        a.detection_date,
        a.anomaly_type,
        a.severity

)

select * from anomaly_detail
