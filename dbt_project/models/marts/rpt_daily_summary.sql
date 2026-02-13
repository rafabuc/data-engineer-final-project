{{
  config(
    materialized      = 'incremental',
    unique_key        = 'report_date',
    incremental_strategy = 'merge',
    tags              = ['marts', 'report', 'daily']
  )
}}

/*
  rpt_daily_summary
  ──────────────────
  Daily aggregated transaction metrics for dashboard consumption.
  One row per report_date. Merges into analytics_layer.rpt_daily_summary.

  Grain: One row per calendar date.
*/

with daily_transactions as (

    select
        date_key                                        as report_date,

        -- Volume metrics
        count(*)                                        as total_transactions,
        sum(amount_usd)                                 as total_amount_usd,
        avg(amount_usd)                                 as avg_transaction_amount,
        max(amount_usd)                                 as max_transaction_amount,
        min(amount_usd)                                 as min_transaction_amount,

        -- User / merchant coverage
        count(distinct user_key)                        as unique_users,
        count(distinct merchant_key)                    as unique_merchants,

        -- Anomaly totals
        sum(case when is_anomaly then 1 else 0 end)     as anomaly_count,
        sum(anomaly_count)                              as total_anomaly_flags,

        -- Anomaly counts by type (from anomaly_types string)
        sum(case when anomaly_types like '%high_amount%'           then 1 else 0 end) as high_amount_anomaly_count,
        sum(case when anomaly_types like '%high_frequency%'        then 1 else 0 end) as high_frequency_anomaly_count,
        sum(case when anomaly_types like '%balance_inconsistency%' then 1 else 0 end) as balance_inconsistency_count,
        sum(case when anomaly_types like '%zero_negative_amount%'  then 1 else 0 end) as zero_negative_count,

        -- Transaction counts by status
        sum(case when transaction_status = 'completed' then 1 else 0 end) as completed_count,
        sum(case when transaction_status = 'pending'   then 1 else 0 end) as pending_count,
        sum(case when transaction_status = 'failed'    then 1 else 0 end) as failed_count,
        sum(case when transaction_status = 'cancelled' then 1 else 0 end) as cancelled_count,

        -- Transaction counts by type
        sum(case when transaction_type = 'purchase'    then 1 else 0 end) as purchase_count,
        sum(case when transaction_type = 'withdrawal'  then 1 else 0 end) as withdrawal_count,
        sum(case when transaction_type = 'deposit'     then 1 else 0 end) as deposit_count,
        sum(case when transaction_type = 'transfer'    then 1 else 0 end) as transfer_count,

        -- Average quality
        avg(data_quality_score)                         as avg_data_quality_score,

        -- Report metadata
        current_timestamp()                             as report_generated_at

    from {{ ref('fact_transactions') }}

    {% if is_incremental() %}
    where date_key >= date_sub(current_date(), interval {{ var('incremental_lookback_days', 3) }} day)
    {% endif %}

    group by date_key

)

select
    *,
    -- Derived anomaly rate
    safe_divide(anomaly_count, total_transactions)      as anomaly_rate

from daily_transactions
