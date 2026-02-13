{{
  config(
    materialized      = 'incremental',
    unique_key        = 'transaction_id',
    incremental_strategy = 'merge',
    partition_by      = {
        'field':        'date_key',
        'data_type':    'date',
        'granularity':  'day'
    },
    cluster_by        = ['user_key', 'merchant_key', 'is_anomaly'],
    tags              = ['core', 'fact']
  )
}}

/*
  fact_transactions
  ──────────────────
  Central fact table joining stg_transactions with all dimension tables.
  Includes anomaly flags and counts for quick dashboard filtering.

  Grain: One row per transaction_id.
  Partitioning: date_key (DATE, daily)
  Clustering: user_key, merchant_key, is_anomaly
*/

with transactions as (

    select * from {{ ref('stg_transactions') }}

    {% if is_incremental() %}
    where transaction_date >= date_sub(current_date(), interval {{ var('incremental_lookback_days', 3) }} day)
    {% endif %}

),

anomaly_summary as (

    -- Aggregate anomalies per transaction for the flag and count
    select
        transaction_id,
        count(*)                                            as anomaly_count,
        max(case severity when 'critical' then 4
                          when 'high'     then 3
                          when 'medium'   then 2
                          when 'low'      then 1
                          else 0 end)                       as max_severity_rank,
        string_agg(distinct anomaly_type, ', ' order by anomaly_type) as anomaly_types
    from {{ ref('stg_anomalies') }}
    group by transaction_id

),

joined as (

    select
        -- Keys
        t.transaction_key,
        t.transaction_id,
        t.transaction_date                                  as date_key,
        t.user_id                                           as user_key,
        t.merchant_id                                       as merchant_key,

        -- Time
        t.transaction_timestamp,

        -- Amounts
        t.amount,
        cast(t.amount_usd as numeric)                       as amount_usd,
        t.currency,

        -- Classification
        t.transaction_type,
        t.transaction_status,
        t.country_code,

        -- Balance
        t.balance_before,
        t.balance_after,
        t.balance_change,
        t.is_balance_consistent,

        -- Anomaly flags
        case when a.anomaly_count is not null then true else false end as is_anomaly,
        coalesce(a.anomaly_count, 0)                        as anomaly_count,
        a.anomaly_types,

        -- Quality
        t.data_quality_score,

        -- Processing metadata
        t.transaction_date                                  as processing_date,
        t.processing_batch_id,
        t.source_file_name

    from transactions t
    left join anomaly_summary a using (transaction_id)

)

select * from joined
