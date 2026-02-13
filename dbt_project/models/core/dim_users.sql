{{
  config(
    materialized      = 'incremental',
    unique_key        = 'user_id',
    incremental_strategy = 'merge',
    tags              = ['core', 'dimension', 'users']
  )
}}

/*
  dim_users
  ──────────
  User/account dimension aggregated from stg_transactions and stg_anomalies.
  SCD Type 1 – latest metrics updated in place on each incremental run.

  Grain: One row per user_id.
*/

with transactions as (

    select
        user_id,
        min(transaction_date)                       as first_transaction_date,
        max(transaction_date)                       as last_transaction_date,
        count(*)                                    as total_transactions,
        sum(amount_usd)                             as total_amount_usd,
        max(date_diff(current_date(), max(transaction_date) over (partition by user_id), day)) as days_since_last_txn
    from {{ ref('stg_transactions') }}

    {% if is_incremental() %}
    -- Re-compute users who had new transactions in the lookback window
    where user_id in (
        select distinct user_id
        from {{ ref('stg_transactions') }}
        where transaction_date >= date_sub(current_date(), interval {{ var('incremental_lookback_days', 3) }} day)
    )
    {% endif %}

    group by user_id

),

anomaly_counts as (

    select
        user_id,
        count(*)                                    as anomaly_count
    from {{ ref('stg_anomalies') }}
    group by user_id

),

combined as (

    select
        t.user_id                                   as user_key,
        t.user_id,
        t.first_transaction_date,
        t.last_transaction_date,
        t.total_transactions,
        cast(t.total_amount_usd as numeric)         as total_amount_usd,
        coalesce(a.anomaly_count, 0)                as anomaly_count,

        -- Risk level derived from anomaly count
        case
            when coalesce(a.anomaly_count, 0) = 0  then 'low'
            when coalesce(a.anomaly_count, 0) <= 2  then 'medium'
            else 'high'
        end                                         as risk_level,

        -- Active if last transaction within 90 days
        date_diff(current_date(), t.last_transaction_date, day) <= 90 as is_active,

        current_timestamp()                         as last_updated

    from transactions t
    left join anomaly_counts a using (user_id)

)

select * from combined
