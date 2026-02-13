{{
  config(
    materialized      = 'incremental',
    unique_key        = 'merchant_id',
    incremental_strategy = 'merge',
    tags              = ['core', 'dimension', 'merchants']
  )
}}

/*
  dim_merchants
  ──────────────
  Merchant dimension aggregated from stg_transactions and stg_anomalies.
  SCD Type 1 – latest metrics updated in place on each incremental run.

  Grain: One row per merchant_id.
*/

with transactions as (

    select
        merchant_id,
        -- Use the most recently seen name for the merchant
        max(merchant_name)                          as merchant_name,
        max(merchant_category)                      as merchant_category,
        min(transaction_date)                       as first_transaction_date,
        max(transaction_date)                       as last_transaction_date,
        count(*)                                    as total_transactions,
        sum(amount_usd)                             as total_amount_usd
    from {{ ref('stg_transactions') }}

    {% if is_incremental() %}
    where merchant_id in (
        select distinct merchant_id
        from {{ ref('stg_transactions') }}
        where transaction_date >= date_sub(current_date(), interval {{ var('incremental_lookback_days', 3) }} day)
    )
    {% endif %}

    group by merchant_id

),

anomaly_counts as (

    select
        -- Anomalies are tied to transactions; join through stg_transactions to get merchant_id
        t.merchant_id,
        count(distinct a.anomaly_id)                as anomaly_count
    from {{ ref('stg_anomalies') }} a
    join {{ ref('stg_transactions') }} t using (transaction_id)
    group by t.merchant_id

),

combined as (

    select
        t.merchant_id                               as merchant_key,
        t.merchant_id,
        t.merchant_name,
        t.merchant_category,
        t.first_transaction_date,
        t.last_transaction_date,
        t.total_transactions,
        cast(t.total_amount_usd as numeric)         as total_amount_usd,
        coalesce(a.anomaly_count, 0)                as anomaly_count,

        -- Active if last transaction within 90 days
        date_diff(current_date(), t.last_transaction_date, day) <= 90 as is_active,

        current_timestamp()                         as last_updated

    from transactions t
    left join anomaly_counts a using (merchant_id)

)

select * from combined
