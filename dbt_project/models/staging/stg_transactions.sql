{{
  config(
    materialized = 'view',
    tags         = ['staging', 'transactions']
  )
}}

/*
  stg_transactions
  ─────────────────
  Staging view over clean_layer.clean_transactions (Silver layer).
  Minimal transformations: rename transaction_id → transaction_key,
  cast types, apply safe defaults.

  Source: clean_layer.clean_transactions (written by spark_jobs/processing/data_cleaning.py)
  Target: analytics_layer.stg_transactions (view)
*/

with source as (

    select * from {{ source('clean_layer', 'clean_transactions') }}

),

staged as (

    select
        -- Surrogate / natural keys
        transaction_id                                  as transaction_key,
        transaction_id,
        user_id,

        -- Merchant
        coalesce(merchant_id, 'UNKNOWN')                as merchant_id,
        coalesce(merchant_name, 'Unknown Merchant')     as merchant_name,
        coalesce(merchant_category, 'Other')            as merchant_category,

        -- Amounts
        amount,
        amount_usd,
        coalesce(currency, 'USD')                       as currency,

        -- Time
        transaction_date,
        transaction_timestamp,
        transaction_hour,
        transaction_day_of_week,
        is_business_day,

        -- Classification
        coalesce(transaction_type, 'purchase')          as transaction_type,
        coalesce(transaction_status, 'completed')       as transaction_status,
        coalesce(country_code, 'US')                    as country_code,

        -- Balance
        balance_before,
        balance_after,
        balance_change,
        is_balance_consistent,

        -- Quality / lineage
        data_quality_score,
        source_file_name,
        ingestion_timestamp,
        processing_timestamp,
        processing_batch_id

    from source

)

select * from staged
