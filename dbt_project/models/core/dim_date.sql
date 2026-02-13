{{
  config(
    materialized = 'table',
    tags         = ['core', 'dimension', 'date']
  )
}}

/*
  dim_date
  ─────────
  Pre-populated date dimension covering 2020-01-01 through 2030-12-31.
  Generated entirely in BigQuery SQL using a date spine.

  Grain: One row per calendar date.
  Materialization: Full table refresh (static reference data).
*/

with date_spine as (

    select
        date_add(date('2020-01-01'), interval offset day) as date_key
    from
        unnest(generate_array(
            0,
            date_diff(date('2030-12-31'), date('2020-01-01'), day)
        )) as offset

),

calendar as (

    select
        date_key,

        -- Year / quarter / month
        extract(year    from date_key)                      as year,
        extract(quarter from date_key)                      as quarter,
        extract(month   from date_key)                      as month,
        format_date('%B', date_key)                         as month_name,
        format_date('%b', date_key)                         as month_short_name,

        -- Week
        extract(isoweek from date_key)                      as week_of_year,
        extract(day     from date_key)                      as day_of_month,

        -- Day of week: BigQuery DAYOFWEEK returns 1=Sunday … 7=Saturday
        -- Re-map to 1=Monday … 7=Sunday (ISO standard)
        case extract(dayofweek from date_key)
            when 1 then 7  -- Sunday → 7
            else extract(dayofweek from date_key) - 1
        end                                                 as day_of_week,
        format_date('%A', date_key)                         as day_name,
        format_date('%a', date_key)                         as day_short_name,

        -- Flags
        extract(dayofweek from date_key) in (1, 7)          as is_weekend,
        extract(dayofweek from date_key) not in (1, 7)      as is_business_day,

        -- Fiscal year (same as calendar for this project)
        extract(year    from date_key)                      as fiscal_year,
        extract(quarter from date_key)                      as fiscal_quarter,

        -- ISO year (may differ from calendar year in Jan week 1)
        extract(isoyear from date_key)                      as iso_year

    from date_spine

)

select * from calendar
order by date_key
