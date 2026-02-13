/*
  Custom test: fact_totals_match_dimensions  (T106)
  ──────────────────────────────────────────────────
  Verifies that the total transaction count in fact_transactions
  matches the sum of total_transactions across all rows in dim_users.

  A non-zero result means the test FAILS.

  Logic:
    fact_total   = COUNT(*) in fact_transactions
    dim_total    = SUM(total_transactions) in dim_users
    fail if ABS(fact_total - dim_total) > tolerance

  Note: Because dim_users is incremental, a tiny difference is acceptable
  during partial refreshes. We allow a 1% tolerance.
*/

with fact_count as (

    select count(*) as fact_total
    from {{ ref('fact_transactions') }}

),

dim_count as (

    select sum(total_transactions) as dim_total
    from {{ ref('dim_users') }}

),

comparison as (

    select
        f.fact_total,
        d.dim_total,
        abs(f.fact_total - d.dim_total) as absolute_diff,
        -- 1% tolerance to handle incremental lag
        f.fact_total * 0.01             as tolerance
    from fact_count f
    cross join dim_count d

)

-- Return rows only on FAILURE (dbt custom tests fail when > 0 rows returned)
select
    fact_total,
    dim_total,
    absolute_diff,
    tolerance
from comparison
where absolute_diff > tolerance
