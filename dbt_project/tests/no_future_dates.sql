/*
  Custom test: no_future_dates  (T107)
  ──────────────────────────────────────
  Ensures that no transactions in fact_transactions have a
  transaction date in the future (relative to current_date()).

  A non-zero result means the test FAILS.

  Future dates indicate data quality issues such as:
    - Incorrect system clock on source system
    - Test data injected with wrong timestamps
    - Timezone handling bugs
*/

select
    transaction_id,
    date_key                as transaction_date,
    transaction_timestamp,
    current_date()          as today,
    date_diff(date_key, current_date(), day) as days_in_future
from {{ ref('fact_transactions') }}
where date_key > current_date()
