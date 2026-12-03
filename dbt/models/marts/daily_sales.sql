{{ config(
    materialized='incremental',
    unique_key='order_date',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

-- Daily completed-sales mart.
-- On repeated runs only the trailing 7-day window is recomputed and merged.
-- Historical corrections older than this window require --full-refresh.
select
    order_date,
    count(*) as completed_order_count,
    sum(gross_amount) as gross_revenue
from {{ ref('stg_orders') }}
where status = 'completed'
{% if is_incremental() %}
  and order_date >= (
      select dateadd(day, -7, coalesce(max(order_date), '1900-01-01'::date))
      from {{ this }}
  )
{% endif %}
group by order_date
