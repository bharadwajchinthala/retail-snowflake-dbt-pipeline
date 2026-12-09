{% if target.type == 'bigquery' %}
{{ config(
    partition_by={
        'field': 'order_date',
        'data_type': 'date',
        'granularity': 'day'
    }
) }}
{% endif %}
{{ config(
    materialized='incremental',
    unique_key='order_date',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

-- Daily completed-sales mart.
-- Recompute the trailing 7-day window on incremental runs.
-- Older historical corrections require --full-refresh.

select
    order_date,
    count(*) as completed_order_count,
    sum(gross_amount) as gross_revenue

from {{ ref('stg_orders') }}

where status = 'completed'

{% if is_incremental() %}

  {% if target.type == 'bigquery' %}

    and order_date >= (
        select date_sub(
            coalesce(max(order_date), date '1900-01-01'),
            interval 7 day
        )
        from {{ this }}
    )

  {% else %}

    and order_date >= (
        select dateadd(
            day,
            -7,
            coalesce(max(order_date), to_date('1900-01-01'))
        )
        from {{ this }}
    )

  {% endif %}

{% endif %}

group by order_date
