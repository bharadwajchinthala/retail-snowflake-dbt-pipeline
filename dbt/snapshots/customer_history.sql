{% snapshot customer_history %}
{{
    config(
        target_schema='DBT_SNAPSHOTS',
        unique_key='customer_id',
        strategy='check',
        check_cols=['customer_name', 'city', 'customer_tier'],
        invalidate_hard_deletes=True
    )
}}
select
    customer_id,
    customer_name,
    city,
    customer_tier
from {{ ref('stg_customers') }}
{% endsnapshot %}
