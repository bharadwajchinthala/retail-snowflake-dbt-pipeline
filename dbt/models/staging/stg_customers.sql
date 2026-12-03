select
    customer_id,
    customer_name,
    city,
    customer_tier
from {{ source('retail_silver', 'customers') }}
where customer_id is not null
