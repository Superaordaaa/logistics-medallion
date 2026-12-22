select
    customer_id,
    customer_name,
    segment,
    tier,
    city
from {{ ref('stg_customers') }}
