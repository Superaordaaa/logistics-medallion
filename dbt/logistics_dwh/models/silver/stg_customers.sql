with ranked as (
    select
        *,
        row_number() over (partition by customer_id order by _batch_date desc, _loaded_at desc) as rn
    from {{ source('bronze', 'raw_customers') }}
)

select
    customer_id,
    {{ clean_text('customer_name') }}  as customer_name,
    {{ clean_text('segment') }}        as segment,
    upper(trim(tier))                  as tier,
    {{ initcap_city('city') }}         as city,
    {{ to_ts('updated_at') }}          as updated_at
from ranked
where rn = 1
