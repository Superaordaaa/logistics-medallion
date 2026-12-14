-- 1 baris per customer per batch: atribut yang dikirim source hari itu.
-- Bahan riwayat SCD2 (dim_customer_history); dibangun ulang penuh dari bronze.
with ranked as (
    select
        *,
        row_number() over (
            partition by customer_id, _batch_date
            order by _loaded_at desc
        ) as rn
    from {{ source('bronze', 'raw_customers') }}
)

select
    customer_id,
    {{ to_date('_batch_date') }}       as batch_date,
    {{ clean_text('customer_name') }}  as customer_name,
    {{ clean_text('segment') }}        as segment,
    upper(trim(tier))                  as tier,
    {{ initcap_city('city') }}         as city
from ranked
where rn = 1
