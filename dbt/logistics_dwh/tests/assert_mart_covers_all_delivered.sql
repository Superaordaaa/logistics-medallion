-- Join point-in-time ke dim_customer_history tidak boleh menghilangkan atau menggandakan shipment
with mart as (
    select sum(shipments) as n from {{ ref('mart_direct_margin_daily') }}
),

fct as (
    select count(*) as n from {{ ref('fct_shipment') }} where status = 'DELIVERED'
)

select mart.n as mart_shipments, fct.n as fct_delivered
from mart cross join fct
where mart.n <> fct.n
