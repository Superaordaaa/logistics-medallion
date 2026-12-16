-- Ambil versi terakhir tiap shipment (status terbaru), cast tipe, rapikan status.
-- _batch_date ikut di urutan: _loaded_at cuma presisi detik, jadi backfill cepat bisa seri
-- dan pemenangnya beda antara Postgres & BigQuery.
with ranked as (
    select
        *,
        row_number() over (
            partition by shipment_id
            order by status_updated_at desc, _batch_date desc, _loaded_at desc
        ) as rn
    from {{ source('bronze', 'raw_shipments') }}
    where shipment_id is not null
)

select
    shipment_id,
    customer_id,
    truck_id,
    route_id,
    {{ to_date('order_date') }}                as order_date,
    upper(trim(status))                        as status,
    {{ to_num('weight_kg') }}                  as weight_kg,
    {{ to_ts('pickup_at') }}                   as pickup_at,
    {{ to_ts('delivered_at') }}                as delivered_at,
    {{ to_num('revenue') }}                    as revenue,
    {{ to_num('fuel_cost') }}                  as fuel_cost,
    {{ to_num('toll_cost') }}                  as toll_cost,
    {{ to_num('driver_cost') }}                as driver_cost,
    {{ to_ts('status_updated_at') }}           as status_updated_at,
    {{ to_date('_batch_date') }}               as _batch_date,
    {{ to_ts('_loaded_at') }}                  as _loaded_at
from ranked
where rn = 1
