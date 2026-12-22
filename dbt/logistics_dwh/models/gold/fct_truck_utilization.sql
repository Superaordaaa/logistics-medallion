-- Utilisasi armada per truk per hari: telemetri GPS (Spark telemetry_daily) + muatan dari fct_shipment.
-- Sejak generator shipment mengikuti telemetri, shipment hanya ada di perjalanan berangkat dan tanggal
-- angkutnya (pickup_at) = tanggal perjalanan di GPS. Arah pulang jalan kosong → empty_km.
with loads as (
    select
        truck_id,
        cast(pickup_at as date)  as activity_date,
        count(*)                 as shipments,
        sum(weight_kg)           as load_kg,
        sum(revenue)             as revenue,
        sum(direct_margin)       as direct_margin
    from {{ ref('fct_shipment') }}
    where status != 'CANCELLED'
    group by 1, 2
)

select
    t.activity_date,
    t.truck_id,
    d.truck_type,
    d.capacity_ton,
    t.km,
    t.moving_hours,
    t.idle_hours,
    t.trip_hours,
    t.stops_over_30m,
    t.long_stop_hours,
    t.avg_speed_kmh,
    t.max_speed_kmh,
    case when t.km > 0 then 1 else 0 end   as is_active_day,
    -- Rasio dibulatkan 4 digit (= presisi input dari Spark). Tanpa round, Postgres menyimpan 20 desimal dan
    -- BigQuery NUMERIC 9 desimal, jadi rekonsiliasi gold beda di hampir semua baris.
    round(t.moving_hours / 24.0, 4)         as utilization_ratio,  -- porsi jam sehari truk benar-benar bergerak
    case when t.trip_hours > 0 then round(t.moving_hours / t.trip_hours, 4) end as moving_share_of_trip,
    coalesce(l.shipments, 0)                as shipments,
    coalesce(l.load_kg, 0)                  as load_kg,
    round(coalesce(l.load_kg, 0) / (d.capacity_ton * 1000.0), 4) as load_factor,
    case when t.km > 0 and l.shipments is null then t.km else 0 end as empty_km,
    coalesce(l.revenue, 0)                  as revenue,
    coalesce(l.direct_margin, 0)            as direct_margin
from {{ ref('stg_truck_daily') }} as t
left join {{ ref('dim_truck') }} as d
    on t.truck_id = d.truck_id
left join loads as l
    on t.truck_id = l.truck_id
    and t.activity_date = l.activity_date
