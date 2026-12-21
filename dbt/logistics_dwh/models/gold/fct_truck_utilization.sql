-- Utilisasi armada per truk per hari, dari telemetri GPS (Spark telemetry_daily).
-- Sengaja TIDAK di-join ke fct_shipment per truk-hari: generator telemetri (1 rute tetap per truk)
-- dan generator shipment (truk acak) belum konsisten, jadi angka seperti revenue per km akan menyesatkan.
-- Lihat "Utang data" di docs/PROJECT_PLAN.md.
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
    case when t.trip_hours > 0 then round(t.moving_hours / t.trip_hours, 4) end as moving_share_of_trip
from {{ ref('stg_truck_daily') }} as t
left join {{ ref('dim_truck') }} as d
    on t.truck_id = d.truck_id
