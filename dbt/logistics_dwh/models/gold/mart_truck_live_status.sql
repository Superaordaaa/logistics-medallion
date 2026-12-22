-- Status terakhir tiap truk dari window stream 5 menit: posisi terakhir, berhenti lama, dan SLA muatan hari itu.
--   MOVING       window terakhir ada ping mesin hidup
--   ARRIVED      diam di titik kota ujung rute (<= 0,02 derajat lat & lon, ±2 km; seed city_coords)
--   STOPPED      berhenti < 30 menit di tengah jalan
--   STOPPED_LONG berhenti >= 30 menit di tengah jalan (kandidat alert)
--   PARKED       belum jalan sama sekali di hari window terakhir
-- Presisi lama berhenti = 1 window (5 menit): acuannya akhir window jalan terakhir.
-- Sampai/tidak dibaca dari POSISI, bukan dari km yang dijumlah per window: stream bisa mulai setelah truk berangkat,
-- jadi km dari window tidak mencakup seluruh perjalanan.
--
-- sla_status (shipment hari itu dari fct_shipment, target dari seed route_sla):
--   NO_LOAD   tidak membawa shipment hari ini (libur / arah pulang kosong)
--   ARRIVED   sudah di kota tujuan; is_late di fct_shipment yang menentukan telat atau tidak
--   LATE      batas SLA sudah lewat tapi belum sampai
--   AT_RISK   ETA melewati batas SLA. Sisa km = jarak rute x sisa garis lurus ke tujuan / garis lurus asal-tujuan,
--             kecepatan 60 km/jam (rata-rata truk)
--   ON_TRACK  selain itu
with w as (
    select * from {{ ref('stg_truck_window_5m') }}
),

ranked as (
    select
        w.*,
        row_number() over (partition by truck_id order by window_start desc) as rn
    from w
),

latest as (
    select * from ranked where rn = 1
),

last_moving as (
    select w.truck_id, max(w.window_end) as last_moving_window_end
    from w
    inner join latest as l
        on w.truck_id = l.truck_id and w.window_date = l.window_date
    where w.moving_pings > 0
    group by w.truck_id
),

-- muatan hari ini: semua shipment satu truk-hari punya rute & jam angkut yang sama (generator mengikuti GPS)
load_today as (
    select
        f.truck_id,
        f.route_id,
        -- BigQuery: pickup_at DATETIME, waktu stream TIMESTAMP → samakan tipenya
        cast(min(f.pickup_at) as {{ dbt.type_timestamp() }}) as pickup_at,
        min(f.sla_hours)  as sla_hours,
        count(*)          as shipments
    from {{ ref('fct_shipment') }} as f
    inner join latest as l
        on f.truck_id = l.truck_id and cast(f.pickup_at as date) = l.window_date
    where f.status != 'CANCELLED'
    group by f.truck_id, f.route_id
),

-- rute tetap truk (generator: 1 rute per truk), dari shipment terakhirnya; dipakai juga saat pulang kosong
home_route as (
    select truck_id, max(route_id) as route_id
    from {{ ref('fct_shipment') }}
    group by truck_id
),

as_of as (
    select max(last_event_ts) as as_of_ts from w
),

base as (
    select
        l.*,
        m.last_moving_window_end,
        r.distance_km,
        t.route_id,
        t.pickup_at,
        t.shipments,
        -- dbt.dateadd di BigQuery selalu menghasilkan DATETIME → cast lagi ke timestamp
        cast({{ dbt.dateadd('minute', 'cast(t.sla_hours * 60 as ' ~ dbt.type_int() ~ ')', 't.pickup_at') }}
            as {{ dbt.type_timestamp() }})                    as sla_due_at,
        a.as_of_ts,
        -- muatan selalu arah berangkat → tujuan = kota tujuan rute
        abs(l.last_lat - cd.lat) + abs(l.last_lon - cd.lon)   as dist_to_dest,
        abs(co.lat - cd.lat) + abs(co.lon - cd.lon)           as dist_route,
        case
            when abs(l.last_lat - cd.lat) <= 0.02 and abs(l.last_lon - cd.lon) <= 0.02 then 1
            when t.route_id is null and abs(l.last_lat - co.lat) <= 0.02 and abs(l.last_lon - co.lon) <= 0.02
                and m.last_moving_window_end is not null then 1    -- pulang kosong, sudah di kota asal rute
            else 0
        end                                                   as is_arrived
    from latest as l
    left join last_moving as m on l.truck_id = m.truck_id
    left join load_today as t on l.truck_id = t.truck_id
    left join home_route as h on l.truck_id = h.truck_id
    left join {{ ref('dim_route') }} as r
        on r.route_id = coalesce(t.route_id, h.route_id)
    left join {{ ref('city_coords') }} as co on r.origin_city = co.city
    left join {{ ref('city_coords') }} as cd on r.destination_city = cd.city
    cross join as_of as a
)

select
    truck_id,
    last_event_ts,
    last_lat,
    last_lon,
    window_start                                    as last_window_start,
    last_moving_window_end,
    case
        when moving_pings > 0 then 0
        when last_moving_window_end is null then null
        else {{ dbt.datediff('last_moving_window_end', 'window_end', 'minute') }}
    end                                             as stopped_minutes,
    case
        when moving_pings > 0 then 'MOVING'
        when last_moving_window_end is null then 'PARKED'
        when is_arrived = 1 then 'ARRIVED'
        when {{ dbt.datediff('last_moving_window_end', 'window_end', 'minute') }} >= 30 then 'STOPPED_LONG'
        else 'STOPPED'
    end                                             as status,
    route_id,
    coalesce(shipments, 0)                          as shipments,
    pickup_at,
    sla_due_at,
    case
        when shipments is null then 'NO_LOAD'
        when is_arrived = 1 then 'ARRIVED'
        when as_of_ts > sla_due_at then 'LATE'
        when cast({{ dbt.dateadd('minute', 'cast(distance_km * dist_to_dest / dist_route as ' ~ dbt.type_int() ~ ')',
                                 'as_of_ts') }} as {{ dbt.type_timestamp() }})
            > sla_due_at then 'AT_RISK'   -- km / 60 km/jam x 60 = menit
        else 'ON_TRACK'
    end                                             as sla_status,
    {{ dbt.datediff('last_event_ts', 'as_of_ts', 'minute') }} as data_lag_minutes  -- truk yang sinyalnya tertinggal
from base
