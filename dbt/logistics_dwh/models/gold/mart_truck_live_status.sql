-- Status terakhir tiap truk dari window stream 5 menit: posisi terakhir + apakah sedang berhenti lama.
--   MOVING       window terakhir ada ping mesin hidup
--   STOPPED      berhenti < 30 menit, setelah sempat jalan di hari yang sama
--   STOPPED_LONG berhenti >= 30 menit setelah sempat jalan (kandidat alert)
--   PARKED       belum jalan sama sekali di hari window terakhir
-- Presisi lama berhenti = 1 window (5 menit): acuannya akhir window jalan terakhir.
-- Belum bisa membedakan istirahat di jalan vs sudah sampai tujuan: butuh rute/shipment per truk yang konsisten
-- (utang data, docs/PROJECT_PLAN.md). Jadi STOPPED_LONG di tujuan juga muncul.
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

as_of as (
    select max(last_event_ts) as as_of_ts from w
)

select
    l.truck_id,
    l.last_event_ts,
    l.last_lat,
    l.last_lon,
    l.window_start                                  as last_window_start,
    m.last_moving_window_end,
    case
        when l.moving_pings > 0 then 0
        when m.last_moving_window_end is null then null
        else {{ dbt.datediff('m.last_moving_window_end', 'l.window_end', 'minute') }}
    end                                             as stopped_minutes,
    case
        when l.moving_pings > 0 then 'MOVING'
        when m.last_moving_window_end is null then 'PARKED'
        when {{ dbt.datediff('m.last_moving_window_end', 'l.window_end', 'minute') }} >= 30 then 'STOPPED_LONG'
        else 'STOPPED'
    end                                             as status,
    {{ dbt.datediff('l.last_event_ts', 'a.as_of_ts', 'minute') }} as data_lag_minutes  -- truk yang sinyalnya tertinggal
from latest as l
left join last_moving as m on l.truck_id = m.truck_id
cross join as_of as a
