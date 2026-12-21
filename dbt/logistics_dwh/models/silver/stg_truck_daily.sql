-- 1 baris per truk per hari. Bronze append-only: rerun DAG telemetry_daily menambah baris lagi
-- untuk tanggal yang sama, jadi ambil load terakhir.
with ranked as (
    select
        *,
        row_number() over (partition by dt, truck_id order by _loaded_at desc) as rn
    from {{ source('bronze', 'raw_truck_daily') }}
)

select
    {{ to_date('dt') }}                as activity_date,
    truck_id,
    {{ to_num('km') }}                 as km,
    {{ to_num('moving_hours') }}       as moving_hours,
    {{ to_num('idle_hours') }}         as idle_hours,
    {{ to_num('trip_hours') }}         as trip_hours,
    {{ to_num('avg_speed_kmh') }}      as avg_speed_kmh,
    {{ to_num('max_speed_kmh') }}      as max_speed_kmh,
    cast({{ clean_text('stops_over_30m') }} as {{ dbt.type_int() }}) as stops_over_30m,
    {{ to_num('long_stop_hours') }}    as long_stop_hours
from ranked
where rn = 1
