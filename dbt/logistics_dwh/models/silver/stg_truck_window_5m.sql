-- 1 baris per truk per window 5 menit dari stream. File sink Spark exactly-once dan loader melewati file yang
-- sudah dimuat, jadi dobel seharusnya tidak ada; dedupe tetap dipasang sebagai pengaman (bronze append-only).
with ranked as (
    select
        *,
        row_number() over (partition by truck_id, window_start order by _loaded_at desc) as rn
    from {{ source('bronze', 'raw_truck_window_5m') }}
)

select
    truck_id,
    {{ to_ts('window_start') }}     as window_start,
    {{ to_ts('window_end') }}       as window_end,
    {{ to_date('dt') }}             as window_date,
    cast({{ clean_text('pings') }} as {{ dbt.type_int() }})        as pings,
    cast({{ clean_text('moving_pings') }} as {{ dbt.type_int() }}) as moving_pings,
    {{ to_num('km') }}              as km,
    {{ to_num('avg_speed_kmh') }}   as avg_speed_kmh,
    {{ to_num('max_speed_kmh') }}   as max_speed_kmh,
    {{ to_num('last_lat') }}        as last_lat,
    {{ to_num('last_lon') }}        as last_lon,
    {{ to_ts('last_event_ts') }}    as last_event_ts,
    cast({{ clean_text('max_late_secs') }} as {{ dbt.type_int() }}) as max_late_secs
from ranked
where rn = 1
