-- Benchmark Fase 5a: agregasi telemetri yang SAMA di Spark SQL, Postgres, dan BigQuery.
-- Versi sederhana dari spark/telemetry_daily.py: dedupe, lalu per truk-hari
--   km           = jumlah selisih odometer yang masuk akal (0 .. 150 km/jam × selisih waktu)
--   moving_hours = jumlah jeda ke ping berikutnya selama mesin hidup
-- Tidak memakai kunci jawaban: ping odometer error ikut membuang 2 selisih di sekitarnya, jadi km sedikit di bawah
-- angka telemetry_daily. Tujuannya membandingkan engine, bukan akurasi.
-- {pings} = nama tabel, EPOCH(x) = detik sejak 1970 (diganti per engine oleh benchmark.sql.render).
with dedup as (
    select
        truck_id, event_ts, dt, speed_kmh, odometer_km, ignition_on,
        row_number() over (partition by truck_id, event_ts order by odometer_km) as rn
    from {pings}
),

w as (
    select
        truck_id, dt, ignition_on, odometer_km, speed_kmh,
        EPOCH(event_ts) as t,
        lag(odometer_km) over (partition by truck_id, dt order by event_ts) as prev_odo,
        lag(EPOCH(event_ts)) over (partition by truck_id, dt order by event_ts) as prev_t,
        lead(EPOCH(event_ts)) over (partition by truck_id, dt order by event_ts) as next_t
    from dedup
    where rn = 1
)

select
    dt,
    truck_id,
    sum(case when odometer_km - prev_odo >= 0
              and odometer_km - prev_odo <= (t - prev_t) * 150 / 3600.0 + 0.001
             then odometer_km - prev_odo else 0 end)            as km,
    sum(case when ignition_on then coalesce(next_t - t, 10) else 0 end) / 3600.0 as moving_hours,
    max(speed_kmh)                                              as max_speed_kmh,
    count(*)                                                    as pings
from w
group by dt, truck_id
