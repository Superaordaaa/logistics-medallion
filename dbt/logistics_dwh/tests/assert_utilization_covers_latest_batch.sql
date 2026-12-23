-- Utilisasi truk harus sampai tanggal batch shipment terakhir. Kalau dbt jalan sebelum telemetri masuk bronze
-- (23 Des: laptop mati pagi, telemetry_daily dan logistics_medallion menyusul barengan), fct_truck_utilization
-- berhenti sehari di belakang tanpa error apa pun. Freshness 26 jam tidak menangkapnya.
-- Biaya BigQuery: 2 kolom kecil, ditagih minimum 10 MB per tabel (±20 MB per build).
with shipments as (
    select max(cast(_batch_date as date)) as latest_batch
    from {{ source('bronze', 'raw_shipments') }}
),

utilization as (
    select max(activity_date) as latest_activity
    from {{ ref('fct_truck_utilization') }}
)

select s.latest_batch, u.latest_activity
from shipments as s
cross join utilization as u
where u.latest_activity is null or u.latest_activity < s.latest_batch
