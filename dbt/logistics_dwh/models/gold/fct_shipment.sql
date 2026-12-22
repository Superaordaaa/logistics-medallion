{#
  Incremental: ambil baris silver yang ke-load di batch terbaru, upsert by shipment_id.
  - Postgres  : delete+insert
  - BigQuery  : sandbox menolak DML (merge), jadi default-nya dibangun ulang penuh (CTAS).
      Di project dengan billing: dbt build --vars '{fct_materialization: incremental}'
#}
{{ config(
    materialized=var('fct_materialization', 'table' if target.type == 'bigquery' else 'incremental'),
    unique_key='shipment_id',
    on_schema_change='append_new_columns'
) }}
{#
  Contract + incremental wajib on_schema_change selain 'ignore'. 'fail' tidak dipakai: dbt menganggap
  numeric(28,6) di tabel sementara beda dengan numeric di tabel contract, jadi tiap run incremental gagal.
  Tipe & nama kolom tetap dijaga contract sebelum query jalan.
#}
{#
  Partition & cluster khusus BigQuery, mati secara default: sandbox menghapus partisi yang tanggalnya > 60 hari,
  jadi order lama hilang tanpa error (ADR-0007). Nyalakan hanya di project dengan billing.
#}
{% if target.type == 'bigquery' and var('bq_partition', false) %}
{{ config(
    partition_by={'field': 'order_date', 'data_type': 'date'},
    cluster_by=['route_id', 'customer_id']
) }}
{% endif %}

select
    s.shipment_id,
    s.order_date,
    s.customer_id,
    s.truck_id,
    s.route_id,
    s.status,
    s.weight_kg,
    s.pickup_at,
    s.delivered_at,
    -- dalam menit lalu dibagi 60, supaya nggak terpotong ke jam bulat
    round(
        cast({{ dbt.datediff('s.pickup_at', 's.delivered_at', 'minute') }} as {{ dbt.type_numeric() }}) / 60, 2  -- noqa: LT05
    ) as transit_hours,
    r.base_hours,
    sla.sla_hours,
    -- telat = sudah sampai dan waktu tempuh melewati target SLA rute (seed route_sla)
    case
        when
            s.status = 'DELIVERED'
            and {{ dbt.datediff('s.pickup_at', 's.delivered_at', 'minute') }} > sla.sla_hours * 60 then 1  -- noqa: LT05
        else 0
    end as is_late,
    s.revenue,
    s.fuel_cost,
    coalesce(s.toll_cost, r.standard_toll_cost) as toll_cost,
    s.driver_cost,
    s.fuel_cost + coalesce(s.toll_cost, r.standard_toll_cost) + s.driver_cost
        as total_cost,
    s.revenue - (s.fuel_cost + coalesce(s.toll_cost, r.standard_toll_cost) + s.driver_cost)
        as direct_margin,
    s._loaded_at
from {{ ref('stg_shipments') }} as s
left join {{ ref('stg_routes') }} as r on s.route_id = r.route_id
left join {{ ref('route_sla') }} as sla on s.route_id = sla.route_id

{% if is_incremental() %}
    where s._loaded_at >= (select max(t._loaded_at) from {{ this }} as t)
{% endif %}
