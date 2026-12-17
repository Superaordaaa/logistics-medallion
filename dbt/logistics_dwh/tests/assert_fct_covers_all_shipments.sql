-- fct_shipment harus memuat semua shipment di silver.
-- Menangkap partisi BigQuery yang expire diam-diam (ADR-0007) dan incremental yang melewatkan baris.
with fct as (
    select count(*) as n from {{ ref('fct_shipment') }}
),

stg as (
    select count(*) as n from {{ ref('stg_shipments') }}
)

select fct.n as fct_shipments, stg.n as stg_shipments
from fct cross join stg
where fct.n <> stg.n
