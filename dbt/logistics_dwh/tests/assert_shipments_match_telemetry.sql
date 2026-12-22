-- Muatan harus cocok dengan GPS (utang data Fase 5a, lunas 22 Des 2026):
-- 1. truk yang diam seharian tidak boleh membawa shipment
-- 2. muatan per truk-hari tidak boleh melebihi kapasitas truk
-- Hanya truk-hari yang punya telemetri yang dicek (CI cuma membuat telemetri 3 hari).
select activity_date, truck_id, km, shipments, load_kg, capacity_ton
from {{ ref('fct_truck_utilization') }}
where (km = 0 and shipments > 0)
   or load_kg > capacity_ton * 1000
