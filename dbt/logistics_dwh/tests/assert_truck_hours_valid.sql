-- Jam per truk-hari harus masuk akal: tidak negatif, jalan + idle tidak lebih dari 24 jam,
-- hari tanpa jarak tidak punya jam jalan.
select *
from {{ ref('fct_truck_utilization') }}
where km < 0
   or moving_hours < 0
   or idle_hours < 0
   or moving_hours + idle_hours > 24
   or (km = 0 and moving_hours > 0)
