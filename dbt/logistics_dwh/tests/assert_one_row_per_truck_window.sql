-- Grain stg_truck_window_5m: tepat 1 baris per truk per window (exactly-once sink + dedupe silver).
select truck_id, window_start, count(*) as n
from {{ ref('stg_truck_window_5m') }}
group by truck_id, window_start
having count(*) > 1
