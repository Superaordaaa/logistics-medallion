-- Grain fct_truck_utilization: tepat 1 baris per truk per hari (dedupe silver bekerja).
select activity_date, truck_id, count(*) as n
from {{ ref('fct_truck_utilization') }}
group by activity_date, truck_id
having count(*) > 1
