select
    truck_id,
    plate_no,
    truck_type,
    capacity_ton,
    year_built
from {{ ref('stg_trucks') }}
