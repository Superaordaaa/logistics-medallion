select
    route_id,
    origin_city,
    destination_city,
    {{ dbt.concat(['origin_city', "' - '", 'destination_city']) }} as route_name,
    distance_km,
    standard_toll_cost,
    base_hours
from {{ ref('stg_routes') }}
