with ranked as (
    select
        *,
        row_number() over (partition by route_id order by _batch_date desc, _loaded_at desc) as rn
    from {{ source('bronze', 'raw_routes') }}
)

select
    route_id,
    {{ initcap_city('origin_city') }}       as origin_city,
    {{ initcap_city('destination_city') }}  as destination_city,
    {{ to_num('distance_km') }}             as distance_km,
    {{ to_num('toll_cost') }}               as standard_toll_cost,
    {{ to_num('base_hours') }}              as base_hours,
    {{ to_ts('updated_at') }}               as updated_at
from ranked
where rn = 1
