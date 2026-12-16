with ranked as (
    select
        *,
        row_number() over (partition by truck_id order by _batch_date desc, _loaded_at desc) as rn
    from {{ source('bronze', 'raw_trucks') }}
)

select
    truck_id,
    {{ clean_text('plate_no') }}     as plate_no,
    {{ clean_text('truck_type') }}   as truck_type,
    {{ to_num('capacity_ton') }}     as capacity_ton,
    cast({{ clean_text('year_built') }} as {{ dbt.type_int() }}) as year_built,
    {{ to_ts('updated_at') }}        as updated_at
from ranked
where rn = 1
