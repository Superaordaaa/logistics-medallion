-- Kalender harian, rentang dari var dim_date_start (inklusif) s.d. dim_date_end (eksklusif).
-- Hari dalam minggu dihitung dari Senin acuan supaya sama di Postgres & BigQuery (ISO: 1 = Senin).
with spine as (
    {{ dbt.date_spine(
        'day',
        "cast('" ~ var('dim_date_start') ~ "' as date)",
        "cast('" ~ var('dim_date_end') ~ "' as date)"
    ) }}
),

days as (
    select cast(date_day as date) as date_day
    from spine
),

base as (
    select
        date_day,
        mod({{ dbt.datediff("cast('2024-01-01' as date)", 'date_day', 'day') }}, 7) + 1 as iso_day_of_week
    from days
)

select
    date_day,
    cast(extract(year from date_day) as {{ dbt.type_int() }})     as year,
    cast(extract(quarter from date_day) as {{ dbt.type_int() }})  as quarter,
    cast(extract(month from date_day) as {{ dbt.type_int() }})    as month,
    cast(extract(day from date_day) as {{ dbt.type_int() }})      as day_of_month,
    iso_day_of_week,
    case iso_day_of_week
        when 1 then 'Mon' when 2 then 'Tue' when 3 then 'Wed' when 4 then 'Thu'
        when 5 then 'Fri' when 6 then 'Sat' else 'Sun'
    end                                                           as day_name,
    iso_day_of_week >= 6                                          as is_weekend,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date)       as month_start
from base
