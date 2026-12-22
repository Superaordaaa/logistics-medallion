-- Mart siap dashboard: margin harian per segment customer & rute (shipment DELIVERED saja).
-- Segment & tier diambil point-in-time: versi customer yang berlaku pada order_date.
select
    f.order_date,
    c.segment,
    c.tier,
    r.route_name,
    count(*)                                   as shipments,
    sum(f.weight_kg)                           as total_weight_kg,
    sum(f.revenue)                             as revenue,
    sum(f.total_cost)                          as total_cost,
    sum(f.direct_margin)                       as direct_margin,
    round(sum(f.direct_margin) / nullif(sum(f.revenue), 0), 4) as margin_pct,
    round(cast(avg(f.transit_hours) as {{ dbt.type_numeric() }}), 1) as avg_transit_hours,
    sum(f.is_late)                             as late_shipments  -- target per rute dari seed route_sla
from {{ ref('fct_shipment') }} f
join {{ ref('dim_customer_history') }} c
    on f.customer_id = c.customer_id
    and f.order_date >= c.valid_from
    and (c.valid_to is null or f.order_date < c.valid_to)
join {{ ref('dim_route') }}    r on f.route_id    = r.route_id
where f.status = 'DELIVERED'
group by 1, 2, 3, 4
