-- Sidik jari isi gold (tanpa kolom metadata load).
-- Re-run batch yang sama harus menghasilkan output identik.
select 'fct_shipment' as tbl, count(*) as n,
       md5(string_agg(concat_ws('|', shipment_id, status, order_date, delivered_at,
                                revenue, total_cost, direct_margin, transit_hours),
                      ',' order by shipment_id)) as fp
from gold.fct_shipment
union all
select 'mart_direct_margin_daily', count(*),
       md5(string_agg(m::text, ',' order by m::text))
from gold.mart_direct_margin_daily m
union all
select 'dim_customer', count(*),
       md5(string_agg(c::text, ',' order by c::text))
from gold.dim_customer c
union all
select 'dim_customer_history', count(*),
       md5(string_agg(h::text, ',' order by h::text))
from gold.dim_customer_history h
union all
select 'dim_date', count(*),
       md5(string_agg(d::text, ',' order by d::text))
from gold.dim_date d
union all
select 'fct_truck_utilization', count(*),
       md5(string_agg(u::text, ',' order by u::text))
from gold.fct_truck_utilization u
order by tbl;  -- union all tanpa order by = urutan acak, bikin diff di CI flaky
