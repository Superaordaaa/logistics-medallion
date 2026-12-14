-- Tiap customer harus punya tepat satu versi aktif di dim_customer_history
select customer_id, count(*) as n_current
from {{ ref('dim_customer_history') }}
where is_current
group by customer_id
having count(*) <> 1
