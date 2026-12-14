{#
  SCD Type 2 customer, dibangun dari riwayat bronze (bukan dbt snapshot, lihat ADR-0006).
  Versi baru muncul kalau segment / tier / city berubah dibanding batch sebelumnya.
  valid_to eksklusif: versi berlaku untuk tanggal >= valid_from dan < valid_to.
  Versi pertama dianggap berlaku sejak awal (1900-01-01), karena data sebelum batch pertama tidak ada.
#}
with daily as (
    select
        *,
        {{ dbt.concat(['segment', "'|'", 'tier', "'|'", 'city']) }} as attrs
    from {{ ref('stg_customer_daily') }}
),

flagged as (
    select
        *,
        lag(attrs) over (partition by customer_id order by batch_date) as prev_attrs
    from daily
),

versions as (
    select
        customer_id,
        customer_name,
        segment,
        tier,
        city,
        batch_date as changed_on
    from flagged
    where prev_attrs is null or prev_attrs <> attrs
)

select
    {{ dbt.concat(['customer_id', "'|'", 'cast(changed_on as ' ~ dbt.type_string() ~ ')']) }} as customer_version_id,
    customer_id,
    customer_name,
    segment,
    tier,
    city,
    case
        when row_number() over (partition by customer_id order by changed_on) = 1
            then cast('1900-01-01' as date)
        else changed_on
    end as valid_from,
    lead(changed_on) over (partition by customer_id order by changed_on) as valid_to,
    case
        when lead(changed_on) over (partition by customer_id order by changed_on) is null then true
        else false
    end as is_current
from versions
