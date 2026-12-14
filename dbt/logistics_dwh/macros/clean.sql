{# Helper portable Postgres <-> BigQuery #}

{% macro clean_text(col) -%}
    nullif(trim({{ col }}), '')
{%- endmacro %}

{% macro to_num(col) -%}
    cast(nullif(trim({{ col }}), '') as {{ dbt.type_numeric() }})
{%- endmacro %}

{% macro to_ts(col) -%}
    cast(nullif(trim({{ col }}), '') as {{ dbt.type_timestamp() }})
{%- endmacro %}

{% macro to_date(col) -%}
    cast(nullif(trim({{ col }}), '') as date)
{%- endmacro %}

{% macro initcap_city(col) -%}
    {#- Postgres punya initcap, BigQuery juga punya INITCAP -#}
    initcap(lower(trim({{ col }})))
{%- endmacro %}
