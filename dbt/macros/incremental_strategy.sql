{#- BigQuery merges on unique_key. DuckDB (used for local tests) does delete+insert. -#}
{% macro incremental_strategy() -%}
    {{ return('merge' if target.type == 'bigquery' else 'delete+insert') }}
{%- endmacro %}

{#- Rows staged after the newest row already in this model. Old candles from a backfill
    arrive with a NEW staged_at, so filtering on staged_at (not open_time) still picks them up. -#}
{% macro new_rows_only(column='staged_at') -%}
    {%- if is_incremental() -%}
    where {{ column }} > (select coalesce(max({{ column }}), cast('1900-01-01 00:00:00' as {{ dbt.type_timestamp() }})) from {{ this }})
    {%- endif -%}
{%- endmacro %}
