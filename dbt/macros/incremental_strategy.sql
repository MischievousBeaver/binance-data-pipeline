{#- BigQuery and Athena (Iceberg tables) merge on unique_key. DuckDB (local tests) does delete+insert. -#}
{% macro incremental_strategy() -%}
    {{ return('merge' if target.type in ('bigquery', 'athena') else 'delete+insert') }}
{%- endmacro %}

{#- Rows staged after the newest row already in this model. Old candles from a backfill
    arrive with a NEW staged_at, so filtering on staged_at (not open_time) still picks them up. -#}
{% macro new_rows_only(column='staged_at') -%}
    {%- if is_incremental() -%}
    where {{ column }} > (select coalesce(max({{ column }}), cast('1900-01-01 00:00:00' as {{ dbt.type_timestamp() }})) from {{ this }})
    {%- endif -%}
{%- endmacro %}

{#- Athena's Iceberg tables store timestamps with microsecond precision only, while the
    Parquet staging tables read as milliseconds. Cast on the way into an Iceberg table. -#}
{% macro iceberg_ts(column) -%}
    {%- if target.type == 'athena' -%}cast({{ column }} as timestamp(6)){%- else -%}{{ column }}{%- endif -%}
{%- endmacro %}

{#- Adapter-specific table config for the incremental facts, in one place. -#}
{% macro fact_table_config(time_column, cluster) -%}
    {%- if target.type == 'athena' -%}
        {{ return({'table_type': 'iceberg', 'partitioned_by': ['month(' ~ time_column ~ ')'], 'format': 'parquet'}) }}
    {%- elif target.type == 'bigquery' -%}
        {{ return({'partition_by': {'field': time_column, 'data_type': 'timestamp', 'granularity': 'month'}, 'cluster_by': cluster}) }}
    {%- else -%}
        {{ return({}) }}
    {%- endif -%}
{%- endmacro %}
