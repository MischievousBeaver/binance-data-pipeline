{#- Use the schema (BigQuery dataset) exactly as configured: binance_warehouse, binance_marts.
    dbt's default would glue it to the target's dataset (binance_warehouse_binance_marts). -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}
