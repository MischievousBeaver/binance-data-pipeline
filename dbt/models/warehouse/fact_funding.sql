-- One row per futures instrument and funding event. Incremental, merged on funding_key.
{{
    config(
        materialized='incremental',
        unique_key='funding_key',
        incremental_strategy=incremental_strategy(),
        partition_by={'field': 'funding_time', 'data_type': 'timestamp', 'granularity': 'month'} if target.type == 'bigquery' else none,
        cluster_by=['instrument_key'] if target.type == 'bigquery' else none,
        on_schema_change='append_new_columns'
    )
}}

with funding as (
    select * from {{ ref('stg_funding_rates') }}
    {{ new_rows_only('staged_at') }}
)

select
    {{ surrogate_key(['i.instrument_key', 'f.funding_time', 'f.rate_type']) }} as funding_key,
    i.instrument_key,
    f.funding_time,
    f.rate_type,
    f.funding_rate,
    f.mark_price,                       -- per contract; 1000SHIBUSDT = 1000 SHIB
    f.run_id,
    f.staged_at
from funding f
join {{ ref('dim_instrument') }} i
    on i.market = f.market and i.symbol = f.symbol
