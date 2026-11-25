-- One row per instrument, interval and open_time. Incremental: each run only processes
-- rows staged since the last run, then merges on candle_key.
{{
    config(
        materialized='incremental',
        unique_key='candle_key',
        incremental_strategy=incremental_strategy(),
        partition_by={'field': 'open_time', 'data_type': 'timestamp', 'granularity': 'month'} if target.type == 'bigquery' else none,
        cluster_by=['instrument_key', 'interval_code'] if target.type == 'bigquery' else none,
        on_schema_change='append_new_columns'
    )
}}

with candles as (
    select * from {{ ref('stg_klines') }}
    {{ new_rows_only('staged_at') }}
)

select
    {{ surrogate_key(['i.instrument_key', 'c.interval_code', 'c.open_time']) }} as candle_key,
    i.instrument_key,
    cfg.instrument_config_key,          -- the config valid WHEN the candle opened, not today's
    c.interval_code,
    c.open_time,
    c.close_time,
    c.open_price,
    c.high_price,
    c.low_price,
    c.close_price,
    c.base_volume,
    c.quote_volume,
    c.trade_count,
    c.taker_buy_base_volume,
    c.taker_buy_quote_volume,
    c.run_id,
    c.staged_at
from candles c
join {{ ref('dim_instrument') }} i
    on i.market = c.market and i.symbol = c.symbol
left join {{ ref('dim_instrument_config') }} cfg
    on cfg.instrument_key = i.instrument_key
   and c.open_time >= cfg.valid_from
   and (cfg.valid_to is null or c.open_time < cfg.valid_to)
