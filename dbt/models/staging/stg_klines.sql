-- One row per candle. The export is at-least-once, so keep the latest staged copy.
with source as (
    select * from {{ source('binance_staging', 'klines') }}
)

select
    market,
    symbol,
    {{ adapter.quote('interval') }}                 as interval_code,   -- "interval" is a reserved word in BigQuery
    open_time,
    close_time,
    open                     as open_price,
    high                     as high_price,
    low                      as low_price,
    close                    as close_price,
    volume                                          as base_volume,
    quote_volume,
    trade_count,
    taker_buy_base_volume,
    taker_buy_quote_volume,
    run_id,
    staged_at
from (
    -- Athena (Trino) has no QUALIFY, so number the copies in a subquery
    select
        source.*,
        row_number() over (partition by market, symbol, {{ adapter.quote('interval') }}, open_time order by staged_at desc) as copy_number
    from source
) numbered
where copy_number = 1
