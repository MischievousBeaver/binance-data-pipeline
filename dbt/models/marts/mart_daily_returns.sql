-- How did each coin move each day? One row per spot instrument and trading day (UTC).
-- Built from closed 1d candles only, so today never shows a half-finished day.

with daily as (
    select
        f.instrument_key,
        i.symbol,
        cast(f.open_time as date)                                   as trade_date,
        cast(f.open_price as {{ dbt.type_float() }})                as open_price,
        cast(f.high_price as {{ dbt.type_float() }})                as high_price,
        cast(f.low_price as {{ dbt.type_float() }})                 as low_price,
        cast(f.close_price as {{ dbt.type_float() }})               as close_price,
        cast(f.quote_volume as {{ dbt.type_float() }})              as quote_volume,
        cast(f.taker_buy_quote_volume as {{ dbt.type_float() }})    as taker_buy_quote_volume,
        f.trade_count
    from {{ ref('fact_candle') }} f
    join {{ ref('dim_instrument') }} i on i.instrument_key = f.instrument_key
    where f.interval_code = '1d'
      and i.market = 'spot'
),

with_previous as (
    select
        *,
        lag(close_price) over by_day                                as previous_close,
        lag(trade_date) over by_day                                 as previous_date
    from daily
    window by_day as (partition by instrument_key order by trade_date)
)

select
    instrument_key,
    symbol,
    trade_date,
    open_price,
    high_price,
    low_price,
    close_price,
    previous_close,
    -- Only compare with YESTERDAY. After a missing day, a "daily" return would span two days.
    case when {{ dbt.datediff('previous_date', 'trade_date', 'day') }} = 1
         then close_price / previous_close - 1 end                  as simple_return,
    case when {{ dbt.datediff('previous_date', 'trade_date', 'day') }} = 1
         then ln(close_price / previous_close) end                  as log_return,
    (high_price - low_price) / nullif(open_price, 0)                as range_pct,
    -- Share of volume where the buyer crossed the spread. Above 0.5 = aggressive buying.
    taker_buy_quote_volume / nullif(quote_volume, 0)                as buy_pressure,
    quote_volume                                                    as quote_volume_usdt,
    trade_count
from with_previous
