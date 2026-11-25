-- Is each coin trending, and how far is it from its peak? One row per spot instrument and day.

with daily as (
    select instrument_key, symbol, trade_date, close_price, high_price, low_price
    from {{ ref('mart_daily_returns') }}
),

rolling as (
    select
        *,
        case when count(close_price) over last_7 = 7 then avg(close_price) over last_7 end       as sma_7,
        case when count(close_price) over last_30 = 30 then avg(close_price) over last_30 end    as sma_30,
        case when count(close_price) over last_200 = 200 then avg(close_price) over last_200 end as sma_200,
        case when count(close_price) over last_30 = 30 then max(high_price) over last_30 end     as high_30d,
        case when count(close_price) over last_30 = 30 then min(low_price) over last_30 end      as low_30d,
        max(close_price) over all_time                                                           as running_peak_close
    from daily
    window
        last_7 as (partition by instrument_key order by trade_date rows between 6 preceding and current row),
        last_30 as (partition by instrument_key order by trade_date rows between 29 preceding and current row),
        last_200 as (partition by instrument_key order by trade_date rows between 199 preceding and current row),
        all_time as (partition by instrument_key order by trade_date rows between unbounded preceding and current row)
)

select
    instrument_key,
    symbol,
    trade_date,
    close_price,
    sma_7,
    sma_30,
    sma_200,
    -- Classic long-term trend filter: above the 200-day average = uptrend
    case when sma_200 is not null then close_price > sma_200 end    as is_above_sma_200,
    high_30d,
    low_30d,
    running_peak_close,
    -- 0 at a new all-time high (within our history), -0.5 = half off the peak
    close_price / running_peak_close - 1                            as drawdown_from_peak
from rolling
