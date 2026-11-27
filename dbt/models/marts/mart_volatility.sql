-- How risky is each coin right now? One row per spot instrument and day.
-- Rolling metrics stay NULL until their window is full: no "30d volatility" from 5 days of data.

{% set ann = var('annualization_days') %}
{%- set last_7 = 'over (partition by instrument_key order by trade_date rows between 6 preceding and current row)' -%}
{%- set last_30 = 'over (partition by instrument_key order by trade_date rows between 29 preceding and current row)' -%}

with daily as (
    select instrument_key, symbol, trade_date, log_return
    from {{ ref('mart_daily_returns') }}
),

btc as (
    select trade_date, log_return as btc_log_return
    from {{ ref('mart_daily_returns') }}
    where symbol = 'BTCUSDT'
),

hourly as (
    select
        f.instrument_key,
        cast(f.open_time as date)                                           as trade_date,
        cast(f.close_price as {{ dbt.type_float() }})                       as close_price,
        lag(cast(f.close_price as {{ dbt.type_float() }})) over (partition by f.instrument_key order by f.open_time)
                                                                            as previous_close,
        {{ dbt.datediff('lag(f.open_time) over (partition by f.instrument_key order by f.open_time)', 'f.open_time', 'hour') }}
                                                                            as hours_since_previous
    from {{ ref('fact_candle') }} f
    where f.interval_code = '1h'
),

intraday as (
    -- Realised volatility: sqrt of the sum of squared hourly log returns, from a full day of 24
    select
        instrument_key,
        trade_date,
        sqrt(sum(ln(close_price / previous_close) * ln(close_price / previous_close))) * sqrt({{ ann }})
                                                                            as intraday_realized_vol_ann
    from hourly
    where previous_close is not null and hours_since_previous = 1
    group by instrument_key, trade_date
    having count(*) = 24
),

joined as (
    select d.*, b.btc_log_return, i.intraday_realized_vol_ann
    from daily d
    left join btc b on b.trade_date = d.trade_date
    left join intraday i on i.instrument_key = d.instrument_key and i.trade_date = d.trade_date
)

select
    instrument_key,
    symbol,
    trade_date,
    log_return,
    case when count(log_return) {{ last_7 }} = 7
         then stddev_samp(log_return) {{ last_7 }} * sqrt({{ ann }}) end     as volatility_7d_ann,
    case when count(log_return) {{ last_30 }} = 30
         then stddev_samp(log_return) {{ last_30 }} * sqrt({{ ann }}) end    as volatility_30d_ann,
    -- How closely the coin moves with BTC over 30 days (1 = in lockstep, 0 = unrelated)
    case when count(case when log_return is not null and btc_log_return is not null then 1 end) {{ last_30 }} = 30
         then corr(log_return, btc_log_return) {{ last_30 }} end             as correlation_btc_30d,
    intraday_realized_vol_ann
from joined
