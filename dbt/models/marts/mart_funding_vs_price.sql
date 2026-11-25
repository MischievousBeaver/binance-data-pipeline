-- Are futures traders crowded long or short, and what did spot do that day?
-- Positive funding = longs pay shorts (crowded long). Negative = shorts pay longs.
-- One row per futures instrument and day, joined to its spot twin.

with funding_daily as (
    select
        f.instrument_key                                            as futures_instrument_key,
        i.symbol                                                    as futures_symbol,
        i.spot_instrument_key,
        cast(f.funding_time as date)                                as trade_date,
        count(*)                                                    as funding_events,
        sum(cast(f.funding_rate as {{ dbt.type_float() }}))         as funding_rate_daily,
        avg(cast(f.funding_rate as {{ dbt.type_float() }}))         as funding_rate_avg_8h,
        -- per unit of the coin: 1000SHIBUSDT quotes 1000 SHIB per contract
        avg(cast(f.mark_price as {{ dbt.type_float() }})) / max(i.contract_multiplier) as mark_price_per_unit
    from {{ ref('fact_funding') }} f
    join {{ ref('dim_instrument') }} i on i.instrument_key = f.instrument_key
    group by f.instrument_key, i.symbol, i.spot_instrument_key, cast(f.funding_time as date)
)

select
    d.futures_instrument_key,
    d.futures_symbol,
    r.symbol                                                        as spot_symbol,
    d.trade_date,
    d.funding_events,
    d.funding_rate_daily,
    d.funding_rate_avg_8h,
    -- Three funding events a day, every day of the year
    d.funding_rate_avg_8h * 3 * {{ var('annualization_days') }}     as funding_rate_annualized,
    case
        when abs(d.funding_rate_avg_8h) >= {{ var('extreme_funding_rate') }} and d.funding_rate_avg_8h > 0 then 'extreme_long'
        when abs(d.funding_rate_avg_8h) >= {{ var('extreme_funding_rate') }} then 'extreme_short'
        when d.funding_rate_avg_8h > 0 then 'longs_pay'
        when d.funding_rate_avg_8h < 0 then 'shorts_pay'
        else 'neutral'
    end                                                             as funding_regime,
    d.mark_price_per_unit,
    r.close_price                                                   as spot_close_price,
    r.simple_return                                                 as spot_simple_return
from funding_daily d
left join {{ ref('mart_daily_returns') }} r
    on r.instrument_key = d.spot_instrument_key
   and r.trade_date = d.trade_date
