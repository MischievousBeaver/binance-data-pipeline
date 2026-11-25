-- Warn when candles are missing inside a series (Binance has real outages, so this warns, not fails).
{{ config(severity='warn') }}

with ordered as (
    select
        instrument_key,
        interval_code,
        open_time,
        lag(open_time) over (partition by instrument_key, interval_code order by open_time) as previous_open_time
    from {{ ref('fact_candle') }}
    where interval_code in ('1m', '30m', '1h', '1d')
)

select o.*, r.interval_minutes
from ordered o
join {{ ref('interval_reference') }} r on r.interval_code = o.interval_code
where o.previous_open_time is not null
  and {{ dbt.datediff('o.previous_open_time', 'o.open_time', 'minute') }} > r.interval_minutes
