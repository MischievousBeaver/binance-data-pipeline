-- One row per funding event. Keep the latest staged copy.
with source as (
    select * from {{ source('binance_staging', 'funding_rates') }}
)

select
    market,
    symbol,
    funding_time,
    funding_rate,
    mark_price,
    rate_type,
    run_id,
    staged_at
from source
qualify row_number() over (
    partition by market, symbol, funding_time, rate_type
    order by staged_at desc
) = 1
