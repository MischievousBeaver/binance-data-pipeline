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
from (
    -- Athena (Trino) has no QUALIFY, so number the copies in a subquery
    select
        source.*,
        row_number() over (partition by market, symbol, funding_time, rate_type order by staged_at desc) as copy_number
    from source
) numbered
where copy_number = 1
