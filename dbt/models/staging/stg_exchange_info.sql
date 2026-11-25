-- One row per config version (symbol + observed_at). Keep the latest staged copy.
with source as (
    select * from {{ source('binance_staging', 'exchange_info') }}
)

select
    market,
    symbol,
    observed_at,
    status,
    base_asset,
    quote_asset,
    base_asset_precision,
    quote_asset_precision,
    order_types,
    is_spot_trading_allowed,
    is_margin_trading_allowed,
    tick_size,
    step_size,
    min_notional,
    row_hash,
    run_id,
    staged_at
from source
qualify row_number() over (
    partition by market, symbol, observed_at
    order by staged_at desc
) = 1
