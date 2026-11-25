-- SCD Type 2: one row per config version of each spot symbol.
-- stg_exchange_info is already a change log (a row is only staged when row_hash changes),
-- so each version is valid from its observed_at until the next version's observed_at.
-- Built with LEAD() instead of a dbt snapshot: it rebuilds the full history from staging
-- every run, so dropping the table never loses history.

with versions as (
    select
        *,
        row_number() over (partition by market, symbol order by observed_at)   as version_number,
        lead(observed_at) over (partition by market, symbol order by observed_at) as next_observed_at
    from {{ ref('stg_exchange_info') }}
)

select
    {{ surrogate_key(['market', 'symbol', 'observed_at']) }}   as instrument_config_key,
    {{ surrogate_key(['market', 'symbol']) }}                  as instrument_key,
    market,
    symbol,
    version_number,
    -- The first known version also covers everything before we started watching,
    -- so backfilled candles from 2017 still find a config.
    case when version_number = 1
         then cast('1900-01-01 00:00:00' as {{ dbt.type_timestamp() }})
         else observed_at
    end                                                        as valid_from,
    next_observed_at                                           as valid_to,
    next_observed_at is null                                   as is_current,
    observed_at,
    status,
    tick_size,
    step_size,
    min_notional,
    base_asset_precision,
    quote_asset_precision,
    is_spot_trading_allowed,
    is_margin_trading_allowed,
    order_types,
    row_hash
from versions
