-- One row per tradable instrument (market + symbol), spot and futures.
-- Futures rows point at their spot twin, so funding can be compared with spot prices.

with seen as (
    select market, symbol, min(open_time) as first_seen_at
    from {{ ref('stg_klines') }} group by market, symbol
    union all
    select market, symbol, min(funding_time)
    from {{ ref('stg_funding_rates') }} group by market, symbol
    union all
    select market, symbol, min(observed_at)
    from {{ ref('stg_exchange_info') }} group by market, symbol
),

instruments as (
    select market, symbol, min(first_seen_at) as first_seen_at
    from seen
    group by market, symbol
),

latest_config as (
    select market, symbol, base_asset, quote_asset
    from (
        select
            market, symbol, base_asset, quote_asset,
            row_number() over (partition by market, symbol order by observed_at desc) as version_rank
        from {{ ref('stg_exchange_info') }}
    ) ranked
    where version_rank = 1
),

described as (
    select
        i.market,
        i.symbol,
        -- Futures have no exchangeInfo here: derive the asset from the symbol (1000SHIBUSDT -> SHIB)
        coalesce(
            c.base_asset,
            regexp_replace(
                case when i.market = 'futures' then regexp_replace(i.symbol, '^1000', '') else i.symbol end,
                'USDT$', '')
        )                                                                   as base_asset,
        coalesce(c.quote_asset, 'USDT')                                     as quote_asset,
        -- 1000SHIBUSDT prices 1000 SHIB per contract; divide by this before comparing with spot
        case when i.market = 'futures' and i.symbol like '1000%' then 1000 else 1 end as contract_multiplier,
        i.first_seen_at
    from instruments i
    left join latest_config c
        on c.market = i.market and c.symbol = i.symbol
)

select
    {{ surrogate_key(['market', 'symbol']) }}                               as instrument_key,
    market,
    symbol,
    base_asset,
    quote_asset,
    contract_multiplier,
    case when market = 'futures'
         then {{ surrogate_key(["'spot'", dbt.concat(['base_asset', 'quote_asset'])]) }}
    end                                                                     as spot_instrument_key,
    first_seen_at
from described
