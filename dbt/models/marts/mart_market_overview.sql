-- What did the whole market (our tracked coins) do each day? One row per day.

select
    trade_date,
    count(*)                                                        as coins_reporting,
    count(simple_return)                                            as coins_with_return,
    -- Breadth: share of coins that closed up. 0.9 = nearly everything rallied.
    avg(case when simple_return > 0 then 1.0
             when simple_return is not null then 0.0 end)           as breadth_up_share,
    avg(simple_return)                                              as average_return,
    sum(quote_volume_usdt)                                          as total_quote_volume_usdt,
    sum(case when symbol = 'BTCUSDT' then quote_volume_usdt end)
        / nullif(sum(quote_volume_usdt), 0)                         as btc_volume_share
from {{ ref('mart_daily_returns') }}
group by trade_date
