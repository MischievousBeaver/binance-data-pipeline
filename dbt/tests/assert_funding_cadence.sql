-- Warn when two funding events are more than 8h apart (some symbols move to 4h, never above 8h).
{{ config(severity='warn') }}

with ordered as (
    select
        instrument_key,
        funding_time,
        lag(funding_time) over (partition by instrument_key, rate_type order by funding_time) as previous_funding_time
    from {{ ref('fact_funding') }}
)

select *
from ordered
where previous_funding_time is not null
  and {{ dbt.datediff('previous_funding_time', 'funding_time', 'hour') }} > 8
