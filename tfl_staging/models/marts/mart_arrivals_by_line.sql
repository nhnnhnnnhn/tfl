{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['line_id', 'service_date', 'hour_of_day'],
        engine='MergeTree()',
        order_by='(service_date, line_id, hour_of_day)'
    )
}}

-- Predicted headway per line per London hour.
-- Grain: (line_id, service_date, hour_of_day)
--
-- expected_wait_mins is the mean wait of a passenger who turns up at random:
-- sum(h²) / (2 · sum(h)). Uneven gaps raise it even if the average gap is unchanged.

with headways as (

    select *
    from {{ ref('int_headways') }}
    {{ incremental_since('service_date', '1 day') }}

)

select
    line_id,
    any(line_name)                                             as line_name,
    service_date,
    hour_of_day,
    {{ day_of_week('service_date') }}                          as day_of_week,
    dateName('weekday', service_date)                          as day_name,
    {{ period_type('service_date', 'hour_of_day') }}           as period_type,
    count(line_headway_secs)                                   as headways_count,
    uniqExact(naptan_id)                                       as stations_count,
    round(avg(line_headway_secs) / 60, 1)                      as avg_headway_mins,
    round(min(line_headway_secs) / 60, 1)                      as min_headway_mins,
    round(max(line_headway_secs) / 60, 1)                      as max_headway_mins,
    round(sum(pow(line_headway_secs, 2)) / (2 * sum(line_headway_secs)) / 60, 1) as expected_wait_mins
from headways
where line_headway_secs is not null
group by line_id, service_date, hour_of_day
