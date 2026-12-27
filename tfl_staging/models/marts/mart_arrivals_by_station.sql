{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['naptan_id', 'service_date', 'hour_of_day'],
        engine='MergeTree()',
        order_by='(service_date, naptan_id, hour_of_day)'
    )
}}

-- Predicted headway per station per London hour, counting every line at a platform.
-- Grain: (naptan_id, service_date, hour_of_day)

with headways as (

    select *
    from {{ ref('int_headways') }}
    {{ incremental_since('service_date', '1 day') }}

)

select
    naptan_id,
    any(station_name)                                          as station_name,
    service_date,
    hour_of_day,
    {{ day_of_week('service_date') }}                          as day_of_week,
    dateName('weekday', service_date)                          as day_name,
    {{ period_type('service_date', 'hour_of_day') }}           as period_type,
    count(platform_headway_secs)                               as headways_count,
    uniqExact(line_id)                                         as lines_count,
    arrayStringConcat(arraySort(groupUniqArray(line_name)), ', ') as lines_serving,
    round(avg(platform_headway_secs) / 60, 1)                  as avg_headway_mins,
    round(min(platform_headway_secs) / 60, 1)                  as min_headway_mins,
    round(max(platform_headway_secs) / 60, 1)                  as max_headway_mins,
    round(sum(pow(platform_headway_secs, 2)) / (2 * sum(platform_headway_secs)) / 60, 1) as expected_wait_mins
from headways
where platform_headway_secs is not null
group by naptan_id, service_date, hour_of_day
