{{
    config(
        materialized='incremental',
        unique_key=['naptan_id', 'load_date', 'hour_of_day'],
        incremental_strategy='merge'
    )
}}

with arrivals as (

    select * from {{ ref('stg_tfl_arrivals') }}

    {% if is_incremental() %}
    where load_date >= (select dateadd('day', -1, max(load_date)) from {{ this }})
    {% endif %}

),

by_station_hour as (

    select
        naptan_id,
        station_name,
        load_date,
        hour(ingestion_timestamp)                         as hour_of_day,
        dayofweek(ingestion_timestamp)                    as day_of_week,   -- 0=Sun … 6=Sat
        dayname(ingestion_timestamp)                      as day_name,

        -- Peak hours: 07-09 and 17-19 weekdays
        case
            when dayofweek(ingestion_timestamp) in (0, 6)   then 'Weekend'
            when hour(ingestion_timestamp) between 7 and 9   then 'AM Peak'
            when hour(ingestion_timestamp) between 17 and 19 then 'PM Peak'
            else 'Off-Peak'
        end                                               as period_type,

        count(*)                                          as total_predictions,
        count(distinct line_id)                           as lines_count,
        listagg(distinct line_name, ', ')
            within group (order by line_name)             as lines_serving,

        round(avg(time_to_station_secs) / 60.0, 1)       as avg_wait_mins,
        round(min(time_to_station_secs) / 60.0, 1)       as min_wait_mins,
        round(max(time_to_station_secs) / 60.0, 1)       as max_wait_mins

    from arrivals
    group by naptan_id, station_name, load_date, hour(ingestion_timestamp), dayofweek(ingestion_timestamp), dayname(ingestion_timestamp)

)

select * from by_station_hour
order by load_date desc, hour_of_day, total_predictions desc
