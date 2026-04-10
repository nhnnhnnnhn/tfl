with arrivals as (

    select * from {{ ref('stg_tfl_arrivals') }}

),

by_station_hour as (

    select
        naptan_id,
        station_name,
        load_date,
        hour(ingestion_timestamp)                         as hour_of_day,

        count(*)                                          as total_predictions,
        count(distinct line_id)                           as lines_count,
        listagg(distinct line_name, ', ')
            within group (order by line_name)             as lines_serving,

        round(avg(time_to_station_secs) / 60.0, 1)       as avg_wait_mins,
        round(min(time_to_station_secs) / 60.0, 1)       as min_wait_mins,
        round(max(time_to_station_secs) / 60.0, 1)       as max_wait_mins

    from arrivals
    group by naptan_id, station_name, load_date, hour(ingestion_timestamp)

)

select * from by_station_hour
order by load_date desc, hour_of_day, total_predictions desc
