{{ config(materialized='view') }}

-- mart_incoming_trains.sql
-- Most recent arrival prediction per vehicle per station, sorted by
-- time_to_station_secs so Power BI can show a "next trains" board.
-- Grain: (naptan_id, prediction_id) — one row per train still en route
-- Powers: Dashboard 1 → Incoming trains (real-time)

with latest_predictions as (

    -- stg_tfl_arrivals is already de-duplicated by prediction_id (keeps
    -- the most recent ingestion). We just need to filter to recent snapshots
    -- so stale predictions from hours ago don't appear.
    select *
    from {{ ref('stg_tfl_arrivals') }}
    where ingestion_timestamp >= dateadd('minute', -30, current_timestamp())
      and time_to_station_secs >= 0

),

final as (

    select
        naptan_id,
        station_name,
        line_id,
        line_name,
        platform_name,
        direction,
        destination_name,
        towards,
        time_to_station_secs,
        round(time_to_station_secs / 60.0, 1)   as time_to_station_mins,
        expected_arrival,
        vehicle_id,
        current_location,
        ingestion_timestamp                      as last_updated

    from latest_predictions

)

select * from final
order by naptan_id, time_to_station_secs
