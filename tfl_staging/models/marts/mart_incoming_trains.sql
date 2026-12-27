{{ config(materialized='view') }}

-- Trains still due, from each stop's latest snapshot of the last 30 minutes.
-- The countdown is measured from now, not from when the snapshot was taken.
-- Grain: arrival_key. Powers: Dashboard 1 → incoming trains

with recent as (

    select *
    from {{ ref('stg_tfl_arrivals') }}
    where ingestion_timestamp >= now() - interval 30 minute

)

select
    arrival_key,
    naptan_id,
    station_name,
    line_id,
    line_name,
    platform_name,
    direction,
    destination_name,
    towards,
    dateDiff('second', now(), expected_arrival) as time_to_station_secs,
    round(time_to_station_secs / 60, 1)         as time_to_station_mins,
    expected_arrival,
    vehicle_id,
    current_location,
    ingestion_timestamp                         as last_updated
from recent
where expected_arrival >= now()
  and (naptan_id, ingestion_timestamp) in (
      select naptan_id, max(ingestion_timestamp) from recent group by naptan_id
  )
