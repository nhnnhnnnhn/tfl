{{ config(materialized='view') }}

-- Trains due now, from the newest board of each line at each station (Kafka feed).
-- A view, so every read is current. Grain: one predicted train at one platform.

with recent as (

    -- final: Kafka may deliver a board twice.
    -- A board that TfL has not recalculated for 5 minutes is no longer live.
    select *
    from {{ source('raw', 'tfl_arrivals_stream') }} final
    where predicted_at >= now() - interval 5 minute

),

latest as (

    select *
    from recent
    where (line_id, naptan_id, predicted_at) in (
        select line_id, naptan_id, max(predicted_at) from recent group by line_id, naptan_id
    )

)

select
    line_id,
    line_name,
    mode_name,
    naptan_id,
    station_name,
    platform_name,
    direction,
    destination_name,
    towards,
    vehicle_id,
    current_location,
    expected_arrival,
    dateDiff('second', now(), expected_arrival)       as time_to_station_secs,
    row_number() over platform                        as train_order,
    -- Gap to the train ahead; 0 for the first train due.
    dateDiff(
        'second',
        lagInFrame(expected_arrival, 1, expected_arrival) over platform,
        expected_arrival
    )                                                 as headway_secs,
    predicted_at,
    dateDiff('second', predicted_at, now())           as age_secs
from latest
where expected_arrival >= now()
window platform as (
    partition by naptan_id, line_id, platform_name
    order by expected_arrival, vehicle_id
    rows between unbounded preceding and current row
)
