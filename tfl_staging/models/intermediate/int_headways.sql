{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='arrival_key',
        engine='MergeTree()',
        order_by='(service_date, line_id, naptan_id, ingestion_timestamp)',
        partition_by='toYYYYMM(service_date)'
    )
}}

-- Predicted headway: the gap between consecutive trains due at the same platform,
-- within one snapshot. Grain: one row per train that has a train ahead of it.
--
-- line_headway_secs      gap to the previous train of the same line
-- platform_headway_secs  gap to the previous train of any line (what a passenger at a
--                        shared platform sees, e.g. Circle + District)
--
-- Two entries due in the same second on one platform are one train listed twice,
-- so a gap of 0 is not a headway.

with arrivals as (

    select *
    from {{ ref('stg_tfl_arrivals') }}
    {{ incremental_since('ingestion_timestamp', '3 hour') }}

),

gaps as (

    select
        arrival_key,
        ingestion_timestamp,
        service_date,
        hour_of_day,
        naptan_id,
        station_name,
        line_id,
        line_name,
        platform_name,
        direction,
        expected_arrival,
        lagInFrame(expected_arrival) over (
            partition by ingestion_timestamp, naptan_id, platform_name, direction, line_id
            order by expected_arrival, arrival_key
            rows between 1 preceding and current row
        ) as previous_line_arrival,
        lagInFrame(expected_arrival) over (
            partition by ingestion_timestamp, naptan_id, platform_name, direction
            order by expected_arrival, arrival_key
            rows between 1 preceding and current row
        ) as previous_platform_arrival
    from arrivals
    where expected_arrival is not null

)

select
    arrival_key,
    ingestion_timestamp,
    service_date,
    hour_of_day,
    naptan_id,
    station_name,
    line_id,
    line_name,
    platform_name,
    direction,
    nullIf(dateDiff('second', previous_line_arrival, expected_arrival), 0)     as line_headway_secs,
    nullIf(dateDiff('second', previous_platform_arrival, expected_arrival), 0) as platform_headway_secs
from gaps
where line_headway_secs is not null or platform_headway_secs is not null
