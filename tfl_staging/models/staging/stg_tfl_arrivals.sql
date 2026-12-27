{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='arrival_key',
        engine='MergeTree()',
        order_by='(ingestion_timestamp, naptan_id, line_id)',
        partition_by='toYYYYMM(service_date)'
    )
}}

-- Every snapshot is kept: headways are measured between the trains of one snapshot.
-- prediction_id alone is not a key (DLR shares one id across a station).
-- raw_payload stays in the raw layer.

with source as (

    select * from {{ source('raw', 'raw_tfl_arrivals') }}
    {{ incremental_since('ingestion_timestamp', '1 hour') }}

)

select
    lower(hex(MD5(concatWithSeparator('|',
        toString(ingestion_timestamp),
        naptan_id,
        ifNull(line_id, ''),
        ifNull(platform_name, ''),
        ifNull(direction, ''),
        ifNull(prediction_id, ''),
        ifNull(vehicle_id, ''),
        ifNull(toString(expected_arrival), '')
    ))))                                            as arrival_key,
    prediction_id,
    vehicle_id,
    toString(naptan_id)                             as naptan_id,
    station_name,
    ifNull(toString(line_id), 'unknown')            as line_id,
    line_name,
    ifNull(toString(platform_name), '')             as platform_name,
    ifNull(toString(direction), '')                 as direction,
    destination_name,
    time_to_station_secs,
    current_location,
    towards,
    expected_arrival,
    source_endpoint,
    ingestion_timestamp,
    load_date,
    toDate({{ london_time('ingestion_timestamp') }})  as service_date,
    toHour({{ london_time('ingestion_timestamp') }})  as hour_of_day
from source
limit 1 by arrival_key
