{{
    config(
        materialized='incremental',
        unique_key='prediction_id',
        incremental_strategy='delete+insert'
    )
}}

with source as (

    select * from {{ source('raw', 'raw_tfl_arrivals') }}

    -- On incremental runs only pull rows newer than the latest we already hold.
    -- The DELETE+INSERT on unique_key='prediction_id' then upserts so each prediction
    -- always reflects its most recent snapshot.
    {% if is_incremental() %}
    where ingestion_timestamp > (select max(ingestion_timestamp) from {{ this }})
    {% endif %}

),

renamed as (

    select
        -- business columns
        prediction_id,
        vehicle_id,
        naptan_id,
        station_name,
        line_id,
        line_name,
        platform_name,
        direction,
        destination_name,
        time_to_station_secs,
        current_location,
        towards,
        expected_arrival,

        -- raw payload (JSONB)
        raw_payload,

        -- ingestion metadata
        source_endpoint,
        ingestion_timestamp,
        load_date

    from source

),

-- De-duplicate within the incoming batch: if two ingestion runs both landed
-- after our last max(ingestion_timestamp), keep the newer one per prediction.
deduped as (

    select
        *,
        row_number() over (
            partition by prediction_id
            order by ingestion_timestamp desc
        ) as rn

    from renamed

)

select * from deduped where rn = 1
