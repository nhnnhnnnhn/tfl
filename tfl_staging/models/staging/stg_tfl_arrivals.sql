with source as (

    select * from {{ source('raw', 'raw_tfl_arrivals') }}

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

        -- raw payload (VARIANT)
        raw_payload,

        -- ingestion metadata
        source_endpoint,
        ingestion_timestamp,
        load_date

    from source

),

-- De-duplicate: keep only the most recent ingestion record for each
-- prediction_id. The same prediction appears in every run until the train
-- arrives, so without this each prediction would have many duplicate rows.
deduped as (

    select
        *,
        row_number() over (
            partition by prediction_id
            order by ingestion_timestamp desc
        ) as rn

    from renamed

)

select * exclude (rn) from deduped where rn = 1
