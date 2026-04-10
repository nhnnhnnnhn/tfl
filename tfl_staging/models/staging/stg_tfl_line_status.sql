with source as (

    select * from {{ source('raw', 'raw_tfl_line_status') }}

),

renamed as (

    select
        -- business columns
        line_id,
        line_name,
        mode_name,
        status_severity,
        status_severity_description,
        reason,

        -- raw payload (VARIANT) — kept for downstream replay
        raw_payload,

        -- ingestion metadata
        source_endpoint,
        ingestion_timestamp,
        load_date

    from source

)

select * from renamed
