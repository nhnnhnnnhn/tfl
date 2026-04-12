{{
    config(
        materialized='incremental',
        unique_key=['line_id', 'ingestion_timestamp', 'status_severity'],
        incremental_strategy='delete+insert'
    )
}}

with source as (

    select * from {{ source('raw', 'raw_tfl_line_status') }}

    {% if is_incremental() %}
    where ingestion_timestamp > (select max(ingestion_timestamp) from {{ this }})
    {% endif %}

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

        -- raw payload (JSONB) — kept for downstream replay
        raw_payload,

        -- ingestion metadata
        source_endpoint,
        ingestion_timestamp,
        load_date

    from source

)

select * from renamed
