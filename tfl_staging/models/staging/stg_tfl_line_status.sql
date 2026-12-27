{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='status_key',
        engine='MergeTree()',
        order_by='(ingestion_timestamp, line_id)',
        partition_by='toYYYYMM(service_date)'
    )
}}

with source as (

    select * from {{ source('raw', 'raw_tfl_line_status') }}
    {{ incremental_since('ingestion_timestamp', '1 hour') }}

)

select
    lower(hex(MD5(concatWithSeparator('|',
        toString(ingestion_timestamp),
        line_id,
        ifNull(toString(status_severity), ''),
        ifNull(reason, '')
    ))))                                            as status_key,
    toString(line_id)                               as line_id,
    line_name,
    mode_name,
    status_severity,
    status_severity_description,
    reason,
    source_endpoint,
    ingestion_timestamp,
    load_date,
    toDate({{ london_time('ingestion_timestamp') }})  as service_date
from source
limit 1 by status_key
