{{
    config(
        materialized='incremental',
        unique_key=['line_id', 'ingestion_timestamp', 'status_severity'],
        incremental_strategy='merge'
    )
}}

with line_status as (

    select * from {{ ref('stg_tfl_line_status') }}

    {% if is_incremental() %}
    where load_date >= (select dateadd('day', -1, max(load_date)) from {{ this }})
    {% endif %}

),

deduped as (

    select *
    from line_status
    qualify row_number() over (
        partition by line_id, ingestion_timestamp, status_severity
        order by ingestion_timestamp
    ) = 1

),

final as (

    select
        line_id,
        line_name,
        mode_name,
        load_date,
        status_severity,
        status_severity_description,
        reason,
        ingestion_timestamp,

        -- Convenience flag for Power BI filtering/conditional formatting
        -- Good Service = severity 10; anything else is a disruption
        case when status_severity < 10 then true else false end as is_disrupted

    from deduped

)

select * from final
order by load_date desc, line_id
