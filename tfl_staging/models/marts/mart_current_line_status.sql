{{ config(materialized='view') }}

-- mart_current_line_status.sql
-- One row per line — the single most recent status snapshot.
-- Grain: line_id (unique)
-- Powers: Dashboard 1 → Current line status table/map

with latest_per_line as (

    select
        *,
        row_number() over (
            partition by line_id
            order by ingestion_timestamp desc
        ) as rn

    from {{ ref('stg_tfl_line_status') }}

),

final as (

    select
        line_id,
        line_name,
        mode_name,
        status_severity,
        status_severity_description,
        reason,
        ingestion_timestamp                                        as last_updated,
        load_date,
        case when status_severity < 10 then true else false end    as is_disrupted,

        -- Convenience label for map colour-coding in Power BI
        case
            when status_severity = 10 then 'Good Service'
            when status_severity >= 5 then 'Minor Disruption'
            else 'Major Disruption'
        end                                                        as disruption_level

    from latest_per_line
    where rn = 1

)

select * from final
order by mode_name, line_name
