{{ config(materialized='view') }}

-- Worst status of each line in its newest poll (Kafka feed). Grain: line_id.

with recent as (

    select *
    from {{ source('raw', 'tfl_line_status_stream') }}
    where published_at >= now() - interval 15 minute

)

select
    recent.line_id                        as line_id,
    recent.line_name                      as line_name,
    recent.mode_name                      as mode_name,
    recent.status_severity                as status_severity,
    recent.status_severity_description    as status_severity_description,
    recent.reason                         as reason,
    severity.disruption_level             as disruption_level,
    recent.published_at                   as last_updated
from recent
inner join {{ ref('line_status_severity') }} as severity
    on recent.status_severity = severity.status_severity
order by recent.published_at desc, severity.badness desc
limit 1 by recent.line_id
