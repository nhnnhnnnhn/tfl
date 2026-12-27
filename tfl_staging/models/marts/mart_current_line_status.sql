{{ config(materialized='view') }}

-- Most recent status per line, worst first when there are several.
-- Grain: line_id. Powers: Dashboard 1 → current line status table/map

select
    line_id,
    line_name,
    mode_name,
    status_severity,
    status_severity_description,
    reason,
    ingestion_timestamp as last_updated,
    load_date,
    is_disrupted,
    disruption_level,
    badness
from {{ ref('int_line_status_worst') }}
order by ingestion_timestamp desc
limit 1 by line_id
