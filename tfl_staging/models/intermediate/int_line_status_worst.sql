{{ config(materialized='view') }}

-- One row per line per run: the worst of the line's concurrent statuses.
-- Grain: (line_id, ingestion_timestamp)

select *
from {{ ref('int_line_statuses') }}
order by badness desc, status_severity asc, status_key asc
limit 1 by line_id, ingestion_timestamp
