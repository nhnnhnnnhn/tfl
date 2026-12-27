{% snapshot snap_tfl_line_status %}

{{
    config(
        unique_key='line_id',
        strategy='check',
        check_cols=['status_severity', 'status_severity_description', 'reason']
    )
}}

-- One row per line: its worst status in the most recent run. A new version is stored
-- only when the severity, description or reason changes.

select
    line_id,
    line_name,
    mode_name,
    status_severity,
    status_severity_description,
    reason,
    last_updated as ingestion_timestamp,
    load_date
from {{ ref('mart_current_line_status') }}

{% endsnapshot %}
