{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='status_key',
        engine='MergeTree()',
        order_by='(service_date, line_id, ingestion_timestamp)'
    )
}}

-- Every status row, disrupted or not. Grain: line × run × concurrent status.

select
    status_key,
    line_id,
    line_name,
    mode_name,
    load_date,
    service_date,
    status_severity,
    status_severity_description,
    disruption_level,
    reason,
    ingestion_timestamp,
    is_disrupted
from {{ ref('int_line_statuses') }}
{{ incremental_since('service_date', '1 day') }}
