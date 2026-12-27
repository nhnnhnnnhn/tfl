{{ config(materialized='view') }}

-- Every status row with its disruption level. TfL severity codes are labels, not a
-- scale (6 = Severe Delays, 20 = Service Closed), so levels come from a seed.

select
    s.status_key                                    as status_key,
    s.line_id                                       as line_id,
    s.line_name                                     as line_name,
    s.mode_name                                     as mode_name,
    s.status_severity                               as status_severity,
    s.status_severity_description                   as status_severity_description,
    s.reason                                        as reason,
    s.ingestion_timestamp                           as ingestion_timestamp,
    s.load_date                                     as load_date,
    s.service_date                                  as service_date,
    -- nullIf/'' keeps this correct whatever join_use_nulls is for the reader.
    ifNull(nullIf(sev.disruption_level, ''), 'Unknown')            as disruption_level,
    if(disruption_level = 'Unknown', 0, assumeNotNull(sev.badness)) as badness,
    disruption_level in ('Minor Disruption', 'Major Disruption')   as is_disrupted
from {{ ref('stg_tfl_line_status') }} s
left join {{ ref('line_status_severity') }} sev
    on s.status_severity = sev.status_severity
