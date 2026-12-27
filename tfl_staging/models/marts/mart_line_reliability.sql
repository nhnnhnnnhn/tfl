{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['line_id', 'service_date'],
        engine='MergeTree()',
        order_by='(service_date, line_id)'
    )
}}

-- Daily reliability per line. Grain: (line_id, service_date)
--
-- One vote per run (the worst concurrent status), counting only runs in which the
-- line was meant to operate. Overnight closure is not unreliability.
-- reliability_score is NULL for a day on which the line never operated.

with snapshots as (

    select *
    from {{ ref('int_line_status_worst') }}
    {{ incremental_since('service_date', '1 day') }}

),

reasons as (

    select
        line_id,
        service_date,
        arrayStringConcat(arraySort(groupUniqArray(assumeNotNull(reason))), ' | ') as disruption_reasons
    from {{ ref('int_line_statuses') }}
    where is_disrupted and reason is not null
    group by line_id, service_date

),

daily as (

    select
        line_id,
        any(line_name)                                         as line_name,
        any(mode_name)                                         as mode_name,
        service_date,
        countIf(disruption_level not in ('Not Operating', 'Unknown')) as operating_snapshots,
        countIf(is_disrupted)                                  as disrupted_snapshots,
        countIf(disruption_level = 'Major Disruption')         as severe_snapshots,
        round(100 * countIf(disruption_level = 'Good Service') / nullIf(operating_snapshots, 0), 1) as reliability_score,
        argMax(disruption_level, badness)                      as worst_disruption_level,
        argMax(ifNull(status_severity_description, ''), badness) as worst_status_description
    from snapshots
    group by line_id, service_date

)

select
    d.line_id                          as line_id,
    d.line_name                        as line_name,
    d.mode_name                        as mode_name,
    d.service_date                     as service_date,
    d.operating_snapshots              as operating_snapshots,
    d.disrupted_snapshots              as disrupted_snapshots,
    d.severe_snapshots                 as severe_snapshots,
    d.reliability_score                as reliability_score,
    d.worst_disruption_level           as worst_disruption_level,
    d.worst_status_description         as worst_status_description,
    ifNull(r.disruption_reasons, '')   as disruption_reasons
from daily d
left join reasons r
    on d.line_id = r.line_id and d.service_date = r.service_date
