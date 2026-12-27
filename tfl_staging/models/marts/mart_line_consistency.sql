{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['line_id', 'service_date'],
        engine='MergeTree()',
        order_by='(service_date, line_id)'
    )
}}

-- How evenly spaced a line's trains are, independent of its official status.
-- Grain: (line_id, service_date)
--
-- Gaps are compared only with gaps at the same platform in the same hour, so a
-- line is not marked down because its branches or its evenings run less often.
--
-- consistency_score  100 × (1 − cv), floored at 0; cv = stddev / mean of the gaps.
--                    Groups are averaged with their number of gaps as weight.
-- bunched_share      share of gaps shorter than half the group's average gap.

with headways as (

    select *
    from {{ ref('int_headways') }}
    {{ incremental_since('service_date', '1 day') }}

),

platform_hours as (

    select
        line_id,
        any(line_name)                             as line_name,
        service_date,
        hour_of_day,
        {{ period_type('service_date', 'hour_of_day') }} as period_type,
        groupArray(assumeNotNull(line_headway_secs)) as gaps,
        length(gaps)                               as gaps_count,
        arrayAvg(gaps)                             as avg_gap,
        sqrt(arrayAvg(g -> pow(g - avg_gap, 2), gaps)) as stddev_gap,
        arrayCount(g -> g < avg_gap / 2, gaps)     as bunched_count
    from headways
    where line_headway_secs is not null
    group by line_id, service_date, hour_of_day, naptan_id, platform_name, direction
    having gaps_count >= 2      -- one gap says nothing about evenness

)

select
    line_id,
    any(line_name)                                             as line_name,
    service_date,
    sum(gaps_count)                                            as headways_count,
    round(sum(avg_gap * gaps_count) / sum(gaps_count) / 60, 1) as avg_headway_mins,
    round(sum(stddev_gap * gaps_count) / sum(gaps_count) / 60, 1) as stddev_headway_mins,
    round(100 * greatest(0, 1 - sum(stddev_gap / avg_gap * gaps_count) / sum(gaps_count)), 1) as consistency_score,
    round(sum(bunched_count) / sum(gaps_count), 3)             as bunched_share,
    multiIf(bunched_share >= 0.3, 'Severe', bunched_share >= 0.15, 'Moderate', 'Normal') as bunching_level,
    round(sumIf(stddev_gap * gaps_count, period_type in ('AM Peak', 'PM Peak'))
        / nullIf(sumIf(gaps_count, period_type in ('AM Peak', 'PM Peak')), 0) / 60, 1) as peak_stddev_mins,
    round(sumIf(stddev_gap * gaps_count, period_type = 'Off-Peak')
        / nullIf(sumIf(gaps_count, period_type = 'Off-Peak'), 0) / 60, 1) as offpeak_stddev_mins
from platform_hours
group by line_id, service_date
