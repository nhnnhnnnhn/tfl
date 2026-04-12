{{
    config(
        materialized='incremental',
        unique_key=['line_id', 'load_date'],
        incremental_strategy='delete+insert'
    )
}}

-- mart_line_consistency.sql
-- Daily service consistency metrics per line derived from arrival wait-time stats.
-- Grain: (line_id, load_date)
-- Powers: Dashboard 2 → Service consistency (stddev, bunching, consistency score)
--
-- "Consistency" measures how evenly-spaced trains are, independent of
-- whether there is a formal disruption. A line can show "Good Service" in
-- mart_line_reliability yet still have bunched trains (high stddev).

with hourly as (

    select * from {{ ref('mart_arrivals_by_line') }}

    {% if is_incremental() %}
    where load_date >= (select max(load_date) - INTERVAL '1 day' from {{ this }})
    {% endif %}

),

daily as (

    select
        line_id,
        line_name,
        load_date,

        -- ----------------------------------------------------------------
        -- Core wait-time stats across all hours of the day
        -- ----------------------------------------------------------------
        round(avg(avg_wait_mins),    1)     as daily_avg_wait_mins,
        round(avg(min_wait_mins),    1)     as daily_min_wait_mins,
        round(avg(max_wait_mins),    1)     as daily_max_wait_mins,

        -- Average of per-hour stddevs — measures typical spread within
        -- each hour rather than the spread across the whole day.
        round(avg(stddev_wait_mins), 1)     as daily_avg_stddev_mins,
        round(max(stddev_wait_mins), 1)     as daily_worst_stddev_mins,

        -- Total predictions used to compute these stats
        sum(total_predictions)              as daily_total_predictions,

        -- ----------------------------------------------------------------
        -- Consistency score  (0 – 100, higher = more consistent)
        -- Formula: penalise stddev relative to avg wait.
        --   cv = coefficient of variation = stddev / avg  (0–∞)
        --   score = 100 × max(0, 1 – cv)
        -- A perfectly even headway → cv=0 → score=100.
        -- stddev = avg → cv=1 → score=0 (trains very bunched).
        -- ----------------------------------------------------------------
        round(
            100.0 * greatest(
                0,
                1 - coalesce(avg(stddev_wait_mins), 0)
                      / NULLIF(coalesce(avg(avg_wait_mins), 0), 0)
            ),
            1
        )                                   as consistency_score,

        -- ----------------------------------------------------------------
        -- Bunching ratio: max_wait / avg_wait
        -- > 2.0 → at some point a gap was more than twice the average,
        --         classic sign of train bunching.
        -- ----------------------------------------------------------------
        round(
            max(max_wait_mins) / NULLIF(coalesce(avg(avg_wait_mins), 0), 0),
            2
        )                                   as bunching_ratio,

        case
            when max(max_wait_mins) / NULLIF(coalesce(avg(avg_wait_mins), 0), 0) >= 3 then 'Severe'
            when max(max_wait_mins) / NULLIF(coalesce(avg(avg_wait_mins), 0), 0) >= 2 then 'Moderate'
            else 'Normal'
        end                                 as bunching_level,

        -- ----------------------------------------------------------------
        -- Peak vs off-peak consistency gap
        -- ----------------------------------------------------------------
        round(avg(
            case when period_type in ('AM Peak','PM Peak')
                 then stddev_wait_mins end
        ), 1)                               as peak_stddev_mins,

        round(avg(
            case when period_type = 'Off-Peak'
                 then stddev_wait_mins end
        ), 1)                               as offpeak_stddev_mins

    from hourly
    group by line_id, line_name, load_date

)

select * from daily
order by load_date desc, consistency_score asc
