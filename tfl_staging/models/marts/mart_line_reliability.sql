{{
    config(
        materialized='incremental',
        unique_key=['line_id', 'load_date'],
        incremental_strategy='delete+insert'
    )
}}

-- mart_line_reliability.sql
-- Daily reliability metrics per line derived from status snapshots.
-- Grain: (line_id, load_date)
-- Powers: Dashboard 2 → Delay count by day, Reliability score
--         Dashboard 3 → Worst performing lines
--
-- Note: PostgreSQL doesn't support MIN_BY, so we use a subquery with
-- ROW_NUMBER() to pick the worst status description per (line, day).

with disruptions as (

    select * from {{ ref('stg_tfl_line_status') }}

    {% if is_incremental() %}
    where load_date >= (select max(load_date) - INTERVAL '1 day' from {{ this }})
    {% endif %}

),

-- Pick the single worst-status row per (line, day) using ROW_NUMBER().
worst_status as (

    select
        line_id,
        load_date,
        status_severity_description  as worst_status_description
    from (
        select
            line_id,
            load_date,
            status_severity_description,
            row_number() over (
                partition by line_id, load_date
                order by status_severity asc          -- lowest severity = worst service
            ) as rn
        from disruptions
    ) ranked
    where rn = 1

),

daily_per_line as (

    select
        line_id,
        line_name,
        mode_name,
        load_date,

        count(*)                                                as total_snapshots,

        sum(case when status_severity < 10 then 1 else 0 end)  as disrupted_snapshots,

        sum(case when status_severity <= 5 then 1 else 0 end)  as severe_snapshots,

        -- Reliability score: % of snapshots showing Good Service (0–100)
        round(
            100.0
            * sum(case when status_severity = 10 then 1 else 0 end)
            / NULLIF(count(*), 0)
        , 1)                                                    as reliability_score,

        min(status_severity)                                    as worst_severity,

        -- STRING_AGG with DISTINCT — PostgreSQL equivalent of Snowflake LISTAGG
        string_agg(
            distinct case when status_severity < 10 then reason else null end,
            ' | '
        )                                                       as disruption_reasons

    from disruptions
    group by line_id, line_name, mode_name, load_date

)

select
    p.line_id,
    p.line_name,
    p.mode_name,
    p.load_date,
    p.total_snapshots,
    p.disrupted_snapshots,
    p.severe_snapshots,
    p.reliability_score,
    p.worst_severity,
    ws.worst_status_description,
    p.disruption_reasons
from daily_per_line  p
left join worst_status ws
    on  p.line_id   = ws.line_id
    and p.load_date = ws.load_date
order by p.load_date desc, p.reliability_score asc
