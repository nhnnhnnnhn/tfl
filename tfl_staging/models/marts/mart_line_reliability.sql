-- mart_line_reliability.sql
-- Daily reliability metrics per line derived from status snapshots.
-- Grain: (line_id, load_date)
-- Powers: Dashboard 2 → Delay count by day, Reliability score
--         Dashboard 3 → Worst performing lines

with disruptions as (

    select * from {{ ref('stg_tfl_line_status') }}

),

daily_per_line as (

    select
        line_id,
        line_name,
        mode_name,
        load_date,

        count(*)                                                as total_snapshots,

        -- Count snapshots where disruption was active
        sum(case when status_severity < 10 then 1 else 0 end)  as disrupted_snapshots,

        -- Count snapshots with severe disruption (severity <= 5)
        sum(case when status_severity <= 5 then 1 else 0 end)  as severe_snapshots,

        -- Reliability score: % of snapshots showing Good Service (0–100)
        round(
            100.0
            * sum(case when status_severity = 10 then 1 else 0 end)
            / nullif(count(*), 0)
        , 1)                                                    as reliability_score,

        -- Worst severity seen that day (lower = worse)
        min(status_severity)                                    as worst_severity,

        -- Human-readable worst status
        min_by(status_severity_description, status_severity)    as worst_status_description,

        -- Concatenated disruption reasons (first 3 only for readability)
        listagg(
            distinct case when status_severity < 10 then reason else null end,
            ' | '
        ) within group (order by status_severity)               as disruption_reasons

    from disruptions
    group by line_id, line_name, mode_name, load_date

)

select * from daily_per_line
order by load_date desc, reliability_score asc
