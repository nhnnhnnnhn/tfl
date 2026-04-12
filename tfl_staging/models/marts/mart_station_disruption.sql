{{ config(materialized='view') }}

-- mart_station_disruption.sql
-- Joins each station to its current line disruption status.
-- Grain: one row per station — aggregated up from the station-line level.
-- Powers: Dashboard 1 → Map visual (colour each station dot by worst disruption)
--
-- Why this model exists:
--   stations.lines is a comma-separated string ("Bakerloo, Central, Victoria").
--   mart_current_line_status is one row per line_name.
--   Power BI cannot JOIN these directly, so we normalise here in PostgreSQL
--   using regexp_split_to_table, then aggregate back to station grain for the map.

with station_line_bridge as (

    -- Explode the comma-separated lines string into one row per (station, line).
    select
        s.naptan_id,
        s.station_name,
        s.latitude,
        s.longitude,
        s.fare_zone,
        s.borough,
        s.modes,
        trim(ln)  as line_name     -- individual line name after split
    from {{ ref('stations') }} s
    cross join lateral regexp_split_to_table(s.lines, ',') as ln
    where s.latitude  is not null
      and s.longitude is not null

),

station_with_status as (

    -- Attach the current disruption status of each line.
    select
        b.naptan_id,
        b.station_name,
        b.latitude,
        b.longitude,
        b.fare_zone,
        b.borough,
        b.modes,
        b.line_name,
        coalesce(ls.disruption_level, 'Unknown')          as disruption_level,
        coalesce(ls.status_severity, 10)                  as status_severity,
        coalesce(ls.status_severity_description, 'No data') as status_description,
        ls.is_disrupted,
        ls.last_updated

    from station_line_bridge b
    left join {{ ref('mart_current_line_status') }} ls
        on lower(trim(b.line_name)) = lower(trim(ls.line_name))

),

-- Aggregate to station grain: a station's worst disruption = its lowest severity.
final as (

    select
        naptan_id,
        station_name,
        latitude,
        longitude,
        fare_zone,
        borough,
        modes,

        -- Worst status across all lines at this station
        min(status_severity)                as worst_severity,
        case
            when min(status_severity) <= 5  then 'Major Disruption'
            when min(status_severity) < 10  then 'Minor Disruption'
            else                                 'Good Service'
        end                                 as worst_disruption_level,

        -- True if any line at this station is disrupted
        bool_or(coalesce(is_disrupted, false))  as any_line_disrupted,

        -- All lines and their statuses for the tooltip
        string_agg(
            line_name || ': ' || status_description, ' | '
            order by status_severity asc)   as line_status_summary,

        max(last_updated)                   as last_updated

    from station_with_status
    group by naptan_id, station_name, latitude, longitude, fare_zone, borough, modes

)

select * from final
