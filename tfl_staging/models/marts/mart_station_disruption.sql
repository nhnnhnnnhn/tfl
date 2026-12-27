{{ config(materialized='view') }}

-- Each station with the worst current status of its lines, for the map.
-- Grain: naptan_id
--
-- stations.lines is a comma-separated string and also lists bus routes, which have
-- no line status. Those are left out of the result; a station with no known line
-- at all is 'Unknown', never 'Good Service'.

with station_lines as (

    select
        naptan_id, station_name, latitude, longitude, fare_zone, borough, modes,
        trim(arrayJoin(splitByChar(',', assumeNotNull(lines)))) as line_name
    from {{ ref('stations') }}
    where latitude is not null and longitude is not null

),

statuses as (

    select
        lower(line_name)                         as line_key,
        disruption_level,
        badness,
        is_disrupted,
        ifNull(status_severity_description, '')  as status_description,
        last_updated
    from {{ ref('mart_current_line_status') }}

),

known as (

    select
        l.naptan_id                              as naptan_id,
        argMax(s.disruption_level, s.badness)    as worst_disruption_level,
        max(s.is_disrupted)                      as any_line_disrupted,
        arrayStringConcat(
            arrayMap(x -> x.2, arraySort(x -> (-x.1, x.2),
                groupArray((toInt32(s.badness), concat(l.line_name, ': ', s.status_description))))),
            ' | '
        )                                        as line_status_summary,
        max(s.last_updated)                      as last_updated
    from station_lines l
    inner join statuses s on lower(l.line_name) = s.line_key
    group by l.naptan_id

)

select
    st.naptan_id                                                 as naptan_id,
    st.station_name                                              as station_name,
    st.latitude                                                  as latitude,
    st.longitude                                                 as longitude,
    st.fare_zone                                                 as fare_zone,
    st.borough                                                   as borough,
    st.modes                                                     as modes,
    ifNull(nullIf(k.worst_disruption_level, ''), 'Unknown')      as worst_disruption_level,
    ifNull(k.any_line_disrupted, false)                          as any_line_disrupted,
    ifNull(k.line_status_summary, '')                            as line_status_summary,
    if(worst_disruption_level = 'Unknown', null, k.last_updated) as last_updated
from {{ ref('stations') }} st
left join known k on st.naptan_id = k.naptan_id
where st.latitude is not null and st.longitude is not null
