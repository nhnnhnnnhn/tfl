{{
    config(
        materialized='incremental',
        unique_key=['line_id', 'load_date'],
        incremental_strategy='delete+insert'
    )
}}

with arrivals as (

    select * from {{ ref('stg_tfl_arrivals') }}

    {% if is_incremental() %}
    where load_date >= (select max(load_date) - INTERVAL '1 day' from {{ this }})
    {% endif %}

)

select
    line_id,
    line_name,
    load_date,

    count(*)                                          as total_snapshots,

    sum(case when time_to_station_secs > 300 then 1 else 0 end) as delayed_count,

    round(avg(time_to_station_secs) / 60.0, 1)       as avg_wait_mins

from arrivals
group by line_id, line_name, load_date
order by load_date desc, total_snapshots desc
