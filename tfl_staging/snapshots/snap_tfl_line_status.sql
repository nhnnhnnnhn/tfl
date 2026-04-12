{% snapshot snap_tfl_line_status %}

{{
    config(
        target_schema='staging',
        unique_key='line_id',
        strategy='check',
        check_cols=['status_severity', 'status_severity_description', 'reason'],
        updated_at='ingestion_timestamp',
    )
}}

-- Source: one row per line, worst (lowest) severity at the most recent ingestion run.
-- The subquery with ROW_NUMBER collapses multiple concurrent disruptions to the most
-- severe one so the snapshot has a single clean record to compare per line_id.
--
-- SCD Type 2 columns added by dbt automatically:
--   dbt_valid_from  — timestamp when this status became active
--   dbt_valid_to    — timestamp when superseded (NULL = currently active)
--   dbt_scd_id      — surrogate key for the version row
--   dbt_updated_at  — mirrors updated_at (ingestion_timestamp)

with latest_worst as (

    select
        line_id,
        line_name,
        mode_name,
        status_severity,
        status_severity_description,
        reason,
        ingestion_timestamp,
        load_date

    from (
        select
            line_id,
            line_name,
            mode_name,
            status_severity,
            status_severity_description,
            reason,
            ingestion_timestamp,
            load_date,
            row_number() over (
                partition by line_id
                order by ingestion_timestamp desc, status_severity asc
            ) as rn
        from {{ ref('stg_tfl_line_status') }}
    ) ranked
    where rn = 1

)

select * from latest_worst

{% endsnapshot %}
