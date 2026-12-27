{# Service hours, days and peaks are London wall-clock time, not UTC. #}
{% macro london_time(column) -%}
    toTimeZone({{ column }}, 'Europe/London')
{%- endmacro %}

{# 0 = Sunday … 6 = Saturday (ClickHouse itself returns 7 for Sunday). #}
{% macro day_of_week(date_column) -%}
    toDayOfWeek({{ date_column }}) % 7
{%- endmacro %}

{% macro period_type(date_column, hour_column) -%}
    multiIf(
        {{ day_of_week(date_column) }} in (0, 6), 'Weekend',
        {{ hour_column }} between 7 and 9, 'AM Peak',
        {{ hour_column }} between 17 and 19, 'PM Peak',
        'Off-Peak'
    )
{%- endmacro %}
