{# Reprocess a short overlap on every run, so rows that land late are not skipped.
   delete+insert on the unique key makes the overlap idempotent. On an empty table
   max() is the epoch, so everything is loaded. #}
{% macro incremental_since(column, overlap) -%}
    {% if is_incremental() %}
    where {{ column }} >= (select max({{ column }}) - interval {{ overlap }} from {{ this }})
    {% endif %}
{%- endmacro %}
