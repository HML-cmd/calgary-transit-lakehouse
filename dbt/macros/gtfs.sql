{# Silver reads only snapshots the Bronze loader has finished; the snapshots row is written last. #}
{% macro latest_static_snapshot() -%}
    (select max(_ingest_date) from {{ source('bronze', 'gtfs_static_snapshots') }})
{%- endmacro %}

{# GTFS times can exceed 24:00:00 for trips past midnight, so they become seconds from the start of the service day, not clock times. #}
{% macro gtfs_time_to_seconds(column) -%}
    cast(split({{ column }}, ':')[0] as int) * 3600
    + cast(split({{ column }}, ':')[1] as int) * 60
    + cast(split({{ column }}, ':')[2] as int)
{%- endmacro %}

{% macro gtfs_date(column) -%}
    to_date({{ column }}, 'yyyyMMdd')
{%- endmacro %}

{# A GTFS time on a service date, as a UTC timestamp. GTFS times count from noon minus 12 hours, which stays correct on days the clocks change. #}
{% macro gtfs_scheduled_time(service_date, seconds, tz) -%}
    timestamp_seconds(
        unix_timestamp(to_utc_timestamp(cast({{ service_date }} as timestamp) + interval 12 hours, {{ tz }}))
        - 43200 + {{ seconds }}
    )
{%- endmacro %}
