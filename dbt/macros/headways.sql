{# Headway measures over a group of rows from the headways model.
   headway_cv is TCQSM's headway adherence: the standard deviation of
   (observed - scheduled) headways over the mean scheduled headway.
   excess_wait_seconds is the average wait of riders arriving at random,
   sum(h^2) / (2 sum(h)), on the observed headways less on the scheduled
   ones. A departure that overtook its predecessor counts as a headway of 0. #}
{% macro headway_measures() -%}
    count(*) as headways,
    cast(round(avg(scheduled_headway_seconds), 1) as double) as avg_scheduled_headway_seconds,
    cast(round(avg(observed_headway_seconds), 1) as double) as avg_observed_headway_seconds,
    cast(round(stddev_pop(headway_deviation_seconds) / avg(scheduled_headway_seconds), 3) as double) as headway_cv,
    cast(round(
        sum(pow(greatest(observed_headway_seconds, 0), 2)) / (2 * sum(greatest(observed_headway_seconds, 0)))
        - sum(pow(scheduled_headway_seconds, 2)) / (2 * sum(scheduled_headway_seconds)),
        1
    ) as double) as excess_wait_seconds,
    cast(round(100.0 * count_if(headway_status in ('bunched', 'overtaken')) / count(*), 1) as double) as bunched_pct,
    cast(round(100.0 * count_if(headway_status = 'gapped') / count(*), 1) as double) as gapped_pct
{%- endmacro %}

{# TCQSM's headway adherence level of service, which applies to frequent
   service only (a scheduled headway of 10 minutes or less). #}
{% macro headway_los(cv, avg_scheduled_headway) -%}
    case when {{ avg_scheduled_headway }} <= {{ var('frequent_headway_seconds') }} then
        case
            when round({{ cv }}, 2) <= 0.21 then 'A'
            when round({{ cv }}, 2) <= 0.30 then 'B'
            when round({{ cv }}, 2) <= 0.39 then 'C'
            when round({{ cv }}, 2) <= 0.52 then 'D'
            when round({{ cv }}, 2) <= 0.74 then 'E'
            else 'F'
        end
    end
{%- endmacro %}
