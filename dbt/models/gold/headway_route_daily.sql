-- Headway regularity per route, direction and service day, at timepoints.
with measures as (
    select service_date, route_id, direction_id, {{ headway_measures() }}
    from {{ ref('headways') }}
    group by service_date, route_id, direction_id
)

select
    m.service_date,
    m.route_id,
    r.route_short_name,
    m.direction_id,
    m.headways,
    m.avg_scheduled_headway_seconds,
    m.avg_observed_headway_seconds,
    m.avg_scheduled_headway_seconds <= {{ var('frequent_headway_seconds') }} as is_frequent,
    m.headway_cv,
    {{ headway_los('m.headway_cv', 'm.avg_scheduled_headway_seconds') }} as headway_los,
    m.excess_wait_seconds,
    m.bunched_pct,
    m.gapped_pct
from measures m
join {{ ref('routes') }} r on r.route_id = m.route_id
