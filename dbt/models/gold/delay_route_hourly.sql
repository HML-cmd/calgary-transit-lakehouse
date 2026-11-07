-- Departure delay per route, service day and scheduled local hour, across all
-- observed stops, not just timepoints.
select
    o.service_date,
    o.route_id,
    r.route_short_name,
    o.scheduled_hour,
    count(*) as departures,
    cast(round(avg(o.delay_seconds), 1) as double) as avg_delay_seconds,
    percentile_approx(o.delay_seconds, 0.5) as median_delay_seconds,
    percentile_approx(o.delay_seconds, 0.9) as p90_delay_seconds
from {{ ref('observed_departures') }} o
join {{ ref('routes') }} r on r.route_id = o.route_id
group by o.service_date, o.route_id, r.route_short_name, o.scheduled_hour
