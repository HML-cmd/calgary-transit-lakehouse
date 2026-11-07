-- On-time performance per route and service day, measured on departures from
-- timepoints (the stops a route's schedule is built around).
select
    o.service_date,
    o.route_id,
    r.route_short_name,
    r.route_long_name,
    count(*) as departures,
    count_if(o.otp_status = 'early') as early,
    count_if(o.otp_status = 'on_time') as on_time,
    count_if(o.otp_status = 'late') as late,
    cast(round(100.0 * count_if(o.otp_status = 'on_time') / count(*), 1) as double) as otp_pct,
    cast(round(avg(o.delay_seconds), 1) as double) as avg_delay_seconds
from {{ ref('observed_departures') }} o
join {{ ref('routes') }} r on r.route_id = o.route_id
where o.is_timepoint
group by o.service_date, o.route_id, r.route_short_name, r.route_long_name
