-- A route's day counts the same headways as its directions do.
select r.service_date, r.route_id
from {{ ref('route_reliability_daily') }} r
left join (
    select service_date, route_id, sum(headways) as headways
    from {{ ref('headway_route_daily') }}
    group by service_date, route_id
) d on d.service_date = r.service_date and d.route_id = r.route_id
where coalesce(r.headways, 0) != coalesce(d.headways, 0)
