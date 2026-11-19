-- One row per route and service day bringing the reliability measures
-- together: how much of the schedule each realtime feed covered, punctuality
-- from TripUpdates, and headway regularity across both directions.

with scheduled as (
    select
        service_date,
        route_id,
        trip_id,
        min(scheduled_departure) as first_departure,
        max(scheduled_departure) as last_departure
    from {{ ref('scheduled_departures') }}
    group by service_date, route_id, trip_id
),

observed as (
    select distinct service_date, trip_id from {{ ref('observed_departures') }}
),

-- A vehicle position names its trip but not the service day; it belongs to
-- the day whose run of that trip it falls within, give or take 30 minutes.
tracked as (
    select distinct s.service_date, s.trip_id
    from (
        select distinct trip_id, event_time
        from {{ source('streaming', 'rt_vehicle_positions') }}
        where trip_id is not null
    ) v
    join scheduled s
        on s.trip_id = v.trip_id
        and v.event_time between s.first_departure - interval 30 minutes and s.last_departure + interval 30 minutes
),

coverage as (
    select
        s.service_date,
        s.route_id,
        count(*) as scheduled_trips,
        count(o.trip_id) as observed_trips,
        count(t.trip_id) as tracked_trips
    from scheduled s
    left join observed o on o.service_date = s.service_date and o.trip_id = s.trip_id
    left join tracked t on t.service_date = s.service_date and t.trip_id = s.trip_id
    group by s.service_date, s.route_id
),

headway as (
    select service_date, route_id, {{ headway_measures() }}
    from {{ ref('headways') }}
    group by service_date, route_id
)

select
    c.service_date,
    c.route_id,
    r.route_short_name,
    c.scheduled_trips,
    c.observed_trips,
    c.tracked_trips,
    cast(round(100.0 * c.observed_trips / c.scheduled_trips, 1) as double) as observed_trip_pct,
    cast(round(100.0 * c.tracked_trips / c.scheduled_trips, 1) as double) as tracked_trip_pct,
    o.departures,
    o.otp_pct,
    o.avg_delay_seconds,
    h.headways,
    h.headway_cv,
    h.excess_wait_seconds,
    h.bunched_pct,
    h.gapped_pct
from coverage c
join {{ ref('routes') }} r on r.route_id = c.route_id
left join {{ ref('otp_route_daily') }} o on o.service_date = c.service_date and o.route_id = c.route_id
left join headway h on h.service_date = c.service_date and h.route_id = c.route_id
