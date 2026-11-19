{{ config(partition_by=['service_date']) }}

-- Headways at timepoints: the time between a trip's departure and that of the
-- trip scheduled just before it on the same route, direction and stop. Pairs
-- are kept only when both departures were observed.
--
-- A trip that passes a stop twice (a loop) is paired visit by visit. Two trips
-- scheduled at the same minute are a planned extra bus rather than a headway,
-- so that pair is left out.

with timezone as (
    select agency_timezone as tz from {{ ref('agency') }}
),

visits as (
    select
        *,
        row_number() over (partition by service_date, trip_id, stop_id order by stop_sequence) as visit
    from {{ ref('scheduled_departures') }}
),

scheduled as (
    select
        *,
        lag(trip_id) over w as previous_trip_id,
        lag(stop_sequence) over w as previous_stop_sequence,
        lag(scheduled_departure) over w as previous_scheduled_departure
    from visits
    window w as (
        partition by service_date, route_id, direction_id, stop_id, visit
        order by scheduled_departure, trip_id
    )
),

observed as (
    select service_date, trip_id, stop_sequence, observed_departure
    from {{ ref('observed_departures') }}
    where is_timepoint
),

pairs as (
    select
        s.service_date,
        s.route_id,
        s.direction_id,
        s.stop_id,
        s.stop_sequence,
        s.trip_id,
        s.previous_trip_id,
        s.scheduled_departure,
        cast(unix_timestamp(s.scheduled_departure) - unix_timestamp(s.previous_scheduled_departure) as int)
            as scheduled_headway_seconds,
        cast(unix_timestamp(o.observed_departure) - unix_timestamp(p.observed_departure) as int)
            as observed_headway_seconds
    from scheduled s
    join observed o
        on o.service_date = s.service_date and o.trip_id = s.trip_id and o.stop_sequence = s.stop_sequence
    join observed p
        on p.service_date = s.service_date and p.trip_id = s.previous_trip_id
        and p.stop_sequence = s.previous_stop_sequence
    where s.scheduled_departure > s.previous_scheduled_departure
)

select
    p.service_date,
    p.route_id,
    p.direction_id,
    p.stop_id,
    p.stop_sequence,
    p.trip_id,
    p.previous_trip_id,
    p.scheduled_departure,
    p.scheduled_headway_seconds,
    p.observed_headway_seconds,
    p.observed_headway_seconds - p.scheduled_headway_seconds as headway_deviation_seconds,
    case
        when p.observed_headway_seconds <= 0 then 'overtaken'
        when p.observed_headway_seconds < {{ var('bunched_headway_ratio') }} * p.scheduled_headway_seconds then 'bunched'
        when p.observed_headway_seconds > {{ var('gapped_headway_ratio') }} * p.scheduled_headway_seconds then 'gapped'
        else 'regular'
    end as headway_status,
    hour(from_utc_timestamp(p.scheduled_departure, z.tz)) as scheduled_hour
from pairs p
cross join timezone z
