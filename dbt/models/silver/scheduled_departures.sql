{{ config(partition_by=['service_date']) }}

-- Every scheduled departure from a timepoint, on the service days that have
-- observed departures. A service runs on a day when calendar.txt says so,
-- unless calendar_dates.txt removes it (exception 2); calendar_dates.txt can
-- also add it (exception 1).

with timezone as (
    select agency_timezone as tz from {{ ref('agency') }}
),

service_dates as (
    select distinct service_date from {{ ref('observed_departures') }}
),

by_calendar as (
    select d.service_date, c.service_id
    from service_dates d
    join {{ ref('calendar') }} c
        on d.service_date between c.start_date and c.end_date
        and case dayofweek(d.service_date)
            when 1 then c.sunday
            when 2 then c.monday
            when 3 then c.tuesday
            when 4 then c.wednesday
            when 5 then c.thursday
            when 6 then c.friday
            else c.saturday
        end
),

active as (
    select b.service_date, b.service_id
    from by_calendar b
    left anti join {{ ref('calendar_dates') }} x
        on x.service_id = b.service_id and x.date = b.service_date and x.exception_type = 2
    union
    select d.service_date, x.service_id
    from service_dates d
    join {{ ref('calendar_dates') }} x on x.date = d.service_date and x.exception_type = 1
)

select
    a.service_date,
    t.trip_id,
    t.route_id,
    t.direction_id,
    st.stop_id,
    st.stop_sequence,
    {{ gtfs_scheduled_time('a.service_date', 'st.departure_seconds', 'z.tz') }} as scheduled_departure
from active a
join {{ ref('trips') }} t on t.service_id = a.service_id
join {{ ref('stop_times') }} st on st.trip_id = t.trip_id
cross join timezone z
where st.timepoint = 1
