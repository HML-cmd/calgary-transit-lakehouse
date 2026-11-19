-- A view: about 50 million rows a day, read only by observed_departures, so
-- writing them out would cost more than unpacking them again.
{{ config(materialized='view') }}

-- One row per stop time update per TripUpdates snapshot, from the streaming
-- jobs' deduplicated events. The feed sends -1 for times it doesn't have (a
-- trip's first arrival), so non-positive times become null.
select
    timestamp_seconds(u.feed_timestamp) as feed_time,
    u.trip_id,
    u.route_id,
    cast(s.stop_sequence as int) as stop_sequence,
    s.stop_id,
    coalesce(u.schedule_relationship, 'SCHEDULED') as trip_schedule_relationship,
    coalesce(s.schedule_relationship, 'SCHEDULED') as stop_schedule_relationship,
    case when s.arrival_time > 0 then timestamp_seconds(s.arrival_time) end as predicted_arrival,
    case when s.departure_time > 0 then timestamp_seconds(s.departure_time) end as predicted_departure,
    u.event_date as feed_date
from {{ source('streaming', 'rt_trip_updates') }} u
lateral view explode(u.stop_time_updates) as s
where s.stop_sequence is not null
