{{ config(partition_by=['_ingest_date']) }}

-- One row per stop time update per snapshot. The feed sends -1 for times it
-- doesn't have (a trip's first arrival), so non-positive times become null.
select
    timestamp_seconds(feed_timestamp) as feed_time,
    trip_id,
    route_id,
    stop_sequence,
    stop_id,
    coalesce(trip_schedule_relationship, 0) as trip_schedule_relationship,  -- unset means SCHEDULED
    coalesce(stop_schedule_relationship, 0) as stop_schedule_relationship,
    case when arrival_time > 0 then timestamp_seconds(arrival_time) end as predicted_arrival,
    case when departure_time > 0 then timestamp_seconds(departure_time) end as predicted_departure,
    _ingest_date
from {{ source('bronze', 'gtfs_rt_trip_updates') }}
where stop_sequence is not null
