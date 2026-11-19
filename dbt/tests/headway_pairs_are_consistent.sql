-- A headway pairs two different trips, its deviation is observed minus
-- scheduled, and its status agrees with the ratio of the two.
select service_date, trip_id, stop_sequence
from {{ ref('headways') }}
where trip_id = previous_trip_id
    or headway_deviation_seconds != observed_headway_seconds - scheduled_headway_seconds
    or (headway_status = 'overtaken') != (observed_headway_seconds <= 0)
    or (headway_status = 'bunched')
        != (observed_headway_seconds > 0
            and observed_headway_seconds < {{ var('bunched_headway_ratio') }} * scheduled_headway_seconds)
