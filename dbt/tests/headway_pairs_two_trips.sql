-- A headway pairs two different trips.
select service_date, trip_id, stop_sequence
from {{ ref('headways') }}
where trip_id = previous_trip_id
