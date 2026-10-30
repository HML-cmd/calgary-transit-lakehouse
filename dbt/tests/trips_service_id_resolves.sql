-- trips.service_id must exist in calendar or calendar_dates.
select t.trip_id, t.service_id
from {{ ref('trips') }} t
where t.service_id not in (select service_id from {{ ref('calendar') }})
  and t.service_id not in (select service_id from {{ ref('calendar_dates') }})
