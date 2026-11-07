-- Every timepoint departure is early, on time or late.
select service_date, route_id
from {{ ref('otp_route_daily') }}
where early + on_time + late != departures
union all
select service_date, null
from {{ ref('otp_system_daily') }}
where early + on_time + late != departures
