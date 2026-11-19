-- TCQSM's headway adherence applies to frequent service only, and every
-- frequent route and direction gets a level of service.
select service_date, route_id, direction_id
from {{ ref('headway_route_daily') }}
where (headway_los is not null) != is_frequent
