-- Bunched and gapped headways can't together exceed all headways.
select service_date, route_id, direction_id
from {{ ref('headway_route_daily') }}
where bunched_pct + gapped_pct > 100
