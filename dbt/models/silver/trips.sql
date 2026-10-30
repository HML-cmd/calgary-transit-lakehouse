select
    route_id,
    service_id,
    trip_id,
    trip_headsign,
    cast(direction_id as int) as direction_id,
    block_id,
    shape_id,
    _ingest_date
from {{ source('bronze', 'gtfs_static_trips') }}
where _ingest_date = {{ latest_static_snapshot() }}
