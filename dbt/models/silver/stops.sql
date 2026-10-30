select
    stop_id,
    stop_code,
    stop_name,
    stop_desc,
    cast(stop_lat as double) as stop_lat,
    cast(stop_lon as double) as stop_lon,
    zone_id,
    stop_url,
    coalesce(cast(location_type as int), 0) as location_type,  -- empty means 0 (stop)
    _ingest_date
from {{ source('bronze', 'gtfs_static_stops') }}
where _ingest_date = {{ latest_static_snapshot() }}
