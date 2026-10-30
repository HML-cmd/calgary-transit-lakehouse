select
    route_id,
    route_short_name,
    route_long_name,
    route_desc,
    cast(route_type as int) as route_type,
    route_url,
    route_color,
    route_text_color,
    _ingest_date
from {{ source('bronze', 'gtfs_static_routes') }}
where _ingest_date = {{ latest_static_snapshot() }}
