select
    shape_id,
    cast(shape_pt_lat as double) as shape_pt_lat,
    cast(shape_pt_lon as double) as shape_pt_lon,
    cast(shape_pt_sequence as int) as shape_pt_sequence,
    cast(shape_dist_traveled as double) as shape_dist_traveled,
    _ingest_date
from {{ source('bronze', 'gtfs_static_shapes') }}
where _ingest_date = {{ latest_static_snapshot() }}
