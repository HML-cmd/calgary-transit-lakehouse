select
    trip_id,
    arrival_time,
    departure_time,
    {{ gtfs_time_to_seconds('arrival_time') }} as arrival_seconds,
    {{ gtfs_time_to_seconds('departure_time') }} as departure_seconds,
    stop_id,
    cast(stop_sequence as int) as stop_sequence,
    coalesce(cast(pickup_type as int), 0) as pickup_type,      -- empty means 0 (regular)
    coalesce(cast(drop_off_type as int), 0) as drop_off_type,  -- empty means 0 (regular)
    cast(shape_dist_traveled as double) as shape_dist_traveled,
    coalesce(cast(timepoint as int), 1) as timepoint,          -- empty means 1 (exact)
    _ingest_date
from {{ source('bronze', 'gtfs_static_stop_times') }}
where _ingest_date = {{ latest_static_snapshot() }}
