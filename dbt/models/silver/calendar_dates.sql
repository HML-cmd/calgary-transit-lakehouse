select
    service_id,
    {{ gtfs_date('date') }} as date,
    cast(exception_type as int) as exception_type,
    _ingest_date
from {{ source('bronze', 'gtfs_static_calendar_dates') }}
where _ingest_date = {{ latest_static_snapshot() }}
