select
    agency_name,
    agency_url,
    agency_timezone,
    agency_lang,
    agency_phone,
    _ingest_date
from {{ source('bronze', 'gtfs_static_agency') }}
where _ingest_date = {{ latest_static_snapshot() }}
