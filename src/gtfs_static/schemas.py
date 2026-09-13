"""
GTFS Static schema map for the 8 files in data/gtfs-schedule-static/.

Reference: https://gtfs.org/documentation/schedule/reference/ (rev. 2026-04-27)

Lists primary keys, flatly required columns, and single-target foreign
keys only. Conditional rules (e.g. stops.stop_name required only for
certain location_types) belong in validators.py as actual checks, not
duplicated here as comments.

trips.service_id and calendar_dates.service_id are FKs but reference two
possible target files depending on context — not representable as a
single (file, column) pair, so handled directly in validators.py.
"""

FILE_SCHEMAS = {
    "agency.txt": {
        "primary_key": ["agency_id"],
        "required_columns": ["agency_name", "agency_url", "agency_timezone"],
        "foreign_keys": [],
    },
    "stops.txt": {
        "primary_key": ["stop_id"],
        "required_columns": ["stop_id"],
        "foreign_keys": [
            # parent_station: Optional for location_type=0, Required for 2/3/4,
            # FORBIDDEN (must be empty) for 1 (station). A populated value on a
            # station row is a spec violation, not just missing data — check
            # against stops.location_type per-row in validators.py.
            {"column": "parent_station", "references": ("stops.txt", "stop_id"), "nullable": True},
        ],
    },
    "routes.txt": {
        "primary_key": ["route_id"],
        "required_columns": ["route_id", "route_type"],
        "foreign_keys": [
            {"column": "agency_id", "references": ("agency.txt", "agency_id"), "nullable": True},
        ],
    },
    "trips.txt": {
        "primary_key": ["trip_id"],
        "required_columns": ["route_id", "service_id", "trip_id"],
        "foreign_keys": [
            {"column": "route_id", "references": ("routes.txt", "route_id"), "nullable": False},
            {"column": "shape_id", "references": ("shapes.txt", "shape_id"), "nullable": True},
        ],
    },
    "stop_times.txt": {
        "primary_key": ["trip_id", "stop_sequence"],
        "required_columns": ["trip_id", "stop_sequence"],
        "foreign_keys": [
            {"column": "trip_id", "references": ("trips.txt", "trip_id"), "nullable": False},
            # stop_id: Conditionally Required (forbidden only if flex fields
            # location_group_id/location_id are used instead). This feed has no
            # flex service, so treat as effectively required — assert non-null
            # in validators.py rather than trusting nullable=True at face value.
            {"column": "stop_id", "references": ("stops.txt", "stop_id"), "nullable": True},
        ],
    },
    "calendar.txt": {
        "primary_key": ["service_id"],
        "required_columns": [
            "service_id", "monday", "tuesday", "wednesday", "thursday",
            "friday", "saturday", "sunday", "start_date", "end_date",
        ],
        "foreign_keys": [],
    },
    "calendar_dates.txt": {
        "primary_key": ["service_id", "date"],
        "required_columns": ["service_id", "date", "exception_type"],
        "foreign_keys": [],
    },
    "shapes.txt": {
        "primary_key": ["shape_id", "shape_pt_sequence"],
        "required_columns": ["shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"],
        "foreign_keys": [],
    },
}
