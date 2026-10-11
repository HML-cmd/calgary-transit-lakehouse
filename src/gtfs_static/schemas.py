"""
GTFS Static schema map for the 8 files in data/gtfs-schedule-static/.

Reference: https://gtfs.org/documentation/schedule/reference/ (rev. 2026-04-27)

Lists primary keys, flatly required columns, and single-target foreign
keys only. Conditional rules (e.g. stops.stop_name required only for
certain location_types) belong in validators.py as actual checks, not
duplicated here as comments.

trips.service_id references calendar.txt or calendar_dates.txt, which a
single (file, column) pair can't express, so validators.py checks it
directly.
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
            # Not checked: parent_station must be empty when location_type=1
            # and populated when location_type is 2, 3 or 4.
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
            # Conditionally Required: absent only on GTFS-Flex rows, which use
            # location_group_id/location_id instead.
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
