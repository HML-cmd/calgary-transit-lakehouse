"""
Tests for validators.py. Small in-memory DataFrames per test — no file
I/O, no dependency on parsers.py or real data on disk.

Each check gets a clean case and a broken case at minimum. The three
skip cases (missing PK column, missing parent FK column, missing child
FK column) are tested explicitly because they're now known real
behavior against Calgary's actual feed, not hypothetical edge cases.
"""
import pandas as pd

from gtfs_static.validators import (
    validate_all,
    validate_file,
    validate_foreign_key,
    validate_required_columns,
    validate_trip_service_id,
    validate_unique_key,
)


# ---------- validate_required_columns ----------
# Uses "agency.txt" — required_columns = ["agency_name", "agency_url", "agency_timezone"]

def test_required_columns_passes_when_all_populated():
    df = pd.DataFrame({
        "agency_name": ["Calgary Transit"],
        "agency_url": ["https://www.calgary.ca/ct.html"],
        "agency_timezone": ["America/Edmonton"],
    })
    report = validate_required_columns(df, "agency.txt")
    assert report.ok
    assert report.skipped is None


def test_required_columns_catches_null_value():
    df = pd.DataFrame({
        "agency_name": ["Calgary Transit", None],
        "agency_url": ["https://www.calgary.ca/ct.html", "https://example.com"],
        "agency_timezone": ["America/Edmonton", "America/Edmonton"],
    })
    report = validate_required_columns(df, "agency.txt")
    assert not report.ok
    assert "agency_name" in report.errors[0]
    assert "1 null value" in report.errors[0]


def test_required_columns_catches_entirely_missing_column():
    df = pd.DataFrame({
        "agency_name": ["Calgary Transit"],
        "agency_url": ["https://www.calgary.ca/ct.html"],
        # agency_timezone omitted entirely
    })
    report = validate_required_columns(df, "agency.txt")
    assert not report.ok
    assert any("agency_timezone" in e and "entirely missing" in e for e in report.errors)


# ---------- validate_unique_key ----------
# Uses "stops.txt" — primary_key = ["stop_id"]

def test_unique_key_passes_on_distinct_ids():
    df = pd.DataFrame({"stop_id": ["S1", "S2", "S3"]})
    report = validate_unique_key(df, "stops.txt")
    assert report.ok
    assert report.skipped is None


def test_unique_key_catches_duplicate():
    df = pd.DataFrame({"stop_id": ["S1", "S1", "S2"]})
    report = validate_unique_key(df, "stops.txt")
    assert not report.ok
    assert "2 rows" in report.errors[0]
    assert "1 distinct duplicated key value" in report.errors[0]


def test_unique_key_skips_when_pk_column_missing():
    # Real case: Calgary's agency.txt has no agency_id column at all.
    df = pd.DataFrame({"agency_name": ["Calgary Transit"]})
    report = validate_unique_key(df, "agency.txt")
    assert report.ok  # skipped, not failed
    assert report.skipped is not None
    assert "agency_id" in report.skipped


# ---------- validate_foreign_key ----------
# trips.route_id -> routes.route_id, nullable=False (matches schemas.py)

def test_foreign_key_passes_when_all_resolve():
    trips = pd.DataFrame({"route_id": ["R1", "R2", "R1"]})
    routes = pd.DataFrame({"route_id": ["R1", "R2"]})
    report = validate_foreign_key(trips, "route_id", routes, "routes.txt", "route_id", nullable=False, file="trips.txt")
    assert report.ok
    assert report.skipped is None


def test_foreign_key_catches_orphan():
    trips = pd.DataFrame({"route_id": ["R1", "R999"]})
    routes = pd.DataFrame({"route_id": ["R1"]})
    report = validate_foreign_key(trips, "route_id", routes, "routes.txt", "route_id", nullable=False, file="trips.txt")
    assert not report.ok
    assert "1 value(s)" in report.errors[0]
    assert "routes.txt.route_id" in report.errors[0]


def test_foreign_key_catches_null_when_not_nullable():
    trips = pd.DataFrame({"route_id": ["R1", None]})
    routes = pd.DataFrame({"route_id": ["R1"]})
    report = validate_foreign_key(trips, "route_id", routes, "routes.txt", "route_id", nullable=False, file="trips.txt")
    assert not report.ok
    assert any("null value" in e for e in report.errors)


def test_foreign_key_allows_null_when_nullable():
    # trips.shape_id -> shapes.shape_id, nullable=True per schemas.py
    trips = pd.DataFrame({"shape_id": ["SH1", None]})
    shapes = pd.DataFrame({"shape_id": ["SH1"]})
    report = validate_foreign_key(trips, "shape_id", shapes, "shapes.txt", "shape_id", nullable=True, file="trips.txt")
    assert report.ok


def test_foreign_key_skips_when_child_column_missing():
    # Real case: Calgary's stops.txt has no parent_station column at all.
    stops = pd.DataFrame({"stop_id": ["S1"]})
    report = validate_foreign_key(stops, "parent_station", stops, "stops.txt", "stop_id", nullable=True, file="stops.txt")
    assert report.ok
    assert "parent_station" in report.skipped


def test_foreign_key_skips_when_parent_column_missing():
    # Real case: routes.agency_id -> agency.agency_id, but agency.txt has no agency_id column.
    routes = pd.DataFrame({"agency_id": ["1"]})
    agency = pd.DataFrame({"agency_name": ["Calgary Transit"]})
    report = validate_foreign_key(routes, "agency_id", agency, "agency.txt", "agency_id", nullable=True, file="routes.txt")
    assert report.ok
    assert "agency.txt.agency_id" in report.skipped


# ---------- validate_trip_service_id (dual-target FK) ----------

def test_trip_service_id_resolves_via_calendar():
    trips = pd.DataFrame({"service_id": ["WEEKDAY"]})
    calendar = pd.DataFrame({"service_id": ["WEEKDAY"]})
    calendar_dates = pd.DataFrame({"service_id": []})
    report = validate_trip_service_id(trips, calendar, calendar_dates)
    assert report.ok


def test_trip_service_id_resolves_via_calendar_dates_only():
    # Legal case: calendar.txt can be entirely absent of this service_id
    # if calendar_dates.txt defines it standalone.
    trips = pd.DataFrame({"service_id": ["HOLIDAY"]})
    calendar = pd.DataFrame({"service_id": []})
    calendar_dates = pd.DataFrame({"service_id": ["HOLIDAY"]})
    report = validate_trip_service_id(trips, calendar, calendar_dates)
    assert report.ok


def test_trip_service_id_catches_orphan_in_neither_file():
    trips = pd.DataFrame({"service_id": ["WEEKDAY", "BOGUS"]})
    calendar = pd.DataFrame({"service_id": ["WEEKDAY"]})
    calendar_dates = pd.DataFrame({"service_id": []})
    report = validate_trip_service_id(trips, calendar, calendar_dates)
    assert not report.ok
    assert "1 value(s)" in report.errors[0]


# ---------- validate_file / validate_all ----------
# A minimal feed shaped like Calgary's: no agency_id, no parent_station.

def valid_tables():
    days = {d: ["1"] for d in ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]}
    return {
        "agency.txt": pd.DataFrame({
            "agency_name": ["Calgary Transit"],
            "agency_url": ["https://www.calgary.ca/ct.html"],
            "agency_timezone": ["America/Edmonton"],
        }),
        "stops.txt": pd.DataFrame({"stop_id": ["S1", "S2"]}),
        "routes.txt": pd.DataFrame({"route_id": ["R1"], "route_type": ["3"]}),
        "trips.txt": pd.DataFrame({
            "route_id": ["R1"], "service_id": ["WEEKDAY"], "trip_id": ["T1"], "shape_id": ["SH1"],
        }),
        "stop_times.txt": pd.DataFrame({
            "trip_id": ["T1", "T1"], "stop_sequence": ["1", "2"], "stop_id": ["S1", "S2"],
        }),
        "calendar.txt": pd.DataFrame({
            "service_id": ["WEEKDAY"], **days, "start_date": ["20261001"], "end_date": ["20261231"],
        }),
        "calendar_dates.txt": pd.DataFrame({
            "service_id": ["WEEKDAY"], "date": ["20261111"], "exception_type": ["2"],
        }),
        "shapes.txt": pd.DataFrame({
            "shape_id": ["SH1"], "shape_pt_lat": ["51.0"], "shape_pt_lon": ["-114.0"], "shape_pt_sequence": ["1"],
        }),
    }


def test_validate_all_passes_on_a_consistent_feed():
    reports = validate_all(valid_tables())
    # 8 files x 2 checks + 6 schema foreign keys + trips.service_id
    assert len(reports) == 23
    assert all(r.ok for r in reports)
    skipped = {(r.file, r.check) for r in reports if r.skipped}
    assert skipped == {
        ("agency.txt", "unique_key"),
        ("stops.txt", "foreign_key:parent_station"),
        ("routes.txt", "foreign_key:agency_id"),
    }


def test_validate_all_reports_only_the_broken_check():
    tables = valid_tables()
    tables["stop_times.txt"].loc[1, "stop_id"] = "S999"
    failed = [(r.file, r.check) for r in validate_all(tables) if not r.ok]
    assert failed == [("stop_times.txt", "foreign_key:stop_id")]


def test_validate_file_rejects_null_stop_id():
    # schemas.py marks stop_times.stop_id non-nullable: Calgary has no GTFS-Flex rows.
    tables = valid_tables()
    tables["stop_times.txt"].loc[1, "stop_id"] = None
    report = next(r for r in validate_file("stop_times.txt", tables) if r.check == "foreign_key:stop_id")
    assert not report.ok
    assert "null value" in report.errors[0]
