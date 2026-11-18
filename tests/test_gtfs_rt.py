"""
Tests for gtfs_rt.capture and gtfs_rt.bronze decoding. Feeds are built with
the GTFS-RT bindings and shaped like Calgary's: times only, no start_date, and
arrival.time = -1 at a trip's first stop.
"""
import gzip
from pathlib import Path

import pytest
from google.transit import gtfs_realtime_pb2

from gtfs_rt.bronze import COLUMNS, decode_trip_updates
from gtfs_rt.capture import decompress, fetch_snapshot, save_snapshot, snapshot_path

FEED_TS = 1794073942  # 2026-11-07T17:52:22Z


def feed_bytes(timestamp=FEED_TS):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "0.1"
    feed.header.timestamp = timestamp

    running = feed.entity.add(id="75654942").trip_update
    running.trip.trip_id = "75654942"
    running.trip.route_id = "36"
    first = running.stop_time_update.add(stop_sequence=1, stop_id="6451")
    first.arrival.time = -1
    first.departure.time = 1794073920
    second = running.stop_time_update.add(stop_sequence=2, stop_id="6712")
    second.arrival.time = 1794073980
    second.departure.time = 1794073980

    canceled = feed.entity.add(id="1").trip_update
    canceled.trip.trip_id = "999"
    canceled.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED
    return feed.SerializeToString()


def by_name(row):
    return dict(zip([name for name, _ in COLUMNS], row))


def test_one_row_per_stop_time_update_with_trip_fields_repeated():
    rows = [by_name(r) for r in decode_trip_updates(feed_bytes(), "x.pb")]
    running = [r for r in rows if r["trip_id"] == "75654942"]
    assert [r["stop_sequence"] for r in running] == [1, 2]
    assert {r["route_id"] for r in running} == {"36"}
    assert {r["feed_timestamp"] for r in running} == {FEED_TS}


def test_feed_values_are_kept_as_sent():
    first = by_name(decode_trip_updates(feed_bytes(), "x.pb")[0])
    assert first["arrival_time"] == -1
    assert first["departure_time"] == 1794073920
    # Unset fields are null, not protobuf defaults.
    assert first["start_date"] is None
    assert first["arrival_delay"] is None
    assert first["trip_schedule_relationship"] is None


def test_trip_without_stop_updates_keeps_one_row():
    rows = [by_name(r) for r in decode_trip_updates(feed_bytes(), "x.pb")]
    canceled = [r for r in rows if r["trip_id"] == "999"]
    assert len(canceled) == 1
    assert canceled[0]["trip_schedule_relationship"] == gtfs_realtime_pb2.TripDescriptor.CANCELED
    assert canceled[0]["stop_sequence"] is None


def test_snapshot_path_uses_the_utc_date_of_the_header():
    path = snapshot_path(Path("raw"), FEED_TS)
    assert path.as_posix() == f"raw/ingest_date=2026-11-07/{FEED_TS}.pb"


def test_same_snapshot_is_saved_once(tmp_path):
    first = save_snapshot(tmp_path, feed_bytes())
    again = save_snapshot(tmp_path, feed_bytes())
    later = save_snapshot(tmp_path, feed_bytes(FEED_TS + 30))
    assert first is not None and again is None and later is not None
    assert sorted(p.name for p in tmp_path.rglob("*.pb")) == [f"{FEED_TS}.pb", f"{FEED_TS + 30}.pb"]
    assert not list(tmp_path.rglob("*.partial"))


def test_gzip_body_is_decompressed_and_plain_body_is_kept():
    assert decompress(gzip.compress(feed_bytes())) == feed_bytes()
    assert decompress(feed_bytes()) == feed_bytes()


def test_fetch_retries_until_the_body_parses():
    responses = iter([b"<html>busy</html>", feed_bytes()])
    assert fetch_snapshot(lambda: next(responses), attempts=3, pause=0) == feed_bytes()


def test_fetch_gives_up_after_the_last_attempt():
    with pytest.raises(RuntimeError, match="12 bytes, first bytes"):
        fetch_snapshot(lambda: b"not protobuf", attempts=2, pause=0)
