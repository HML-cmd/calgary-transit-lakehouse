"""
Tests for gtfs_rt.capture, which keeps raw snapshots. Feeds are built with the
GTFS-RT bindings and shaped like Calgary's TripUpdates: times only, no
start_date, and arrival.time = -1 at a trip's first stop.
"""
import gzip
from pathlib import Path

from google.transit import gtfs_realtime_pb2

from gtfs_rt.capture import decompress, is_snapshot, read_snapshot, save_snapshot, snapshot_path, snapshot_timestamp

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


def test_snapshot_path_uses_the_utc_date_of_the_header():
    path = snapshot_path(Path("raw"), FEED_TS)
    assert path.as_posix() == f"raw/ingest_date=2026-11-07/{FEED_TS}.pb.gz"


def test_same_snapshot_is_saved_once_and_reads_back(tmp_path):
    first = save_snapshot(tmp_path, FEED_TS, feed_bytes())
    again = save_snapshot(tmp_path, FEED_TS, feed_bytes())
    later = save_snapshot(tmp_path, FEED_TS + 30, feed_bytes(FEED_TS + 30))
    assert first is not None and again is None and later is not None
    assert sorted(p.name for p in tmp_path.rglob("*") if is_snapshot(p)) == [
        f"{FEED_TS}.pb.gz", f"{FEED_TS + 30}.pb.gz",
    ]
    assert not list(tmp_path.rglob("*.partial"))
    assert read_snapshot(first) == feed_bytes()
    assert snapshot_timestamp(first) == FEED_TS


def test_a_snapshot_saved_uncompressed_isnt_saved_again(tmp_path):
    legacy = snapshot_path(tmp_path, FEED_TS).with_suffix("")
    legacy.parent.mkdir(parents=True)
    legacy.write_bytes(feed_bytes())
    assert save_snapshot(tmp_path, FEED_TS, feed_bytes()) is None
    assert read_snapshot(legacy) == feed_bytes()
    assert snapshot_timestamp(legacy) == FEED_TS


def test_gzip_body_is_decompressed_and_plain_body_is_kept():
    assert decompress(gzip.compress(feed_bytes())) == feed_bytes()
    assert decompress(feed_bytes()) == feed_bytes()
