"""
Tests for streaming.backfill. They need Spark with Delta Lake, so they run in
the Spark container:

    docker compose -f docker-compose.spark.yml run --rm spark python -m pytest tests/test_backfill.py
"""
import os
from datetime import date

import pytest
from google.transit import gtfs_realtime_pb2

pytestmark = pytest.mark.skipif(
    "SPARK_CONF_DIR" not in os.environ, reason="needs Spark with Delta; run in the Spark container",
)

T = 1795219200  # 2026-11-21T00:00:00Z
DAY = date(2026, 11, 20)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]").appName("test-backfill")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def save_vehicles(raw, feed_ts, readings, compressed=True):
    """A vehicle positions snapshot in the collector's raw layout; readings are (vehicle, timestamp[, lat, lon])."""
    from gtfs_rt.capture import save_snapshot, snapshot_path

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "0.1"
    feed.header.timestamp = feed_ts
    for vehicle_id, timestamp, *position in readings:
        v = feed.entity.add(id=vehicle_id).vehicle
        v.vehicle.id = vehicle_id
        v.position.latitude, v.position.longitude = position or (51.04, -114.07)
        v.timestamp = timestamp
    if compressed:
        save_snapshot(raw / "vehicle_positions", feed_ts, feed.SerializeToString())
    else:
        path = snapshot_path(raw / "vehicle_positions", feed_ts).with_suffix("")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(feed.SerializeToString())


@pytest.fixture
def setup(spark, tmp_path):
    from streaming.feeds import FEEDS
    from streaming.router import create_tables, feed_tables

    raw = tmp_path / "raw"
    # 20 November, ending at midnight UTC. 1340's reading repeats in the next
    # snapshot, saved uncompressed as snapshots were before 19 November. In the
    # last, 8575's reading is plausible for its snapshot but more than 10
    # minutes behind 1467's from the one before.
    save_vehicles(raw, T - 120, [("1340", T - 125), ("1467", T - 121)])
    save_vehicles(raw, T - 90, [("1340", T - 125), ("1467", T - 95)], compressed=False)
    # 8203 reports from (0, 0), off the coast of Africa.
    save_vehicles(raw, T - 60, [("1467", T - 30), ("8203", T - 60, 0.0, 0.0)])
    save_vehicles(raw, T - 50, [("8575", T - 50 - 595)])
    # 21 November, outside the range.
    save_vehicles(raw, T + 30, [("1340", T + 25)])

    def table(name):
        schema, _, rest = name.partition(".")
        return f"delta.`{tmp_path}/tables/{schema}/{rest}`"

    feed = FEEDS["vehicle_positions"]
    create_tables(spark, feed, feed_tables(feed, table))
    return raw, table, feed


def run(spark, setup, start=DAY, end=DAY):
    from streaming.backfill import backfill

    raw, table, feed = setup
    return backfill(spark, feed, raw, table, start, end)


def rows(spark, table, name):
    return sorted(tuple(r) for r in spark.table(table(name)).drop("_ingest_time").collect())


def test_replay_routes_repeats_and_late_events(spark, setup):
    _, table, _ = setup
    run(spark, setup)
    silver = spark.table(table("silver.rt_vehicle_positions"))
    assert sorted((r.vehicle_id, r.feed_timestamp) for r in silver.collect()) == [
        ("1340", T - 120), ("1467", T - 120), ("1467", T - 90), ("1467", T - 60),
    ]
    late = spark.table(table("silver.rt_vehicle_positions_late")).collect()
    assert [(r.vehicle_id, r.lateness_seconds) for r in late] == [("8575", 15)]
    quarantined = spark.table(table("silver.rt_vehicle_positions_quarantine")).collect()
    assert [(r.vehicle_id, r.reasons) for r in quarantined] == [("8203", ["position outside Calgary"])]
    gold = spark.table(table("gold.rt_vehicles_active_minutely")).collect()
    assert sum(r.positions for r in gold) == 4


def test_a_rerun_gives_the_same_rows_and_fingerprints(spark, setup):
    _, table, _ = setup
    first = run(spark, setup)
    before = rows(spark, table, "silver.rt_vehicle_positions")
    second = run(spark, setup)
    assert second == first
    assert rows(spark, table, "silver.rt_vehicle_positions") == before


def test_only_the_requested_days_are_replaced(spark, setup):
    _, table, _ = setup
    run(spark, setup, DAY, date(2026, 11, 21))
    run(spark, setup, DAY, DAY)
    dates = sorted({r.event_date for r in spark.table(table("silver.rt_vehicle_positions")).collect()})
    assert dates == [DAY, date(2026, 11, 21)]


def test_a_range_gives_the_same_rows_as_its_days_one_by_one(spark, setup, tmp_path):
    from streaming.backfill import backfill
    from streaming.router import create_tables, feed_tables

    raw, table, feed = setup
    run(spark, setup, DAY, date(2026, 11, 21))

    def by_day(name):
        schema, _, rest = name.partition(".")
        return f"delta.`{tmp_path}/by_day/{schema}/{rest}`"

    create_tables(spark, feed, feed_tables(feed, by_day))
    for day in (DAY, date(2026, 11, 21)):
        backfill(spark, feed, raw, by_day, day, day)
    for name in ("silver.rt_vehicle_positions", "silver.rt_vehicle_positions_late",
                 "silver.rt_vehicle_positions_quarantine"):
        assert rows(spark, by_day, name) == rows(spark, table, name)
