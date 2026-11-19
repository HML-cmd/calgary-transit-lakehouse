"""
Tests for the streaming jobs. Kafka options are checked anywhere; event time
and routing need Spark with Delta Lake, so they run in the Spark container:

    docker compose -f docker-compose.spark.yml run --rm spark python -m pytest tests/test_streaming.py
"""
import json
import os
from datetime import datetime

import pytest

from streaming.run import kafka_options

FEED_TS = 1795037392  # 2026-11-18T21:29:52Z

# The Spark container sets SPARK_CONF_DIR, which loads Delta Lake.
needs_spark = pytest.mark.skipif(
    "SPARK_CONF_DIR" not in os.environ, reason="needs Spark with Delta; run in the Spark container",
)


def test_local_broker_needs_no_credentials():
    options = kafka_options("redpanda-0:9092", "gtfs-rt.vehicle-positions")
    assert options["subscribe"] == "gtfs-rt.vehicle-positions"
    assert options["startingOffsets"] == "earliest"
    assert "kafka.security.protocol" not in options


def test_event_hubs_uses_the_connection_string_and_databricks_shaded_module(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4")
    options = kafka_options("ns.servicebus.windows.net:9093", "t", "Endpoint=sb://ns/;SharedAccessKey=k")
    assert options["kafka.security.protocol"] == "SASL_SSL"
    assert options["kafka.sasl.jaas.config"].startswith(
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        'username="$ConnectionString" password="Endpoint=sb://ns/;SharedAccessKey=k";')


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("warehouse")
    session = (
        SparkSession.builder.master("local[2]").appName("test-streaming")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def bronze(spark, feed, events):
    """A Bronze batch: the events as the bronze query would have parsed them."""
    from streaming.run import parse

    rows = [(json.dumps(e).encode(), datetime(2026, 11, 18, 21, 30), 0, i) for i, e in enumerate(events)]
    kafka = spark.createDataFrame(rows, "value binary, timestamp timestamp, partition int, offset bigint")
    return parse(kafka, feed)


def vehicle(vehicle_id, feed_ts, timestamp=None):
    event = {"feed_timestamp": feed_ts, "entity_id": vehicle_id, "vehicle_id": vehicle_id,
             "latitude": 51.04, "longitude": -114.07}
    if timestamp is not None:
        event["timestamp"] = timestamp
    return event


@needs_spark
def test_vehicle_timestamp_is_event_time_only_when_plausible(spark):
    from streaming.feeds import FEEDS
    from streaming.router import with_event_time

    feed = FEEDS["vehicle_positions"]
    events = [
        vehicle("1340", FEED_TS, FEED_TS - 10),   # recent reading
        vehicle("8352", FEED_TS),                 # no timestamp
        vehicle("8575", FEED_TS, 574161664),      # 1988
        vehicle("1467", FEED_TS, FEED_TS + 120),  # ahead of the snapshot
    ]
    rows = {r.vehicle_id: r for r in with_event_time(bronze(spark, feed, events), feed).collect()}
    assert rows["1340"].event_time_source == "vehicle"
    assert rows["1340"].event_time == datetime.utcfromtimestamp(FEED_TS - 10)
    for vehicle_id in ("8352", "8575", "1467"):
        assert rows[vehicle_id].event_time_source == "feed"
        assert rows[vehicle_id].event_time == datetime.utcfromtimestamp(FEED_TS)


@pytest.fixture
def tables(request):
    from streaming.router import Tables

    name = request.node.name[5:40]
    return Tables(silver=f"silver_{name}", late=f"late_{name}", progress=f"progress_{name}")


def route(spark, feed_name, tables, batch_id, events):
    from streaming.feeds import FEEDS
    from streaming.router import create_tables
    from streaming.router import route as route_batch

    feed = FEEDS[feed_name]
    create_tables(spark, feed, tables)
    route_batch(spark, feed, tables, "q", bronze(spark, feed, events), batch_id)


@needs_spark
def test_late_events_go_to_the_late_table_and_repeats_are_dropped(spark, tables):
    # Batch 0 sets the latest event time; a reading repeated by the next
    # snapshot is the same record.
    route(spark, "vehicle_positions", tables, 0, [
        vehicle("1340", FEED_TS, FEED_TS - 10),
        vehicle("1340", FEED_TS + 30, FEED_TS - 10),
        vehicle("1467", FEED_TS, FEED_TS - 5),
    ])
    # Batch 1: one reading 15 minutes before batch 0's latest, one current.
    route(spark, "vehicle_positions", tables, 1, [
        vehicle("8352", FEED_TS - 900),
        vehicle("1340", FEED_TS + 60, FEED_TS + 50),
    ])

    silver = sorted((r.vehicle_id, r.event_time) for r in spark.table(tables.silver).collect())
    assert silver == [
        ("1340", datetime.utcfromtimestamp(FEED_TS - 10)),
        ("1340", datetime.utcfromtimestamp(FEED_TS + 50)),
        ("1467", datetime.utcfromtimestamp(FEED_TS - 5)),
    ]
    # The repeat keeps the earlier snapshot's copy, as a rebuild would.
    repeated = [r.feed_timestamp for r in spark.table(tables.silver).collect()
                if r.vehicle_id == "1340" and r.event_time == datetime.utcfromtimestamp(FEED_TS - 10)]
    assert repeated == [FEED_TS]
    # The watermark is batch 0's latest event time less 10 minutes.
    late = spark.table(tables.late).collect()
    assert [(r.vehicle_id, r.lateness_seconds, r.batch_id) for r in late] == [("8352", 295, 1)]
    progress = spark.table(tables.progress).orderBy("batch_id").collect()
    assert progress[0].watermark is None
    assert progress[1].watermark == datetime.utcfromtimestamp(FEED_TS - 5 - 600)


@needs_spark
def test_a_retried_batch_writes_nothing_twice(spark, tables):
    batch = [vehicle("1340", FEED_TS, FEED_TS - 10)]
    route(spark, "vehicle_positions", tables, 0, batch)
    late_batch = [vehicle("1340", FEED_TS + 900, FEED_TS + 890), vehicle("8352", FEED_TS - 900)]
    route(spark, "vehicle_positions", tables, 1, late_batch)
    route(spark, "vehicle_positions", tables, 1, late_batch)
    assert spark.table(tables.silver).count() == 2
    assert spark.table(tables.late).count() == 1
    assert spark.table(tables.progress).count() == 2


@needs_spark
def test_two_updates_for_one_trip_in_a_snapshot_are_both_kept(spark, tables):
    def update(stops):
        return {"feed_timestamp": FEED_TS, "entity_id": "75670260", "trip_id": "75670260",
                "schedule_relationship": "SCHEDULED",
                "stop_time_updates": [{"stop_sequence": s, "departure_time": FEED_TS + 60 * s} for s in stops]}

    route(spark, "trip_updates", tables, 0, [update([1, 2]), update(range(1, 51)), update([1, 2])])
    sizes = sorted(len(r.stop_time_updates) for r in spark.table(tables.silver).collect())
    assert sizes == [2, 50]
