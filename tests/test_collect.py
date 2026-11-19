"""
Tests for gtfs_rt.events and gtfs_rt.collect. Feeds are shaped like
Calgary's: vehicle positions carry only a trip ID, a position, a timestamp and
a vehicle ID, and many vehicles report a timestamp from 1988.
"""
import itertools
import json
from concurrent.futures import Future

import pytest
from confluent_kafka import KafkaError, KafkaException
from google.transit import gtfs_realtime_pb2

from gtfs_rt.capture import save_snapshot
from gtfs_rt.collect import Feed, ensure_topics, produce, producer_config, run
from gtfs_rt.events import to_json, trip_update_events, vehicle_position_events
from gtfs_rt.replay import replay

FEED_TS = 1794271752  # 2026-11-10T00:49:12Z
VP_URL = "vp"
TU_URL = "tu"


def vehicle_feed(timestamp=FEED_TS):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "0.1"
    feed.header.timestamp = timestamp

    moving = feed.entity.add(id="75670262").vehicle
    moving.trip.trip_id = "75670262"
    moving.position.latitude = 51.0130844
    moving.position.longitude = -114.17997
    moving.timestamp = timestamp - 15
    moving.vehicle.id = "1467"

    old_clock = feed.entity.add(id="75670296").vehicle
    old_clock.trip.trip_id = "75670296"
    old_clock.position.latitude = 51.0715866
    old_clock.position.longitude = -113.960976
    old_clock.timestamp = 574161664
    old_clock.vehicle.id = "8575"

    no_position = feed.entity.add(id="3").vehicle
    no_position.vehicle.id = "1500"
    no_position.timestamp = timestamp
    return feed


def trip_feed(timestamp=FEED_TS):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "0.1"
    feed.header.timestamp = timestamp

    running = feed.entity.add(id="75670267").trip_update
    running.trip.trip_id = "75670267"
    running.trip.route_id = "48"
    running.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.SCHEDULED
    first = running.stop_time_update.add(stop_sequence=1, stop_id="7570")
    first.arrival.time = -1
    first.departure.time = 1794362640
    first.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SCHEDULED
    skipped = running.stop_time_update.add(stop_sequence=2, stop_id="6211")
    skipped.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED

    canceled = feed.entity.add(id="1").trip_update
    canceled.trip.trip_id = "999"
    canceled.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED
    return feed


def test_vehicle_position_event_has_the_contract_fields_the_feed_sets():
    events = vehicle_position_events(vehicle_feed())
    assert [key for key, _ in events] == ["1467", "8575", "1500"]
    assert events[0][1] == {
        "feed_timestamp": FEED_TS,
        "entity_id": "75670262",
        "trip_id": "75670262",
        "vehicle_id": "1467",
        "latitude": 51.013084,
        "longitude": -114.17997,
        "timestamp": FEED_TS - 15,
    }


def test_vehicle_values_are_kept_as_sent():
    events = dict(vehicle_position_events(vehicle_feed()))
    assert events["8575"]["timestamp"] == 574161664
    # No Position submessage: no coordinates, rather than 0.0.
    assert "latitude" not in events["1500"] and "longitude" not in events["1500"]


def test_trip_update_event_nests_stop_time_updates_and_names_enums():
    events = dict(trip_update_events(trip_feed()))
    running = events["75670267"]
    assert running["route_id"] == "48"
    assert running["schedule_relationship"] == "SCHEDULED"
    assert running["stop_time_updates"] == [
        {"stop_sequence": 1, "stop_id": "7570", "arrival_time": -1,
         "departure_time": 1794362640, "schedule_relationship": "SCHEDULED"},
        {"stop_sequence": 2, "stop_id": "6211", "schedule_relationship": "SKIPPED"},
    ]
    assert events["999"]["schedule_relationship"] == "CANCELED"
    assert events["999"]["stop_time_updates"] == []


def test_events_are_compact_and_the_same_on_replay():
    snapshot = vehicle_feed().SerializeToString()

    def encode():
        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(snapshot)
        return [to_json(event) for _, event in vehicle_position_events(feed)]

    first = encode()
    assert first == encode()
    assert b" " not in first[0]
    assert json.loads(first[0])["latitude"] == 51.013084


class FakeProducer:
    def __init__(self, error=None):
        self.records, self.callbacks, self.error = [], [], error

    def produce(self, topic, value, key, on_delivery):
        self.records.append((topic, key, json.loads(value)))
        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        for callback in self.callbacks:
            callback(self.error, None)
        self.callbacks = []
        return 0


def test_produce_raises_when_the_broker_rejects_events():
    with pytest.raises(RuntimeError, match="3 failed"):
        produce(FakeProducer(error="broker down"), "t", vehicle_position_events(vehicle_feed()))


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


FEEDS = (
    Feed("vehicle_positions", VP_URL, "vp-topic", 30, vehicle_position_events),
    Feed("trip_updates", TU_URL, "tu-topic", 60, trip_update_events),
)


def test_run_polls_each_feed_on_its_interval_and_emits_new_snapshots_once(tmp_path, capsys):
    clock = FakeClock()
    polls = []
    # Vehicle positions: new, unchanged, unreadable twice, then new.
    # Trip updates: the same snapshot every time.
    vp = iter([vehicle_feed(), vehicle_feed(), None, None, vehicle_feed(FEED_TS + 60)])
    tu = itertools.repeat(trip_feed())

    def fetcher(url):
        polls.append((round(clock.now), url))
        feed = next(vp if url == VP_URL else tu)
        return b"<html>busy</html>" if feed is None else feed.SerializeToString()

    producer = FakeProducer()
    run(producer, FEEDS, tmp_path, minutes=1.5, fetcher=fetcher, clock=clock, sleep=clock.sleep)

    # The failed poll at 60 s is retried at 70 and 80; the next one stays at 90.
    assert polls == [(0, VP_URL), (0, TU_URL), (30, VP_URL), (60, VP_URL), (60, TU_URL), (70, VP_URL), (80, VP_URL)]
    assert [topic for topic, _, _ in producer.records] == ["vp-topic"] * 3 + ["tu-topic"] * 2 + ["vp-topic"] * 3
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.pb.gz")) == [
        f"trip_updates/ingest_date=2026-11-10/{FEED_TS}.pb.gz",
        f"vehicle_positions/ingest_date=2026-11-10/{FEED_TS}.pb.gz",
        f"vehicle_positions/ingest_date=2026-11-10/{FEED_TS + 60}.pb.gz",
    ]
    out = capsys.readouterr().out
    assert out.count("vehicle_positions skipped") == 2
    assert "17 bytes, first bytes '3c68746d6c3e6275'" in out


def failed(code):
    future = Future()
    future.set_exception(KafkaException(KafkaError(code)))
    return future


class FakeAdmin:
    def __init__(self, results):
        self.results = results
        self.created = []

    def create_topics(self, topics, request_timeout):
        self.created = topics
        return dict(zip([t.topic for t in topics], self.results))


def test_existing_topics_are_left_alone():
    done = Future()
    done.set_result(None)
    admin = FakeAdmin([done, failed(KafkaError.TOPIC_ALREADY_EXISTS)])
    ensure_topics(admin, FEEDS)
    assert [(t.topic, t.num_partitions) for t in admin.created] == [("vp-topic", 3), ("tu-topic", 3)]


def test_other_topic_errors_are_raised():
    with pytest.raises(KafkaException):
        ensure_topics(FakeAdmin([failed(KafkaError._TIMED_OUT), failed(KafkaError._TIMED_OUT)]), FEEDS)


def test_event_hubs_producer_authenticates_and_sends_uncompressed():
    config = producer_config("ns.servicebus.windows.net:9093", "Endpoint=sb://ns/;SharedAccessKey=k")
    assert config["sasl.username"] == "$ConnectionString"
    assert config["security.protocol"] == "SASL_SSL"
    assert config["compression.type"] == "none"
    assert producer_config("localhost:19092")["compression.type"] == "zstd"


def test_replay_produces_what_the_collector_produced(tmp_path):
    snapshot = save_snapshot(tmp_path, FEED_TS, vehicle_feed().SerializeToString())
    collected, replayed = FakeProducer(), FakeProducer()
    produce(collected, "gtfs-rt.vehicle-positions", vehicle_position_events(vehicle_feed()))
    replay(replayed, "vehicle_positions", [snapshot])
    assert replayed.records == collected.records
