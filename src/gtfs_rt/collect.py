"""
Poll Calgary Transit's GTFS-Realtime feeds and emit each new snapshot as JSON
events to the local Redpanda broker, one topic per feed.

Each snapshot is saved to raw before its events are produced, so events lost
to a broker outage can be rebuilt from raw. A snapshot is emitted once per
run; after a restart the current snapshot is emitted again, so consumers must
tolerate duplicates.

The city sometimes serves a feed file it hasn't finished uploading, for longer
than a few seconds. A poll that fails is retried every RETRY_SECONDS until the
next scheduled poll, without holding up the other feed.
"""
import argparse
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from google.transit import gtfs_realtime_pb2

from gtfs_rt.capture import TRIP_UPDATES_URL, fetch, fetch_snapshot, save_snapshot
from gtfs_rt.events import to_json, trip_update_events, vehicle_position_events

VEHICLE_POSITIONS_URL = "https://data.calgary.ca/download/am7c-qe3u/application%2Foctet-stream"
RAW_ROOT = Path("data/raw/gtfs-rt")
PARTITIONS = 3
RETENTION_MS = 7 * 24 * 3600 * 1000
FLUSH_TIMEOUT_SECONDS = 30
RETRY_SECONDS = 10


@dataclass(frozen=True)
class Feed:
    name: str  # raw folder under RAW_ROOT
    url: str
    topic: str
    interval: int  # seconds between polls
    to_events: Callable[[gtfs_realtime_pb2.FeedMessage], list[tuple[str | None, dict]]]


FEEDS = (
    # Vehicle positions are small (about 20 KB), so poll as often as the city
    # republishes them.
    Feed("vehicle_positions", VEHICLE_POSITIONS_URL, "gtfs-rt.vehicle-positions", 30, vehicle_position_events),
    # TripUpdates are about 1 MB; once a minute matches gtfs_rt.capture.
    Feed("trip_updates", TRIP_UPDATES_URL, "gtfs-rt.trip-updates", 60, trip_update_events),
)


def produce(producer, topic: str, events: list[tuple[str | None, dict]]) -> None:
    """Produce the events and wait until the broker has acknowledged them all."""
    failures = []

    def on_delivery(error, _message):
        if error is not None:
            failures.append(error)

    for key, event in events:
        while True:
            try:
                producer.produce(topic, value=to_json(event), key=key, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let deliveries drain
                producer.poll(1)
        producer.poll(0)
    undelivered = producer.flush(FLUSH_TIMEOUT_SECONDS)
    if failures or undelivered:
        raise RuntimeError(f"{len(failures)} failed and {undelivered} undelivered of {len(events)} events"
                           + (f": {failures[0]}" if failures else ""))


def collect_once(feed: Feed, producer, raw_root: Path, last_timestamp: int | None, fetcher=fetch) -> tuple[int, int]:
    """Fetch the feed; if its header timestamp is new, save it and emit its events.

    Returns the header timestamp and the number of events emitted.
    """
    snapshot = fetch_snapshot(lambda: fetcher(feed.url), attempts=1)
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(snapshot)
    timestamp = message.header.timestamp
    if timestamp == last_timestamp:
        return timestamp, 0
    save_snapshot(raw_root / feed.name, snapshot)
    events = feed.to_events(message)
    produce(producer, feed.topic, events)
    return timestamp, len(events)


def run(producer, feeds=FEEDS, raw_root: Path = RAW_ROOT, minutes: float | None = None,
        fetcher=fetch, clock=time.monotonic, sleep=time.sleep) -> None:
    start = clock()
    deadline = None if minutes is None else start + minutes * 60
    due = {feed.name: start for feed in feeds}
    last: dict[str, int] = {}
    while True:
        feed = min(feeds, key=lambda f: due[f.name])
        if deadline is not None and due[feed.name] >= deadline:
            return
        wait = due[feed.name] - clock()
        if wait > 0:
            sleep(wait)
        # Schedule from the plan, not from now, so polls don't drift; after a
        # stall, skip the missed polls instead of running them back to back.
        planned = max(due[feed.name] + feed.interval, clock())
        stamp = f"{datetime.now(timezone.utc):%H:%M:%S}"
        try:
            timestamp, emitted = collect_once(feed, producer, raw_root, last.get(feed.name), fetcher)
        except Exception as error:  # one failed poll shouldn't stop the collector
            due[feed.name] = min(planned, clock() + RETRY_SECONDS)
            print(f"{stamp} {feed.name} skipped: {error}", flush=True)
            continue
        due[feed.name] = planned
        if emitted:
            last[feed.name] = timestamp
            print(f"{stamp} {feed.name} {timestamp}: {emitted} events to {feed.topic}", flush=True)


def ensure_topics(admin, feeds=FEEDS) -> None:
    """Create the feed topics if they don't exist; existing topics are left as they are."""
    topics = [
        NewTopic(feed.topic, num_partitions=PARTITIONS, replication_factor=1,
                 config={"retention.ms": str(RETENTION_MS)})
        for feed in feeds
    ]
    for topic, future in admin.create_topics(topics, request_timeout=30).items():
        try:
            future.result()
            print(f"created topic {topic}", flush=True)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Emit GTFS-RT snapshots as JSON events to Kafka.")
    parser.add_argument("--bootstrap-servers", default="localhost:19092")
    parser.add_argument("--minutes", type=float, help="stop after this long (default: run until stopped)")
    args = parser.parse_args(argv)

    ensure_topics(AdminClient({"bootstrap.servers": args.bootstrap_servers}))
    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "client.id": "gtfs-rt-collector",
        # Idempotence implies acks=all and keeps retries from writing duplicates.
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 50,
    })
    try:
        run(producer, minutes=args.minutes)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(FLUSH_TIMEOUT_SECONDS)


if __name__ == "__main__":
    main()
