"""
Produce the events of saved raw snapshots, exactly as the collector produced
them, to a feed's topic. Use it to rebuild a topic from raw, or to inject old
events when testing how late data is handled.
"""
import argparse
from pathlib import Path

from confluent_kafka import Producer
from google.transit import gtfs_realtime_pb2

from gtfs_rt.capture import read_snapshot
from gtfs_rt.collect import FEEDS, FLUSH_TIMEOUT_SECONDS, produce, producer_config


def replay(producer, feed_name: str, snapshots: list[Path]) -> int:
    feed = next(f for f in FEEDS if f.name == feed_name)
    emitted = 0
    for path in sorted(snapshots):
        message = gtfs_realtime_pb2.FeedMessage()
        message.ParseFromString(read_snapshot(path))
        events = feed.to_events(message)
        produce(producer, feed.topic, events)
        emitted += len(events)
        print(f"{path.name}: {len(events)} events to {feed.topic}", flush=True)
    return emitted


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Produce events from raw GTFS-RT snapshots.")
    parser.add_argument("feed", choices=[f.name for f in FEEDS])
    parser.add_argument("snapshots", nargs="+", type=Path, help="raw snapshots (.pb.gz or .pb)")
    parser.add_argument("--bootstrap-servers", default="localhost:19092")
    args = parser.parse_args(argv)
    producer = Producer(producer_config(args.bootstrap_servers))
    try:
        replay(producer, args.feed, args.snapshots)
    finally:
        producer.flush(FLUSH_TIMEOUT_SECONDS)


if __name__ == "__main__":
    main()
