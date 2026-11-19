"""
Failure injection for the streaming jobs. `inject` produces malformed and
rule-breaking events to the live topics, each tagged fault-<run>-<nn>.
`check` then reports where each one went: it should be in its feed's
_quarantine table with the expected reason, and in no Silver or _late table,
while Silver keeps receiving the real feed.

    python -m streaming.faults inject
    python -m streaming.faults check <run>
"""
import argparse
import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

from streaming.feeds import FEEDS

# Downtown Calgary, and Lethbridge, about 175 km away.
CALGARY = {"latitude": 51.0447, "longitude": -114.0719}
LETHBRIDGE = {"latitude": 49.6935, "longitude": -112.8418}
STOPS = [{"stop_sequence": 1, "stop_id": "1"}, {"stop_sequence": 2, "stop_id": "2"}]


@dataclass(frozen=True)
class Fault:
    name: str
    feed: str
    payload: Callable[[str, int], bytes]  # (tag, feed timestamp) -> record value
    reason: str


def _json(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()


def _vehicle(tag: str, ts: int, drop: str | None = None, **fields) -> bytes:
    event = {"feed_timestamp": ts, "entity_id": tag, "vehicle_id": tag, **CALGARY, **fields}
    event.pop(drop, None)
    return _json(event)


def _trip(tag: str, ts: int, drop: str | None = None, **fields) -> bytes:
    event = {"feed_timestamp": ts, "entity_id": tag, "trip_id": tag, "stop_time_updates": STOPS, **fields}
    event.pop(drop, None)
    return _json(event)


FAULTS = (
    Fault("not JSON", "vehicle_positions", lambda tag, ts: f"{tag} is not JSON".encode(), "malformed JSON"),
    Fault("cut off mid-record", "vehicle_positions", lambda tag, ts: _vehicle(tag, ts)[:-12], "malformed JSON"),
    Fault("feed_timestamp not a number", "vehicle_positions",
          lambda tag, ts: _vehicle(tag, ts, feed_timestamp="yesterday"), "malformed JSON"),
    Fault("no feed_timestamp", "vehicle_positions",
          lambda tag, ts: _vehicle(tag, ts, drop="feed_timestamp"), "missing feed_timestamp"),
    Fault("no vehicle_id", "vehicle_positions",
          lambda tag, ts: _vehicle(tag, ts, drop="vehicle_id"), "missing vehicle_id"),
    Fault("position in Lethbridge", "vehicle_positions",
          lambda tag, ts: _vehicle(tag, ts, **LETHBRIDGE), "position outside Calgary"),
    Fault("latitude without longitude", "vehicle_positions",
          lambda tag, ts: _vehicle(tag, ts, drop="longitude"), "position missing latitude or longitude"),
    Fault("no trip_id", "trip_updates", lambda tag, ts: _trip(tag, ts, drop="trip_id"), "missing trip_id"),
    Fault("stop_time_updates not a list", "trip_updates",
          lambda tag, ts: _trip(tag, ts, stop_time_updates="none"), "malformed JSON"),
    Fault("stop without sequence or id", "trip_updates",
          lambda tag, ts: _trip(tag, ts, stop_time_updates=[{"departure_time": ts}]),
          "stop time update without stop_sequence or stop_id"),
    Fault("stops out of order", "trip_updates",
          lambda tag, ts: _trip(tag, ts, stop_time_updates=STOPS[::-1]), "stop_sequence not increasing"),
)


def tag(run: int, n: int) -> str:
    return f"fault-{run}-{n:02d}"


def inject(producer, run: int) -> None:
    """Produce each fault, its feed timestamp the run's, and wait until the broker has them all."""
    failures = []
    for n, fault in enumerate(FAULTS, 1):
        topic = FEEDS[fault.feed].topic
        producer.produce(topic, value=fault.payload(tag(run, n), run), key=tag(run, n),
                         on_delivery=lambda error, _: error and failures.append(error))
        print(f"{tag(run, n)} to {topic}: {fault.name}", flush=True)
    undelivered = producer.flush(30)
    if failures or undelivered:
        raise RuntimeError(f"{len(failures)} failed and {undelivered} undelivered of {len(FAULTS)} faults")


def check(spark, table, run: int) -> bool:
    """Print where each fault went; True when every one is quarantined as expected and nowhere else."""
    from pyspark.sql import functions as F

    day = datetime.fromtimestamp(run, timezone.utc).date().isoformat()
    pattern = f"fault-{run}-\\d\\d"
    found: dict[str, list[str]] = {}
    in_silver: set[str] = set()
    for name in FEEDS:
        silver = f"silver.rt_{name}"
        rows = (spark.table(table(f"{silver}_quarantine"))
                .where(F.col("raw_value").contains(f"fault-{run}-"))
                .select(F.regexp_extract("raw_value", pattern, 0).alias("tag"), "reasons").collect())
        for row in rows:
            found[row.tag] = row.reasons
        for t in (silver, f"{silver}_late"):
            in_silver |= {r.entity_id for r in spark.table(table(t))
                          .where((F.col("event_date") >= day) & F.col("entity_id").startswith(f"fault-{run}-"))
                          .select("entity_id").collect()}

    ok = True
    for n, fault in enumerate(FAULTS, 1):
        t = tag(run, n)
        reasons = found.get(t)
        passed = reasons == [fault.reason] and t not in in_silver
        ok &= passed
        where = f"quarantined: {', '.join(reasons)}" if reasons else "not quarantined"
        if t in in_silver:
            where += "; also in Silver"
        print(f"{'PASS' if passed else 'FAIL'} {t} {fault.name}: {where}")

    latest = spark.table(table("silver.rt_vehicle_positions")).where(F.col("event_date") >= day) \
        .agg(F.max("event_time")).first()[0]
    if latest is not None:
        behind = datetime.now(timezone.utc).replace(tzinfo=None) - latest
        print(f"Silver vehicle positions: latest event {latest:%H:%M:%S} UTC, {behind // timedelta(seconds=1)} s ago")
    return ok


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Inject faulty events and check they were quarantined.")
    commands = parser.add_subparsers(dest="command", required=True)
    injecting = commands.add_parser("inject")
    injecting.add_argument("--bootstrap-servers", default="redpanda-0:9092")
    checking = commands.add_parser("check")
    checking.add_argument("run", type=int, help="the run number inject printed")
    checking.add_argument("--table-root", default="data/streaming/tables")
    args = parser.parse_args(argv)

    if args.command == "inject":
        from confluent_kafka import Producer

        from gtfs_rt.collect import producer_config

        run = int(time.time())
        inject(Producer(producer_config(args.bootstrap_servers)), run)
        print(f"run {run}: check after the next Silver batch with\n"
              f"    python -m streaming.faults check {run}")
        return

    from pyspark.sql import SparkSession

    from streaming.run import table as table_name

    def table(name):
        return table_name(argparse.Namespace(catalog=None, table_root=args.table_root), name)

    spark = (SparkSession.builder.appName("gtfs-rt-faults")
             .config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
    try:
        ok = check(spark, table, args.run)
    finally:
        spark.stop()
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
