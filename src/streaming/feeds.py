"""
Spark schemas for the GTFS-Realtime events in docs/contracts/, the event time
each feed's records are processed by, and the contracts' validation rules.
"""
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

# A vehicle timestamp further than this from its snapshot's header time is
# not trusted as event time; the contract's own validity bounds.
MAX_READING_AGE_SECONDS = 600
MAX_READING_LEAD_SECONDS = 30
# Every stop in the static feed, Chestermere included, plus about 5 km.
CALGARY_LATITUDE = (50.80, 51.25)
CALGARY_LONGITUDE = (-114.35, -113.75)


def _fields(*specs) -> list[StructField]:
    return [StructField(name, kind) for name, kind in specs]


_ENVELOPE_AND_TRIP = (
    ("feed_timestamp", LongType()),
    ("entity_id", StringType()),
    ("trip_id", StringType()),
    ("route_id", StringType()),
    ("direction_id", IntegerType()),
    ("start_time", StringType()),
    ("start_date", StringType()),
    ("schedule_relationship", StringType()),
)

VEHICLE_POSITION = StructType(_fields(
    *_ENVELOPE_AND_TRIP,
    ("vehicle_id", StringType()),
    ("vehicle_label", StringType()),
    ("license_plate", StringType()),
    # Written as 32-bit floats in short decimal form; doubles keep the digits.
    ("latitude", DoubleType()),
    ("longitude", DoubleType()),
    ("bearing", DoubleType()),
    ("odometer", DoubleType()),
    ("speed", DoubleType()),
    ("current_stop_sequence", LongType()),
    ("stop_id", StringType()),
    ("current_status", StringType()),
    ("timestamp", LongType()),
    ("congestion_level", StringType()),
    ("occupancy_status", StringType()),
))

STOP_TIME_UPDATE = StructType(_fields(
    ("stop_sequence", LongType()),
    ("stop_id", StringType()),
    ("arrival_time", LongType()),
    ("arrival_delay", IntegerType()),
    ("departure_time", LongType()),
    ("departure_delay", IntegerType()),
    ("schedule_relationship", StringType()),
))

TRIP_UPDATE = StructType(_fields(
    *_ENVELOPE_AND_TRIP,
    ("vehicle_id", StringType()),
    ("timestamp", LongType()),
    ("delay", IntegerType()),
    ("stop_time_updates", ArrayType(STOP_TIME_UPDATE)),
))


def vehicle_event_time() -> tuple[Column, Column]:
    """The vehicle's own timestamp when it's plausible, else the snapshot's."""
    plausible = F.col("timestamp").between(
        F.col("feed_timestamp") - MAX_READING_AGE_SECONDS,
        F.col("feed_timestamp") + MAX_READING_LEAD_SECONDS,
    )
    source = F.when(plausible, F.lit("vehicle")).otherwise(F.lit("feed"))
    seconds = F.when(plausible, F.col("timestamp")).otherwise(F.col("feed_timestamp"))
    return F.timestamp_seconds(seconds), source


def feed_event_time() -> tuple[Column, Column]:
    """TripUpdates carry no usable per-trip time; the snapshot's is used."""
    return F.timestamp_seconds(F.col("feed_timestamp")), F.lit("feed")


def _broken(condition: Column) -> Column:
    # A rule on a field the event doesn't have is met.
    return F.coalesce(condition, F.lit(False))


def vehicle_rules() -> list[tuple[str, Column]]:
    """(reason, rule broken) for the vehicle positions contract."""
    lat, lon = F.col("latitude"), F.col("longitude")
    return [
        ("missing vehicle_id", F.col("vehicle_id").isNull()),
        ("position missing latitude or longitude", lat.isNull() != lon.isNull()),
        ("position outside Calgary", _broken(~(lat.between(*CALGARY_LATITUDE) & lon.between(*CALGARY_LONGITUDE)))),
    ]


def trip_update_rules() -> list[tuple[str, Column]]:
    """(reason, rule broken) for the TripUpdates contract."""
    return [
        ("missing trip_id", F.col("trip_id").isNull()),
        ("missing stop_time_updates", F.col("stop_time_updates").isNull()),
        ("stop time update without stop_sequence or stop_id", _broken(F.exists(
            "stop_time_updates", lambda s: s["stop_sequence"].isNull() & s["stop_id"].isNull()))),
        ("stop_sequence not increasing", _broken(F.expr(
            "size(stop_time_updates) > 1 and exists(sequence(1, size(stop_time_updates) - 1),"
            " i -> stop_time_updates[i].stop_sequence <= stop_time_updates[i - 1].stop_sequence)"))),
    ]


@dataclass(frozen=True)
class StreamFeed:
    name: str
    topic: str
    schema: StructType
    identity: tuple[str, ...]  # columns that identify one record
    event_time: Callable[[], tuple[Column, Column]]
    rules: Callable[[], list[tuple[str, Column]]]


FEEDS = {
    feed.name: feed
    for feed in (
        # A reading is one vehicle at one time; consecutive snapshots repeat
        # a reading until the vehicle reports again.
        StreamFeed("vehicle_positions", "gtfs-rt.vehicle-positions", VEHICLE_POSITION,
                   ("vehicle_id", "event_time"), vehicle_event_time, vehicle_rules),
        # The feed can carry two different updates for one trip under the
        # same entity ID, so only an identical event counts as a repeat.
        StreamFeed("trip_updates", "gtfs-rt.trip-updates", TRIP_UPDATE,
                   tuple(f.name for f in TRIP_UPDATE.fields), feed_event_time, trip_update_rules),
    )
}
