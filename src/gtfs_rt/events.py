"""
Turn a GTFS-Realtime FeedMessage into JSON events, one per entity, in the
shapes defined in docs/contracts/.

An event is a function of the snapshot alone: replaying a raw snapshot yields
the same bytes. When an event was collected is the Kafka record's timestamp,
not a field. Fields the feed leaves unset are omitted, enums are names, and
times are epoch seconds as sent, -1 included.
"""
import json
import struct

from google.protobuf.descriptor import FieldDescriptor
from google.transit import gtfs_realtime_pb2


def _float32(value: float) -> float:
    # Protobuf floats are 32-bit; print the shortest decimal that maps back to
    # the same float, e.g. 51.013084 rather than 51.013084411621094.
    for digits in range(6, 10):
        text = f"{value:.{digits}g}"
        if struct.unpack("f", struct.pack("f", float(text)))[0] == value:
            return float(text)
    return value


def _value(message, field: str):
    if not message.HasField(field):
        return None
    value = getattr(message, field)
    descriptor = message.DESCRIPTOR.fields_by_name[field]
    if descriptor.enum_type is not None:
        return descriptor.enum_type.values_by_number[value].name
    if descriptor.type == FieldDescriptor.TYPE_FLOAT:
        return _float32(value)
    return value


def _event(pairs) -> dict:
    return {name: value for name, value in pairs if value is not None}


def _trip_fields(trip):
    return [
        ("trip_id", _value(trip, "trip_id")),
        ("route_id", _value(trip, "route_id")),
        ("direction_id", _value(trip, "direction_id")),
        ("start_time", _value(trip, "start_time")),
        ("start_date", _value(trip, "start_date")),
        ("schedule_relationship", _value(trip, "schedule_relationship")),
    ]


def vehicle_position_events(feed: gtfs_realtime_pb2.FeedMessage) -> list[tuple[str | None, dict]]:
    """(vehicle_id, event) for each VehiclePosition entity."""
    events = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        vehicle = entity.vehicle
        descriptor = vehicle.vehicle
        position = vehicle.position
        event = _event([
            ("feed_timestamp", _value(feed.header, "timestamp")),
            ("entity_id", entity.id),
            *_trip_fields(vehicle.trip),
            ("vehicle_id", _value(descriptor, "id")),
            ("vehicle_label", _value(descriptor, "label")),
            ("license_plate", _value(descriptor, "license_plate")),
            ("latitude", _value(position, "latitude")),
            ("longitude", _value(position, "longitude")),
            ("bearing", _value(position, "bearing")),
            ("odometer", _value(position, "odometer")),
            ("speed", _value(position, "speed")),
            ("current_stop_sequence", _value(vehicle, "current_stop_sequence")),
            ("stop_id", _value(vehicle, "stop_id")),
            ("current_status", _value(vehicle, "current_status")),
            ("timestamp", _value(vehicle, "timestamp")),
            ("congestion_level", _value(vehicle, "congestion_level")),
            ("occupancy_status", _value(vehicle, "occupancy_status")),
        ])
        events.append((event.get("vehicle_id"), event))
    return events


def _stop_time_update(stop) -> dict:
    arrival, departure = stop.arrival, stop.departure
    return _event([
        ("stop_sequence", _value(stop, "stop_sequence")),
        ("stop_id", _value(stop, "stop_id")),
        ("arrival_time", _value(arrival, "time")),
        ("arrival_delay", _value(arrival, "delay")),
        ("departure_time", _value(departure, "time")),
        ("departure_delay", _value(departure, "delay")),
        ("schedule_relationship", _value(stop, "schedule_relationship")),
    ])


def trip_update_events(feed: gtfs_realtime_pb2.FeedMessage) -> list[tuple[str | None, dict]]:
    """(trip_id, event) for each TripUpdate entity, stop time updates nested."""
    events = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        update = entity.trip_update
        event = _event([
            ("feed_timestamp", _value(feed.header, "timestamp")),
            ("entity_id", entity.id),
            *_trip_fields(update.trip),
            ("vehicle_id", _value(update.vehicle, "id")),
            ("timestamp", _value(update, "timestamp")),
            ("delay", _value(update, "delay")),
            ("stop_time_updates", [_stop_time_update(stop) for stop in update.stop_time_update]),
        ])
        events.append((event.get("trip_id"), event))
    return events


def to_json(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()
