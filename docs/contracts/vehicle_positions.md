# Data Contract: vehicle_positions (Bronze)

- Version: 1.1.0
- Status: Draft
- Owner: Hisham Muhamed
- Source feed: Calgary Transit GTFS-RT Vehicle Positions
- Source URL: https://data.calgary.ca/download/am7c-qe3u/application%2Foctet-stream
- License: Contains information licensed under the Open Government Licence - City of Calgary.
- Producer: `gtfs_rt.collect`, to topic `gtfs-rt.vehicle-positions`, keyed by vehicle_id
- Consumers: `streaming.run`, into the Bronze and Silver streaming tables

## Scope

Defines the JSON event produced for each VehiclePosition entity. Encoding
and the envelope fields (`feed_timestamp`, `entity_id`) follow
[the contract conventions](README.md). Does not cover TripUpdate or Alert
entities.

## Schema

### Trip Descriptor

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| trip_id | string | optional | Joins to static trips.trip_id. Absent for unscheduled or added trips. |
| route_id | string | optional | Joins to static routes.route_id. |
| direction_id | uint32 | optional | 0 or 1. |
| start_time | string | optional | HH:MM:SS, scheduled start. |
| start_date | string | optional | YYYYMMDD. |
| schedule_relationship | enum | optional | SCHEDULED, UNSCHEDULED, CANCELED, REPLACEMENT, DUPLICATED, DELETED, NEW. ADDED exists but is deprecated. |

### Vehicle Descriptor

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| vehicle_id | string | required | Spec marks optional. Required here for uniquely identifying a vehicle across readings. |
| vehicle_label | string | optional | Rider-visible label. |
| license_plate | string | optional | |

### Position

The Position submessage itself is optional. If absent, no coordinates
are available for this entity at all.

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| latitude | float | required | Degrees North, WGS-84. Required only when position is present. |
| longitude | float | required | Degrees East, WGS-84. Required only when position is present. |
| bearing | float | optional | Direction vehicle is facing. |
| odometer | double | optional | Cumulative distance travelled. |
| speed | float | optional | Meters per second. |

### Status

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| current_stop_sequence | uint32 | optional | Stop vehicle is approaching or at. |
| stop_id | string | optional | Joins to static stops.stop_id. |
| current_status | enum | optional | INCOMING_AT, STOPPED_AT, IN_TRANSIT_TO. Default IN_TRANSIT_TO. |
| timestamp | uint64 | optional | POSIX time of this position reading, not the feed header time. Most of Calgary's vehicles don't send it. |
| congestion_level | enum | optional | UNKNOWN, RUNNING_SMOOTHLY, STOP_AND_GO, CONGESTION, SEVERE_CONGESTION. |
| occupancy_status | enum | optional | Experimental in spec. Do not build hard logic on it. |

## Out of scope

These fields exist in the current spec but are excluded from v1 because no
consumer needs them yet. Adding one later is an additive change.

- occupancy_percentage (VehiclePosition field 10, experimental)
- multi_carriage_details (VehiclePosition field 11, experimental, per-carriage detail)
- wheelchair_accessible (VehicleDescriptor field 4)

## Join keys

- trip_id joins to static trips.txt trip_id
- route_id joins to static routes.txt route_id
- stop_id joins to static stops.txt stop_id

Missing trip_id is valid, must not be treated as malformed.

## Validation rules

The streaming jobs check every event against these rules (ADR 16). An event
that breaks one goes to `silver.rt_vehicle_positions_quarantine` with its
reasons, and to no other Silver table.

- The event is JSON of this schema with both envelope fields; otherwise it's
  malformed.
- vehicle_id is required.
- latitude and longitude come together, and fall within 50.80 to 51.25 N,
  -114.35 to -113.75 W. The box covers every stop in the September 2026
  static feed, Chestermere included, plus about 5 km.

These are warnings; the event is kept:

- A timestamp that's missing, more than 10 minutes older than
  feed_timestamp or more than 30 seconds ahead of it isn't used as the event
  time; the snapshot's time is (ADR 11). In November 2026 most of Calgary's
  vehicles sent none, or one from 1988; see
  [ADR 10](../adr/0010-gtfs-realtime-collectors-emit-json-events-to-redpanda.md).
- A trip_id unresolved against the current static feed.

## Versioning policy

- Breaking change (field removed, renamed or retyped) requires a version bump.
- Additive change (new optional field) does not require a version bump.

## Changes

- 1.1.0: timestamp is optional, and a stale one is a warning rather than
  invalid, since most vehicles fail it.
