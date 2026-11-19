# Data Contract: trip_updates

- Version: 1.0.0
- Status: Draft
- Owner: Hisham Muhamed
- Source feed: Calgary Transit GTFS-RT Trip Updates
- Source URL: https://data.calgary.ca/download/gs4m-mdc2/application%2Foctet-stream
- License: Contains information licensed under the Open Government Licence - City of Calgary.
- Producer: `gtfs_rt.collect`, to topic `gtfs-rt.trip-updates`, keyed by trip_id
- Consumers: `streaming.run`, into the Bronze and Silver streaming tables

## Scope

Defines the JSON event produced for each TripUpdate entity, with its stop
time updates nested. Encoding and the envelope fields (`feed_timestamp`,
`entity_id`) follow [the contract conventions](README.md). Does not cover
VehiclePosition or Alert entities.

## Schema

### Trip Descriptor

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| trip_id | string | required | Spec marks optional. Required here because predictions without a trip can't be matched to the schedule. |
| route_id | string | optional | Joins to static routes.route_id. |
| direction_id | uint32 | optional | 0 or 1. |
| start_time | string | optional | HH:MM:SS, scheduled start. |
| start_date | string | optional | YYYYMMDD. |
| schedule_relationship | enum | optional | SCHEDULED, UNSCHEDULED, CANCELED, REPLACEMENT, DUPLICATED, DELETED, NEW. ADDED exists but is deprecated. |

### Trip Update

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| vehicle_id | string | optional | From VehicleDescriptor.id. |
| timestamp | uint64 | optional | POSIX time the prediction was made. |
| delay | int32 | optional | Seconds; applies to stops without their own time or delay. |
| stop_time_updates | array | required | Stop time updates in feed order. Empty when the trip has none, as for a canceled trip. |

### Stop Time Update

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| stop_sequence | uint32 | optional | Joins to static stop_times.stop_sequence for the trip. |
| stop_id | string | optional | Joins to static stops.stop_id. |
| arrival_time | int64 | optional | POSIX time. -1 is kept as sent. |
| arrival_delay | int32 | optional | Seconds. |
| departure_time | int64 | optional | POSIX time. |
| departure_delay | int32 | optional | Seconds. |
| schedule_relationship | enum | optional | SCHEDULED, SKIPPED, NO_DATA, UNSCHEDULED. Default SCHEDULED. |

## Out of scope

These fields exist in the current spec but are excluded from v1 because no
consumer needs them yet. Adding one later is an additive change.

- StopTimeEvent.uncertainty
- TripUpdate.trip_properties and StopTimeUpdate.stop_time_properties
  (experimental)
- StopTimeUpdate.departure_occupancy_status (experimental)
- VehicleDescriptor label, license_plate and wheelchair_accessible

## Join keys

- trip_id joins to static trips.txt trip_id
- route_id joins to static routes.txt route_id
- trip_id with stop_sequence joins to static stop_times.txt
- stop_id joins to static stops.txt stop_id

## Validation rules

The streaming jobs check every event against these rules (ADR 16). An event
that breaks one goes to `silver.rt_trip_updates_quarantine` with its reasons,
and to no other Silver table.

- The event is JSON of this schema with both envelope fields; otherwise it's
  malformed.
- trip_id and stop_time_updates are required.
- Each stop time update needs stop_sequence or stop_id.
- stop_sequence increases within a trip's stop time updates.

A trip_id or stop_id unresolved against the current static feed is a
warning; the event is kept.

## Versioning policy

- Breaking change (field removed, renamed or retyped) requires a version bump.
- Additive change (new optional field) does not require a version bump.
