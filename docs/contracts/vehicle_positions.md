# Data Contract: vehicle_positions (Bronze)

Version: 1.0.0
Status: Draft
Owner: Hisham Ashif
Source feed: Calgary Transit GTFS-RT Vehicle Positions
Source URL: https://data.calgary.ca/download/am7c-qe3u/application%2Foctet-stream
License: Contains information licensed under the Open Government Licence - City of Calgary.
Producer: not yet implemented
Consumers: none yet

## Scope

Defines the decoded JSON shape a vehicle-position collector must produce
when it parses a VehiclePosition entity from the GTFS-RT protobuf feed.
Does not cover TripUpdate or ServiceAlert entities.

## Schema

### Entity

|    Field  | Type   | Required |                      Notes                               |
|-----------|--------|----------|----------------------------------------------------------|
| entity_id | string | required | From FeedEntity.id. Unique within a single feed message. |

### Trip Descriptor

| Field                | Type | Required | Notes                                                                   |
|----------------------|------|----------|-------------------------------------------------------------------------|
| trip_id              | string | optional | Joins to static trips.trip_id. Absent for unscheduled or added trips. |
| route_id             | string | optional | Joins to static routes.route_id.                                      |
| direction_id         | uint32 | optional | 0 or 1.                                                               |
| start_time           | string | optional | HH:MM:SS, scheduled start.                                            |
| start_date           | string | optional | YYYYMMDD.                                                             |
| schedule_relationship| enum   | optional |SCHEDULED,UNSCHEDULED,CANCELED,REPLACEMENT,DUPLICATED,DELETED,NEW.ADDED exists but is deprecated.                                  |

### Vehicle Descriptor

| Field         | Type   | Required | Notes                                                                                  |
|---------------|--------|----------|----------------------------------------------------------------------------------------|
| vehicle_id    | string | required | Spec marks optional. Required here for uniquely identifying a vehicle across readings. |
| vehicle_label | string | optional | Rider-visible label.                                                                   |
| license_plate | string | optional |                                                                                        |

### Position

The Position submessage itself is optional. If absent, no coordinates
are available for this entity at all.

| Field     | Type   | Required |               Notes                                                              |
|-----------|--------|----------|----------------------------------------------------------------------------------|
| latitude  | float  | required | Degrees North, WGS-84. Required only when position is present.                   |
| longitude | float  | required | Degrees East, WGS-84. Required only when position is present.                    |
| bearing   | float  | optional | Direction vehicle is facing.                                                     |
| odometer  | double | optional | Cumulative distance travelled.                                                   |
| speed     | float  | optional | Meters per second.                                                               |

### Status

| Field                   | Type   | Required          | Notes                                                                 |
|-------------------------|--------|-------------------|-----------------------------------------------------------------------|
| current_stop_sequence   | uint32 | optional          | Stop vehicle is approaching or at.                                    |
| stop_id                 | string | optional          | Joins to static stops.stop_id.                                        |
| current_status          | enum   | optional          | INCOMING_AT, STOPPED_AT, IN_TRANSIT_TO. Default IN_TRANSIT_TO.        |
| timestamp               | uint64 | required          | POSIX time of this position reading, not the feed header time.        |
| congestion_level        | enum   | optional          | UNKNOWN, RUNNING_SMOOTHLY, STOP_AND_GO, CONGESTION, SEVERE_CONGESTION.|
| occupancy_status        | enum   | optional          | Experimental in spec. Do not build hard logic on it.                  |

## Out of scope

These fields exist in the current spec but are deliberately excluded from
v1, since nothing in this project's OTP or headway marts consumes them:

occupancy_percentage, VehiclePosition field 10, experimental
multi_carriage_details, VehiclePosition field 11, experimental, per-carriage detail
wheelchair_accessible, VehicleDescriptor field 4

## Join keys

trip_id joins to static trips.txt trip_id
route_id joins to static routes.txt route_id
stop_id joins to static stops.txt stop_id

Missing trip_id is valid, must not be treated as malformed.

## Validation rules

latitude and longitude required when position is present, must fall
within Calgary bounding box, approximately 50.84 to 51.18 N,
-114.27 to -113.86 W. Outside range is invalid.

timestamp required. Older than 10 minutes or more than 30 seconds in the
future is invalid.

vehicle_id required. Missing is invalid.

trip_id unresolved against current static feed is a warning, not invalid.

Where invalid records go once flagged is not decided yet.

## Versioning policy

Breaking change, field removed renamed or retyped, requires a version bump.

Additive change, new optional field, does not require a version bump.

## Consumers

None yet.