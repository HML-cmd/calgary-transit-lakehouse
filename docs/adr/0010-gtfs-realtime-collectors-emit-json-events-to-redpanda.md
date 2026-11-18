# 10. GTFS-Realtime collectors emit JSON events to Redpanda

- Status: Accepted
- Date: 2026-11-09

## Context

Calgary republishes two GTFS-Realtime feeds about every 30 seconds:
TripUpdates (about 1 MB, described in ADR 9) and VehiclePositions (about
20 KB, around 400 vehicles). A stream processor needs them as a stream of
events rather than snapshot files. The Redpanda broker in `docker-compose.yml`
speaks the Kafka protocol, and the vehicle positions contract already defines
a decoded JSON shape.

Checked against the live feeds on 2026-11-09:

- Vehicle positions set only `trip_id`, latitude, longitude, `timestamp` and
  the vehicle ID. There is no `route_id`, bearing, speed or stop.
- In four snapshots, 56 to 60% of vehicles, nearly all with 8000-series
  IDs, reported a `timestamp` in 1988, the same value for all of them in a
  snapshot. Their positions still changed between snapshots.
- The TripUpdates feed sometimes serves a file the city hasn't finished
  uploading: the body is cut at a multiple of 4 KiB and doesn't parse. In
  about 25 minutes of polling this happened twice, and both times requests
  kept failing for about 40 seconds.

## Decision

- `gtfs_rt.collect` polls vehicle positions every 30 seconds and TripUpdates
  every 60, in one process. A poll that fails is retried every 10 seconds
  until the next one is due.
- Each new snapshot is saved to `data/raw/gtfs-rt/<feed>/ingest_date=.../`
  first, in the layout `gtfs_rt.capture` uses, then produced as events.
- One event per entity, as JSON in the shapes of
  [the contracts](../contracts/). Avro would need a schema registry and
  generated schemas for nested stop time updates; JSON is what the contract
  already specifies, reads as-is in the Redpanda console, and Spark parses it
  with `from_json` and an explicit schema. The contracts and their tests are
  the schema.
- An event depends only on its snapshot. The collection time is the Kafka
  record timestamp, so replaying raw gives the same events.
- Topics `gtfs-rt.vehicle-positions`, keyed by vehicle ID, and
  `gtfs-rt.trip-updates`, keyed by trip ID: 3 partitions each, 7-day
  retention, created by the collector when missing. Keys keep a vehicle's or
  trip's events in order.
- The producer is idempotent (`acks=all`), compresses with zstd and waits
  until a snapshot's events are acknowledged before the next poll.
- The collector runs as the `collector` service in `docker-compose.yml`,
  under a profile so it starts only when named, and restarts with Docker.

## Consequences

- Delivery is at least once: after a restart the current snapshot is sent
  again, so consumers must deduplicate on `feed_timestamp` and `entity_id`.
  If the broker is down, the snapshot is still in raw.
- In a 10-minute run against the live feeds, a TripUpdates snapshot became
  about 1,200 events and 4.7 MB of JSON, stored as 0.33 MB with zstd. A day
  is about 1.5 GB of raw snapshots and 0.5 GB in the topics, kept 7 days.
  The one partial upload in that run was retried until it parsed, 51 seconds
  after the poll was due.
- Event time can't come from the vehicle timestamp alone: most vehicles fail
  the contract's 10-minute rule. Every event carries `feed_timestamp`.
- A full day of TripUpdates is now routine, so `gtfs_rt.bronze` decodes
  snapshots in Spark tasks instead of building rows in the driver. 1,440
  snapshots (44.9 million rows) loaded in under 4 minutes on 2 cores with the
  2 GB driver.
- confluent-kafka (librdkafka) ships wheels for Windows and Linux, so nothing
  is compiled.
