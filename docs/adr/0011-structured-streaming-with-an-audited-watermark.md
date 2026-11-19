# 11. Structured Streaming with an audited watermark

- Status: Accepted
- Date: 2026-11-18

## Context

The collector (ADR 10) produces one JSON event per vehicle or trip to
Redpanda. These events need to become Delta tables continuously, processed by
when things happened (event time) rather than when the events arrived, and
events that arrive too late need to be kept for auditing rather than lost.

Checked against the live topics on 2026-11-18:

- About 80% of vehicle positions, nearly all from 8000-series vehicles,
  carried no `timestamp` at all. On 2026-11-09 the same vehicles sent a time
  in 1988 instead.
- About 2% of vehicle position events repeat a reading from the snapshot
  before: same vehicle, same timestamp.
- The TripUpdates feed sometimes lists one trip twice in a snapshot under the
  same entity ID, with different stop time updates (for example 2 stops and
  50 stops). In one 3-minute sample, 391 trips appeared twice.
- Spark's watermark drops late rows from stateful operators without any
  record of them.
- The local Hive metastore is an embedded Derby database, which only one
  process can open at a time.
- Run on Windows with their tables and checkpoints in the repository folder,
  which Docker Desktop shares into the container, the jobs slowed from about
  30 to 97 seconds a batch within an hour as files accumulated. The same jobs
  on a Linux file system held steady, Silver at 10 to 15 seconds a batch.

## Decision

`streaming.run` starts three kinds of query per feed, each with its own
checkpoint:

- **bronze**: Kafka to `bronze.rt_<feed>`, every event as received, with its
  Kafka partition, offset and timestamp, partitioned by ingestion date.
- **silver**: `bronze.rt_<feed>` to `silver.rt_<feed>` through a
  `foreachBatch` router (`streaming.router`).
- **gold**, vehicle positions only: `silver.rt_vehicle_positions` to
  `gold.rt_vehicles_active_minutely`, vehicles seen per one-minute event-time
  window, using Spark's `withWatermark` so each window is written once.

Event time is the snapshot's header time for TripUpdates. For vehicle
positions it is the vehicle's own `timestamp` when that is no more than 10
minutes before and 30 seconds after the header time (the contract's bounds),
and the header time otherwise. `event_time_source` says which.

The watermark is 10 minutes behind the latest event time seen in earlier
batches, as in Spark. The router applies it itself so it can keep what Spark
would drop: rows behind it go to `silver.rt_<feed>_late` with the watermark,
how late they were, and the batch. Each batch's watermark is written to
`silver.rt_watermarks` before anything else, so a retried batch routes every
row the same way.

Silver is deduplicated on `record_id`, a hash of the columns that identify a
record: vehicle and event time for a position, the whole event for a trip
update. Writes are an insert-only MERGE, so a retried batch inserts nothing
twice. The MERGE looks only at rows from the watermark on, since a repeat
shares its record's event time, so it reads a few recent files rather than
the whole day. ADR 10 said consumers would deduplicate on `feed_timestamp` and
`entity_id`; the repeated trips above make that unsafe.

Triggers run every 30 seconds, at most 100,000 Kafka offsets per batch; with
`--available-now` each query processes what's there and stops.

Locally, the tables are Delta paths and the jobs run without the Hive
metastore, so dbt and spark-sql can use it at the same time. Tables and
checkpoints are kept in a Docker volume mounted at `data/streaming/`, not in
the shared repository folder. `streaming.register` adds the tables to it by name. On Databricks
the same code writes Unity Catalog tables (ADR 12).

## Consequences

- Tested against the live topics: after the jobs were killed and restarted,
  `bronze.rt_vehicle_positions` held 49,363 rows and
  `bronze.rt_trip_updates` 70,177, exactly the number of offsets in each
  topic, with no repeats. No `record_id` occurs twice in Silver. A replayed
  snapshot from 30 minutes earlier (`gtfs_rt.replay`) went to the late tables
  in full: 638 positions and 2,131 trip updates, 26 to 30 minutes late.
- For 80% of vehicles the event time is the snapshot's, so their positions
  are timed to about 30 seconds.
- An event later than the watermark still reaches Bronze; only Silver and
  Gold leave it out.
- The late tables can hold repeats, since they keep everything they're given.
- On 2 CPUs shared with the broker and collector, Silver batches take 10 to
  15 seconds and the others 5 to 10, inside the 30-second trigger. A batch
  that overruns is logged as "falling behind" and the next starts at once.
- The tables and checkpoints aren't in the repository folder, so they're
  reached through the Spark container rather than the file explorer.
- The Kafka source (`spark-sql-kafka-0-10_2.12`) must match the pyspark
  version, like Delta must match delta-spark.
