# 14. Deterministic backfill from raw snapshots

- Status: Accepted
- Date: 2026-11-18

## Context

Past days of the streaming Silver and Gold tables sometimes need rebuilding:
after a bug fix, after a change to the event-time or watermark rules, or to
fill hours the streaming jobs missed. A rebuild has to give the same answer
every time it runs.

The live tables can't be reproduced by replaying Kafka. What they hold
depends on how the micro-batches happened to fall, on what reached the
broker, and on anything sent to it twice. The `_late` tables, for example,
hold snapshots that were replayed on purpose to test late events. The raw
snapshots (ADR 4, ADR 10) are the record: each is saved once, named by the
feed's own timestamp.

## Decision

`streaming.backfill --start D1 --end D2` rebuilds event dates D1 to D2, one
day at a time, from the raw snapshots:

- Each snapshot is decoded with the collector's own code into the same JSON
  events, in Spark tasks. They are parsed and given an event time and
  `record_id` by the streaming jobs' own functions.
- Snapshots are replayed in publication order. An event is late when its
  event time is more than 10 minutes behind the latest event time of the
  snapshots before it, the live rule applied one snapshot at a time. Repeats
  are dropped on `record_id`, keeping the earliest.
- The day's partitions of `silver.rt_<feed>` and `silver.rt_<feed>_late`, and
  that day's windows of `gold.rt_vehicles_active_minutely`, are overwritten
  with `replaceWhere`. Running a day again replaces it.
- Snapshots from 15 minutes before and after the day are read for context
  but not written. An event time is at most 10 minutes from its snapshot's,
  so this is enough: a range gives the same rows as its days one at a time.
- For each table and day, it prints the row count and a fingerprint: the sum
  of a hash of every row, so it doesn't depend on row order.
- `--table-root` writes to a separate copy of the tables instead. With
  `--compare-with`, each rebuilt day is compared row for row with another
  copy.
- Bronze isn't rewritten: it stays the log of what Kafka delivered. The live
  tables can't be rebuilt for today, which the streaming jobs are still
  writing.
- The streaming queries read Silver with `skipChangeCommits`, so a backfill
  of past days doesn't stop them.

## Consequences

- Tested on 2026-11-18 (21:08 to midnight UTC, 319 vehicle position and 140
  TripUpdates snapshots), with the streaming jobs running:
  - Three runs gave identical fingerprints.
  - The rebuild matched the live tables row for row: 180,856 vehicle
    positions, 268,222 trip updates and 173 minute windows, nothing only on
    one side.
- In a separate test environment, writing a rebuild over the live tables
  didn't interrupt the streaming jobs.
- Rebuilt rows have no `_ingest_time`, and rebuilt late rows no `batch_id`:
  neither is in a raw snapshot. They're left out when comparing.
- A rebuilt `_late` table can differ from the live one. Live lateness comes
  from the order events reached Kafka; rebuilt lateness only from the order
  the city published them. Events sent to Kafka twice never appear in a
  rebuild.
- That day took about 2 minutes, with the streaming jobs sharing the CPUs. A
  full day has about eight times the snapshots, so 7 days should take one
  and a half to two hours.
- The Week 7 batch loader (`gtfs_rt.bronze`) is removed; decoding raw
  snapshots in Spark tasks now lives here.
