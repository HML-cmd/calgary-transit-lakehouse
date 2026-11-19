# 16. Quality gates and quarantine

- Status: Accepted
- Date: 2026-11-19

## Context

The event contracts list validation rules, but nothing enforced them. A
record that wasn't valid JSON parsed to all-null fields and reached Silver
with no event time, no event date and a `record_id` shared by every other
such record. For GTFS Static, `gtfs_static.validators` existed but no step
ran it.

Before writing the gates, the rules were checked against the Silver tables
for 2026-11-18 and 19:

- None of 207,229 TripUpdates events broke a rule.
- One of 142,641 vehicle positions was at (0, 0).
- 80% of vehicle positions had no `timestamp`. The contract called that
  invalid, but the streaming jobs already fall back to the snapshot's time
  (ADR 11).

## Decision

**Streaming events.** Every event is checked before it's routed:

- Bronze keeps every record as before, plus `_corrupt_record`: the record's
  text when it isn't JSON of the feed's schema, or is empty.
- The Silver router gives each event its `reasons`: malformed JSON, a
  missing envelope field (`feed_timestamp`, `entity_id`), or a broken
  contract rule (`streaming.feeds`). An event with any reason goes to
  `silver.rt_<feed>_quarantine` with its reasons, `raw_value` (its text as
  received) and the batch it came in, and to no other table. It doesn't
  count toward the watermark. A batch's quarantined events are appended once,
  however often the batch is retried, and the query logs how many there were.
- That table is the dead-letter queue. It's a Delta table rather than a Kafka
  topic so that records can be queried by reason, and `raw_value` can be
  produced to the topic again once whatever broke it is fixed.
- The backfill applies the same checks, so a rebuild quarantines the same
  events. The collector writes every raw snapshot, so a rebuild can find
  broken rules but never malformed JSON.
- The vehicle positions contract moves to 1.1.0: `timestamp` is optional,
  and a stale one is a warning.

**GTFS Static.** The Bronze loader runs `validate_all` on every snapshot. A
snapshot that fails is still loaded into Bronze but isn't listed in
`bronze.gtfs_static_snapshots`, so Silver keeps the last snapshot that
passed. Reloading a listed date with a failing file withdraws it. The loader
prints each failed check and exits with an error.

**Failure injection.** `streaming.faults inject` produces 11 faulty events,
one or more for every reason, to the live topics, each tagged
`fault-<run>-<nn>`. `streaming.faults check <run>` reports where each one
went, and passes only when each is quarantined with its expected reason and
none is in Silver or `_late`.

## Consequences

- In a test environment with live feeds, all 11 injected faults were
  quarantined in the first Silver batch after they arrived, each with its
  expected reason. The jobs carried on without a restart, and Bronze tables
  from before the change gained `_corrupt_record` when the jobs started.
- The quarantine tables aren't deduplicated: a reading that breaks a rule in
  consecutive snapshots is there once per snapshot.
- A rule that wrongly rejects good data hides it in quarantine instead of
  failing loudly. The log line per batch and the quarantine counts show it.
- The quarantine tables aren't partitioned. At the measured rate, one event
  in about 140,000, they stay small.
- The GTFS Static gate holds all eight files in memory to check foreign keys
  across them. For Calgary's feed the checks take under 2 seconds.
- Rules are code in `streaming.feeds`, next to the schemas they check, not
  configuration.
