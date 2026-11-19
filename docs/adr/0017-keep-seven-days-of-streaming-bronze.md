# 17. Keep seven days of streaming Bronze

- Status: Accepted
- Date: 2026-11-19

## Context

The streaming tables grew by about 1.7 GB a day on the development machine,
measured over the first 8.5 hours of the 2026-11-18 run, and Bronze is about a
third of that. Bronze is the log of what Kafka delivered, which the topics
themselves keep for 7 days. Nothing reads older Bronze: the backfill rebuilds
Silver and Gold from the raw snapshots (ADR 14), and Silver keeps each
event's ingestion time.

## Decision

While running continuously, `streaming.run` deletes Bronze days older than
`--keep-bronze-days` (7) by ingestion date, once a day, then vacuums the
Bronze tables, keeping removed files for 24 hours rather than Delta's default
7 days. A failed attempt is logged and retried an hour later; ingestion
carries on. The Silver queries read Bronze with `skipChangeCommits`, so they
ignore the deletes.

## Consequences

- Bronze levels off at about 4 GB, which saves about 9 GB of disk by
  mid-December.
- After 7 days, the Kafka partition, offset and delivery order of an event
  are gone, as they are from the topics. Silver, `_late` and `_quarantine`
  keep the events themselves.
- A deleted day can't be read through Bronze time travel once it's vacuumed,
  a day after the delete.
- `--keep-bronze-days 0` keeps everything.
