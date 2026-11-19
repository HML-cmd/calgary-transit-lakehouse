# 15. Bound disk use and build time as realtime history grows

- Status: Accepted
- Date: 2026-11-18

## Context

The collector and the streaming jobs run until the end of the project, and
each day adds to what the machine stores and what dbt reads. Measured from
2026-11-18 21:08 to 2026-11-19 04:18 UTC:

- A TripUpdates snapshot is 1.0 to 1.4 MB uncompressed, and about 1,200 a
  day are new, so raw grew by about 1.5 GB a day. gzip shrinks a TripUpdates
  snapshot to 22% of its size, and a vehicle positions snapshot to 35%.
- A snapshot holds about 1,900 trips and 52,000 stop time updates, so about
  60 million updates a day. Every dbt build of `observed_departures`
  unpacked all of them for every day kept, twice: once for the predictions
  and once to list the snapshot times. Its Z-order then rewrote the whole
  table a second time.

## Decision

- Raw snapshots are saved gzip-compressed, as `<header timestamp>.pb.gz`.
  Snapshots saved before the change stay `.pb`. Replay and the backfill read
  both, and a snapshot saved in either form isn't saved again.
- `observed_departures` is incremental. A build rewrites the service days
  from the day before the latest one it holds (`insert_overwrite` on
  `service_date`), reading TripUpdates from those UTC dates on. That is
  enough: Calgary's local date is never ahead of UTC's, so a service day's
  predictions all come from snapshots on that UTC date or later. Snapshot
  times are read from the events, not from unpacked updates.
- `--full-refresh` rewrites every service day. It's needed after a backfill
  or a change to the model.
- Instead of `OPTIMIZE ... ZORDER BY (route_id)` after each build, each
  service day is written as one file sorted by route. Z-ordering on a single
  column is a sort, so per-route reads skip the same data without a second
  rewrite.
- A test on a stop time update column of `stop_time_predictions`, a view,
  unpacks every snapshot on every build; tests on trip columns are filtered
  before unpacking. Of the former, only the stop's schedule relationship is
  still tested: the view's own filter already guarantees `stop_sequence`.

## Consequences

- Raw grows by about 0.35 GB a day instead of 1.5 GB, which saves about
  30 GB by mid-December.
- A build reads at most two days of TripUpdates however many are kept. On
  the sample day the incremental model gave the same 21,122 rows as the full
  rebuild, row for row. A build over an existing table left the older
  service days as they were.
- A service day that changes after it's two days old, through a backfill or a
  late catch-up of the streaming jobs, is only picked up by `--full-refresh`.
- `scheduled_departures`, `headways` and the Gold tables are still rebuilt in
  full from the observed departures. They hold thousands of rows a day, not
  millions.
- Four dbt tests that restated their model's own logic were removed: OTP
  counts adding up, bunched and gapped shares within 100%, a level of
  service exactly for frequent service, and headway deviations and statuses
  matching the headways.
