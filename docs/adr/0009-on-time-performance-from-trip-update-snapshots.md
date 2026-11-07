# 9. On-time performance from GTFS-Realtime TripUpdates snapshots

- Status: Accepted
- Date: 2026-11-07

## Context

On-time performance compares when vehicles leave stops with the schedule.
Calgary publishes no historical arrival or departure records. Its
GTFS-Realtime TripUpdates feed, republished every 30 seconds (about 0.9 MB),
holds predicted times for the stops each active trip has not yet left. In
that feed:

- times are epoch seconds rounded to the minute, and there are no delay
  fields;
- a trip's first stop has `arrival.time` set to -1;
- a stop is dropped once the vehicle has left it;
- trips carry no `start_date`, so the service day isn't stated.

These marts are built from batch inputs only: snapshots saved to files and
processed together.

## Decision

- `gtfs_rt.capture` saves TripUpdates snapshots to
  `data/raw/gtfs-rt/trip_updates/ingest_date=YYYY-MM-DD/<header timestamp>.pb`,
  skipping a snapshot already saved. `gtfs_rt.bronze` decodes a day of
  snapshots into `bronze.gtfs_rt_trip_updates`, one row per stop time update,
  with values as the feed sends them.
- Silver `stop_time_predictions` types the times and turns -1 into null.
  Silver `observed_departures` takes a stop's last prediction before it left
  the feed as its departure, when the next snapshot came within 120 seconds and
  the prediction falls between the two snapshots, allowing one minute for
  rounding. The service day is the local today or yesterday that puts the
  scheduled departure closest to the prediction.
- KPIs: delay is observed minus scheduled departure. A departure is on time
  from 1 minute early to 5 minutes late. On-time performance is the share of
  timepoint departures that are on time. The thresholds are dbt variables.
  Calgary Transit doesn't publish its own definition; this window is common
  among North American agencies.
- Gold: `otp_route_daily` and `otp_system_daily` (timepoints only) and
  `delay_route_hourly` (all observed stops: mean, median and 90th percentile
  delay). `observed_departures` is partitioned by service date and Z-ordered by
  route so per-day and per-route queries read fewer files.

## Consequences

- Verified against an hour of simulated snapshots built from the real schedule
  in the feed's shape: all 23,180 observed departures got the right service day
  and scheduled time, and observed delay was within 21 seconds of the
  simulated delay at the median, 77 seconds at the 99th percentile.
- Delay resolution is about a minute, because the feed rounds to minutes and
  a stop's departure is only known to fall between two snapshots.
- Stops passed during a capture gap, skipped stops, and canceled or added
  trips aren't observed, so OTP covers only the departures the capture saw.
- Snapshots are about 54 MB an hour at one a minute. They stay on the
  developer's machine; Data Factory is billed per run, which suits a weekly
  file, not one a minute.
- Alberta stopped changing clocks on 2026-11-01 and stays on UTC-6. Local
  times are converted in Spark, whose JDK time zone data (2026e) has the
  change, using `agency_timezone` from the feed. The image's Debian `tzdata`
  (2025b) predates it, so Python code keeps times in UTC.
- gtfs-realtime-bindings is held below 3.0, which needs protobuf 7; dbt-core
  1.11 requires protobuf below 7.
