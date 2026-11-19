# 13. Headway and reliability marts in dbt

- Status: Accepted
- Date: 2026-11-18

## Context

On-time performance (ADR 9) judges each departure against the timetable. On
frequent service, riders don't use a timetable; what matters to them is how
evenly buses are spaced. Headway measures need each trip's departure next to
the departure of the trip scheduled before it, which neither feed gives
directly.

The streaming jobs (ADR 11) now keep deduplicated TripUpdates and vehicle
positions in Silver. The on-time performance models still read a separate
batch-loaded Bronze table.

Checked against a sample service day, 2026-11-18:

- CTrain trips (routes 201 and 202) are in TripUpdates, but each one leaves
  the feed about an hour before it reaches its next stop, so none of their
  departures can be observed. Vehicle positions carry no CTrain trips.
- Some routes schedule two trips at the same stop in the same minute: a
  planned extra bus. There were 9 such pairs at timepoints.
- Some trips pass the same stop twice, at the start and end of a loop.

## Decision

**Where the work happens.** Spark streaming stops at the Silver event tables:
parsing, event time, removing repeats, routing late events. dbt reads those
tables (source `streaming`) and does everything that needs the schedule.
`stop_time_predictions` now unpacks `silver.rt_trip_updates`, so on-time
performance and headways come from the same events. It becomes a view: at
about 50 million rows a day, read once, writing it out costs more than
unpacking it again.

**Schedule.** `scheduled_departures` lists every timepoint departure on each
service day with observations. A service runs on a day when `calendar.txt`
says so, unless `calendar_dates.txt` removes it, and also when
`calendar_dates.txt` adds it.

**Headways.** `gold.headways` pairs each trip with the trip scheduled just
before it on the same route, direction and stop, at timepoints. A trip that
visits a stop twice is paired visit by visit. Pairs are kept when both
departures were observed. Two trips scheduled in the same minute are left
out, since there is no headway between them.

**Measures**, per route and direction (`gold.headway_route_daily`) and per
route (`gold.route_reliability_daily`):

- `headway_cv`, TCQSM's headway adherence: the standard deviation of
  observed minus scheduled headways, over the mean scheduled headway. For
  frequent service (a mean scheduled headway of 10 minutes or less) it
  becomes a level of service from A (0.21 or less) to F (above 0.74).
- `excess_wait_seconds`: the average wait of a rider arriving at random,
  Σh² / (2Σh), on observed headways less on scheduled ones.
- `bunched_pct` and `gapped_pct`: headways under half, or over one and a half
  times, the scheduled one. A trip that left before the one scheduled ahead of
  it counts as bunched.
- Coverage: the share of scheduled trips seen in TripUpdates (`observed`) and
  in vehicle positions (`tracked`), next to on-time performance.

The thresholds are dbt variables.

**Tests.** dbt tests check the headway constraints:

- the trip scheduled before departs first, at most 4 hours earlier;
- a headway pairs two different trips;
- deviations and statuses agree with the two headways;
- a level of service is given exactly when service is frequent;
- bunched and gapped shares stay within 100%;
- a route's headways equal its directions' combined.

## Consequences

- On the partial sample day (about 4 hours of feed), the marts held 641
  headways over 185 route-directions, 15 of them frequent. Without the
  same-minute and loop rules, the tests failed on 9 and 3 rows respectively.
- A headway needs both departures observed, so a gap in either feed loses
  pairs on both sides of it. Coverage is reported beside the measures so this
  shows.
- CTrain routes report no observed or tracked trips; their reliability can't
  be measured from these feeds.
- Excess wait can be negative: observed buses can be more evenly spaced than
  the timetable's own uneven headways.
- `stop_time_predictions` now gives schedule relationships as names
  (`SCHEDULED`) rather than numbers. The batch-loaded Bronze table no longer
  feeds any model.
- Every build recomputes the marts from all Silver history, so build time
  grows with the data kept.
