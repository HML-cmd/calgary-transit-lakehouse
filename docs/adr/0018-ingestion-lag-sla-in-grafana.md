# 18. Ingestion-lag SLA in Grafana

- Status: Accepted
- Date: 2026-11-19

## Context

The streaming jobs only reported progress in their log. Prometheus and
Grafana ran beside them, but had nothing from the pipeline itself, only the
host and its containers.

What matters to a consumer of Silver is how current it is: how far it is
behind what the city has published. Several things add up to that:

- how often the city publishes: vehicle positions about every 30 seconds,
  TripUpdates about every 70;
- how old a snapshot already is when it's fetched: 10 to 50 seconds;
- the Bronze and Silver triggers, 30 seconds each, and their batches.

## Decision

- `streaming.run` serves Prometheus metrics on port 9108 (`streaming.metrics`,
  `prometheus-client`). Prometheus joins the broker's network to scrape them.
  - `gtfs_rt_silver_feed_timestamp_seconds{feed}`: the latest feed header
    time routed to Silver.
  - `gtfs_rt_routed_events_total{feed,table}`: events routed on time, late
    or to quarantine.
  - `gtfs_rt_batch_duration_seconds{query}`: each query's last batch.
- The ingestion lag is `time() - gtfs_rt_silver_feed_timestamp_seconds`. It
  keeps growing when any stage stops, the city's feed included, rather than
  holding the last value measured.
- The SLA is an ingestion lag of at most 5 minutes. In a test run the lag
  peaked at about 2 minutes for vehicle positions and 3.5 for TripUpdates,
  each just before a new snapshot arrived.
- A provisioned Grafana alert rule, **Ingestion lag over SLA**, fires per feed
  when the lag stays over 5 minutes for 5 minutes. It also fires when there's
  no lag at all, which means the jobs or the scrape are down.
- A provisioned dashboard, **GTFS-Realtime pipeline**, shows the lag against
  the SLA, batch durations against the 30-second trigger, and events routed
  on time, late and to quarantine.
- Dashboard and rule are files under `grafana/provisioning/`, so they come
  back with the container and can't drift from the repository.

## Consequences

- The alert isn't sent anywhere: there's no mail server, so it shows under
  Alerting in Grafana. A contact point is one more provisioning file.
- An outage of the city's feed fires the alert too. That's intended: it's an
  SLA on how current Silver is, not on the pipeline's own uptime.
- The Databricks notebook installs `prometheus-client`, which its runtime
  lacks, though nothing scrapes the jobs there.
- Counters restart at zero when the jobs restart; the dashboard uses
  `rate` and `increase`, which allow for that.
