"""
Prometheus metrics from the streaming jobs, served on PORT while they run:

- gtfs_rt_silver_feed_timestamp_seconds{feed}: the latest feed header time
  routed to Silver. time() minus it is the ingestion lag, how far Silver is
  behind the city's feed through collection, Kafka and both queries. It
  keeps growing when any of them stops.
- gtfs_rt_routed_events_total{feed,table}: events routed on time, late or to
  quarantine.
- gtfs_rt_batch_duration_seconds{query}: how long the query's last batch that
  read rows took.
"""
from prometheus_client import Counter, Gauge, start_http_server

PORT = 9108

FEED_TIMESTAMP = Gauge("gtfs_rt_silver_feed_timestamp_seconds",
                       "Latest feed header time routed to Silver", ["feed"])
ROUTED = Counter("gtfs_rt_routed_events", "Events routed, by destination", ["feed", "table"])
BATCH_DURATION = Gauge("gtfs_rt_batch_duration_seconds",
                       "Duration of the query's last batch that read rows", ["query"])

_latest: dict[str, int] = {}


def routed(feed: str, on_time: int, late: int, quarantined: int, latest_feed_timestamp: int | None) -> None:
    for table, count in (("on_time", on_time), ("late", late), ("quarantine", quarantined)):
        ROUTED.labels(feed, table).inc(count)
    # A replayed old snapshot doesn't move it back.
    if latest_feed_timestamp is not None and latest_feed_timestamp > _latest.get(feed, 0):
        _latest[feed] = latest_feed_timestamp
        FEED_TIMESTAMP.labels(feed).set(latest_feed_timestamp)


def serve() -> None:
    start_http_server(PORT)
