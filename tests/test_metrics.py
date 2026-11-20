"""Tests for streaming.metrics."""
from prometheus_client import REGISTRY

from streaming import metrics


def value(name, **labels):
    return REGISTRY.get_sample_value(name, labels)


def test_routed_counts_add_up_and_the_feed_time_never_goes_back():
    feed = "test_feed"
    metrics.routed(feed, on_time=5, late=1, quarantined=2, latest_feed_timestamp=1795219200)
    metrics.routed(feed, on_time=3, late=0, quarantined=0, latest_feed_timestamp=1795219140)
    metrics.routed(feed, on_time=0, late=0, quarantined=1, latest_feed_timestamp=None)

    assert value("gtfs_rt_routed_events_total", feed=feed, table="on_time") == 8
    assert value("gtfs_rt_routed_events_total", feed=feed, table="late") == 1
    assert value("gtfs_rt_routed_events_total", feed=feed, table="quarantine") == 3
    # A replayed older snapshot doesn't make Silver look less behind.
    assert value("gtfs_rt_silver_feed_timestamp_seconds", feed=feed) == 1795219200
