"""
Save snapshots of Calgary Transit's GTFS-Realtime TripUpdates feed to raw,
for batch processing.

Each snapshot is written as <header timestamp>.pb under an ingest_date= folder
(the UTC date of the header timestamp), so a snapshot fetched twice is saved
once. Files are written under a temporary name and renamed, so a reader never
sees a partial file.
"""
import argparse
import gzip
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from google.transit import gtfs_realtime_pb2

TRIP_UPDATES_URL = "https://data.calgary.ca/download/gs4m-mdc2/application%2Foctet-stream"
RAW_DIR = Path("data/raw/gtfs-rt/trip_updates")
# The city republishes the feed every 30 seconds.
MIN_INTERVAL_SECONDS = 30
ATTEMPTS = 3
RETRY_PAUSE_SECONDS = 5


def header_timestamp(snapshot: bytes) -> int:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(snapshot)
    return feed.header.timestamp


def snapshot_path(raw_dir: Path, feed_timestamp: int) -> Path:
    day = datetime.fromtimestamp(feed_timestamp, tz=timezone.utc).date().isoformat()
    return raw_dir / f"ingest_date={day}" / f"{feed_timestamp}.pb"


def save_snapshot(raw_dir: Path, snapshot: bytes) -> Path | None:
    """Write the snapshot unless one with the same header timestamp exists."""
    path = snapshot_path(raw_dir, header_timestamp(snapshot))
    if path.exists():
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".partial")
    partial.write_bytes(snapshot)
    partial.replace(path)
    return path


def fetch(url: str = TRIP_UPDATES_URL) -> bytes:
    request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return decompress(response.read())


def decompress(body: bytes) -> bytes:
    # The portal stores the file gzip-compressed (its ETag ends in --gzip).
    # Check the bytes rather than trusting the Content-Encoding header.
    return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body


def fetch_snapshot(fetcher=fetch, attempts: int = ATTEMPTS, pause: float = RETRY_PAUSE_SECONDS) -> bytes:
    """Fetch until the body parses as a FeedMessage, or raise the last error."""
    for attempt in range(1, attempts + 1):
        body = b""
        try:
            body = fetcher()
            header_timestamp(body)
            return body
        except Exception as error:
            if attempt == attempts:
                detail = f" ({len(body)} bytes, first bytes {body[:8].hex()!r})" if body else ""
                raise RuntimeError(f"{error}{detail}") from error
            time.sleep(pause)


def capture(minutes: float, interval: int, raw_dir: Path = RAW_DIR, fetcher=fetch) -> int:
    deadline = time.monotonic() + minutes * 60
    saved = 0
    while time.monotonic() < deadline:
        started = time.monotonic()
        try:
            path = save_snapshot(raw_dir, fetch_snapshot(fetcher))
        except Exception as error:  # a missed snapshot shouldn't end the capture
            print(f"{datetime.now(timezone.utc):%H:%M:%S} skipped: {error}")
        else:
            if path:
                saved += 1
                print(f"{datetime.now(timezone.utc):%H:%M:%S} saved {path}")
        time.sleep(max(0.0, interval - (time.monotonic() - started)))
    return saved


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Save GTFS-RT TripUpdates snapshots to raw.")
    parser.add_argument("--minutes", type=float, required=True, help="how long to capture")
    parser.add_argument("--interval", type=int, default=60, help="seconds between fetches (min 30)")
    args = parser.parse_args(argv)
    if args.interval < MIN_INTERVAL_SECONDS:
        parser.error(f"--interval must be at least {MIN_INTERVAL_SECONDS}")
    print(f"saved {capture(args.minutes, args.interval)} snapshots")


if __name__ == "__main__":
    main()
