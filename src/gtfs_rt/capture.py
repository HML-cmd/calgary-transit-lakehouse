"""
Fetch GTFS-Realtime snapshots and keep them in raw.

Each snapshot is saved gzip-compressed as <header timestamp>.pb.gz under an
ingest_date= folder (the UTC date of the header timestamp), so a snapshot
fetched twice is saved once. Files are written under a temporary name and
renamed, so a reader never sees a partial file. Snapshots saved before
2026-11-19 are uncompressed .pb files; read_snapshot reads both.
"""
import gzip
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

SUFFIXES = (".pb.gz", ".pb")


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return decompress(response.read())


def decompress(body: bytes) -> bytes:
    # The portal stores the file gzip-compressed (its ETag ends in --gzip).
    # Check the bytes rather than trusting the Content-Encoding header.
    return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body


def snapshot_path(raw_dir: Path, feed_timestamp: int) -> Path:
    day = datetime.fromtimestamp(feed_timestamp, tz=timezone.utc).date().isoformat()
    return raw_dir / f"ingest_date={day}" / f"{feed_timestamp}{SUFFIXES[0]}"


def save_snapshot(raw_dir: Path, feed_timestamp: int, snapshot: bytes) -> Path | None:
    """Write the snapshot unless one with the same header timestamp exists."""
    path = snapshot_path(raw_dir, feed_timestamp)
    if path.exists() or path.with_suffix("").exists():
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f"{feed_timestamp}.partial")
    # mtime=0 keeps the file a function of the snapshot alone.
    partial.write_bytes(gzip.compress(snapshot, mtime=0))
    partial.replace(path)
    return path


def is_snapshot(path: Path) -> bool:
    return path.name.endswith(SUFFIXES)


def snapshot_timestamp(path: Path) -> int:
    return int(path.name.split(".")[0])


def read_snapshot(path: Path) -> bytes:
    return decompress(path.read_bytes())
