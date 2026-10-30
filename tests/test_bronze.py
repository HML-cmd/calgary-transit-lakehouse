"""
Tests for the parts of bronze.py that don't need Spark. The Spark write path
is exercised by loading a real snapshot in the Docker runtime.
"""
from pathlib import Path

import pytest

from gtfs_static.bronze import ingest_date_from_path, sha256, table_name


def test_ingest_date_comes_from_the_raw_folder_name():
    path = Path("data/raw/gtfs-static/ingest_date=2026-10-26/CT_GTFS.zip")
    assert ingest_date_from_path(path).isoformat() == "2026-10-26"


def test_ingest_date_missing_from_path_is_rejected():
    with pytest.raises(ValueError, match="ingest_date"):
        ingest_date_from_path(Path("downloads/CT_GTFS.zip"))


def test_ingest_date_must_be_a_real_date():
    with pytest.raises(ValueError):
        ingest_date_from_path(Path("raw/ingest_date=2026-02-30/CT_GTFS.zip"))


def test_table_name_drops_the_txt_suffix():
    assert table_name("stop_times.txt") == "bronze.gtfs_static_stop_times"


def test_sha256_matches_known_digest(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"abc")
    assert sha256(f) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
