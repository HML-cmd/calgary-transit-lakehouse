"""
Tests for bronze.py. The publish gate needs Spark with Delta Lake, so it runs
in the Spark container.
"""
import os
import zipfile
from pathlib import Path

import pytest

from gtfs_static.bronze import ingest_date_from_path, sha256, table_name
from test_validators import valid_tables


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


needs_spark = pytest.mark.skipif(
    "SPARK_CONF_DIR" not in os.environ, reason="needs Spark with Delta; run in the Spark container",
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]").appName("test-bronze")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def snapshot_zip(root, day, tables):
    path = root / f"ingest_date={day}" / "CT_GTFS.zip"
    path.parent.mkdir(parents=True)
    with zipfile.ZipFile(path, "w") as archive:
        for file, df in tables.items():
            archive.writestr(file, df.to_csv(index=False))
    return path


@needs_spark
def test_a_snapshot_that_fails_validation_is_loaded_but_not_published(spark, tmp_path, monkeypatch):
    from gtfs_static import bronze

    # Each table partition as written: (table, ingest date) -> rows.
    written = {}
    monkeypatch.setattr(bronze, "_overwrite_partition",
                        lambda df, table, day: written.__setitem__((table, day.isoformat()), df.count()))

    _, failed = bronze.load_snapshot(spark, snapshot_zip(tmp_path, "2026-11-16", valid_tables()))
    assert failed == []
    assert written[(bronze.SNAPSHOTS_TABLE, "2026-11-16")] == 1

    broken = valid_tables()
    broken["trips.txt"]["route_id"] = ["R9"]
    _, failed = bronze.load_snapshot(spark, snapshot_zip(tmp_path, "2026-11-23", broken))
    assert [(r.file, r.check) for r in failed] == [("trips.txt", "foreign_key:route_id")]
    # Loaded, but the snapshot isn't listed, and a failed reload of a listed
    # date would withdraw it.
    assert written[("bronze.gtfs_static_trips", "2026-11-23")] == 1
    assert written[(bronze.SNAPSHOTS_TABLE, "2026-11-23")] == 0
