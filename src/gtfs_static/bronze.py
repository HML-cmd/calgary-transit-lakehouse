"""
Load one raw GTFS Static snapshot (the zip Data Factory lands in raw) into
Bronze Delta tables.

Bronze keeps every column as source text, read with parsers.load, plus
_ingest_date from the snapshot path's ingest_date= folder. Reloading a date
replaces only that date's partition, so reruns are idempotent.

The snapshots table is written last and Silver reads only snapshots listed
there, so a load that fails partway through is never picked up. It's also
the quality gate: a snapshot that fails validators.validate_all is loaded but
not listed, so Silver keeps the last snapshot that passed.
"""
import argparse
import hashlib
import re
import tempfile
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

from gtfs_static.parsers import load
from gtfs_static.schemas import FILE_SCHEMAS
from gtfs_static.validators import ValidationReport, validate_all

SCHEMA = "bronze"
SNAPSHOTS_TABLE = f"{SCHEMA}.gtfs_static_snapshots"
INGEST_DATE = re.compile(r"ingest_date=(\d{4}-\d{2}-\d{2})")


def ingest_date_from_path(path: Path) -> date:
    match = INGEST_DATE.search(path.as_posix())
    if not match:
        raise ValueError(f"{path}: expected an ingest_date=YYYY-MM-DD folder in the path")
    return date.fromisoformat(match.group(1))


def table_name(file: str) -> str:
    return f"{SCHEMA}.gtfs_static_{file.removesuffix('.txt')}"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _overwrite_partition(df, table: str, ingest_date: date) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_ingest_date = '{ingest_date.isoformat()}'")
        # A new optional column in a later feed adds to the table instead of failing.
        .option("mergeSchema", "true")
        .partitionBy("_ingest_date")
        .saveAsTable(table)
    )


def load_snapshot(spark, zip_path: Path) -> tuple[dict[str, int], list[ValidationReport]]:
    """Load the snapshot into Bronze and publish it unless it fails validation.

    Returns the row count per file and the failed checks.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DateType, LongType, MapType, StringType, StructField, StructType, TimestampType,
    )

    ingest_date = ingest_date_from_path(zip_path)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    row_counts = {}
    with tempfile.TemporaryDirectory() as extracted:
        with zipfile.ZipFile(zip_path) as archive:
            archive.extractall(extracted)
        tables = {file: load(file, Path(extracted)) for file in FILE_SCHEMAS}
        for file, pdf in tables.items():
            schema = StructType([StructField(c, StringType()) for c in pdf.columns])
            # NaN marks an empty field; Spark needs None to store a null string.
            rows = pdf.astype(object).where(pdf.notna(), None)
            df = spark.createDataFrame(rows, schema).withColumn("_ingest_date", F.lit(ingest_date))
            _overwrite_partition(df, table_name(file), ingest_date)
            row_counts[file] = len(pdf)

    failed = [report for report in validate_all(tables) if not report.ok]

    snapshot_schema = StructType([
        StructField("_ingest_date", DateType()),
        StructField("source_file", StringType()),
        StructField("source_sha256", StringType()),
        StructField("source_bytes", LongType()),
        StructField("row_counts", MapType(StringType(), LongType())),
        StructField("loaded_at", TimestampType()),
    ])
    snapshot = spark.createDataFrame([(
        ingest_date,
        zip_path.name,
        sha256(zip_path),
        zip_path.stat().st_size,
        row_counts,
        datetime.now(timezone.utc),
    )], snapshot_schema)
    # A failed reload of a date also withdraws that date's earlier listing.
    _overwrite_partition(snapshot.limit(0) if failed else snapshot, SNAPSHOTS_TABLE, ingest_date)
    return row_counts, failed


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Load a raw GTFS Static zip into Bronze Delta tables.")
    parser.add_argument("snapshot", type=Path, help="path ending in ingest_date=YYYY-MM-DD/CT_GTFS.zip")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("bronze-gtfs-static").enableHiveSupport().getOrCreate()
    try:
        row_counts, failed = load_snapshot(spark, args.snapshot)
    finally:
        spark.stop()
    for file, rows in row_counts.items():
        print(f"{table_name(file)}: {rows} rows")
    if failed:
        for report in failed:
            for error in report.errors:
                print(f"{report.file} {report.check}: {error}")
        raise SystemExit(f"{args.snapshot}: loaded but not published; Silver keeps the last snapshot that passed")


if __name__ == "__main__":
    main()
