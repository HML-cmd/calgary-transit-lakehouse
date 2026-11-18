"""
Decode one day of raw GTFS-Realtime TripUpdates snapshots into the Bronze
table bronze.gtfs_rt_trip_updates.

One row per stop time update, with its trip's fields repeated; a trip update
with no stop time updates (a cancellation, for example) keeps one row with
null stop fields. Values are kept as the feed sends them: times stay epoch
seconds, -1 included, and fields the feed leaves unset are null. Reloading a
date replaces only that date's partition.
"""
import argparse
from pathlib import Path

from google.transit import gtfs_realtime_pb2

from gtfs_static.bronze import ingest_date_from_path

TABLE = "bronze.gtfs_rt_trip_updates"

COLUMNS = [
    ("source_file", "string"),
    ("feed_timestamp", "bigint"),
    ("entity_id", "string"),
    ("trip_id", "string"),
    ("route_id", "string"),
    ("direction_id", "int"),
    ("start_date", "string"),
    ("start_time", "string"),
    ("trip_schedule_relationship", "int"),
    ("vehicle_id", "string"),
    ("stop_sequence", "int"),
    ("stop_id", "string"),
    ("stop_schedule_relationship", "int"),
    ("arrival_time", "bigint"),
    ("arrival_delay", "int"),
    ("departure_time", "bigint"),
    ("departure_delay", "int"),
]


def _get(message, field):
    return getattr(message, field) if message.HasField(field) else None


def decode_trip_updates(snapshot: bytes, source_file: str) -> list[tuple]:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(snapshot)
    feed_timestamp = _get(feed.header, "timestamp")
    rows = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        update = entity.trip_update
        trip = update.trip
        vehicle_id = _get(update.vehicle, "id") if update.HasField("vehicle") else None
        trip_fields = (
            source_file,
            feed_timestamp,
            entity.id,
            _get(trip, "trip_id"),
            _get(trip, "route_id"),
            _get(trip, "direction_id"),
            _get(trip, "start_date"),
            _get(trip, "start_time"),
            _get(trip, "schedule_relationship"),
            vehicle_id,
        )
        if not update.stop_time_update:
            rows.append(trip_fields + (None,) * 7)
        for stop in update.stop_time_update:
            arrival = stop.arrival if stop.HasField("arrival") else None
            departure = stop.departure if stop.HasField("departure") else None
            rows.append(trip_fields + (
                _get(stop, "stop_sequence"),
                _get(stop, "stop_id"),
                _get(stop, "schedule_relationship"),
                _get(arrival, "time") if arrival else None,
                _get(arrival, "delay") if arrival else None,
                _get(departure, "time") if departure else None,
                _get(departure, "delay") if departure else None,
            ))
    return rows


def load_day(spark, day_dir: Path) -> int:
    from pyspark.sql import functions as F

    ingest_date = ingest_date_from_path(day_dir)
    if not any(day_dir.glob("*.pb")):
        raise ValueError(f"{day_dir}: no .pb snapshots")

    # Decode in Spark tasks, a batch of files at a time; a day of snapshots
    # decodes to tens of millions of rows, more than the driver should hold.
    files = (
        spark.read.format("binaryFile")
        .option("pathGlobFilter", "*.pb")
        .load(str(day_dir.resolve()))
        .select("path", "content")
    )
    rows = files.rdd.flatMap(lambda f: decode_trip_updates(bytes(f.content), f.path.rsplit("/", 1)[-1]))
    schema = ", ".join(f"{name} {kind}" for name, kind in COLUMNS)
    df = spark.createDataFrame(rows, schema).withColumn("_ingest_date", F.lit(ingest_date))
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_ingest_date = '{ingest_date.isoformat()}'")
        .partitionBy("_ingest_date")
        .saveAsTable(TABLE)
    )
    return spark.table(TABLE).where(F.col("_ingest_date") == F.lit(ingest_date)).count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Decode a day of TripUpdates snapshots into Bronze.")
    parser.add_argument("day_dir", type=Path, help="folder ending in ingest_date=YYYY-MM-DD")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("bronze-gtfs-rt").enableHiveSupport().getOrCreate()
    try:
        rows = load_day(spark, args.day_dir)
    finally:
        spark.stop()
    print(f"{TABLE}: {rows} rows from {args.day_dir}")


if __name__ == "__main__":
    main()
