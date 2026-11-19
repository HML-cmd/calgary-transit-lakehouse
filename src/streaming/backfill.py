"""
Rebuild the streaming Silver and Gold tables for a range of days from the raw
snapshots, as a batch job.

Each snapshot is decoded with the collector's own code, so it gives the same
events, and parsed as the streaming jobs parse them. Snapshots are replayed in
the order they were published: an event is late when its event time is more
than WATERMARK_DELAY behind the latest event time of the snapshots before it.
Repeats are dropped on record_id, keeping the first. The result depends only
on the raw files and these rules, so a rerun gives the same rows, whatever
batches the live jobs happened to run.

Partitions for the requested event dates are overwritten (replaceWhere), so a
rerun replaces rather than adds. Snapshots from CONTEXT before and after the
range are read too, for the watermark and for readings that cross midnight,
but not written. An event time is at most 10 minutes from its snapshot's, so
that context is enough: a range gives the same rows as its days one by one,
which is how the command runs it.

    python -m streaming.backfill --start 2026-11-19 --end 2026-11-25
"""
import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from streaming.feeds import FEEDS, StreamFeed
from streaming.router import LATE_COLUMNS, WATERMARK_DELAY, with_event_time
from streaming.run import parse

CONTEXT = WATERMARK_DELAY + timedelta(minutes=5)

def decode_snapshot(feed_name: str, snapshot: bytes) -> list[bytes]:
    """The JSON events the collector produced for a snapshot."""
    from google.transit import gtfs_realtime_pb2

    from gtfs_rt.collect import FEEDS as COLLECTOR_FEEDS
    from gtfs_rt.events import to_json

    feed = next(f for f in COLLECTOR_FEEDS if f.name == feed_name)
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(snapshot)
    return [to_json(event) for _, event in feed.to_events(message)]


def snapshot_files(raw_root: Path, feed_name: str, start: date, end: date) -> list[str]:
    """The feed's raw snapshots published from CONTEXT before start to CONTEXT after end."""
    first = datetime.combine(start, datetime.min.time(), timezone.utc) - CONTEXT
    last = datetime.combine(end + timedelta(days=1), datetime.min.time(), timezone.utc) + CONTEXT
    files = []
    for n in range(-1, (end - start).days + 2):
        # The collector files a feed's snapshots by UTC date, named by header time.
        folder = raw_root / feed_name / f"ingest_date={(start + timedelta(days=n)).isoformat()}"
        files += [
            str(path.resolve()) for path in sorted(folder.glob("*.pb"))
            if first.timestamp() <= int(path.stem) < last.timestamp()
        ]
    return files


def raw_events(spark: SparkSession, feed: StreamFeed, raw_root: Path, start: date, end: date) -> DataFrame | None:
    """The feed's events from its raw snapshots around start to end, parsed as the streaming jobs parse them."""
    files = snapshot_files(raw_root, feed.name, start, end)
    if not files:
        return None
    name = feed.name
    values = (
        spark.read.format("binaryFile").load(files)
        .select("content").rdd
        .flatMap(lambda row: [(value,) for value in decode_snapshot(name, bytes(row.content))])
    )
    # The shape the Kafka source gives; a replayed event has no broker
    # timestamp, partition or offset.
    kafka = spark.createDataFrame(values, "value binary").select(
        "value",
        F.lit(None).cast("timestamp").alias("timestamp"),
        F.lit(None).cast("int").alias("partition"),
        F.lit(None).cast("bigint").alias("offset"),
    )
    return with_event_time(parse(kafka, feed), feed)


def route(events: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(on time, late), judged snapshot by snapshot in publication order."""
    per_snapshot = events.groupBy("feed_timestamp").agg(F.max("event_time").alias("snapshot_max"))
    earlier = Window.orderBy("feed_timestamp").rowsBetween(Window.unboundedPreceding, -1)
    watermarks = per_snapshot.select(
        "feed_timestamp",
        (F.max("snapshot_max").over(earlier) - F.expr(f"interval {int(WATERMARK_DELAY.total_seconds())} seconds"))
        .alias("watermark"),
    )
    routed = events.join(watermarks, "feed_timestamp")
    is_late = F.coalesce(F.col("event_time") < F.col("watermark"), F.lit(False))
    on_time = routed.where(~is_late).drop("watermark")
    late = (
        routed.where(is_late)
        .withColumn("lateness_seconds", F.col("watermark").cast("long") - F.col("event_time").cast("long"))
        .withColumn("batch_id", F.lit(None).cast("long"))
    )
    first = Window.partitionBy("record_id").orderBy("feed_timestamp", "entity_id")
    on_time = on_time.withColumn("_n", F.row_number().over(first)).where("_n = 1").drop("_n")
    return on_time, late


def in_range(df: DataFrame, column: str, start: date, end: date) -> DataFrame:
    return df.where(F.to_date(column).between(F.lit(start), F.lit(end)))


def overwrite(df: DataFrame, table: str, condition: str) -> None:
    df.write.format("delta").mode("overwrite").option("replaceWhere", condition).saveAsTable(table)


def fingerprint(df: DataFrame) -> tuple[int, int]:
    """(rows, order-independent hash of every value)."""
    row = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")), F.lit(0)).alias("hash"),
    ).first()
    return row.rows, int(row.hash)


GOLD_COLUMNS = "window_start timestamp, window_end timestamp, vehicles bigint, positions bigint"


def differences(spark: SparkSession, a: str, b: str, condition: str) -> tuple[int, int]:
    """(rows only in a, rows only in b) within condition, ignoring when events were collected."""
    left, right = (spark.table(t).where(condition).drop("_ingest_time") for t in (a, b))
    return left.exceptAll(right).count(), right.exceptAll(left).count()


def backfill(spark: SparkSession, feed: StreamFeed, raw_root: Path, table, start: date, end: date) -> dict:
    """Rebuild the feed's Silver (and, for vehicle positions, Gold) rows for event dates start to end.

    table maps a name such as silver.rt_trip_updates to its identifier.
    Returns each rebuilt table's (rows, fingerprint) for the range.
    """
    events = raw_events(spark, feed, raw_root, start, end)
    if events is None:
        raise SystemExit(f"{raw_root}: no raw {feed.name} snapshots for {start} to {end}")
    events = events.cache()
    try:
        on_time, late = route(events)
        dates = f"event_date between '{start.isoformat()}' and '{end.isoformat()}'"
        silver, late_table = f"silver.rt_{feed.name}", f"silver.rt_{feed.name}_late"
        columns = spark.table(table(silver)).columns
        late_columns = [c.split()[0] for c in LATE_COLUMNS.split(", ")]
        overwrite(on_time.where(dates).select(*columns), table(silver), dates)
        overwrite(late.where(dates).select(*columns, *late_columns), table(late_table), dates)
        written = {name: fingerprint(spark.table(table(name)).where(dates)) for name in (silver, late_table)}

        if feed.name == "vehicle_positions":
            gold = "gold.rt_vehicles_active_minutely"
            spark.sql(f"create table if not exists {table(gold)} ({GOLD_COLUMNS}) using delta")
            windows = f"to_date(window_start) between '{start.isoformat()}' and '{end.isoformat()}'"
            counts = (
                spark.table(table(silver)).where(dates)
                .groupBy(F.window("event_time", "1 minute"))
                .agg(F.approx_count_distinct("vehicle_id").alias("vehicles"), F.count("*").alias("positions"))
                .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                        "vehicles", "positions")
            )
            overwrite(counts.where(windows), table(gold), windows)
            written[gold] = fingerprint(spark.table(table(gold)).where(windows))
        return written
    finally:
        events.unpersist()


def compare(spark: SparkSession, feed: StreamFeed, table, other, day: date) -> list[str]:
    """Lines comparing a day of the rebuilt Silver and Gold rows with another set of tables."""
    compared = [(f"silver.rt_{feed.name}", f"event_date = '{day.isoformat()}'")]
    if feed.name == "vehicle_positions":
        compared.append(("gold.rt_vehicles_active_minutely", f"to_date(window_start) = '{day.isoformat()}'"))
    return [
        f"{day} {name}: {here} rows only in the rebuild, {there} only in the other tables"
        for name, condition in compared
        for here, there in [differences(spark, table(name), other(name), condition)]
    ]


def main(argv: list[str] | None = None) -> None:
    from streaming.router import Tables, create_tables
    from streaming.run import table as table_name

    parser = argparse.ArgumentParser(description="Rebuild streaming Silver and Gold days from raw snapshots.")
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first event date (UTC)")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="last event date (UTC)")
    parser.add_argument("--feeds", nargs="+", choices=sorted(FEEDS), default=sorted(FEEDS))
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw/gtfs-rt"))
    parser.add_argument("--table-root", default="data/streaming/tables",
                        help="tables to rebuild; another folder makes a separate copy")
    parser.add_argument("--compare-with", metavar="TABLE_ROOT",
                        help="compare each rebuilt day with the tables under this folder")
    args = parser.parse_args(argv)
    if args.end < args.start:
        parser.error("--end is before --start")
    today = datetime.now(timezone.utc).date()
    if args.end >= today and args.table_root == parser.get_default("table_root"):
        parser.error(f"--end must be before {today}: the streaming jobs are still writing today's tables")

    def table(name):
        return table_name(argparse.Namespace(catalog=None, table_root=args.table_root), name)

    def other(name):
        return table_name(argparse.Namespace(catalog=None, table_root=args.compare_with), name)

    spark = (SparkSession.builder.appName("gtfs-rt-backfill")
             .config("spark.sql.catalogImplementation", "in-memory")
             .getOrCreate())
    try:
        for name in args.feeds:
            feed = FEEDS[name]
            create_tables(spark, feed, Tables(table(f"silver.rt_{name}"), table(f"silver.rt_{name}_late"),
                                              table("silver.rt_watermarks")))
            # A day at a time, which keeps memory to one day's snapshots.
            for n in range((args.end - args.start).days + 1):
                day = args.start + timedelta(days=n)
                for written, (rows, digest) in backfill(spark, feed, args.raw_root, table, day, day).items():
                    print(f"{day} {written}: {rows} rows, fingerprint {digest}", flush=True)
                if args.compare_with:
                    for line in compare(spark, feed, table, other, day):
                        print(line, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
