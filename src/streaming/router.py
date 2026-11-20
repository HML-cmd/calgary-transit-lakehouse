"""
Route each micro-batch of a feed's Bronze events into its Silver table, its
_late table when they arrive behind the watermark, or its _quarantine table
when they break the feed's contract.

An event is quarantined when it isn't JSON of the feed's schema, lacks its
envelope (feed_timestamp, entity_id), or breaks one of the contract's rules
(feeds.py). It keeps the reasons and its text as received, and goes nowhere
else, so it never moves the watermark.

Spark's own watermark drops late rows without a trace, so the router applies
the same rule itself: the watermark for batch N is the latest event time seen
in batches before N, minus WATERMARK_DELAY. A batch's watermark is recorded
in a progress table before anything else is written, so a retried batch
routes every row the same way. Silver is deduplicated on record_id, a hash of
the feed's identity columns, with an insert-only MERGE that keeps the copy
from the earliest snapshot; a batch's _late rows are appended once.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from streaming import metrics
from streaming.feeds import StreamFeed

WATERMARK_DELAY = timedelta(minutes=10)

BRONZE_ONLY = ("_kafka_partition", "_kafka_offset", "_ingest_date")
PROGRESS_COLUMNS = "query string, batch_id bigint, watermark timestamp, max_event_time timestamp"
LATE_COLUMNS = "watermark timestamp, lateness_seconds bigint, batch_id bigint"
QUARANTINE_COLUMNS = "reasons array<string>, raw_value string, batch_id bigint"


@dataclass(frozen=True)
class Tables:
    silver: str
    late: str
    quarantine: str
    progress: str


def feed_tables(feed: StreamFeed, table) -> Tables:
    """The feed's Silver tables; table maps a name such as silver.rt_trip_updates to its identifier."""
    silver = f"silver.rt_{feed.name}"
    return Tables(table(silver), table(f"{silver}_late"), table(f"{silver}_quarantine"), table("silver.rt_watermarks"))


def next_watermark(previous_max_event_time: datetime | None) -> datetime | None:
    return None if previous_max_event_time is None else previous_max_event_time - WATERMARK_DELAY


def with_event_time(events: DataFrame, feed: StreamFeed) -> DataFrame:
    event_time, source = feed.event_time()
    return (
        events.drop(*BRONZE_ONLY)
        .withColumn("event_time", event_time)
        .withColumn("event_time_source", source)
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("record_id", F.sha2(F.to_json(F.struct(*feed.identity)), 256))
    )


def check(events: DataFrame, feed: StreamFeed) -> DataFrame:
    """Adds reasons: the rules each event breaks, empty when it meets the contract."""
    rules = [
        ("missing feed_timestamp", F.col("feed_timestamp").isNull()),
        ("missing entity_id", F.col("entity_id").isNull()),
        *feed.rules(),
    ]
    broken = F.filter(F.array(*(F.when(rule, F.lit(reason)) for reason, rule in rules)), lambda r: r.isNotNull())
    # A malformed event's fields are all null, so the other reasons add nothing.
    return events.withColumn(
        "reasons", F.when(F.col("_corrupt_record").isNotNull(), F.array(F.lit("malformed JSON"))).otherwise(broken))


def split_valid(events: DataFrame, feed: StreamFeed) -> tuple[DataFrame, DataFrame]:
    """(events that meet the contract, the rest with raw_value, their text as received)."""
    valid = events.where(F.size("reasons") == 0).drop("reasons", "_corrupt_record")
    fields = [f.name for f in feed.schema.fields]
    rejected = (events.where(F.size("reasons") > 0)
                .withColumn("raw_value", F.coalesce("_corrupt_record", F.to_json(F.struct(*fields))))
                .drop("_corrupt_record"))
    return valid, rejected


def first_per_record(events: DataFrame) -> DataFrame:
    """One row per record_id: the one from the earliest snapshot, so a rebuild keeps the same row."""
    first = Window.partitionBy("record_id").orderBy("feed_timestamp", "entity_id")
    return events.withColumn("_n", F.row_number().over(first)).where("_n = 1").drop("_n")


def silver_columns(feed: StreamFeed) -> str:
    fields = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in feed.schema.fields)
    return (f"{fields}, _ingest_time timestamp, event_time timestamp, event_time_source string, "
            "event_date date, record_id string")


def create_tables(spark: SparkSession, feed: StreamFeed, tables: Tables) -> None:
    spark.sql(f"create table if not exists {tables.progress} ({PROGRESS_COLUMNS}) using delta")
    columns = silver_columns(feed)
    spark.sql(f"create table if not exists {tables.silver} ({columns}) using delta partitioned by (event_date)")
    spark.sql(f"create table if not exists {tables.late} ({columns}, {LATE_COLUMNS}) using delta partitioned by (event_date)")
    spark.sql(f"create table if not exists {tables.quarantine} ({columns}, {QUARANTINE_COLUMNS}) using delta")


def _watermark(spark: SparkSession, tables: Tables, query: str, batch_id: int, events: DataFrame):
    """This batch's watermark, recording it first unless a retry already did."""
    progress = spark.table(tables.progress).where(F.col("query") == query)

    def latest(rows):
        return rows.orderBy(F.col("batch_id").desc()).limit(1).collect()

    # Normally the batch before is the last one recorded; looking for it first
    # lets Delta read one small file instead of the whole table.
    recorded = latest(progress.where(F.col("batch_id").between(batch_id - 1, batch_id)))
    if not recorded:
        recorded = latest(progress.where(F.col("batch_id") <= batch_id))
    if recorded and recorded[0].batch_id == batch_id:
        return recorded[0].watermark
    previous_max = recorded[0].max_event_time if recorded else None
    watermark = next_watermark(previous_max)
    on_time = events if watermark is None else events.where(F.col("event_time") >= F.lit(watermark))
    batch_max = on_time.agg(F.max("event_time")).first()[0]
    max_event_time = max((t for t in (previous_max, batch_max) if t is not None), default=None)
    (spark.createDataFrame([(query, batch_id, watermark, max_event_time)], PROGRESS_COLUMNS).coalesce(1)
     .write.format("delta").mode("append").saveAsTable(tables.progress))
    return watermark


def route(spark: SparkSession, feed: StreamFeed, tables: Tables, query: str, batch: DataFrame, batch_id: int) -> None:
    checked = check(with_event_time(batch, feed), feed).cache()
    try:
        events, rejected = split_valid(checked, feed)
        watermark = _watermark(spark, tables, query, batch_id, events)

        (rejected.withColumn("batch_id", F.lit(batch_id).cast("long"))
         .write.format("delta").mode("append")
         .option("txnAppId", f"{query}-quarantine").option("txnVersion", batch_id)
         .saveAsTable(tables.quarantine))
        is_late = F.col("event_time") < F.lit(watermark) if watermark is not None else F.lit(False)
        on_time, late = events.where(~is_late), events.where(is_late)
        is_valid = F.size("reasons") == 0
        counts = checked.agg(
            F.count_if(is_valid & ~is_late).alias("on_time"),
            F.count_if(is_valid & is_late).alias("late"),
            F.count_if(~is_valid).alias("quarantined"),
            F.max(F.when(is_valid, F.col("feed_timestamp"))).alias("latest_feed_timestamp"),
        ).first()
        if counts.quarantined:
            print(f"{query} batch {batch_id}: {counts.quarantined} events quarantined", flush=True)

        (late.withColumn("watermark", F.lit(watermark).cast("timestamp"))
         .withColumn("lateness_seconds", F.col("watermark").cast("long") - F.col("event_time").cast("long"))
         .withColumn("batch_id", F.lit(batch_id).cast("long"))
         .write.format("delta").mode("append")
         .option("txnAppId", f"{query}-late").option("txnVersion", batch_id)
         .saveAsTable(tables.late))

        match = "t.record_id = s.record_id"
        if watermark is not None:
            # A repeat has the same event time, so it's at or after the
            # watermark. Saying so lets Delta skip every file of older events;
            # otherwise each MERGE reads the whole day and slows as it grows.
            match += (f" and t.event_date >= date'{watermark.date().isoformat()}'"
                      f" and t.event_time >= timestamp'{watermark.isoformat(sep=' ')}'")
        (DeltaTable.forName(spark, tables.silver).alias("t")
         .merge(first_per_record(on_time).alias("s"), match)
         .whenNotMatchedInsertAll()
         .execute())
        metrics.routed(feed.name, **counts.asDict())
    finally:
        checked.unpersist()
