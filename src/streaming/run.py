"""
Structured Streaming jobs for the GTFS-Realtime topics. For each feed:

- bronze: Kafka topic -> bronze.rt_<feed>, every event as received, with its
  Kafka partition, offset and timestamp (ingestion time);
- silver: bronze.rt_<feed> -> silver.rt_<feed>, deduplicated and routed by
  event time; events behind the watermark go to silver.rt_<feed>_late;
- gold (vehicle positions only): silver -> gold.rt_vehicles_active_minutely,
  vehicles seen per one-minute event-time window, written once the window is
  behind the watermark.

Each query keeps its checkpoint under --checkpoint-root/<query>. Stopped and
restarted, a query resumes after the last batch it committed.

Locally the tables are Delta paths under --table-root and the session has no
Hive metastore: the metastore is an embedded Derby database that only one
process can open, and dbt and spark-sql need it while the jobs run.
streaming.register adds the tables to it by name. On Databricks, --catalog
names Unity Catalog tables instead.
"""
import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from streaming import router
from streaming.feeds import FEEDS, StreamFeed
from streaming.router import WATERMARK_DELAY, Tables

# Caps a batch after downtime, so catching up doesn't need one huge batch.
MAX_OFFSETS_PER_TRIGGER = 100_000
SHUFFLE_PARTITIONS = 4


def _path(args, name: str) -> str:
    schema, _, table_name = name.partition(".")
    return f"{os.path.abspath(args.table_root)}/{schema}/{table_name}"


def table(args, name: str) -> str:
    """A table identifier: <catalog>.<schema>.<table>, or a Delta path."""
    return f"{args.catalog}.{name}" if args.catalog else f"delta.`{_path(args, name)}`"


# Streaming reads and writes can't take a path identifier, so they use the path.
def read_stream(spark, args, name: str) -> DataFrame:
    # A backfill overwrites past days of Silver; the queries reading it carry
    # on with new rows rather than failing on the rewrite.
    reader = spark.readStream.format("delta").option("skipChangeCommits", "true")
    if args.catalog:
        return reader.table(table(args, name))
    return reader.load(_path(args, name))


def start_to(writer, args, name: str):
    return writer.toTable(table(args, name)) if args.catalog else writer.start(_path(args, name))


def kafka_options(bootstrap_servers: str, topic: str, sasl_password: str | None = None) -> dict:
    options = {
        "kafka.bootstrap.servers": bootstrap_servers,
        "subscribe": topic,
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": str(MAX_OFFSETS_PER_TRIGGER),
    }
    if sasl_password:
        # Event Hubs' Kafka endpoint: SASL PLAIN with the connection string as
        # the password. Databricks shades the Kafka client's package name.
        module = "org.apache.kafka.common.security.plain.PlainLoginModule"
        if "DATABRICKS_RUNTIME_VERSION" in os.environ:
            module = "kafkashaded." + module
        options |= {
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config":
                f'{module} required username="$ConnectionString" password="{sasl_password}";',
            # Event Hubs closes connections idle for 240 seconds; these are its
            # recommended client settings.
            "kafka.metadata.max.age.ms": "180000",
            "kafka.connections.max.idle.ms": "180000",
            "kafka.session.timeout.ms": "30000",
        }
    return options


def parse(kafka: DataFrame, feed: StreamFeed) -> DataFrame:
    return (
        kafka.select(
            F.from_json(F.col("value").cast("string"), feed.schema).alias("e"),
            F.col("timestamp").alias("_ingest_time"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
        )
        .select("e.*", "_ingest_time", "_kafka_partition", "_kafka_offset")
        .withColumn("_ingest_date", F.to_date("_ingest_time"))
    )


def _trigger(writer, available_now: bool, seconds: int):
    return writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime=f"{seconds} seconds")


def start_bronze(spark, feed: StreamFeed, args, sasl_password=None):
    name = f"bronze_{feed.name}"
    target = table(args, f"bronze.rt_{feed.name}")
    # Created up front so the silver query can start reading it at once.
    fields = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in feed.schema.fields)
    spark.sql(f"create table if not exists {target} ({fields}, _ingest_time timestamp, "
              "_kafka_partition int, _kafka_offset bigint, _ingest_date date) "
              "using delta partitioned by (_ingest_date)")
    kafka = spark.readStream.format("kafka").options(**kafka_options(args.bootstrap_servers, feed.topic, sasl_password)).load()
    writer = (parse(kafka, feed).writeStream.format("delta").queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}"))
    return start_to(_trigger(writer, args.available_now, args.trigger_seconds), args, f"bronze.rt_{feed.name}")


def start_silver(spark, feed: StreamFeed, args):
    name = f"silver_{feed.name}"
    tables = Tables(
        silver=table(args, f"silver.rt_{feed.name}"),
        late=table(args, f"silver.rt_{feed.name}_late"),
        progress=table(args, "silver.rt_watermarks"),
    )
    router.create_tables(spark, feed, tables)
    writer = (read_stream(spark, args, f"bronze.rt_{feed.name}")
              .writeStream.queryName(name)
              .foreachBatch(lambda batch, batch_id: router.route(spark, feed, tables, name, batch, batch_id))
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}"))
    return _trigger(writer, args.available_now, args.trigger_seconds).start()


def vehicles_per_minute(positions: DataFrame) -> DataFrame:
    """Vehicles and positions per one-minute event-time window; shared with streaming.backfill."""
    return (
        positions.groupBy(F.window("event_time", "1 minute"))
        .agg(F.approx_count_distinct("vehicle_id").alias("vehicles"), F.count("*").alias("positions"))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "vehicles", "positions")
    )


def start_gold(spark, args):
    name = "gold_vehicles_active_minutely"
    delay = f"{int(WATERMARK_DELAY.total_seconds())} seconds"
    positions = read_stream(spark, args, "silver.rt_vehicle_positions").withWatermark("event_time", delay)
    counts = vehicles_per_minute(positions)
    writer = (counts.writeStream.format("delta").outputMode("append").queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}"))
    return start_to(_trigger(writer, args.available_now, args.trigger_seconds), args,
                    "gold.rt_vehicles_active_minutely")


class PrintProgress(StreamingQueryListener):
    """One line per batch that read rows: how long it took, and the query's watermark if it has one."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows:
            watermark = p.eventTime.get("watermark")
            suffix = f", watermark {watermark}" if watermark else ""
            seconds = p.durationMs.get("triggerExecution", 0) / 1000
            print(f"{p.timestamp} {p.name} batch {p.batchId}: {p.numInputRows} rows in {seconds:.1f} s{suffix}",
                  flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        if event.exception:
            print(f"query {event.id} failed: {event.exception}", flush=True)


def run(spark: SparkSession, args, sasl_password: str | None = None) -> None:
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    spark.streams.addListener(PrintProgress())
    if args.catalog:
        for schema in ("bronze", "silver", "gold"):
            spark.sql(f"create schema if not exists {args.catalog}.{schema}")
    feeds = [FEEDS[name] for name in args.feeds]
    stages = [
        lambda: [start_bronze(spark, feed, args, sasl_password) for feed in feeds],
        lambda: [start_silver(spark, feed, args) for feed in feeds],
        lambda: [start_gold(spark, args)] if FEEDS["vehicle_positions"] in feeds else [],
    ]
    if args.available_now:
        # Each stage reads what the one before wrote, so run them in order.
        for stage in stages:
            for query in stage():
                query.awaitTermination()
                print(f"{query.name}: done", flush=True)
        return
    for stage in stages:
        stage()
    spark.streams.awaitAnyTermination()


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Stream GTFS-RT events from Kafka into Delta tables.")
    p.add_argument("--feeds", nargs="+", choices=sorted(FEEDS), default=sorted(FEEDS))
    p.add_argument("--bootstrap-servers", default="redpanda-0:9092")
    p.add_argument("--checkpoint-root", default="data/streaming/checkpoints")
    p.add_argument("--table-root", default="data/streaming/tables",
                   help="folder for the tables when --catalog isn't given")
    p.add_argument("--catalog", help="Unity Catalog catalog for the tables (Databricks)")
    p.add_argument("--trigger-seconds", type=int, default=30)
    p.add_argument("--available-now", action="store_true",
                   help="process what's available, then stop")
    p.add_argument("--sasl-password-env",
                   help="environment variable holding an Event Hubs connection string")
    return p


def main(argv: list[str] | None = None) -> None:
    args = parser().parse_args(argv)
    sasl_password = os.environ[args.sasl_password_env] if args.sasl_password_env else None
    spark = (SparkSession.builder.appName("gtfs-rt-streaming")
             .config("spark.sql.catalogImplementation", "in-memory")
             .getOrCreate())
    try:
        run(spark, args, sasl_password)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
