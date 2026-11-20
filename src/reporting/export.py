"""
Export the reliability marts as Parquet files for Power BI Desktop, which
reads local files but not Delta tables or the Spark metastore. Each table
becomes one file under --out, replaced on every run:

    python -m reporting.export

Run it after dbt build, then refresh the report. It opens the metastore, so
not while dbt or spark-sql is running.
"""
import argparse
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import DecimalType, TimestampType

TABLES = (
    "gold.otp_system_daily",
    "gold.otp_route_daily",
    "gold.delay_route_hourly",
    "gold.headway_route_daily",
    "gold.route_reliability_daily",
)
# Written by the streaming jobs; read by path, so it needn't be registered.
VEHICLES_PER_MINUTE = "data/streaming/tables/gold/rt_vehicles_active_minutely"


def for_power_bi(df: DataFrame, tz: str) -> DataFrame:
    """Decimal sums as whole numbers and other decimals as doubles, and each
    timestamp (UTC) also in local time, as <name>_local."""
    columns = []
    for f in df.schema.fields:
        if isinstance(f.dataType, DecimalType):
            columns.append(F.col(f.name).cast("long" if f.dataType.scale == 0 else "double").alias(f.name))
        else:
            columns.append(F.col(f.name))
        if isinstance(f.dataType, TimestampType):
            # Without a time zone, so Power BI shows it as it is.
            columns.append(F.from_utc_timestamp(f.name, tz).cast("timestamp_ntz").alias(f"{f.name}_local"))
    return df.select(*columns)


def write(df: DataFrame, path: Path) -> int:
    # Spark's own schema, so a column that happens to be all null keeps its type.
    table = pa.Table.from_pandas(df.toPandas(), schema=to_arrow_schema(df.schema), preserve_index=False)
    partial = path.with_suffix(".partial")
    pq.write_table(table, partial)
    os.replace(partial, path)
    return table.num_rows


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Export the reliability marts as Parquet for Power BI.")
    parser.add_argument("--out", type=Path, default=Path("data/exports"))
    args = parser.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)

    spark = SparkSession.builder.appName("export-for-power-bi").getOrCreate()
    try:
        tz = spark.table("silver.agency").first().agency_timezone
        tables = {name: spark.table(name) for name in TABLES}
        # route_id changes with each static feed version; the short name
        # doesn't, so it relates days across versions.
        tables["silver.routes"] = spark.table("silver.routes").select("route_short_name", "route_long_name", "route_type")
        tables["gold.rt_vehicles_active_minutely"] = spark.read.format("delta").load(VEHICLES_PER_MINUTE)
        for name, df in tables.items():
            path = args.out / f"{name.split('.')[1]}.parquet"
            print(f"{path}: {write(for_power_bi(df, tz), path)} rows", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
