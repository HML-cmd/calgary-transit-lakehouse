"""
Add the streaming jobs' Delta tables to the local Hive metastore by name, as
tables over their paths, so dbt and spark-sql can query bronze.rt_* and the
rest while the jobs keep writing. Run it once the jobs have created the
tables; it skips tables already registered.
"""
import argparse
from pathlib import Path

from pyspark.sql import SparkSession


def delta_tables(table_root: Path) -> list[tuple[str, str, Path]]:
    """(schema, table, path) for each Delta table at <root>/<schema>/<table>."""
    return [
        (path.parent.name, path.name, path)
        for path in sorted(table_root.glob("*/*"))
        if (path / "_delta_log").is_dir()
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Register the streaming tables in the metastore.")
    parser.add_argument("--table-root", type=Path, default=Path("data/streaming/tables"))
    args = parser.parse_args(argv)

    tables = delta_tables(args.table_root.resolve())
    if not tables:
        raise SystemExit(f"{args.table_root}: no Delta tables yet; start streaming.run first")
    spark = SparkSession.builder.appName("register-streaming-tables").enableHiveSupport().getOrCreate()
    try:
        for schema, name, path in tables:
            spark.sql(f"create schema if not exists {schema}")
            spark.sql(f"create table if not exists {schema}.{name} using delta location '{path.as_posix()}'")
            print(f"{schema}.{name} -> {path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
