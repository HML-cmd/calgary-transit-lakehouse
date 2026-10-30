# 8. dbt on a local Spark runtime with Delta Lake tables

- Status: Accepted
- Date: 2026-10-29

## Context

Bronze holds decoded records and Silver holds typed, conformed tables (ADR 4).
Both need a table format with transactions and history, and Silver needs a
transformation tool with tests and enforced schemas.

Databricks would provide Spark and Delta Lake in Azure, but a workspace bills
per cluster-hour while models are being written. dbt-duckdb runs locally for
free but can't write Delta tables; its README lists Delta output as a roadmap
item.

## Decision

- Run Spark locally in Docker (`docker-compose.spark.yml`) with Delta Lake and
  a file-backed Hive metastore under `data/lakehouse/`. Versions follow
  Databricks Runtime 15.4 LTS: Python 3.11, Spark 3.5, Delta 3.2.
- Bronze: `gtfs_static.bronze` loads one raw snapshot zip into
  `bronze.gtfs_static_<file>` tables. Every column stays source text, plus
  `_ingest_date` from the raw path. Each table is partitioned by
  `_ingest_date`, and reloading a date replaces only that partition.
  `bronze.gtfs_static_snapshots` records each snapshot's SHA-256 and row
  counts and is written last.
- Silver: a dbt project (dbt-spark, session method) with one model per GTFS
  file, built from the latest snapshot listed in `gtfs_static_snapshots`.
  Columns are typed, empty enum fields take their GTFS defaults, and times
  become seconds from the start of the service day. Enforced dbt contracts fix
  column names and types; data tests check keys, relationships and allowed
  values.

## Consequences

- Verified on the 2026-10-26 snapshot: Bronze loads 8 tables (927,070 stop
  times) in under a minute; `dbt build` creates 8 Silver tables and passes 39
  tests. Reloading a date replaced only that date's rows, and a new column was
  merged into the table.
- The schedule has 23,392 stop times after 24:00:00, so Silver keeps GTFS
  times as text and seconds rather than clock times.
- Development costs nothing in Azure. Tables live only on the developer's
  machine and are rebuilt from raw snapshots.
- pyspark is capped below 3.5.6: delta-spark 3.2 fails `CREATE OR REPLACE
  TABLE` on later 3.5 releases, and dbt-spark builds Delta models that way.
  pyarrow is held at 14 because later versions need numpy 2, which pyspark 3.5
  excludes.
- dbt-spark adds NOT NULL constraints after creating a table, and Delta won't
  make an existing column non-nullable. Not-null rules are data tests, not
  table constraints.
- The embedded Derby metastore allows one Spark process at a time, so the
  loader and dbt run one after the other.
