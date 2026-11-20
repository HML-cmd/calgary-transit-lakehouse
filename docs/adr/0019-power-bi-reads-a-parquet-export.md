# 19. Power BI reads a Parquet export of the marts

- Status: Accepted
- Date: 2026-11-19

## Context

The reliability KPIs need a dashboard in Power BI Desktop, on Windows. The
marts are Delta tables in a local Spark metastore inside Docker. Power BI
Desktop can't read that metastore, and reading the Delta tables directly
would need a Spark SQL endpoint, or Power Query code that replays the Delta
log. Either is more to run and maintain than the dashboard is worth locally.

## Decision

- `reporting.export` writes each reliability mart, the routes, and the
  vehicles-per-minute table to one Parquet file each in `data/exports/`,
  which Power BI reads with its own Parquet connector.
- The export replaces each file in place, so the report keeps its
  connections; refreshing is dbt build, the export, then Refresh.
- Types are made plain for Power BI. Decimal sums become whole numbers and
  other decimals doubles. Each UTC timestamp gets a Calgary-time copy,
  computed by Spark, whose time zone data matches the city's clock.
- Routes relate across days by short name, since route IDs change with each
  static feed version.
- [docs/power-bi.md](../power-bi.md) is the build guide: the model, the DAX
  measures, which weight percentages by departures or headways rather than
  averaging them, and the pages.

## Consequences

- The dashboard is as current as the last export, not live.
- The files are small: the marts hold hundreds of rows a day.
- Against Azure, Power BI would read the Gold tables from Databricks SQL
  instead; the measures and pages stay the same.
