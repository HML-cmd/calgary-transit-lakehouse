# Reliability dashboard in Power BI

Power BI Desktop reads the marts from Parquet files that `reporting.export`
writes to `data/exports/`. It doesn't read Delta tables or the Spark
metastore directly.

## Refresh the data

```
docker compose -f docker-compose.spark.yml run --rm spark dbt build --project-dir dbt
docker compose -f docker-compose.spark.yml run --rm spark python -m reporting.export
```

Then select **Refresh** in Power BI Desktop. The export replaces each file in
place, so the report keeps its connections.

| File | One row per | Use |
| --- | --- | --- |
| `otp_system_daily.parquet` | service day | System on-time performance and delay |
| `otp_route_daily.parquet` | service day, route | On-time performance by route |
| `delay_route_hourly.parquet` | service day, route, scheduled hour | Delay through the day |
| `headway_route_daily.parquet` | service day, route, direction | Headway regularity and level of service |
| `route_reliability_daily.parquet` | service day, route | Scorecard: coverage, OTP, delay, headways |
| `routes.parquet` | route | Route names and types, from the current static feed |
| `rt_vehicles_active_minutely.parquet` | minute | Vehicles reporting positions |

Service days are Calgary dates. `window_start` and `window_end` are UTC; their
`_local` copies are Calgary time.

## Build the report

1. **Load the files.** Get data, Parquet, and pick each file in
   `data/exports/`. Load all seven.
2. **Add a date table.** New table:

   ```
   Dates = CALENDAR(MIN(otp_system_daily[service_date]), MAX(otp_system_daily[service_date]))
   ```

   Mark it as a date table on its `Date` column.
3. **Relate the tables.** In the model view, relate `Dates[Date]` to
   `service_date` in each daily table, and `routes[route_short_name]` to
   `route_short_name` in each route table. Both are one-to-many, filtering
   one way. Route IDs change with each static feed version; short names
   don't.
4. **Add the measures.** New measure, one for each. They weight each
   route and day by its departures or headways, rather than averaging
   percentages:

   ```
   Departures = SUM(otp_route_daily[departures])
   OTP % = DIVIDE(SUM(otp_route_daily[on_time]), [Departures]) * 100
   Avg delay (min) = DIVIDE(SUMX(otp_route_daily, otp_route_daily[departures] * otp_route_daily[avg_delay_seconds]), [Departures]) / 60
   Excess wait (min) = DIVIDE(SUMX(headway_route_daily, headway_route_daily[headways] * headway_route_daily[excess_wait_seconds]), SUM(headway_route_daily[headways])) / 60
   Bunched % = DIVIDE(SUMX(headway_route_daily, headway_route_daily[headways] * headway_route_daily[bunched_pct]), SUM(headway_route_daily[headways]))
   Trips observed % = DIVIDE(SUM(route_reliability_daily[observed_trips]), SUM(route_reliability_daily[scheduled_trips])) * 100
   ```

5. **Build the pages.**
   - **System:** cards for OTP %, Avg delay (min), Excess wait (min) and
     Trips observed %; a line chart of OTP % by `Dates[Date]`; a line chart
     of `vehicles` by `window_start_local`.
   - **Routes:** a table of `routes[route_short_name]`,
     `routes[route_long_name]`, OTP %, Avg delay (min), Excess wait (min),
     Bunched % and Trips observed %, sorted by OTP % ascending; a date
     slicer.
   - **Time of day:** a matrix of `delay_route_hourly[scheduled_hour]`
     against `routes[route_short_name]` with the average of
     `avg_delay_seconds`, colored by value; a route slicer.
   - **Headways:** a stacked bar of the count of rows in
     `headway_route_daily` by `headway_los`, filtered to `is_frequent` true;
     a table of frequent routes with their `headway_cv`, Excess wait (min)
     and Bunched %.
6. **Save** the report as `powerbi/reliability.pbix`.

On-time is within 1 minute early to 5 minutes late. Level of service is
TCQSM headway adherence, A best to F worst, given only for routes running
every 10 minutes or better (ADR 13). Days are partial until the whole
service day has been collected, and Trips observed % counts only trips the
TripUpdates feed reported (ADR 9).
