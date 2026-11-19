{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    on_schema_change='fail',
    partition_by=['service_date']
) }}

-- A stop drops out of the TripUpdates feed once the vehicle has left it, so
-- its departure is the last prediction made before it disappeared. That
-- prediction is kept only when the next snapshot arrived soon after (otherwise
-- the capture had a gap) and the predicted time falls between the two
-- snapshots, allowing a minute for the feed's rounding.
--
-- A build rewrites only the service days from the day before the latest one
-- it holds; --full-refresh rewrites them all. A service day's predictions all
-- come from snapshots on that UTC date or later, so only those are read.

{%- set since = none -%}
{%- if is_incremental() and execute -%}
    {%- set since = run_query("select date_sub(max(service_date), 1) from " ~ this).columns[0][0] -%}
{%- endif %}

with timezone as (
    select agency_timezone as tz from {{ ref('agency') }}
),

-- Snapshot times come from the events, not their unpacked stop time updates.
snapshots as (
    select feed_time, lead(feed_time) over (order by feed_time) as next_feed_time
    from (
        select distinct timestamp_seconds(feed_timestamp) as feed_time
        from {{ source('streaming', 'rt_trip_updates') }}
        {% if since %}where event_date >= '{{ since }}'{% endif %}
    )
),

predictions as (
    select
        p.trip_id,
        p.stop_sequence,
        p.feed_time,
        coalesce(p.predicted_departure, p.predicted_arrival) as predicted_departure,
        st.stop_id,
        st.departure_seconds,
        st.timepoint,
        t.route_id,
        z.tz,
        to_date(from_utc_timestamp(p.feed_time, z.tz)) as local_date
    from {{ ref('stop_time_predictions') }} p
    join {{ ref('stop_times') }} st
        on st.trip_id = p.trip_id and st.stop_sequence = p.stop_sequence
    join {{ ref('trips') }} t on t.trip_id = p.trip_id
    cross join timezone z
    where p.trip_schedule_relationship = 'SCHEDULED'
      and p.stop_schedule_relationship = 'SCHEDULED'
      and coalesce(p.predicted_departure, p.predicted_arrival) is not null
      {% if since %}and p.feed_date >= '{{ since }}'{% endif %}
),

-- The feed carries no service date. A trip runs at most once per service day,
-- so the service date is whichever of today and yesterday (local) puts the
-- scheduled departure closest to the prediction.
candidates as (
    select
        p.*,
        d.service_date,
        {{ gtfs_scheduled_time('d.service_date', 'p.departure_seconds', 'p.tz') }} as scheduled_departure
    from predictions p
    lateral view explode(array(p.local_date, date_sub(p.local_date, 1))) d as service_date
),

dated as (
    select *
    from (
        select
            *,
            row_number() over (
                partition by trip_id, stop_sequence, feed_time
                order by abs(unix_timestamp(predicted_departure) - unix_timestamp(scheduled_departure))
            ) as nearest
        from candidates
    )
    where nearest = 1
),

last_seen as (
    select *
    from (
        select
            *,
            row_number() over (
                partition by service_date, trip_id, stop_sequence
                -- A snapshot can list a trip twice; take the later prediction.
                order by feed_time desc, predicted_departure desc
            ) as latest
        from dated
    )
    where latest = 1
),

observed as (
    select
        l.*,
        unix_timestamp(l.predicted_departure) - unix_timestamp(l.scheduled_departure) as delay
    from last_seen l
    join snapshots s on s.feed_time = l.feed_time
    where s.next_feed_time is not null
      and unix_timestamp(s.next_feed_time) - unix_timestamp(l.feed_time) <= {{ var('max_snapshot_gap_seconds') }}
      and l.predicted_departure >= l.feed_time - interval 60 seconds
      and l.predicted_departure <= s.next_feed_time + interval 60 seconds
)

select
    service_date,
    trip_id,
    route_id,
    stop_id,
    stop_sequence,
    timepoint = 1 as is_timepoint,
    scheduled_departure,
    predicted_departure as observed_departure,
    cast(delay as int) as delay_seconds,
    case
        when delay < -{{ var('otp_early_seconds') }} then 'early'
        when delay > {{ var('otp_late_seconds') }} then 'late'
        else 'on_time'
    end as otp_status,
    hour(from_utc_timestamp(scheduled_departure, tz)) as scheduled_hour
from observed
{% if since %}where service_date >= '{{ since }}'{% endif %}
-- One file per service day, ordered by route, so per-route reads skip most of it.
distribute by service_date
sort by service_date, route_id
