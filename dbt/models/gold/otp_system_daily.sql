-- System-wide on-time performance per service day, at timepoints.
select
    service_date,
    count(*) as departures,
    count_if(otp_status = 'early') as early,
    count_if(otp_status = 'on_time') as on_time,
    count_if(otp_status = 'late') as late,
    cast(round(100.0 * count_if(otp_status = 'on_time') / count(*), 1) as double) as otp_pct,
    cast(round(avg(delay_seconds), 1) as double) as avg_delay_seconds,
    percentile_approx(delay_seconds, 0.5) as median_delay_seconds
from {{ ref('observed_departures') }}
where is_timepoint
group by service_date
