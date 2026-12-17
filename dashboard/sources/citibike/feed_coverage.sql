-- Polling coverage per UTC hour, last 14 days.
select
  format_datetime('%Y-%m-%d %H:%M:%S', hour_start_local) as hour_local,
  date(hour_start_local) as local_date,
  hour_start,
  minutes_polled, minutes_missing, minutes_polled_railway, minutes_polled_pc_backup,
  files_loaded, avg_stations_per_poll
from marts.mart_feed_coverage_hour
where hour_start >= timestamp_sub(current_timestamp(), interval 14 day)
  -- skip the empty hours before the first poll
  and hour_start >= (select min(hour_start) from marts.mart_feed_coverage_hour where minutes_polled > 0)
