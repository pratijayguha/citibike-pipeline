-- Polling coverage per UTC hour, last 14 days. Complete hours only: the hour in progress
-- (is_complete = false) would read as missing minutes.
select
  format_datetime('%Y-%m-%d %H:%M:%S', hour_start_local) as hour_local,
  date(hour_start_local) as local_date,
  hour_start,
  minutes_polled, minutes_missing, minutes_polled_railway, minutes_polled_pc_backup,
  railway_expected_minutes, minutes_missing_railway, minutes_railway_missed_backup_polled,
  railway_test_files, files_loaded, avg_stations_per_poll
from marts.mart_feed_coverage_hour
where is_complete
  and hour_start >= timestamp_sub(current_timestamp(), interval 14 day)
  -- skip the empty hours before the first poll
  and hour_start >= (select min(hour_start) from marts.mart_feed_coverage_hour where minutes_polled > 0)
