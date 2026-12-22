-- The second count of trips. It reads Citi Bike's own files and shares no code with the dbt models or MetricFlow.
-- rule R1: A day runs from midnight to midnight, New York time.
-- rule R3: Every ride in Citi Bike's files counts, however short or long.
select
    cast(started_at as date) as day,        -- the files hold New York wall-clock time
    rideable_type,
    member_casual as member_type,
    count(distinct ride_id) as trips
from read_parquet('data/trips/parquet/*/trips.parquet')
group by all
