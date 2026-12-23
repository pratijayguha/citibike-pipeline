-- Every ride in Citi Bike's own files, once. The second counts read this and share no code with the dbt models or MetricFlow.
-- The files hold New York wall-clock time, so nothing is converted.
-- rule R1: A day runs from midnight to midnight, New York time.
-- rule R2: A ride listed in two monthly files counts once, as the later file has it.
-- rule R3: Every ride in Citi Bike's files counts, however short or long.
create or replace temp table repeated as
    select ride_id from read_parquet('data/trips/parquet/*/trips.parquet') group by ride_id having count(*) > 1;

create or replace temp view rides as
with files as (select * from read_parquet('data/trips/parquet/*/trips.parquet')),
once as (
    select * from files where ride_id not in (from repeated)
    union all
    (select * from files where ride_id in (from repeated)
     qualify row_number() over (partition by ride_id order by month desc) = 1)
)
select
    cast(started_at as date) as day,
    cast(ended_at as date) as end_day,
    hour(started_at) as start_hour,
    dayname(started_at) as day_name,
    dayofweek(started_at) in (0, 6) as is_weekend,
    rideable_type,
    member_casual as member_type,
    start_station_id,
    end_station_id,
    coalesce(start_station_id = end_station_id, false) as is_round_trip,
    -- Clocks went forward at 2 a.m. on 8 March 2026 and back at 2 a.m. on 1 November. A ride across either is an hour shorter
    -- or longer than its wall-clock times say. Around the repeated hour the files can't tell which, so those days have no
    -- second value for anything that rests on duration.
    case when cast(started_at as date) not in ('2026-10-31', '2026-11-01') then
        date_sub('second', started_at, ended_at)      -- whole seconds that have passed
        - case when started_at < '2026-03-08 02:00' and ended_at >= '2026-03-08 03:00' then 3600 else 0 end
        + case when started_at < '2026-11-01 01:00' and ended_at >= '2026-11-01 02:00' then 3600 else 0 end
    end as seconds
from once
