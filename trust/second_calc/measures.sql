count(*) as trips,
count(*) filter (rideable_type = 'electric_bike') as ebike_trips,
count(*) filter (member_type = 'member') as member_trips,
-- null, not 0, where the files can't give a duration
case when count(seconds) = count(*) then count(*) filter (seconds between 60 and 86400) end as valid_trips,
case when count(seconds) = count(*) then sum(round(seconds / 60.0, 2)) end as total_ride_minutes
