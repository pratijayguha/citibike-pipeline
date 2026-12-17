-- One row per current station (2.5k rows).
select station_id, short_name, station_name, borough, latitude, longitude, capacity
from marts.dim_station_current
