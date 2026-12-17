{#-
  Grain: one row per station version (SCD type 2), rebuilt from ALL hourly polls in
  stg_gbfs__station_information.

  Why both this model and snap_gbfs__stations exist:
  - The dbt snapshot is the standard pattern and the system of record going forward, but it
    only captures history from the moment it first runs.
  - Hourly station_information files are kept in raw (from 2026-12-16), so the same history can be
    rebuilt deterministically with gaps-and-islands. This model backfills from raw, proves the
    snapshot (compare the two), and lets the history be rebuilt from scratch at any time.

  Versions: consecutive polls with identical check columns (same set as the snapshot, coordinates
  rounded to 5 dp) form one island. An island also breaks when the station is absent from a poll
  (hard delete / reappearance), mirroring hard_deletes: invalidate.
  valid_from = first poll of the version. valid_to = the first poll after the version's last poll
  (the next version's first poll on a change), NULL when the station is in the latest poll.
  Multiple loads of the same poll timestamp are collapsed to one row.
-#}
with polls as (
    select
        station_id,
        polled_at,
        short_name,
        station_name,
        round(latitude, 5) as latitude,
        round(longitude, 5) as longitude,
        capacity,
        region_id,
        has_charging
    from {{ ref('stg_gbfs__station_information') }}
    qualify row_number() over (partition by station_id, polled_at order by loaded_at desc, source_file asc) = 1
),

poll_sequence as (
    select
        polled_at,
        lag(polled_at) over (order by polled_at) as previous_polled_at,
        lead(polled_at) over (order by polled_at) as next_polled_at
    from (select distinct polled_at from polls)
),

with_neighbours as (
    select
        polls.*,
        poll_sequence.next_polled_at,
        lag(polls.polled_at) over (partition by polls.station_id order by polls.polled_at) as station_previous_polled_at,
        lag(polls.short_name) over w as prev_short_name,
        lag(polls.station_name) over w as prev_station_name,
        lag(polls.latitude) over w as prev_latitude,
        lag(polls.longitude) over w as prev_longitude,
        lag(polls.capacity) over w as prev_capacity,
        lag(polls.region_id) over w as prev_region_id,
        lag(polls.has_charging) over w as prev_has_charging,
        poll_sequence.previous_polled_at
    from polls
    inner join poll_sequence
        on polls.polled_at = poll_sequence.polled_at
    window w as (partition by polls.station_id order by polls.polled_at)
),

flagged as (
    select
        *,
        case
            when station_previous_polled_at is null then 1
            when station_previous_polled_at is distinct from previous_polled_at then 1
            when short_name is distinct from prev_short_name then 1
            when station_name is distinct from prev_station_name then 1
            when latitude is distinct from prev_latitude then 1
            when longitude is distinct from prev_longitude then 1
            when capacity is distinct from prev_capacity then 1
            when region_id is distinct from prev_region_id then 1
            when has_charging is distinct from prev_has_charging then 1
            else 0
        end as is_version_start
    from with_neighbours
),

islands as (
    select
        *,
        sum(is_version_start) over (partition by station_id order by polled_at) as version_number
    from flagged
),

versions as (
    select
        station_id,
        version_number,
        any_value(short_name) as short_name,
        any_value(station_name) as station_name,
        any_value(latitude) as latitude,
        any_value(longitude) as longitude,
        any_value(capacity) as capacity,
        any_value(region_id) as region_id,
        any_value(has_charging) as has_charging,
        min(polled_at) as valid_from,
        max(next_polled_at) as valid_to
    from islands
    group by station_id, version_number
)

select
    station_id,
    version_number,
    short_name,
    station_name,
    latitude,
    longitude,
    capacity,
    region_id,
    has_charging,
    valid_from,
    valid_to,
    valid_to is null as is_current
from versions
