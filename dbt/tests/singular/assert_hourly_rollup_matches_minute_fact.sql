{#- The hourly rollup must account for every minute row. Compares, per New York service date, the sum of minutes_observed in
    fct_station_availability_hour with count(*) of fct_station_availability_minute over the last 2 full local days.
    Both sides use the same window; the minute side also filters minute_ts so BigQuery prunes partitions.
    Only runs in prod; elsewhere the dev tables hold partial days, so the test returns no rows. -#}
{% if target.name != 'prod' %}
select
    cast(null as date) as service_date,
    cast(null as int64) as hour_minutes,
    cast(null as int64) as minute_rows
from (select 1) where false
{% else %}
with hourly as (
    select
        service_date,
        sum(minutes_observed) as hour_minutes
    from {{ ref('fct_station_availability_hour') }}
    where
        service_date >= date_sub(current_date('America/New_York'), interval 2 day)
        and service_date < current_date('America/New_York')
    group by 1
),

minutes as (
    select
        {{ nyc_date('minute_ts') }} as service_date,
        count(*) as minute_rows
    from {{ ref('fct_station_availability_minute') }}
    where
        minute_ts >= timestamp_sub(current_timestamp(), interval 4 day)
        and {{ nyc_date('minute_ts') }} >= date_sub(current_date('America/New_York'), interval 2 day)
        and {{ nyc_date('minute_ts') }} < current_date('America/New_York')
    group by 1
)

select
    coalesce(h.service_date, m.service_date) as service_date,
    h.hour_minutes,
    m.minute_rows
from hourly as h
full outer join minutes as m
    on h.service_date = m.service_date
where h.hour_minutes is distinct from m.minute_rows
{% endif %}
