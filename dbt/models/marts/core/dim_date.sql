{#- Grain: one row per calendar date, 2025-11-01 to 2027-12-31.
    Holidays come from seeds/us_holidays.csv (US federal, observed dates).
    day_of_week is ISO (1 = Monday .. 7 = Sunday). Season is meteorological. -#}
with spine as (
    {{ dbt_utils.date_spine(
        datepart='day',
        start_date="cast('2025-11-01' as date)",
        end_date="cast('2028-01-01' as date)") }}
),

days as (
    select cast(date_day as date) as date_day from spine
),

holidays as (
    select
        cast(date as date) as holiday_date,
        holiday_name
    from {{ ref('us_holidays') }}
),

joined as (
    select
        d.date_day,
        extract(year from d.date_day) as year,
        extract(month from d.date_day) as month,
        format_date('%B', d.date_day) as month_name,
        extract(day from d.date_day) as day_of_month,
        mod(extract(dayofweek from d.date_day) + 5, 7) + 1 as day_of_week,
        format_date('%A', d.date_day) as day_name,
        extract(isoweek from d.date_day) as iso_week,
        h.holiday_name
    from days as d
    left join holidays as h on d.date_day = h.holiday_date
)

select
    date_day,
    year,
    month,
    month_name,
    day_of_month,
    day_of_week,
    day_name,
    day_of_week >= 6 as is_weekend,
    iso_week,
    holiday_name is not null as is_us_holiday,
    holiday_name,
    day_of_week < 6 and holiday_name is null as is_workday,
    case
        when month in (12, 1, 2) then 'winter'
        when month in (3, 4, 5) then 'spring'
        when month in (6, 7, 8) then 'summer'
        else 'fall'
    end as season
from joined
