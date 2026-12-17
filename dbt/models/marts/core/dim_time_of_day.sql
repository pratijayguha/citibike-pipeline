{#- Grain: one row per minute of the day (0..1439).
    Rush bounds come from var('am_rush') / var('pm_rush') ([start, end) hours).
    is_rush_hour is a pure time-of-day flag; marts apply it to workdays only. -#}
{%- set am = var('am_rush') -%}
{%- set pm = var('pm_rush') -%}
with minutes as (
    select minute_of_day
    from unnest(generate_array(0, 1439)) as minute_of_day
),

parts as (
    select
        minute_of_day,
        div(minute_of_day, 60) as hour,
        mod(minute_of_day, 60) as minute,
        div(minute_of_day, 5) as five_min_slot,
        div(minute_of_day, 15) as fifteen_min_slot
    from minutes
),

labeled as (
    select
        *,
        case
            when hour < {{ am[0] }} then 'night'
            when hour < {{ am[1] }} then 'am_rush'
            when hour < {{ pm[0] }} then 'midday'
            when hour < {{ pm[1] }} then 'pm_rush'
            else 'evening'
        end as day_part
    from parts
)

select
    minute_of_day,
    format('%02d:%02d', hour, minute) as time_label,
    hour,
    minute,
    five_min_slot,
    format('%02d:%02d', div(five_min_slot * 5, 60), mod(five_min_slot * 5, 60)) as five_min_label,
    fifteen_min_slot,
    day_part,
    day_part in ('am_rush', 'pm_rush') as is_rush_hour
from labeled
