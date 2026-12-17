{#- Grain: one row per calendar day, 2025-11-01 to 2027-12-31. MetricFlow daily time spine. -#}
{{ config(materialized='table') }}

select cast(date_day as date) as date_day
from (
    {{ dbt_utils.date_spine(
        datepart='day',
        start_date="cast('2025-11-01' as date)",
        end_date="cast('2028-01-01' as date)") }}
)
