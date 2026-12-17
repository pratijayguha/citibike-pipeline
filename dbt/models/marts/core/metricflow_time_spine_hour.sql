{#- Grain: one row per UTC hour, 2025-11-01 to 2027-12-31. MetricFlow hourly time spine. -#}
{{ config(materialized='table') }}

select cast(date_hour as timestamp) as ts_hour
from (
    {{ dbt_utils.date_spine(
        datepart='hour',
        start_date="cast('2025-11-01' as datetime)",
        end_date="cast('2028-01-01' as datetime)") }}
)
