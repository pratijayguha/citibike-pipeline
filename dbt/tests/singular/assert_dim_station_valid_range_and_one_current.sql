{#- Fails for any station with valid_from >= valid_to, or more than one current row. -#}
select
    station_id,
    countif(valid_from >= valid_to) as bad_ranges,
    countif(is_current) as current_rows
from {{ ref('dim_station') }}
group by station_id
having countif(valid_from >= valid_to) > 0
    or countif(is_current) > 1
