select
    driver_id,
    driver_name,
    shift_start_hour,
    shift_hours,
    shift_hours * 60 as shift_minutes,
    home_zone_id
from {{ ref('drivers') }}
