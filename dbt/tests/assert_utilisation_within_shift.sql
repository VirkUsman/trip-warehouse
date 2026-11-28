-- A driver cannot be busy for longer than the shift. Overlapping trips would show up here.
select trip_date, driver_id, busy_minutes, shift_minutes
from {{ ref('driver_utilisation') }}
where utilisation < 0 or utilisation > 1
