-- Share of the scheduled shift a driver spent on a completed trip. Only drivers who
-- took at least one trip that day have a row.
with busy as (
    select
        trip_date,
        driver_id,
        count(*) filter (where is_completed) as completed_trips,
        coalesce(sum(duration_min) filter (where is_completed), 0) as busy_minutes,
        coalesce(sum(total_amount) filter (where is_completed), 0) as earned
    from {{ ref('int_trips_enriched') }}
    group by 1, 2
)
select
    b.trip_date,
    b.driver_id,
    d.driver_name,
    d.shift_minutes,
    b.completed_trips,
    round(b.busy_minutes, 2) as busy_minutes,
    round(b.busy_minutes / d.shift_minutes, 4) as utilisation,
    round(b.earned, 2) as earned,
    round(b.earned / nullif(b.busy_minutes / 60.0, 0), 2) as earned_per_busy_hour
from busy as b
join {{ ref('stg_drivers') }} as d
    on b.driver_id = d.driver_id
