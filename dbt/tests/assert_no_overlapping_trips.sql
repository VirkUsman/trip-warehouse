-- Consecutive trips of one driver must not overlap in time.
with ordered as (
    select
        driver_id,
        trip_id,
        pickup_ts,
        lag(dropoff_ts) over (partition by driver_id order by pickup_ts) as previous_dropoff
    from {{ ref('stg_trips') }}
)
select driver_id, trip_id, pickup_ts, previous_dropoff
from ordered
where previous_dropoff is not null and pickup_ts < previous_dropoff
