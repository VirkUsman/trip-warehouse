-- Trips with the pickup zone attached and the money worked out once, so both marts agree.
select
    t.trip_id,
    t.driver_id,
    t.trip_date,
    t.pickup_ts,
    t.dropoff_ts,
    t.pickup_zone_id,
    z.zone_name as pickup_zone_name,
    z.borough as pickup_borough,
    t.status,
    t.status = 'completed' as is_completed,
    t.payment_type,
    t.distance_km,
    t.duration_min,
    t.fare_amount,
    t.tip_amount,
    t.fare_amount + t.tip_amount as total_amount
from {{ ref('stg_trips') }} as t
left join {{ ref('stg_zones') }} as z
    on t.pickup_zone_id = z.zone_id
