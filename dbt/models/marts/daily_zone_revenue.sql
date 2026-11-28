-- Revenue per pickup zone per day. Cancelled trips are counted but earn nothing.
select
    trip_date,
    pickup_zone_id,
    pickup_zone_name,
    pickup_borough,
    count(*) filter (where is_completed) as completed_trips,
    count(*) filter (where not is_completed) as cancelled_trips,
    round(sum(fare_amount) filter (where is_completed), 2) as fare_revenue,
    round(sum(tip_amount) filter (where is_completed), 2) as tip_revenue,
    round(sum(total_amount) filter (where is_completed), 2) as total_revenue,
    round(avg(fare_amount) filter (where is_completed), 2) as avg_fare,
    round(avg(distance_km) filter (where is_completed), 2) as avg_distance_km
from {{ ref('int_trips_enriched') }}
group by 1, 2, 3, 4
