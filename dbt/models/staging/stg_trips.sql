-- One row per trip, read straight from the Spark output. The glob picks up every
-- trip_date partition, so a backfill only has to add folders and re-run.
select
    trip_id,
    driver_id,
    rider_id,
    pickup_zone_id,
    dropoff_zone_id,
    pickup_ts,
    dropoff_ts,
    cast(trip_date as date) as trip_date,
    distance_km,
    fare_amount,
    tip_amount,
    payment_type,
    status,
    duration_min,
    updated_at
from read_parquet('{{ var("clean_path") }}/*/*.parquet', hive_partitioning = true)
