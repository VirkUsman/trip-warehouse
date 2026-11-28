select trip_id, fare_amount, tip_amount
from {{ ref('stg_trips') }}
where fare_amount < 0 or tip_amount < 0
