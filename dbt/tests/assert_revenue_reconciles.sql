-- The zone mart must add up to the completed trips in staging, to the cent.
with mart as (
    select coalesce(sum(total_revenue), 0) as total from {{ ref('daily_zone_revenue') }}
),
staged as (
    select coalesce(sum(fare_amount + tip_amount), 0) as total
    from {{ ref('stg_trips') }}
    where status = 'completed'
)
select mart.total as mart_total, staged.total as staged_total
from mart cross join staged
where abs(mart.total - staged.total) > 0.01
