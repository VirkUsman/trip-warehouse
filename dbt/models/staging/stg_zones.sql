select
    zone_id,
    zone_name,
    borough,
    surge_factor
from {{ ref('zones') }}
