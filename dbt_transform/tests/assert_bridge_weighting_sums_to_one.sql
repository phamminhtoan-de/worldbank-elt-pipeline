select
    indicator_key,
    sum(weighting_factor) as total_weight
from {{ ref('bridge_indicator_topic') }}
group by indicator_key
having abs(sum(weighting_factor) - 1.0) > 0.001
