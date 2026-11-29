select
    i.indicator_key,
    t.topic_key,
    src.topic_order::smallint as topic_order,
    src.weighting_factor
from {{ ref('int_indicator_topics') }} as src
inner join {{ ref('dim_indicator') }} as i
    on src.indicator_code = i.indicator_code
inner join {{ ref('dim_topic') }} as t
    on src.topic_name = t.topic_name
