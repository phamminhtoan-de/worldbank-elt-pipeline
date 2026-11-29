-- Fails if any indicator in dim_indicator is missing from bridge_indicator_topic
select
    i.indicator_key,
    i.indicator_code
from {{ ref('dim_indicator') }} as i
left join {{ ref('bridge_indicator_topic') }} as b
    on i.indicator_key = b.indicator_key
where b.indicator_key is null
