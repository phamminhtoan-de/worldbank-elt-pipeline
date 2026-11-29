with distinct_topics as (
    select
        topic_name,
        min(topic_id) as topic_id
    from {{ ref('int_indicator_topics') }}
    group by topic_name
)

select
    {{ dbt_utils.generate_surrogate_key(['topic_name']) }} as topic_key,
    topic_id,
    topic_name
from distinct_topics
order by topic_name
