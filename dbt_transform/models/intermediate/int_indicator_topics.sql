with exploded as (
    select
        m.indicator_code,
        coalesce(nullif(trim(t.elem->>'id'), ''), 'UNCLASSIFIED') as topic_id,
        coalesce(nullif(trim(t.elem->>'value'), ''), 'Unclassified') as topic_name,
        coalesce(t.ord, 1)::integer as raw_order
    from {{ ref('stg_worldbank_indicator_metadata') }} as m
    left join lateral jsonb_array_elements(
        coalesce(m.raw_payload->'topics', '[]'::jsonb)
    ) with ordinality as t(elem, ord) on true
),

ranked as (
    select
        indicator_code,
        topic_id,
        topic_name,
        raw_order,
        row_number() over (
            partition by indicator_code, topic_name
            order by raw_order
        ) as rn
    from exploded
),

deduped as (
    select
        indicator_code,
        topic_id,
        topic_name,
        raw_order
    from ranked
    where rn = 1
)

select
    indicator_code,
    topic_id,
    topic_name,
    row_number() over (partition by indicator_code order by raw_order, topic_name) as topic_order,
    count(*) over (partition by indicator_code) as topic_count,
    round(
        1.0 / count(*) over (partition by indicator_code),
        6
    )::numeric(10, 6) as weighting_factor
from deduped