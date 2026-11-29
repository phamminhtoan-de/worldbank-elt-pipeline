with primary_topics as (
    select
        indicator_code,
        topic_name as primary_topic,
        topic_count
    from {{ ref('int_indicator_topics') }}
    where topic_order = 1
),

coverage as (
    select
        indicator_code,
        min(first_non_null_year) as first_available_year,
        max(last_non_null_year) as last_available_year,
        sum(non_null_obs_all)::integer as non_null_obs_count,
        round(
            sum(null_obs_all)::numeric / nullif(sum(total_obs_all), 0),
            4
        ) as null_rate_all_years,
        round(
            sum(null_obs_since_2000)::numeric / nullif(sum(total_obs_since_2000), 0),
            4
        ) as null_rate_since_2000
    from {{ ref('int_indicator_completeness') }}
    group by indicator_code
)

select
    {{ dbt_utils.generate_surrogate_key(['m.indicator_code']) }} as indicator_key,
    m.indicator_code,
    m.indicator_name,
    m.indicator_prefix,
    m.unit_parsed,
    m.value_type,
    m.is_additive,
    m.source_id,
    m.source_name,
    m.source_note,
    m.source_organization,
    coalesce(t.primary_topic, 'Unclassified') as primary_topic,
    coalesce(t.topic_count, 1)::smallint as topic_count,
    c.first_available_year,
    c.last_available_year,
    coalesce(c.non_null_obs_count, 0) as non_null_obs_count,
    c.null_rate_all_years,
    c.null_rate_since_2000,
    coalesce(c.null_rate_since_2000 <= 0.30, false) as is_high_coverage,
    m.extracted_at,
    m.ingested_at
from {{ ref('stg_worldbank_indicator_metadata') }} as m
left join primary_topics as t
    on m.indicator_code = t.indicator_code
left join coverage as c
    on m.indicator_code = c.indicator_code
