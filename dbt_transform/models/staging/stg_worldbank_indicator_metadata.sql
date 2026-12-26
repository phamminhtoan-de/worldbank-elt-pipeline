with ranked as (
    select
        indicator_code,
        indicator_name,
        unit,
        source_id,
        source_name,
        source_note,
        source_organization,
        topics,
        raw_payload,
        extracted_at,
        ingested_at,
        row_number() over (
            partition by indicator_code
            order by ingested_at desc, extracted_at desc
        ) as rn
    from {{ source('bronze', 'raw_worldbank_indicator_metadata') }}
),

deduped as (
    select *
    from ranked
    where rn = 1
),

parsed as (
    select
        trim(indicator_code) as indicator_code,
        nullif(trim(indicator_name), '') as indicator_name,
        split_part(trim(indicator_code), '.', 1) as indicator_prefix,
        nullif(trim(unit), '') as unit_raw,
        coalesce(
            nullif(trim(unit), ''),
            (regexp_match(trim(indicator_name), '\(([^()]+)\)\s*$'))[1]
        ) as unit_parsed,
        nullif(trim(source_id), '') as source_id,
        nullif(trim(source_name), '') as source_name,
        nullif(trim(source_note), '') as source_note,
        nullif(trim(source_organization), '') as source_organization,
        nullif(trim(topics), '') as topics_raw,
        raw_payload,
        extracted_at,
        ingested_at
    from deduped
),

classified as (
    select
        *,
        case
            when lower(coalesce(unit_parsed, indicator_name)) ~ '(%|percent|rate)' then 'percent'
            when lower(coalesce(unit_parsed, indicator_name)) ~ '\m(lcu|local currency)\M' then 'currency_lcu'
            when lower(coalesce(unit_parsed, indicator_name)) ~ '(per capita|per [a-z])' then 'per_capita'
            when lower(coalesce(unit_parsed, indicator_name)) ~ '(us\$|dollar)' then 'currency_usd'
            when lower(coalesce(unit_parsed, indicator_name)) ~ '(index|score|estimate|rank)' then 'index'
            when lower(coalesce(unit_parsed, indicator_name)) ~ '(total|number|sq\. km|hectare|population|ton|kwh)' then 'count'
            else 'other'
        end as value_type
    from parsed
)

select
    indicator_code,
    indicator_name,
    indicator_prefix,
    unit_raw,
    unit_parsed,
    value_type,
    (
        value_type in ('currency_usd', 'count')
        and lower(indicator_name) !~ '(%|percent|per |growth|ratio|index|rate)'
    ) as is_additive,
    source_id,
    source_name,
    source_note,
    source_organization,
    topics_raw,
    raw_payload,
    extracted_at,
    ingested_at
from classified