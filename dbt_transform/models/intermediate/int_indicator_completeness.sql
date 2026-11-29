with country_iso2_lookup as (
    select
        country_iso2,
        min(country_iso3) as country_iso3
    from {{ ref('stg_worldbank_countries') }}
    where country_iso2 is not null
    group by country_iso2
    having count(*) = 1
),

ranked as (
    select
        nullif(trim(raw.indicator_code), '') as indicator_code,
        coalesce(
            nullif(trim(raw.country_iso3), ''),
            iso2_map.country_iso3
        ) as country_iso3,
        raw.year,
        raw.value,
        row_number() over (
            partition by
                nullif(trim(raw.indicator_code), ''),
                coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.country_iso3),
                raw.year
            order by raw.ingested_at desc, raw.extracted_at desc
        ) as rn
    from {{ source('bronze', 'raw_worldbank_indicators') }} as raw
    left join country_iso2_lookup as iso2_map
        on nullif(trim(raw.country_iso2), '') = iso2_map.country_iso2
    inner join {{ ref('stg_worldbank_countries') }} as c_valid
        on coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.country_iso3) = c_valid.country_iso3
    inner join {{ ref('stg_worldbank_indicator_metadata') }} as m_valid
        on nullif(trim(raw.indicator_code), '') = m_valid.indicator_code
    where raw.year between 1960 and 2100
),

deduped as (
    select
        indicator_code,
        country_iso3,
        year,
        value
    from ranked
    where rn = 1
)

select
    indicator_code,
    country_iso3,
    count(*)::integer as total_obs_all,
    count(value)::integer as non_null_obs_all,
    (count(*) - count(value))::integer as null_obs_all,
    count(*) filter (where year >= 2000)::integer as total_obs_since_2000,
    count(value) filter (where year >= 2000)::integer as non_null_obs_since_2000,
    (
        count(*) filter (where year >= 2000)
        - count(value) filter (where year >= 2000)
    )::integer as null_obs_since_2000,
    min(year) filter (where value is not null) as first_non_null_year,
    max(year) filter (where value is not null) as last_non_null_year
from deduped
group by indicator_code, country_iso3