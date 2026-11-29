{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['indicator_code', 'country_iso3', 'year'],
        indexes=[
            {'columns': ['indicator_code', 'country_iso3', 'year'], 'unique': True},
            {'columns': ['ingested_at']}
        ]
    )
}}

with country_iso2_lookup as (
    select
        country_iso2,
        min(country_iso3) as country_iso3
    from {{ ref('stg_worldbank_countries') }}
    where country_iso2 is not null
    group by country_iso2
    having count(*) = 1
),

source_rows as (
    select
        nullif(trim(raw.indicator_code), '') as indicator_code,
        coalesce(
            nullif(trim(raw.country_iso3), ''),
            iso2_map.country_iso3
        ) as country_iso3,
        raw.year,
        raw.value,
        raw.decimal::smallint as decimal_precision,
        nullif(trim(raw.source_id), '') as source_id,
        raw.last_updated as source_last_updated,
        raw.ingestion_run_id,
        raw.extracted_at,
        raw.ingested_at
    from {{ source('bronze', 'raw_worldbank_indicators') }} as raw
    left join country_iso2_lookup as iso2_map
        on nullif(trim(raw.country_iso2), '') = iso2_map.country_iso2
    inner join {{ ref('stg_worldbank_countries') }} as c_valid
        on coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.country_iso3) = c_valid.country_iso3
    inner join {{ ref('stg_worldbank_indicator_metadata') }} as m_valid
        on nullif(trim(raw.indicator_code), '') = m_valid.indicator_code
    where raw.year between 1960 and 2100
    {% if is_incremental() %}
      and raw.ingested_at > (
          select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
          from {{ this }}
      )
    {% endif %}
),

ranked as (
    select
        indicator_code,
        country_iso3,
        year,
        value,
        decimal_precision,
        source_id,
        source_last_updated,
        ingestion_run_id,
        extracted_at,
        ingested_at,
        row_number() over (
            partition by indicator_code, country_iso3, year
            order by ingested_at desc, extracted_at desc
        ) as rn
    from source_rows
)

select
    indicator_code,
    country_iso3,
    year,
    value,
    decimal_precision,
    source_id,
    source_last_updated,
    ingestion_run_id,
    extracted_at,
    ingested_at
from ranked
where rn = 1
  and value is not null