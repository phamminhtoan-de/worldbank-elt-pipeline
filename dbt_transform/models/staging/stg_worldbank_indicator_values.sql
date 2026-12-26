{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['indicator_code', 'country_iso3', 'year'],
        post_hook="delete from {{ this }} where value is null",
        indexes=[
            {'columns': ['indicator_code', 'country_iso3', 'year'], 'unique': True},
            {'columns': ['ingested_at']}
        ]
    )
}}

with country_iso2_lookup as (
{{ country_iso2_lookup() }}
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
      and raw.ingested_at >= (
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
  and (
      value is not null
      {% if is_incremental() %}
      -- Pass withdrawals through MERGE only for previously published keys.
      -- The post-hook removes them before this transaction commits.
      or exists (
          select 1 from {{ this }} as old
          where old.indicator_code = ranked.indicator_code
            and old.country_iso3 = ranked.country_iso3
            and old.year = ranked.year
      )
      {% endif %}
  )
