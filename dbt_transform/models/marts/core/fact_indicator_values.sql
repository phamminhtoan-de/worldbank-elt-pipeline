{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='fact_key',
        pre_hook="{{ prune_withdrawn_facts() }}",
        indexes=[
            {'columns': ['country_key', 'indicator_key', 'year_key'], 'unique': True},
            {'columns': ['indicator_key', 'year_key']},
            {'columns': ['country_key', 'year_key']},
            {'columns': ['ingested_at']}
        ]
    )
}}

with silver_values as (
    select
        indicator_code,
        country_iso3,
        year,
        value,
        decimal_precision,
        source_last_updated,
        ingestion_run_id,
        ingested_at
    from {{ ref('stg_worldbank_indicator_values') }}
    {% if is_incremental() %}
    where ingested_at >= (
        select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
        from {{ this }}
    )
    {% endif %}
)

select
    {{ dbt_utils.generate_surrogate_key(['v.indicator_code', 'v.country_iso3', 'v.year']) }} as fact_key,
    c.country_key,
    i.indicator_key,
    y.year_key,
    v.value as indicator_value,
    v.decimal_precision,
    v.source_last_updated,
    v.ingestion_run_id,
    v.ingested_at
from silver_values as v
inner join {{ ref('dim_country') }} as c
    on v.country_iso3 = c.country_iso3
inner join {{ ref('dim_indicator') }} as i
    on v.indicator_code = i.indicator_code
inner join {{ ref('dim_year') }} as y
    on v.year = y.year
