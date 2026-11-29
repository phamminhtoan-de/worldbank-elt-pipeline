{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='error_id',
        merge_exclude_columns=['first_detected_at'],
        indexes=[
            {'columns': ['error_id'], 'unique': True},
            {'columns': ['layer', 'source_table', 'error_code']},
            {'columns': ['ingested_at']}
        ]
    )
}}

with country_iso2_lookup as (
    select
        country_iso2,
        min(country_iso3) as recovered_country_iso3
    from {{ ref('stg_worldbank_countries') }}
    where country_iso2 is not null
    group by country_iso2
    having count(*) = 1
),

-- ============================================================================
-- 1. BRONZE: raw_worldbank_countries
-- ============================================================================
bronze_countries_src as (
    select
        country_iso3,
        country_iso2,
        country_name,
        region_id,
        region_name,
        longitude,
        latitude,
        ingestion_run_id,
        extracted_at,
        ingested_at
    from {{ source('bronze', 'raw_worldbank_countries') }}
    {% if is_incremental() %}
    where ingested_at > (
        select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
        from {{ this }}
        where layer = 'BRONZE' and source_table = 'raw_worldbank_countries'
    )
    {% endif %}
),

bronze_countries_ranked as (
    select
        *,
        row_number() over (
            partition by coalesce(trim(country_iso3), ''), coalesce(trim(country_iso2), ''), coalesce(trim(country_name), '')
            order by ingested_at desc, extracted_at desc
        ) as rn
    from bronze_countries_src
),

bronze_countries_latest as (
    select * from bronze_countries_ranked where rn = 1
),

err_bronze_countries as (
    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_countries'::varchar as source_table,
        concat_ws(' | ', coalesce(trim(country_iso3), '<NULL>'), coalesce(trim(country_iso2), '<NULL>'), coalesce(trim(country_name), '<NULL>')) as record_key,
        'MISSING_COUNTRY_ISO3'::varchar as error_code,
        'country_iso3 is NULL or blank in bronze.raw_worldbank_countries'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'country_iso3', country_iso3,
            'country_iso2', country_iso2,
            'country_name', country_name,
            'region_id', region_id,
            'region_name', region_name
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_countries_latest
    where nullif(trim(country_iso3), '') is null

    union all

    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_countries'::varchar as source_table,
        concat_ws(' | ', coalesce(trim(country_iso3), '<NULL>'), coalesce(trim(country_iso2), '<NULL>')) as record_key,
        'MISSING_COUNTRY_NAME'::varchar as error_code,
        'country_name is NULL or blank in bronze.raw_worldbank_countries'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'country_iso3', country_iso3,
            'country_iso2', country_iso2,
            'country_name', country_name
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_countries_latest
    where nullif(trim(country_name), '') is null

    union all

    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_countries'::varchar as source_table,
        coalesce(trim(country_iso3), '<NULL>') as record_key,
        'INVALID_COORDINATES'::varchar as error_code,
        'latitude/longitude is non-numeric or out of valid WGS84 bounds (lat [-90,90], lon [-180,180])'::text as error_reason,
        'FLAGGED'::varchar as action_taken,
        jsonb_build_object(
            'country_iso3', country_iso3,
            'country_name', country_name,
            'latitude', latitude,
            'longitude', longitude
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_countries_latest
    where (
        nullif(trim(latitude), '') is not null
        and (
            trim(latitude) !~ '^-?[0-9]+(\.[0-9]+)?$'
            or (case when trim(latitude) ~ '^-?[0-9]+(\.[0-9]+)?$' then trim(latitude)::double precision end) not between -90 and 90
        )
    )
    or (
        nullif(trim(longitude), '') is not null
        and (
            trim(longitude) !~ '^-?[0-9]+(\.[0-9]+)?$'
            or (case when trim(longitude) ~ '^-?[0-9]+(\.[0-9]+)?$' then trim(longitude)::double precision end) not between -180 and 180
        )
    )
),

-- ============================================================================
-- 2. BRONZE: raw_worldbank_indicator_metadata
-- ============================================================================
bronze_meta_src as (
    select
        indicator_code,
        indicator_name,
        source_id,
        source_name,
        ingestion_run_id,
        extracted_at,
        ingested_at
    from {{ source('bronze', 'raw_worldbank_indicator_metadata') }}
    {% if is_incremental() %}
    where ingested_at > (
        select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
        from {{ this }}
        where layer = 'BRONZE' and source_table = 'raw_worldbank_indicator_metadata'
    )
    {% endif %}
),

bronze_meta_ranked as (
    select
        *,
        row_number() over (
            partition by coalesce(trim(indicator_code), ''), coalesce(trim(indicator_name), '')
            order by ingested_at desc, extracted_at desc
        ) as rn
    from bronze_meta_src
),

bronze_meta_latest as (
    select * from bronze_meta_ranked where rn = 1
),

err_bronze_meta as (
    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_indicator_metadata'::varchar as source_table,
        concat_ws(' | ', coalesce(trim(indicator_code), '<NULL>'), coalesce(trim(indicator_name), '<NULL>')) as record_key,
        'MISSING_INDICATOR_CODE'::varchar as error_code,
        'indicator_code is NULL or blank in bronze.raw_worldbank_indicator_metadata'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'indicator_name', indicator_name,
            'source_id', source_id
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_meta_latest
    where nullif(trim(indicator_code), '') is null

    union all

    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_indicator_metadata'::varchar as source_table,
        coalesce(trim(indicator_code), '<NULL>') as record_key,
        'MISSING_INDICATOR_NAME'::varchar as error_code,
        'indicator_name is NULL or blank in bronze.raw_worldbank_indicator_metadata'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'indicator_name', indicator_name,
            'source_id', source_id
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_meta_latest
    where nullif(trim(indicator_name), '') is null
),

-- ============================================================================
-- 3. BRONZE: raw_worldbank_indicators
-- ============================================================================
bronze_ind_bad_src as (
    select
        indicator_code,
        indicator_name,
        country_iso3,
        country_iso2,
        country_name,
        year,
        value,
        source_id,
        ingestion_run_id,
        extracted_at,
        ingested_at
    from {{ source('bronze', 'raw_worldbank_indicators') }}
    where (
        nullif(trim(country_iso3), '') is null
        or nullif(trim(indicator_code), '') is null
        or year is null
        or year not between 1960 and 2100
    )
    {% if is_incremental() %}
      and ingested_at > (
          select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
          from {{ this }}
          where layer = 'BRONZE' and source_table = 'raw_worldbank_indicators'
      )
    {% endif %}
),

bronze_ind_ranked as (
    select
        *,
        row_number() over (
            partition by
                coalesce(trim(indicator_code), ''),
                coalesce(trim(country_iso3), ''),
                coalesce(trim(country_iso2), ''),
                coalesce(year::text, '')
            order by ingested_at desc, extracted_at desc
        ) as rn
    from bronze_ind_bad_src
),

bronze_ind_latest as (
    select
        r.*,
        c.recovered_country_iso3
    from bronze_ind_ranked as r
    left join country_iso2_lookup as c
        on nullif(trim(r.country_iso2), '') = c.country_iso2
    where r.rn = 1
),

err_bronze_indicators as (
    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_indicators'::varchar as source_table,
        concat_ws(' | ', coalesce(trim(indicator_code), '<NULL>'), coalesce(trim(country_iso3), trim(country_iso2), '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'MISSING_COUNTRY_ISO3'::varchar as error_code,
        case
            when recovered_country_iso3 is not null then
                'country_iso3 is NULL in Bronze API; recovered in Silver via country_iso2='
                || trim(country_iso2) || ' -> ' || recovered_country_iso3
            else
                'country_iso3 is NULL or blank and cannot be mapped via country_iso2'
        end as error_reason,
        case
            when recovered_country_iso3 is not null then 'RECOVERED_IN_SILVER'
            else 'QUARANTINED'
        end::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'country_iso3', country_iso3,
            'country_iso2', country_iso2,
            'country_name', country_name,
            'recovered_country_iso3', recovered_country_iso3,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_ind_latest
    where nullif(trim(country_iso3), '') is null

    union all

    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_indicators'::varchar as source_table,
        concat_ws(' | ', '<NULL>', coalesce(trim(country_iso3), trim(country_iso2), '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'MISSING_INDICATOR_CODE'::varchar as error_code,
        'indicator_code is NULL or blank in bronze.raw_worldbank_indicators'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'country_iso3', country_iso3,
            'country_iso2', country_iso2,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_ind_latest
    where nullif(trim(indicator_code), '') is null

    union all

    select
        'BRONZE'::varchar as layer,
        'raw_worldbank_indicators'::varchar as source_table,
        concat_ws(' | ', coalesce(trim(indicator_code), '<NULL>'), coalesce(trim(country_iso3), trim(country_iso2), '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'INVALID_YEAR'::varchar as error_code,
        'year is NULL or outside valid range [1960, 2100]'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'country_iso3', country_iso3,
            'country_iso2', country_iso2,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from bronze_ind_latest
    where year is null or year not between 1960 and 2100
),

-- ============================================================================
-- 4. SILVER: unrecoverable / orphan rows rejected from stg_worldbank_indicator_values
-- ============================================================================
silver_ind_bad_src as (
    select
        nullif(trim(raw.indicator_code), '') as indicator_code,
        coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.recovered_country_iso3) as resolved_country_iso3,
        nullif(trim(raw.country_iso3), '') as raw_country_iso3,
        nullif(trim(raw.country_iso2), '') as country_iso2,
        nullif(trim(raw.country_name), '') as country_name,
        raw.year,
        raw.value,
        raw.ingestion_run_id,
        raw.extracted_at,
        raw.ingested_at,
        (c_valid.country_iso3 is not null) as is_valid_country,
        (m_valid.indicator_code is not null) as is_valid_indicator
    from {{ source('bronze', 'raw_worldbank_indicators') }} as raw
    left join country_iso2_lookup as iso2_map
        on nullif(trim(raw.country_iso2), '') = iso2_map.country_iso2
    left join {{ ref('stg_worldbank_countries') }} as c_valid
        on coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.recovered_country_iso3) = c_valid.country_iso3
    left join {{ ref('stg_worldbank_indicator_metadata') }} as m_valid
        on nullif(trim(raw.indicator_code), '') = m_valid.indicator_code
    where (
        coalesce(nullif(trim(raw.country_iso3), ''), iso2_map.recovered_country_iso3) is null
        or c_valid.country_iso3 is null
        or m_valid.indicator_code is null
        or raw.year is null
        or raw.year not between 1960 and 2100
    )
    {% if is_incremental() %}
      and raw.ingested_at > (
          select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
          from {{ this }}
          where layer = 'SILVER' and source_table = 'stg_worldbank_indicator_values'
      )
    {% endif %}
),

silver_ind_ranked as (
    select
        *,
        row_number() over (
            partition by
                coalesce(indicator_code, ''),
                coalesce(resolved_country_iso3, ''),
                coalesce(country_iso2, ''),
                coalesce(year::text, '')
            order by ingested_at desc, extracted_at desc
        ) as rn
    from silver_ind_bad_src
),

silver_ind_latest as (
    select * from silver_ind_ranked where rn = 1
),

err_silver_indicators as (
    select
        'SILVER'::varchar as layer,
        'stg_worldbank_indicator_values'::varchar as source_table,
        concat_ws(' | ', coalesce(indicator_code, '<NULL>'), coalesce(resolved_country_iso3, country_iso2, '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'UNRESOLVED_COUNTRY_ISO3'::varchar as error_code,
        case
            when resolved_country_iso3 is null then
                'country_iso3 remains NULL even after country_iso2 recovery lookup'
            else
                'resolved country_iso3=' || resolved_country_iso3 || ' does not exist in silver.stg_worldbank_countries'
        end as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'raw_country_iso3', raw_country_iso3,
            'resolved_country_iso3', resolved_country_iso3,
            'country_iso2', country_iso2,
            'country_name', country_name,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from silver_ind_latest
    where resolved_country_iso3 is null or not is_valid_country

    union all

    select
        'SILVER'::varchar as layer,
        'stg_worldbank_indicator_values'::varchar as source_table,
        concat_ws(' | ', coalesce(indicator_code, '<NULL>'), coalesce(resolved_country_iso3, country_iso2, '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'ORPHAN_INDICATOR_CODE'::varchar as error_code,
        'indicator_code is NULL or does not exist in silver.stg_worldbank_indicator_metadata'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'resolved_country_iso3', resolved_country_iso3,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from silver_ind_latest
    where indicator_code is null or not is_valid_indicator

    union all

    select
        'SILVER'::varchar as layer,
        'stg_worldbank_indicator_values'::varchar as source_table,
        concat_ws(' | ', coalesce(indicator_code, '<NULL>'), coalesce(resolved_country_iso3, country_iso2, '<NULL>'), coalesce(year::text, '<NULL>')) as record_key,
        'INVALID_YEAR'::varchar as error_code,
        'year is NULL or outside valid range [1960, 2100]'::text as error_reason,
        'QUARANTINED'::varchar as action_taken,
        jsonb_build_object(
            'indicator_code', indicator_code,
            'resolved_country_iso3', resolved_country_iso3,
            'year', year,
            'value', value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from silver_ind_latest
    where year is null or year not between 1960 and 2100
),

-- ============================================================================
-- 5. GOLD: business-rule anomalies on fact_indicator_values
-- ============================================================================
gold_fact_src as (
    select
        f.fact_key,
        c.country_iso3,
        c.country_name,
        i.indicator_code,
        i.indicator_name,
        f.year_key as year,
        f.indicator_value,
        f.ingestion_run_id,
        f.ingested_at
    from {{ ref('fact_indicator_values') }} as f
    inner join {{ ref('dim_country') }} as c
        on f.country_key = c.country_key
    inner join {{ ref('dim_indicator') }} as i
        on f.indicator_key = i.indicator_key
    where (
        (i.indicator_code = 'SP.POP.TOTL' and f.indicator_value < 0)
        or (i.indicator_code = 'NY.GDP.MKTP.CD' and f.indicator_value < 0)
        or (i.indicator_code = 'SL.UEM.TOTL.ZS' and (f.indicator_value < 0 or f.indicator_value > 100))
    )
    {% if is_incremental() %}
      and f.ingested_at > (
          select coalesce(max(ingested_at), '1900-01-01'::timestamptz)
          from {{ this }}
          where layer = 'GOLD' and source_table = 'fact_indicator_values'
      )
    {% endif %}
),

err_gold_fact as (
    select
        'GOLD'::varchar as layer,
        'fact_indicator_values'::varchar as source_table,
        concat_ws(' | ', indicator_code, country_iso3, year::text) as record_key,
        'NEGATIVE_POPULATION'::varchar as error_code,
        'Population (SP.POP.TOTL) is negative: ' || indicator_value::text as error_reason,
        'FLAGGED'::varchar as action_taken,
        jsonb_build_object(
            'fact_key', fact_key,
            'country_iso3', country_iso3,
            'country_name', country_name,
            'indicator_code', indicator_code,
            'year', year,
            'indicator_value', indicator_value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from gold_fact_src
    where indicator_code = 'SP.POP.TOTL' and indicator_value < 0

    union all

    select
        'GOLD'::varchar as layer,
        'fact_indicator_values'::varchar as source_table,
        concat_ws(' | ', indicator_code, country_iso3, year::text) as record_key,
        'NEGATIVE_GDP'::varchar as error_code,
        'GDP (NY.GDP.MKTP.CD) is negative: ' || indicator_value::text as error_reason,
        'FLAGGED'::varchar as action_taken,
        jsonb_build_object(
            'fact_key', fact_key,
            'country_iso3', country_iso3,
            'country_name', country_name,
            'indicator_code', indicator_code,
            'year', year,
            'indicator_value', indicator_value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from gold_fact_src
    where indicator_code = 'NY.GDP.MKTP.CD' and indicator_value < 0

    union all

    select
        'GOLD'::varchar as layer,
        'fact_indicator_values'::varchar as source_table,
        concat_ws(' | ', indicator_code, country_iso3, year::text) as record_key,
        'INVALID_UNEMPLOYMENT_RATE'::varchar as error_code,
        'Unemployment rate (SL.UEM.TOTL.ZS) is outside [0, 100]: ' || indicator_value::text as error_reason,
        'FLAGGED'::varchar as action_taken,
        jsonb_build_object(
            'fact_key', fact_key,
            'country_iso3', country_iso3,
            'country_name', country_name,
            'indicator_code', indicator_code,
            'year', year,
            'indicator_value', indicator_value
        ) as record_payload,
        ingestion_run_id,
        ingested_at
    from gold_fact_src
    where indicator_code = 'SL.UEM.TOTL.ZS' and (indicator_value < 0 or indicator_value > 100)
),

all_errors as (
    select * from err_bronze_countries
    union all
    select * from err_bronze_meta
    union all
    select * from err_bronze_indicators
    union all
    select * from err_silver_indicators
    union all
    select * from err_gold_fact
)

select
    {{ dbt_utils.generate_surrogate_key(['layer', 'source_table', 'record_key', 'error_code']) }} as error_id,
    layer,
    source_table,
    record_key,
    error_code,
    error_reason,
    action_taken,
    record_payload,
    ingestion_run_id,
    ingested_at,
    current_timestamp as first_detected_at,
    current_timestamp as last_detected_at,
    '{{ invocation_id }}'::varchar as dbt_invocation_id
from all_errors
