with ranked as (
    select
        country_iso3,
        country_iso2,
        country_name,
        region_id,
        region_iso2,
        region_name,
        admin_region_id,
        admin_region_name,
        income_level_id,
        income_level_name,
        lending_type_id,
        lending_type_name,
        capital_city,
        longitude,
        latitude,
        extracted_at,
        ingested_at,
        row_number() over (
            partition by country_iso3
            order by ingested_at desc, extracted_at desc
        ) as rn
    from {{ source('bronze', 'raw_worldbank_countries') }}
),

deduped as (
    select *
    from ranked
    where rn = 1
),

cleaned as (
    select
        trim(country_iso3) as country_iso3,
        nullif(trim(country_iso2), '') as country_iso2,
        nullif(trim(country_name), '') as country_name,
        nullif(trim(region_id), '') as region_id,
        nullif(trim(region_iso2), '') as region_iso2,
        nullif(trim(region_name), '') as region_name,
        nullif(trim(admin_region_id), '') as admin_region_id,
        nullif(trim(admin_region_name), '') as admin_region_name,
        nullif(trim(income_level_id), '') as income_level_id,
        nullif(trim(income_level_name), '') as income_level_name,
        nullif(trim(lending_type_id), '') as lending_type_id,
        nullif(trim(lending_type_name), '') as lending_type_name,
        nullif(trim(capital_city), '') as capital_city,
        nullif(trim(longitude), '')::double precision as longitude,
        nullif(trim(latitude), '')::double precision as latitude,
        (
            coalesce(trim(region_id), '') = 'NA'
            or coalesce(trim(region_name), '') = 'Aggregates'
        ) as is_aggregate,
        extracted_at,
        ingested_at
    from deduped
)

select * from cleaned