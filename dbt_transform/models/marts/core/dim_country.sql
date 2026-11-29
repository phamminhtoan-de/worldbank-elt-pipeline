select
    {{ dbt_utils.generate_surrogate_key(['country_iso3']) }} as country_key,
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
    case income_level_id
        when 'LIC' then 1
        when 'LMC' then 2
        when 'UMC' then 3
        when 'HIC' then 4
        else null
    end::smallint as income_level_rank,
    lending_type_id,
    lending_type_name,
    capital_city,
    latitude,
    longitude,
    is_aggregate,
    extracted_at,
    ingested_at
from {{ ref('stg_worldbank_countries') }}
