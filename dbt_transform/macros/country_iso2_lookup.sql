{% macro country_iso2_lookup(iso3_alias='country_iso3') %}
    select
        country_iso2,
        min(country_iso3) as {{ iso3_alias }}
    from {{ ref('stg_worldbank_countries') }}
    where country_iso2 is not null
    group by country_iso2
    having count(*) = 1
{% endmacro %}
