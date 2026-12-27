-- A fact must correspond to exactly the current non-null Silver observation.
with published as (
    select f.fact_key, c.country_iso3, i.indicator_code, f.year_key as year,
           f.indicator_value
    from {{ ref('fact_indicator_values') }} f
    left join {{ ref('dim_country') }} c using (country_key)
    left join {{ ref('dim_indicator') }} i using (indicator_key)
)

select country_iso3, indicator_code, year, s.value, p.indicator_value
from {{ ref('stg_worldbank_indicator_values') }} s
full join published p using (country_iso3, indicator_code, year)
where p.fact_key is null or s.value is null or p.indicator_value is distinct from s.value
