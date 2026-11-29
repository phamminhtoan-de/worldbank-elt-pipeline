{{
    config(
        indexes=[
            {'columns': ['country_iso3', 'indicator_code', 'year'], 'unique': True},
            {'columns': ['indicator_code', 'year']},
            {'columns': ['country_iso3', 'year']}
        ]
    )
}}

with base as (
    select
        country_key,
        indicator_key,
        year_key,
        indicator_value
    from {{ ref('fact_indicator_values') }}
)

select
    c.country_iso3,
    c.country_name,
    c.region_name,
    c.income_level_name,
    c.is_aggregate,
    i.indicator_code,
    i.indicator_name,
    i.unit_parsed,
    i.value_type,
    f.year_key as year,
    f.indicator_value,
    f1.indicator_value as prev_year_value,
    f.indicator_value - f1.indicator_value as yoy_abs_change,
    case
        when i.value_type <> 'percent' and f1.indicator_value > 0 then
            (f.indicator_value - f1.indicator_value) / f1.indicator_value
    end as yoy_pct_change,
    case
        when f5.indicator_value > 0 and f.indicator_value > 0 then
            power((f.indicator_value / f5.indicator_value)::double precision, 1.0 / 5.0) - 1.0
    end as cagr_5y,
    case
        when f10.indicator_value > 0 and f.indicator_value > 0 then
            power((f.indicator_value / f10.indicator_value)::double precision, 1.0 / 10.0) - 1.0
    end as cagr_10y,
    case
        when not c.is_aggregate then
            rank() over (
                partition by f.indicator_key, f.year_key, c.is_aggregate
                order by f.indicator_value desc
            )::integer
    end as country_rank_in_year
from base as f
inner join {{ ref('dim_country') }} as c
    on f.country_key = c.country_key
inner join {{ ref('dim_indicator') }} as i
    on f.indicator_key = i.indicator_key
left join base as f1
    on f.country_key = f1.country_key
   and f.indicator_key = f1.indicator_key
   and f.year_key - 1 = f1.year_key
left join base as f5
    on f.country_key = f5.country_key
   and f.indicator_key = f5.indicator_key
   and f.year_key - 5 = f5.year_key
left join base as f10
    on f.country_key = f10.country_key
   and f.indicator_key = f10.indicator_key
   and f.year_key - 10 = f10.year_key
