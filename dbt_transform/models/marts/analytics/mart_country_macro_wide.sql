{{
    config(
        indexes=[
            {'columns': ['country_iso3', 'year'], 'unique': True},
            {'columns': ['year']},
            {'columns': ['region_id', 'income_level_id']}
        ]
    )
}}

with core_macro as (
    select
        c.country_key,
        c.country_iso3,
        c.country_name,
        c.region_id,
        c.region_name,
        c.income_level_id,
        c.income_level_name,
        c.income_level_rank,
        c.is_aggregate,
        f.year_key as year,
        i.indicator_code,
        f.indicator_value
    from {{ ref('fact_indicator_values') }} as f
    inner join {{ ref('dim_country') }} as c
        on f.country_key = c.country_key
    inner join {{ ref('dim_indicator') }} as i
        on f.indicator_key = i.indicator_key
    where i.indicator_code in (
        'NY.GDP.MKTP.CD',
        'NY.GDP.MKTP.KD.ZG',
        'SP.POP.TOTL',
        'FP.CPI.TOTL.ZG',
        'SL.UEM.TOTL.ZS',
        'BX.KLT.DINV.CD.WD',
        'BX.KLT.DINV.WD.GD.ZS',
        'BX.GSR.GNFS.CD',
        'BM.GSR.GNFS.CD'
    )
),

pivoted as (
    select
        country_key,
        country_iso3,
        country_name,
        region_id,
        region_name,
        income_level_id,
        income_level_name,
        income_level_rank,
        is_aggregate,
        year,
        max(indicator_value) filter (where indicator_code = 'NY.GDP.MKTP.CD') as gdp_current_usd,
        max(indicator_value) filter (where indicator_code = 'NY.GDP.MKTP.KD.ZG') as gdp_growth_pct,
        max(indicator_value) filter (where indicator_code = 'SP.POP.TOTL') as population_total,
        max(indicator_value) filter (where indicator_code = 'FP.CPI.TOTL.ZG') as inflation_cpi_pct,
        max(indicator_value) filter (where indicator_code = 'SL.UEM.TOTL.ZS') as unemployment_pct,
        max(indicator_value) filter (where indicator_code = 'BX.KLT.DINV.CD.WD') as fdi_net_inflows_usd,
        max(indicator_value) filter (where indicator_code = 'BX.KLT.DINV.WD.GD.ZS') as fdi_net_inflows_pct_gdp,
        max(indicator_value) filter (where indicator_code = 'BX.GSR.GNFS.CD') as exports_goods_services_usd,
        max(indicator_value) filter (where indicator_code = 'BM.GSR.GNFS.CD') as imports_goods_services_usd
    from core_macro
    group by
        country_key,
        country_iso3,
        country_name,
        region_id,
        region_name,
        income_level_id,
        income_level_name,
        income_level_rank,
        is_aggregate,
        year
)

select
    country_key,
    country_iso3,
    country_name,
    region_id,
    region_name,
    income_level_id,
    income_level_name,
    income_level_rank,
    is_aggregate,
    year,
    gdp_current_usd,
    gdp_growth_pct,
    population_total,
    gdp_current_usd / nullif(population_total, 0) as gdp_per_capita_usd,
    inflation_cpi_pct,
    unemployment_pct,
    fdi_net_inflows_usd,
    fdi_net_inflows_pct_gdp,
    exports_goods_services_usd,
    imports_goods_services_usd,
    exports_goods_services_usd - imports_goods_services_usd as trade_balance_usd
from pivoted
