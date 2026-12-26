{{
    config(
        indexes=[
            {'columns': ['region_id', 'income_level_id', 'indicator_code', 'year'], 'unique': True},
            {'columns': ['indicator_code', 'year']}
        ]
    )
}}

with group_sizes as (
    select
        region_id,
        income_level_id,
        count(*)::integer as total_country_in_group
    from {{ ref('dim_country') }}
    where not is_aggregate
      and region_id is not null
      and income_level_id is not null
    group by region_id, income_level_id
),

country_facts as (
    select
        c.region_id,
        c.region_name,
        c.income_level_id,
        c.income_level_name,
        c.income_level_rank,
        i.indicator_code,
        i.indicator_name,
        i.unit_parsed,
        i.value_type,
        i.is_additive,
        f.year_key as year,
        f.indicator_value
    from {{ ref('fact_indicator_values') }} as f
    inner join {{ ref('dim_country') }} as c
        on f.country_key = c.country_key
    inner join {{ ref('dim_indicator') }} as i
        on f.indicator_key = i.indicator_key
    where not c.is_aggregate
      and c.region_id is not null
      and c.income_level_id is not null
)

select
    cf.region_id,
    cf.region_name,
    cf.income_level_id,
    cf.income_level_name,
    cf.income_level_rank,
    cf.indicator_code,
    cf.indicator_name,
    cf.unit_parsed,
    cf.value_type,
    cf.is_additive,
    cf.year,
    count(*)::integer as reporting_country_count,
    gs.total_country_in_group,
    round(
        (count(*)::numeric / nullif(gs.total_country_in_group, 0)) * 100,
        2
    ) as group_coverage_pct,
    case when cf.value_type <> 'currency_lcu' then avg(cf.indicator_value) end as avg_value,
    case when cf.value_type <> 'currency_lcu' then percentile_cont(0.5) within group (order by cf.indicator_value) end as median_value,
    case when cf.value_type <> 'currency_lcu' then min(cf.indicator_value) end as min_value,
    case when cf.value_type <> 'currency_lcu' then max(cf.indicator_value) end as max_value,
    case
        when cf.is_additive then sum(cf.indicator_value)
    end as sum_value
from country_facts as cf
inner join group_sizes as gs
    on cf.region_id = gs.region_id
   and cf.income_level_id = gs.income_level_id
group by
    cf.region_id,
    cf.region_name,
    cf.income_level_id,
    cf.income_level_name,
    cf.income_level_rank,
    cf.indicator_code,
    cf.indicator_name,
    cf.unit_parsed,
    cf.value_type,
    cf.is_additive,
    cf.year,
    gs.total_country_in_group
