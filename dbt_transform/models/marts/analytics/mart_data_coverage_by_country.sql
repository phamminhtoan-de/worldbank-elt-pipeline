with agg as (
    select
        country_iso3,
        sum(total_obs_all)::integer as total_expected_obs,
        sum(non_null_obs_all)::integer as non_null_obs,
        sum(null_obs_all)::integer as null_obs,
        sum(total_obs_since_2000)::integer as total_expected_obs_since_2000,
        sum(non_null_obs_since_2000)::integer as non_null_obs_since_2000,
        sum(null_obs_since_2000)::integer as null_obs_since_2000,
        count(distinct indicator_code) filter (where non_null_obs_all > 0)::integer as indicators_covered_count,
        min(first_non_null_year) as first_year,
        max(last_non_null_year) as last_year
    from {{ ref('int_indicator_completeness') }}
    group by country_iso3
),

metrics as (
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
        coalesce(a.total_expected_obs, 0) as total_expected_obs,
        coalesce(a.non_null_obs, 0) as non_null_obs,
        coalesce(a.null_obs, 0) as null_obs,
        coalesce(a.total_expected_obs_since_2000, 0) as total_expected_obs_since_2000,
        coalesce(a.non_null_obs_since_2000, 0) as non_null_obs_since_2000,
        coalesce(a.null_obs_since_2000, 0) as null_obs_since_2000,
        coalesce(a.indicators_covered_count, 0) as indicators_covered_count,
        a.first_year,
        a.last_year,
        coalesce(
            round(a.null_obs::numeric / nullif(a.total_expected_obs, 0), 4),
            1.0000
        ) as null_rate_all_years,
        coalesce(
            round(a.null_obs_since_2000::numeric / nullif(a.total_expected_obs_since_2000, 0), 4),
            1.0000
        ) as null_rate_since_2000,
        coalesce(
            round((a.non_null_obs::numeric / nullif(a.total_expected_obs, 0)) * 100, 2),
            0.00
        ) as coverage_pct_all_years,
        coalesce(
            round((a.non_null_obs_since_2000::numeric / nullif(a.total_expected_obs_since_2000, 0)) * 100, 2),
            0.00
        ) as coverage_pct_since_2000
    from {{ ref('dim_country') }} as c
    left join agg as a
        on c.country_iso3 = a.country_iso3
)

select
    *,
    (null_rate_all_years <= 0.30) as meets_30pct_null_threshold_all,
    (null_rate_since_2000 <= 0.30) as meets_30pct_null_threshold_2000,
    case
        when null_rate_since_2000 <= 0.15 then 'High'
        when null_rate_since_2000 <= 0.30 then 'Medium'
        when null_rate_since_2000 <= 0.60 then 'Low'
        else 'Sparse'
    end::varchar as quality_tier
from metrics
order by coverage_pct_since_2000 desc, country_iso3
