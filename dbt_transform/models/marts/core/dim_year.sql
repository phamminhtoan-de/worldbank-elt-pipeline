with year_bounds as (
    select
        min(year) as min_year,
        max(year) as max_year
    from {{ ref('stg_worldbank_indicator_values') }}
),

years as (
    select
        gs.year::integer as year,
        b.max_year
    from year_bounds as b
    cross join lateral generate_series(b.min_year, b.max_year) as gs(year)
)

select
    year as year_key,
    year,
    ((year / 10) * 10)::text || 's' as decade,
    ((year / 10) * 10)::integer as decade_start_year,
    (((year - 1) / 100) + 1)::smallint as century,
    (year >= 2000) as is_post_2000,
    (year > max_year - 10) as is_recent_10y,
    (max_year - year)::integer as years_from_latest
from years
order by year
