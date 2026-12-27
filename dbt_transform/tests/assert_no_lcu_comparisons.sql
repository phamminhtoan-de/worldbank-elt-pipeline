-- Local currencies have no common scale across countries.
select indicator_code, year
from {{ ref('mart_indicator_growth') }}
where value_type = 'currency_lcu' and country_rank_in_year is not null
union all
select indicator_code, year
from {{ ref('mart_region_income_summary') }}
where value_type = 'currency_lcu'
  and coalesce(avg_value, min_value, max_value, median_value, sum_value) is not null
