{# Reconcile against the current upstream table, even after a failed downstream run.
   PostgreSQL runs these hooks in the same transaction as the corresponding merge. #}
{% macro prune_withdrawn_facts() %}
    {% if is_incremental() %}
        delete from {{ this }} as f
        where not exists (
            select 1
            from {{ ref('stg_worldbank_indicator_values') }} v
            join {{ ref('dim_country') }} c using (country_iso3)
            join {{ ref('dim_indicator') }} i using (indicator_code)
            where c.country_key = f.country_key
              and i.indicator_key = f.indicator_key
              and v.year = f.year_key
        )
    {% endif %}
{% endmacro %}

{% macro capture_withdrawn_growth() %}
    {% if is_incremental() %}
        -- Keep the deleted slices so ranks and later YoY/CAGRs get recomputed.
        create temporary table withdrawn_growth on commit drop as
        with removed as (
            delete from {{ this }} as g
            where not exists (
                select 1
                from {{ ref('fact_indicator_values') }} f
                join {{ ref('dim_country') }} c using (country_key)
                join {{ ref('dim_indicator') }} i using (indicator_key)
                where c.country_iso3 = g.country_iso3
                  and i.indicator_code = g.indicator_code
                  and f.year_key = g.year
            )
            returning g.indicator_code, g.year
        )
        select distinct indicator_code, year from removed
    {% endif %}
{% endmacro %}
