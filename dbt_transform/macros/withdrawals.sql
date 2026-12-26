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
