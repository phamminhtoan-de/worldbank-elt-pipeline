{# Reconcile against the current upstream table, even after a failed downstream run.
   PostgreSQL runs these hooks in the same transaction as the corresponding merge. #}
{% macro prune_withdrawn_silver() %}
    {% if is_incremental() and execute %}
        {% call statement('prune_withdrawn_silver', fetch_result=True, auto_begin=True) %}
            with removed as (
                delete from {{ this }}
                where value is null
                returning 1
            )
            select count(*) from removed
        {% endcall %}
        {% set removed_count = load_result('prune_withdrawn_silver')['data'][0][0] %}
        {% if removed_count > 0 %}
            {% do log('Pruned ' ~ removed_count ~ ' withdrawn observation(s) from ' ~ this, info=True) %}
        {% endif %}
    {% endif %}
{% endmacro %}

{% macro prune_withdrawn_facts() %}
    {% if is_incremental() and execute %}
        {% call statement('prune_withdrawn_facts', fetch_result=True, auto_begin=True) %}
            with removed as (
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
                returning 1
            )
            select count(*) from removed
        {% endcall %}
        {% set removed_count = load_result('prune_withdrawn_facts')['data'][0][0] %}
        {% if removed_count > 0 %}
            {% do log('Pruned ' ~ removed_count ~ ' withdrawn fact(s) from ' ~ this, info=True) %}
        {% endif %}
    {% endif %}
{% endmacro %}

{% macro prune_and_capture_withdrawn_growth() %}
    {% if is_incremental() and execute %}
        -- Keep the deleted slices so ranks and later YoY/CAGRs get recomputed.
        {% call statement('prune_and_capture_withdrawn_growth', fetch_result=False, auto_begin=True) %}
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
        {% endcall %}
        {% call statement('count_withdrawn_growth', fetch_result=True, auto_begin=True) %}
            select count(*) from pg_temp.withdrawn_growth
        {% endcall %}
        {% set slice_count = load_result('count_withdrawn_growth')['data'][0][0] %}
        {% if slice_count > 0 %}
            {% do log('Pruned withdrawn growth rows across ' ~ slice_count ~ ' slice(s) in ' ~ this, info=True) %}
        {% endif %}
    {% endif %}
{% endmacro %}
