{% macro log_dbt_test_errors(results) %}
    {% if execute and flags.WHICH in ['test', 'build'] %}
        {% set target_relation = adapter.get_relation(
            database=target.database,
            schema='error',
            identifier='dq_error_logs'
        ) %}

        {% if target_relation is not none %}
            {% set failed_tests = [] %}
            {% for res in results %}
                {% if res.node.resource_type == 'test' and (res.status | string) in ['fail', 'warn', 'error'] %}
                    {% do failed_tests.append(res) %}
                {% endif %}
            {% endfor %}

            {% if failed_tests | length > 0 %}
                {% for res in failed_tests %}
                    {% set test_name = res.node.name | replace("'", "''") %}
                    {% set status_upper = (res.status | string | upper) | replace("'", "''") %}
                    {% set failures_cnt = res.failures if res.failures is not none else 0 %}
                    {% set err_code = 'DBT_TEST_' ~ status_upper %}
                    {% set raw_msg = (res.message | string if res.message is not none else '') | replace("'", "''") %}
                    {% set reason = 'dbt test [' ~ test_name ~ '] ended with ' ~ status_upper ~ ' (failures=' ~ failures_cnt ~ '). ' ~ raw_msg %}
                    {% set file_path = (res.node.original_file_path | string) | replace("'", "''") %}

                    {% set sql %}
                        insert into {{ target_relation }} (
                            error_id,
                            layer,
                            source_table,
                            record_key,
                            error_code,
                            error_reason,
                            action_taken,
                            record_payload,
                            ingestion_run_id,
                            ingested_at,
                            first_detected_at,
                            last_detected_at,
                            dbt_invocation_id
                        )
                        values (
                            md5('DBT_TEST|' || '{{ test_name }}' || '|' || '{{ err_code }}'),
                            'DBT_TEST',
                            '{{ test_name }}',
                            '{{ test_name }}',
                            '{{ err_code }}',
                            '{{ reason }}',
                            'TEST_ALERT',
                            jsonb_build_object(
                                'test_name', '{{ test_name }}',
                                'status', '{{ status_upper }}',
                                'failures', {{ failures_cnt }},
                                'file_path', '{{ file_path }}'
                            ),
                            null,
                            current_timestamp,
                            current_timestamp,
                            current_timestamp,
                            '{{ invocation_id }}'
                        )
                        on conflict (error_id) do update set
                            error_reason = excluded.error_reason,
                            record_payload = excluded.record_payload,
                            ingested_at = excluded.ingested_at,
                            last_detected_at = excluded.last_detected_at,
                            dbt_invocation_id = excluded.dbt_invocation_id;
                    {% endset %}

                    {% do run_query(sql) %}
                {% endfor %}
                {% do log('Logged ' ~ (failed_tests | length) ~ ' failed/warned dbt test(s) into error.dq_error_logs', info=True) %}
            {% endif %}
        {% endif %}
    {% endif %}
{% endmacro %}
