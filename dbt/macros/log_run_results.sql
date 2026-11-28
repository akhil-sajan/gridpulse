{#
  P6.6: after every dbt run, append one row per model / test / seed to ops.dbt_results,
  so the ops agent can see which dbt tests failed and why (the job's run_results.json
  only lives in the run's artifacts). Skipped on the ci target (pull requests).
#}
{% macro log_run_results(results) %}
    {% if execute and target.name != 'ci' and results %}
        {% set table = target.database ~ '.ops.dbt_results' %}
        {% do run_query(
            'CREATE TABLE IF NOT EXISTS ' ~ table ~ ' ('
            ~ 'invocation_id STRING, run_at TIMESTAMP, node_id STRING, resource_type STRING, '
            ~ 'name STRING, status STRING, failures BIGINT, message STRING, '
            ~ 'execution_time_s DOUBLE) '
            ~ "COMMENT 'dbt results per node and run (P6.6), read by the ops agent'"
        ) %}
        {% set rows = [] %}
        {% for r in results %}
            {% set msg = (r.message or '') | string | replace("\\", "\\\\") | replace("'", "\\'") %}
            {% do rows.append(
                "('" ~ invocation_id ~ "', current_timestamp(), '" ~ r.node.unique_id ~ "', '"
                ~ r.node.resource_type ~ "', '" ~ r.node.name ~ "', '" ~ r.status ~ "', "
                ~ (r.failures if r.failures is not none else 'NULL') ~ ", '"
                ~ msg[:1000] ~ "', " ~ (r.execution_time or 0) ~ ")"
            ) %}
        {% endfor %}
        {% do run_query('INSERT INTO ' ~ table ~ ' VALUES ' ~ rows | join(', ')) %}
    {% endif %}
{% endmacro %}
