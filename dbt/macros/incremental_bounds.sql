{#- Returns a SQL timestamp literal for a scalar query, or `fallback` when the query
    returns NULL or we are only parsing/compiling. Resolving watermarks to literals at
    run time matters on BigQuery: partition and cluster pruning only work against
    constants, not against `(select max(...) from this)` subqueries. -#}
{% macro scalar_ts_literal(sql, fallback) -%}
  {%- if execute -%}
    {%- set res = run_query(sql) -%}
    {%- set v = res.columns[0].values()[0] if res and res.rows | length > 0 else none -%}
    {%- if v is none -%}
      {{ return(fallback) }}
    {%- else -%}
      {{ return("timestamp '" ~ v.strftime('%Y-%m-%d %H:%M:%S.%f') ~ "'") }}
    {%- endif -%}
  {%- else -%}
    {{ return(fallback) }}
  {%- endif -%}
{%- endmacro %}
