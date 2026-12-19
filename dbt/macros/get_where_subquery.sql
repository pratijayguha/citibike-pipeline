{#- Overrides the dbt built-in that applies a test's `where` config. dbt cannot call project
    macros from that config, so YAML writes `where: "recent_window:<timestamp column>"` and
    this turns it into recent_window('<timestamp column>'). Any other `where` works as usual. -#}
{% macro get_where_subquery(relation) -%}
  {%- set where = config.get('where') or '' -%}
  {%- if where.startswith('recent_window:') -%}
    {%- set ts_col = where.split(':')[1] | trim -%}
    {{ return("(select * from " ~ relation ~ " where " ~ recent_window(ts_col) ~ ") dbt_subquery") }}
  {%- else -%}
    {{ return(dbt.get_where_subquery(relation)) }}
  {%- endif -%}
{%- endmacro %}
