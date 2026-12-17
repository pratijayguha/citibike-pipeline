{#- Prod: use the layer's dataset as-is (staging, intermediate, marts, snapshots).
    Every other target (dev, ci, local): put everything in target.schema, so one
    dataset per CI run can be dropped afterwards (decision D16). -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' and custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
