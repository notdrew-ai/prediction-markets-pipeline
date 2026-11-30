{#
    Where each model is built.
    - dev:  your own sandbox, e.g. dev_staging, dev_marts, so you can't clobber prod.
    - prod: clean names (staging, marts) that Power BI and the docs site point at.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
