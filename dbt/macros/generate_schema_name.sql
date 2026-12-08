{#
    Environments are isolated by schema prefix inside one catalog (AGENTS.md §3):
    `+schema: staging` on target dev  ->  dev_staging
    Models without a custom schema land in the target's default schema.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ env_prefix() }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}


{% macro env_prefix() -%}
    {%- set env = var('env', target.name) -%}
    {%- if env not in ['dev', 'prod'] -%}
        {{ exceptions.raise_compiler_error("env must be dev or prod, got '" ~ env ~ "'") }}
    {%- endif -%}
    {{ env }}
{%- endmacro %}
