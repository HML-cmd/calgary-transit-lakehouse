{# Use +schema as the schema name; dbt's default would prefix the target schema (silver_silver). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name is not none else target.schema }}
{%- endmacro %}
