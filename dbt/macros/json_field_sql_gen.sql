{% macro json_field(expression, path, output_type='text') -%}

    {{ return(
        adapter.dispatch('json_field')(
            expression,
            path,
            output_type
        )
    ) }}

{%- endmacro %}


{% macro snowflake__json_field(expression, path, output_type='text') -%}

    {# Normalize a single path string into a list #}
    {%- if path is string -%}
        {%- set path_parts = [path] -%}
    {%- else -%}
        {%- set path_parts = path -%}
    {%- endif -%}

    {# Validate the requested path #}
    {%- if path_parts | length == 0 -%}
        {{ exceptions.raise_compiler_error(
            "json_field requires at least one path segment."
        ) }}
    {%- endif -%}

    {# Accept 'jsonb' as a migration alias for 'variant' so existing model calls do not break #}
    {%- if output_type not in ['text', 'variant', 'jsonb'] -%}
        {{ exceptions.raise_compiler_error(
            "json_field output_type must be 'text' or 'variant'."
        ) }}
    {%- endif -%}

    {# Build the Snowflake VARIANT extraction expression #}
    {%- set ns = namespace(sql=expression) -%}

    {%- for segment in path_parts -%}
        {%- set key = "'" ~ (segment | string | replace("'", "''")) ~ "'" -%}
        {%- set ns.sql = "GET(" ~ ns.sql ~ ", " ~ key ~ ")" -%}
    {%- endfor -%}

    {%- if output_type == 'text' -%}
        {%- set ns.sql = ns.sql ~ "::VARCHAR" -%}
    {%- endif -%}

    {{ return(ns.sql) }}

{%- endmacro %}