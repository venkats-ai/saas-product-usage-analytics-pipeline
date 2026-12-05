{% macro safe_ts(expression) -%}

    {{ return(
        adapter.dispatch('safe_ts')(expression)
    ) }}

{%- endmacro %}


{% macro snowflake__safe_ts(expression) -%}

    CASE
        WHEN NULLIF(TRIM(({{ expression }})::VARCHAR), '') IS NOT NULL
         AND REGEXP_LIKE(
                 TRIM(({{ expression }})::VARCHAR),
                 '.*([Zz]|[+-][0-9]{2}:[0-9]{2})'
             )
        THEN TRY_TO_TIMESTAMP_TZ(TRIM(({{ expression }})::VARCHAR))
        ELSE NULL::TIMESTAMP_TZ
    END

{%- endmacro %}