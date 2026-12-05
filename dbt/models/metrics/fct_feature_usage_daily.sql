{{ config(schema='metrics', materialized='table') }}

SELECT
    event_date_utc AS metric_date_utc,

    TRIM(feature_name) AS feature_name,

    COUNT(*) AS usage_count,

    COUNT(DISTINCT user_id) AS unique_users_count

FROM {{ ref('fct_events') }}

WHERE NULLIF(TRIM(feature_name), '') IS NOT NULL

GROUP BY
    event_date_utc,
    TRIM(feature_name)