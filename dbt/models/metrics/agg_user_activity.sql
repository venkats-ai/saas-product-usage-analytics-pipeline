{{ config(schema='metrics', materialized='table') }}

SELECT
    user_id,

    MIN(event_date_utc) AS first_seen_date_utc,

    MAX(event_date_utc) AS last_seen_date_utc,

    COUNT(*) AS total_events_count,

    COUNT(DISTINCT event_date_utc)
        AS active_days_count,

    COUNT(
        DISTINCT NULLIF(TRIM(feature_name), '')
    ) AS unique_features_used_count

FROM {{ ref('fct_events') }}

GROUP BY user_id