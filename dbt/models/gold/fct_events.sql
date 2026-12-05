{{ config(schema='gold', materialized='table') }}

WITH valid_events AS (

    SELECT
        event_id,
        user_id,
        event_ts,
        event_name,
        plan,
        region,
        user_segment,
        feature_name

    FROM {{ ref('valid_events') }}

),

dimension_match_counts AS (

    SELECT
        e.event_id,
        COUNT(d.user_sk) AS dimension_match_count,
        MIN(d.user_sk) AS matched_user_sk

    FROM valid_events e

    LEFT JOIN {{ ref('dim_users_scd') }} d
        ON e.user_id = d.user_id
       AND e.event_ts >= d.valid_from
       AND (
           e.event_ts < d.valid_to
           OR d.valid_to IS NULL
       )

    GROUP BY
        e.event_id

),

ambiguity_windows AS (

    -- Each ambiguous observation opens a window until the first
    -- subsequent unambiguous observation for the same user.
    SELECT
        a.user_id,
        a.event_ts AS ambiguous_from,
        MIN(s.event_ts) AS resolved_at

    FROM {{ ref('int_user_state_ambiguities') }} a

    LEFT JOIN {{ ref('int_user_state_changes') }} s
        ON s.user_id = a.user_id
       AND s.event_ts > a.event_ts

    GROUP BY
        a.user_id,
        a.event_ts

),

ambiguous_events AS (

    SELECT
        e.event_id

    FROM valid_events e

    INNER JOIN ambiguity_windows w
        ON e.user_id = w.user_id
       AND e.event_ts >= w.ambiguous_from
       AND (
           e.event_ts < w.resolved_at
           OR w.resolved_at IS NULL
       )

    GROUP BY
        e.event_id

)

SELECT
    e.event_id,
    e.user_id,
    e.event_ts,

    CAST(
        CONVERT_TIMEZONE('UTC', e.event_ts)
        AS DATE
    ) AS event_date_utc,

    e.event_name,
    e.plan,
    e.region,
    e.user_segment,
    e.feature_name,

    CASE
        WHEN a.event_id IS NOT NULL
            THEN NULL

        WHEN m.dimension_match_count = 1
            THEN m.matched_user_sk

        ELSE NULL
    END AS user_sk,

    CASE
        WHEN a.event_id IS NOT NULL
            THEN 'AMBIGUOUS'

        ELSE 'KNOWN'
    END AS user_state_status

FROM valid_events e

INNER JOIN dimension_match_counts m
    ON e.event_id = m.event_id

LEFT JOIN ambiguous_events a
    ON e.event_id = a.event_id