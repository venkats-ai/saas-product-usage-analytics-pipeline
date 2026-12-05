{{ config(schema='intermediate', materialized='table') }}

WITH grouped_observations AS (

    SELECT
        user_id,
        event_ts,

        MIN(plan) AS plan,
        MIN(region) AS region,
        MIN(user_segment) AS user_segment,

        COUNT(*) AS event_count,

        ARRAY_AGG(raw_event_id)
            WITHIN GROUP (ORDER BY raw_event_id)
            AS raw_event_ids,

        ARRAY_AGG(event_id)
            WITHIN GROUP (ORDER BY event_id)
            AS event_ids

    FROM {{ ref('valid_events') }}

    GROUP BY
        user_id,
        event_ts

    HAVING
        -- Exactly one distinct (plan, region, user_segment) tuple,
        -- treating NULL as a distinct value (exact match to SELECT DISTINCT).
        NOT (
            MIN(plan) IS DISTINCT FROM MAX(plan)
            OR (COUNT(plan) > 0 AND COUNT(plan) < COUNT(*))
            OR MIN(region) IS DISTINCT FROM MAX(region)
            OR (COUNT(region) > 0 AND COUNT(region) < COUNT(*))
            OR MIN(user_segment) IS DISTINCT FROM MAX(user_segment)
            OR (COUNT(user_segment) > 0 AND COUNT(user_segment) < COUNT(*))
        )

),

ambiguity_timestamps AS (

    SELECT DISTINCT
        user_id,
        event_ts
    FROM {{ ref('int_user_state_ambiguities') }}

),

timeline AS (

    SELECT
        user_id,
        event_ts,
        FALSE AS is_ambiguity_marker,
        plan,
        region,
        user_segment,
        event_count,
        raw_event_ids,
        event_ids
    FROM grouped_observations

    UNION ALL

    SELECT
        user_id,
        event_ts,
        TRUE AS is_ambiguity_marker,
        NULL::VARCHAR AS plan,
        NULL::VARCHAR AS region,
        NULL::VARCHAR AS user_segment,
        NULL::NUMBER AS event_count,
        NULL::ARRAY AS raw_event_ids,
        NULL::ARRAY AS event_ids
    FROM ambiguity_timestamps

),

timeline_with_last_ambiguity AS (

    SELECT
        *,
        -- Latest ambiguity timestamp strictly before this row's event_ts.
        -- FALSE < TRUE ensures any marker at the same event_ts sorts after
        -- the observation row and is excluded from 1 PRECEDING.
        MAX(
            CASE WHEN is_ambiguity_marker THEN event_ts END
        ) OVER (
            PARTITION BY user_id
            ORDER BY event_ts ASC, is_ambiguity_marker ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS last_ambiguity_ts_before
    FROM timeline

),

previous_state AS (

    SELECT
        user_id,
        event_ts,
        plan,
        region,
        user_segment,
        event_count,
        raw_event_ids,
        event_ids,
        last_ambiguity_ts_before,

        LAG(event_ts) OVER (
            PARTITION BY user_id
            ORDER BY event_ts
        ) AS previous_event_ts,

        LAG(plan) OVER (
            PARTITION BY user_id
            ORDER BY event_ts
        ) AS previous_plan,

        LAG(region) OVER (
            PARTITION BY user_id
            ORDER BY event_ts
        ) AS previous_region,

        LAG(user_segment) OVER (
            PARTITION BY user_id
            ORDER BY event_ts
        ) AS previous_user_segment

    FROM timeline_with_last_ambiguity

    WHERE NOT is_ambiguity_marker

)

SELECT
    user_id,
    event_ts,

    plan,
    region,
    user_segment,

    event_count,
    raw_event_ids,
    event_ids,

    previous_event_ts,
    previous_plan,
    previous_region,
    previous_user_segment,

    COALESCE(
        last_ambiguity_ts_before > previous_event_ts,
        FALSE
    ) AS has_ambiguity_since_previous,

    (
        previous_event_ts IS NULL
        OR plan IS DISTINCT FROM previous_plan
        OR region IS DISTINCT FROM previous_region
        OR user_segment IS DISTINCT FROM previous_user_segment
        OR COALESCE(last_ambiguity_ts_before > previous_event_ts, FALSE)
    ) AS is_state_change,

    CASE
        WHEN previous_event_ts IS NULL
            THEN 'INITIAL_STATE'

        WHEN plan IS DISTINCT FROM previous_plan
          OR region IS DISTINCT FROM previous_region
          OR user_segment IS DISTINCT FROM previous_user_segment
            THEN 'STATE_CHANGED'

        WHEN COALESCE(last_ambiguity_ts_before > previous_event_ts, FALSE)
            THEN 'STATE_AFTER_AMBIGUITY'

        ELSE 'STATE_UNCHANGED'
    END AS state_change_type

FROM previous_state