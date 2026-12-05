{{ config(schema='gold', materialized='table') }}

WITH state_transitions AS (

    SELECT
        user_id,
        event_ts AS valid_from,

        plan,
        region,
        user_segment

    FROM {{ ref('int_user_state_changes') }}

    WHERE is_state_change = TRUE

),

version_boundaries AS (

    SELECT
        user_id,
        valid_from,

        plan,
        region,
        user_segment,

        LEAD(valid_from) OVER (
            PARTITION BY user_id
            ORDER BY valid_from
        ) AS valid_to

    FROM state_transitions

),

version_identity AS (

    SELECT
        *,

        -- Generate a stable version identity.
        -- Explicit UTC formatting avoids session-timezone
        -- differences affecting the generated key.
        MD5(
            TO_JSON(
                ARRAY_CONSTRUCT(
                    user_id,
                    TO_CHAR(
                        CONVERT_TIMEZONE('UTC', valid_from),
                        'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"'
                    )
                )
            )
        ) AS user_sk

    FROM version_boundaries

),

ambiguity_flags AS (

    SELECT
        v.user_id,
        v.valid_from,
        TRUE AS has_ambiguous_gap

    FROM version_identity v
    INNER JOIN {{ ref('int_user_state_ambiguities') }} a
        ON a.user_id = v.user_id
       AND a.event_ts >= v.valid_from
       AND (
           a.event_ts < v.valid_to
           OR v.valid_to IS NULL
       )

    GROUP BY
        v.user_id,
        v.valid_from

)

SELECT
    v.user_sk,
    v.user_id,

    v.plan,
    v.region,
    v.user_segment,

    v.valid_from,
    v.valid_to,

    (v.valid_to IS NULL) AS is_current,
    COALESCE(f.has_ambiguous_gap, FALSE) AS has_ambiguous_gap

FROM version_identity v
LEFT JOIN ambiguity_flags f
    ON v.user_id = f.user_id
   AND v.valid_from = f.valid_from