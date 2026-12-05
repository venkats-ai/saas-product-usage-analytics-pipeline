{{ config(schema='intermediate', materialized='table') }}

WITH valid_events AS (

    SELECT
        raw_event_id,
        event_id,
        user_id,
        event_ts,
        plan,
        region,
        user_segment

    FROM {{ ref('valid_events') }}

),

-- Identify distinct complete state tuples.
distinct_state_tuples AS (

    SELECT DISTINCT
        user_id,
        event_ts,
        plan,
        region,
        user_segment

    FROM valid_events

),

-- Find user/timestamp combinations containing
-- more than one distinct state tuple.
ambiguous_keys AS (

    SELECT
        user_id,
        event_ts,
        COUNT(*) AS distinct_state_tuple_count

    FROM distinct_state_tuples

    GROUP BY
        user_id,
        event_ts

    HAVING COUNT(*) > 1

),

-- Convert each competing state tuple into an OBJECT (preserving NULL values).
state_tuple_json AS (

    SELECT
        s.user_id,
        s.event_ts,

        OBJECT_CONSTRUCT_KEEP_NULL(
            'plan', s.plan,
            'region', s.region,
            'user_segment', s.user_segment
        ) AS state_tuple

    FROM distinct_state_tuples s

    INNER JOIN ambiguous_keys a
        ON s.user_id = a.user_id
       AND s.event_ts = a.event_ts

),

-- Preserve every distinct competing tuple.
aggregated_state_tuples AS (

    SELECT
        user_id,
        event_ts,

        ARRAY_AGG(state_tuple)
            WITHIN GROUP (ORDER BY TO_JSON(state_tuple))
            AS conflicting_state_tuples

    FROM state_tuple_json

    GROUP BY
        user_id,
        event_ts

),

-- Preserve all valid source records contributing
-- to each ambiguous observation.
contributing_events AS (

    SELECT
        v.user_id,
        v.event_ts,

        ARRAY_AGG(v.raw_event_id)
            WITHIN GROUP (ORDER BY v.raw_event_id)
            AS raw_event_ids

    FROM valid_events v

    INNER JOIN ambiguous_keys a
        ON v.user_id = a.user_id
       AND v.event_ts = a.event_ts

    GROUP BY
        v.user_id,
        v.event_ts

)

SELECT
    a.user_id,
    a.event_ts,

    t.conflicting_state_tuples,

    e.raw_event_ids,

    'multiple_distinct_state_tuples_for_same_user_timestamp'
        AS ambiguity_reason

FROM ambiguous_keys a

INNER JOIN aggregated_state_tuples t
    ON a.user_id = t.user_id
   AND a.event_ts = t.event_ts

INNER JOIN contributing_events e
    ON a.user_id = e.user_id
   AND a.event_ts = e.event_ts