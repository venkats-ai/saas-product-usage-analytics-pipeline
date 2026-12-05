
{{ config(schema = 'metrics', materialized='table') }}

WITH events AS (

    SELECT
        event_id,
        user_id,
        event_date_utc

    FROM {{ ref('fct_events') }}

),

-- Daily event activity.
daily_activity AS (

    SELECT
        event_date_utc AS metric_date_utc,

        COUNT(DISTINCT user_id) AS dau,

        COUNT(*) AS total_events_count

    FROM events

    GROUP BY event_date_utc

),

-- First observed date for every user.
user_first_seen AS (

    SELECT
        user_id,
        MIN(event_date_utc) AS first_seen_date_utc

    FROM events

    GROUP BY user_id

),

-- Number of users first observed on each date.
new_users_by_date AS (

    SELECT
        first_seen_date_utc AS metric_date_utc,

        COUNT(*) AS new_users_count

    FROM user_first_seen

    GROUP BY first_seen_date_utc

)

SELECT
    d.metric_date_utc,

    d.dau,

    d.total_events_count,

    COALESCE(
        n.new_users_count,
        0
    ) AS new_users_count

FROM daily_activity d

LEFT JOIN new_users_by_date n
    ON d.metric_date_utc = n.metric_date_utc
