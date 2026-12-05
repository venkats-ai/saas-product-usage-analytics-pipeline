{{ config(schema='intermediate', materialized='table') }}

WITH raw_records AS (

    SELECT
        raw_event_id,
        batch_id

    FROM {{ source('raw', 'raw_events') }}

),

per_raw_record AS (

    SELECT
        r.raw_event_id,
        r.batch_id,

        COUNT(c.raw_event_id) AS classification_row_count,

        COUNT(
            CASE
                WHEN c.classification_status IN (
                    'VALID_UNIQUE',
                    'BUSINESS_DUPLICATE',
                    'INVALID',
                    'CONFLICTING_EVENT_ID'
                )
                THEN c.raw_event_id
            END
        ) AS recognized_classification_count,

        COUNT(
            CASE
                WHEN c.classification_status = 'VALID_UNIQUE'
                THEN c.raw_event_id
            END
        ) AS valid_unique_count,

        COUNT(
            CASE
                WHEN c.classification_status = 'BUSINESS_DUPLICATE'
                THEN c.raw_event_id
            END
        ) AS business_duplicate_count,

        COUNT(
            CASE
                WHEN c.classification_status = 'INVALID'
                THEN c.raw_event_id
            END
        ) AS invalid_count,

        COUNT(
            CASE
                WHEN c.classification_status = 'CONFLICTING_EVENT_ID'
                THEN c.raw_event_id
            END
        ) AS conflicting_count

    FROM raw_records r

    LEFT JOIN {{ ref('int_event_classification') }} c
        ON r.raw_event_id = c.raw_event_id

    GROUP BY
        r.raw_event_id,
        r.batch_id

),

batch_totals AS (

    SELECT
        batch_id,

        COUNT(*) AS raw_record_count,

        SUM(valid_unique_count)::BIGINT AS valid_unique_count,

        SUM(business_duplicate_count)::BIGINT
            AS business_duplicate_count,

        SUM(invalid_count)::BIGINT AS invalid_count,

        SUM(conflicting_count)::BIGINT AS conflicting_count,

        COUNT_IF(
            classification_row_count <> 1
            OR recognized_classification_count <> 1
        ) AS unclassified_record_count

    FROM per_raw_record

    GROUP BY batch_id

)

SELECT
    batch_id,

    raw_record_count,
    valid_unique_count,
    business_duplicate_count,
    invalid_count,
    conflicting_count,
    unclassified_record_count,

    (
        raw_record_count =
            valid_unique_count
            + business_duplicate_count
            + invalid_count
            + conflicting_count

        AND unclassified_record_count = 0
    ) AS is_reconciled

FROM batch_totals