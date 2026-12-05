{{ config(schema='intermediate', materialized='table') }}

WITH validated AS (

    SELECT
        s.*,

        -- Retain only JSON attributes outside the governed mapping.
        -- event_ts is compared as a normalized TIMESTAMP_TZ.
        CASE
            WHEN ARRAY_CONTAINS('properties'::VARIANT, OBJECT_KEYS(AS_OBJECT(s.payload))) THEN
                OBJECT_INSERT(
                    OBJECT_DELETE(
                        AS_OBJECT(s.payload),
                        'event_id',
                        'user_id',
                        'event_ts',
                        'event_name',
                        'plan',
                        'region',
                        'user_segment',
                        'properties'
                    ),
                    'properties',
                    CASE
                        WHEN IS_OBJECT(GET(s.payload, 'properties'))
                        THEN OBJECT_DELETE(
                            AS_OBJECT(GET(s.payload, 'properties')),
                            'feature_name'
                        )::VARIANT
                        ELSE GET(s.payload, 'properties')
                    END,
                    TRUE
                )
            ELSE
                OBJECT_DELETE(
                    AS_OBJECT(s.payload),
                    'event_id',
                    'user_id',
                    'event_ts',
                    'event_name',
                    'plan',
                    'region',
                    'user_segment',
                    'properties'
                )
        END AS unmapped_payload,

        ARRAY_CONSTRUCT_COMPACT(
            CASE
                WHEN NULLIF(TRIM(s.event_id), '') IS NULL
                THEN 'missing_event_id'
            END,

            CASE
                WHEN NULLIF(TRIM(s.user_id), '') IS NULL
                THEN 'missing_user_id'
            END,

            CASE
                WHEN s.event_ts IS NULL
                THEN 'invalid_or_missing_event_ts'
            END,

            CASE
                WHEN NOT s.has_explicit_timezone_offset
                THEN 'missing_explicit_timezone_offset'
            END,

            CASE
                WHEN NULLIF(TRIM(s.event_name), '') IS NULL
                THEN 'missing_event_name'
            END,

            CASE
                WHEN NOT s.has_plan_key
                THEN 'missing_plan_key'
            END,

            CASE
                WHEN NOT s.has_region_key
                THEN 'missing_region_key'
            END,

            CASE
                WHEN NOT s.has_user_segment_key
                THEN 'missing_user_segment_key'
            END,

            CASE
                WHEN s.event_name = 'feature_used'
                 AND NULLIF(TRIM(s.feature_name), '') IS NULL
                THEN 'missing_or_unusable_feature_name'
            END,

            -- Reject values whose JSON types do not match the contract.
            CASE WHEN NOT s.is_event_id_string THEN 'event_id_not_string' END,
            CASE WHEN NOT s.is_user_id_string THEN 'user_id_not_string' END,
            CASE WHEN NOT s.is_event_ts_string THEN 'event_ts_not_string' END,
            CASE WHEN NOT s.is_event_name_string THEN 'event_name_not_string' END,
            CASE WHEN NOT s.is_plan_string THEN 'plan_not_string' END,
            CASE WHEN NOT s.is_region_string THEN 'region_not_string' END,
            CASE WHEN NOT s.is_user_segment_string THEN 'user_segment_not_string' END,
            CASE
                WHEN s.event_name = 'feature_used'
                 AND NOT s.is_feature_name_valid_type
                THEN 'feature_name_not_string'
            END,

            -- Enforce the governed domain / enum allowlists.
            CASE
                WHEN s.event_name IS NOT NULL
                 AND s.event_name NOT IN ('login', 'feature_used', 'page_view', 'settings_updated', 'logout')
                THEN 'unsupported_event_name'
            END,
            CASE
                WHEN s.plan IS NOT NULL
                 AND s.plan NOT IN ('free', 'premium', 'enterprise')
                THEN 'unsupported_plan'
            END,
            CASE
                WHEN s.region IS NOT NULL
                 AND s.region NOT IN ('IN-KA', 'IN-AP', 'US-NY', 'US-CA', 'GB-LND', 'SG-01')
                THEN 'unsupported_region'
            END,
            CASE
                WHEN s.user_segment IS NOT NULL
                 AND s.user_segment NOT IN ('startup', 'individual', 'smb', 'enterprise')
                THEN 'unsupported_user_segment'
            END
        ) AS invalid_reasons

    FROM {{ ref('stg_events') }} s

),

validation_status AS (

    SELECT
        *,
        ARRAY_SIZE(invalid_reasons) = 0 AS is_valid

    FROM validated

),

governed_variants AS (

    SELECT DISTINCT
        event_id,
        user_id,
        event_ts,
        event_name,
        plan,
        region,
        user_segment,
        feature_name

    FROM validation_status

    WHERE is_valid

),

governed_variant_counts AS (

    SELECT
        event_id,
        COUNT(*) AS governed_variant_count

    FROM governed_variants

    GROUP BY event_id

),

event_id_profile AS (

    SELECT
        event_id,
        governed_variant_count,
        governed_variant_count > 1 AS is_conflicting_event_id

    FROM governed_variant_counts

),

ranked_valid_events AS (

    SELECT
        raw_event_id,
        event_id,

        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY
                ingested_at ASC NULLS LAST,
                raw_event_id ASC
        ) AS survivor_rank,

        FIRST_VALUE(raw_event_id) OVER (
            PARTITION BY event_id
            ORDER BY
                ingested_at ASC NULLS LAST,
                raw_event_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS canonical_raw_event_id,

        FIRST_VALUE(unmapped_payload) OVER (
            PARTITION BY event_id
            ORDER BY
                ingested_at ASC NULLS LAST,
                raw_event_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS canonical_unmapped_payload

    FROM validation_status

    WHERE is_valid

),

classified AS (

    SELECT
        v.raw_event_id,
        v.ingestion_audit_id,
        v.batch_id,
        v.source_bucket,
        v.source_object_key,
        v.source_version_id,
        v.source_sha256,
        v.source_row_number,

        v.event_id,
        v.user_id,
        v.event_ts_raw,
        v.event_ts,
        v.event_name,

        v.plan,
        v.region,
        v.user_segment,

        v.properties,
        v.feature_name,

        v.has_plan_key,
        v.has_region_key,
        v.has_user_segment_key,
        v.has_explicit_timezone_offset,

        v.payload,
        v.ingested_at,

        v.invalid_reasons,
        v.is_valid,

        CASE
            WHEN NOT v.is_valid
                THEN 'INVALID'

            WHEN COALESCE(p.is_conflicting_event_id, FALSE)
                THEN 'CONFLICTING_EVENT_ID'

            WHEN r.survivor_rank = 1
                THEN 'VALID_UNIQUE'

            ELSE 'BUSINESS_DUPLICATE'

        END AS classification_status,

        CASE
            WHEN v.is_valid
             AND NOT COALESCE(p.is_conflicting_event_id, FALSE)
            THEN r.canonical_raw_event_id

            ELSE NULL
        END AS canonical_raw_event_id,

        CASE
            WHEN v.is_valid
             AND NOT COALESCE(p.is_conflicting_event_id, FALSE)
             AND r.survivor_rank > 1
             AND v.unmapped_payload
                    IS DISTINCT FROM r.canonical_unmapped_payload
            THEN TRUE

            ELSE FALSE
        END AS has_unmapped_payload_difference,

        CASE
            WHEN NOT v.is_valid
                THEN ARRAY_TO_STRING(v.invalid_reasons, ', ')

            WHEN COALESCE(p.is_conflicting_event_id, FALSE)
                THEN 'multiple_distinct_governed_payloads_for_event_id'

            WHEN r.survivor_rank = 1
                THEN 'canonical_valid_event'

            ELSE 'duplicate_of_canonical_event'

        END AS classification_reason

    FROM validation_status v

    LEFT JOIN event_id_profile p
        ON v.event_id = p.event_id

    LEFT JOIN ranked_valid_events r
        ON v.raw_event_id = r.raw_event_id

)

SELECT *
FROM classified