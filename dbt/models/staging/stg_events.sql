{{ config(materialized='table') }}


WITH raw_source AS (

    SELECT

        raw_event_id,
        ingestion_audit_id,
        batch_id,

        source_bucket,
        source_object_key,
        source_version_id,
        source_sha256,
        source_row_number,

        payload,
        ingested_at

    FROM {{ source('raw', 'raw_events') }}

),


extracted AS (

    SELECT

        -- Source record identity
        raw_event_id,
        ingestion_audit_id,
        batch_id,

        -- Source file traceability
        source_bucket,
        source_object_key,
        source_version_id,
        source_sha256,
        source_row_number,

        -- Business event attributes
        {{ json_field('payload', ['event_id']) }}
            AS event_id,

        {{ json_field('payload', ['user_id']) }}
            AS user_id,

        {{ json_field('payload', ['event_ts']) }}
            AS event_ts_raw,

        {{ json_field('payload', ['event_name']) }}
            AS event_name,

        -- Complete user state snapshot
        {{ json_field('payload', ['plan']) }}
            AS plan,

        {{ json_field('payload', ['region']) }}
            AS region,

        {{ json_field('payload', ['user_segment']) }}
            AS user_segment,

        -- Event properties
        {{ json_field('payload', ['properties'], 'variant') }}
            AS properties,

        {{ json_field(
            'payload',
            ['properties', 'feature_name']
        ) }}
            AS feature_name,

        -- Required state-key presence indicators
        COALESCE(
            IS_OBJECT(payload)
            AND ARRAY_CONTAINS('plan'::VARIANT, OBJECT_KEYS(AS_OBJECT(payload))),
            FALSE
        ) AS has_plan_key,

        COALESCE(
            IS_OBJECT(payload)
            AND ARRAY_CONTAINS('region'::VARIANT, OBJECT_KEYS(AS_OBJECT(payload))),
            FALSE
        ) AS has_region_key,

        COALESCE(
            IS_OBJECT(payload)
            AND ARRAY_CONTAINS('user_segment'::VARIANT, OBJECT_KEYS(AS_OBJECT(payload))),
            FALSE
        ) AS has_user_segment_key,

        -- Required JSON scalar type indicators (blocks numbers/booleans/arrays/objects coerced by ::VARCHAR)
        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'event_id')),
            FALSE
        ) AS is_event_id_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'user_id')),
            FALSE
        ) AS is_user_id_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'event_ts')),
            FALSE
        ) AS is_event_ts_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'event_name')),
            FALSE
        ) AS is_event_name_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'plan')),
            FALSE
        ) AS is_plan_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'region')),
            FALSE
        ) AS is_region_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_VARCHAR(GET(AS_OBJECT(payload), 'user_segment')),
            FALSE
        ) AS is_user_segment_string,

        COALESCE(
            IS_OBJECT(payload)
            AND IS_OBJECT(GET(AS_OBJECT(payload), 'properties'))
            AND (
                NOT ARRAY_CONTAINS(
                    'feature_name'::VARIANT,
                    OBJECT_KEYS(AS_OBJECT(GET(AS_OBJECT(payload), 'properties')))
                )
                OR IS_VARCHAR(
                    GET(AS_OBJECT(GET(AS_OBJECT(payload), 'properties')), 'feature_name')
                )
            ),
            FALSE
        ) AS is_feature_name_valid_type,

        -- Preserve the original source payload
        payload,

        -- Original ingestion timestamp
        ingested_at

    FROM raw_source

)


SELECT

    e.*,

    -- Source timestamp contract indicator
    COALESCE(
        REGEXP_LIKE(
            NULLIF(TRIM(e.event_ts_raw), ''),
            '.*([Zz]|[+-][0-9]{2}:[0-9]{2})'
        ),
        FALSE
    ) AS has_explicit_timezone_offset,

    -- Safely parsed business timestamp
    {{ safe_ts('e.event_ts_raw') }}
        AS event_ts

FROM extracted e