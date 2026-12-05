
{{ config(schema = 'silver', materialized='table') }}

SELECT *
FROM {{ ref('int_event_classification') }}
WHERE classification_status = 'BUSINESS_DUPLICATE'