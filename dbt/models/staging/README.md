# Staging Layer — `stg_events`

## 1. Purpose

`stg_events.sql` is the first dbt transformation over the Snowflake raw event table. Its job is to turn the semi-structured `PAYLOAD` VARIANT column into a predictable, queryable row shape while retaining the original payload and the metadata needed to trace every row back to its source file.

The model deliberately separates **extraction** from **classification**:

- It reads every row exposed by `RAW.RAW_EVENTS`.
- It extracts governed event attributes from the JSON payload.
- It retains the original payload and ingestion/file lineage.
- It creates boolean indicators for required-key presence, JSON scalar types, and explicit timestamp time-zone offsets.
- It safely parses the business timestamp into `TIMESTAMP_TZ` when the input has an explicit offset and can be parsed.
- It does **not** filter invalid rows, deduplicate events, apply business allow-lists, or decide whether an event is valid. Those decisions belong to downstream Intermediate models.

In other words, this model makes raw data easier and safer to inspect without losing the evidence required by downstream data-quality rules.

## 2. Model configuration and grain

```sql
{{ config(materialized='table') }}
```

The model is materialized as a dbt **table**. A successful dbt run builds or replaces the relation according to the project's materialization behavior.

The SQL does not explicitly set `schema=`. The final schema therefore depends on the active dbt target and any model/path-level configuration in `dbt_project.yml`, together with the project's `generate_schema_name` macro.

**Intended grain:** one staging row for each source row read from `{{ source('raw', 'raw_events') }}`. The SQL contains no `DISTINCT`, aggregation, or row filter, so it does not intentionally collapse or remove source records. Uniqueness of `RAW_EVENT_ID` is a source/infrastructure contract; this model does not enforce it.

## 3. High-level data flow

```mermaid
flowchart TD
    A[Snowflake source: RAW.RAW_EVENTS] --> B[raw_source CTE\nSelect lineage + PAYLOAD]
    B --> C[extracted CTE\nExtract JSON attributes]
    C --> D[Final SELECT\nTimezone indicator + safe timestamp]
    D --> E[STG_EVENTS table]
    E --> F[Intermediate: int_event_classification]
    F --> G[Silver: valid_events]
    F --> H[Silver: duplicate_events]
    F --> I[Silver: error_events]
```

The `int_event_classification` and Silver models are downstream consumers in the wider project. `stg_events` itself only prepares the fields and indicators they need.

## 4. SQL structure: CTE by CTE

### 4.1 `raw_source`

The first CTE reads from the declared dbt source:

```sql
FROM {{ source('raw', 'raw_events') }}
```

It selects three groups of information:

| Group | Columns | Why retained |
|---|---|---|
| Raw-row identity | `raw_event_id`, `ingestion_audit_id`, `batch_id` | Identifies the ingested row and the ingestion batch/audit record |
| File-level lineage | `source_bucket`, `source_object_key`, `source_version_id`, `source_sha256`, `source_row_number` | Traces the row to the exact S3 object/version, checksum, and source line |
| Original data and timing | `payload`, `ingested_at` | Preserves the original semi-structured event and the time it entered the raw table |

This means a downstream quality issue can be traced beyond a business event ID to the actual source object and row number.

### 4.2 `extracted`

The second CTE projects business attributes out of `PAYLOAD` using the project's `json_field` macro.

#### Extracted event attributes

| Output column | JSON path | Macro output intent |
|---|---|---|
| `event_id` | `event_id` | Text (`VARCHAR`) |
| `user_id` | `user_id` | Text (`VARCHAR`) |
| `event_ts_raw` | `event_ts` | Original timestamp text (`VARCHAR`) |
| `event_name` | `event_name` | Text (`VARCHAR`) |
| `plan` | `plan` | Text (`VARCHAR`) |
| `region` | `region` | Text (`VARCHAR`) |
| `user_segment` | `user_segment` | Text (`VARCHAR`) |
| `properties` | `properties` | Retained as `VARIANT` |
| `feature_name` | `properties.feature_name` | Text (`VARCHAR`) |

The `json_field` macro uses Snowflake `GET()` calls to traverse the requested JSON path. Its default output type is text, so most scalar fields are cast to `VARCHAR`. The `properties` extraction explicitly requests `variant`, preserving the JSON object/value rather than flattening it into a string.

For example, the nested feature extraction is conceptually compiled to:

```sql
GET(GET(payload, 'properties'), 'feature_name')::VARCHAR
```

The model also retains `payload` unchanged. Extracted columns are convenient governed projections; they do not replace the original source record.

#### Required state-key presence indicators

The model creates:

- `has_plan_key`
- `has_region_key`
- `has_user_segment_key`

Each expression checks that `PAYLOAD` is an object and that the corresponding key is present in `OBJECT_KEYS()`.

These flags answer **whether the key exists**, not whether its value is populated or has the expected type.

Examples:

| JSON payload fragment | `has_plan_key` | Why |
|---|---:|---|
| `{"plan":"premium"}` | `TRUE` | Key exists |
| `{"plan":null}` | `TRUE` | Key exists even though its value is NULL |
| `{}` | `FALSE` | Key is absent |
| `null` or a non-object root | `FALSE` | The root is not a JSON object |

This distinction is important for state snapshots. An explicitly supplied NULL and an omitted state key are not necessarily the same producer behavior. The downstream classification model can use the presence flags to tell them apart.

#### JSON scalar-type indicators

The model emits these indicators:

- `is_event_id_string`
- `is_user_id_string`
- `is_event_ts_string`
- `is_event_name_string`
- `is_plan_string`
- `is_region_string`
- `is_user_segment_string`
- `is_feature_name_valid_type`

For the first seven, the SQL verifies that the payload root is an object and that the relevant JSON value satisfies Snowflake `IS_VARCHAR()`.

This is intentional: extracting a value and casting it to `VARCHAR` can make a non-string JSON scalar look like text. The separate flag preserves whether the original JSON value was actually a string before that cast.

`is_feature_name_valid_type` has a more specific condition. It is TRUE only when:

1. `PAYLOAD` is an object;
2. `properties` is an object; and
3. either `feature_name` is absent from `properties`, or its value is a JSON string.

If `properties` is missing, NULL, or not an object, this flag is FALSE. If `properties` is an object and `feature_name` is absent, the flag is TRUE; the downstream model separately checks whether a feature event has a usable feature name.

All these indicators are wrapped in `COALESCE(..., FALSE)`. An unknown SQL result therefore becomes an explicit FALSE instead of remaining NULL.

### 4.3 Final SELECT

The final projection keeps every column from `extracted` and adds two timestamp-related outputs.

#### `has_explicit_timezone_offset`

```sql
REGEXP_LIKE(
    NULLIF(TRIM(e.event_ts_raw), ''),
    '.*([Zz]|[+-][0-9]{2}:[0-9]{2})'
)
```

This checks whether the nonblank raw timestamp text ends with one of the supported explicit offset forms:

- `Z` or `z` (UTC marker)
- `+HH:MM`
- `-HH:MM`

The result is wrapped in `COALESCE(..., FALSE)`.

This is a **format/contract indicator**, not proof that the entire timestamp is parseable. For example, a malformed timestamp string that happens to end with `Z` can have `has_explicit_timezone_offset = TRUE` while parsing still fails.

#### `event_ts`

```sql
{{ safe_ts('e.event_ts_raw') }} AS event_ts
```

The `safe_ts` macro dispatches to the adapter-specific implementation. In this project's Snowflake implementation it:

1. casts the input to `VARCHAR` and trims surrounding whitespace;
2. rejects NULL/blank values;
3. requires an explicit `Z`, `+HH:MM`, or `-HH:MM` suffix;
4. calls `TRY_TO_TIMESTAMP_TZ()`; and
5. returns `NULL::TIMESTAMP_TZ` when the guard fails or parsing cannot produce a timestamp.

The staging model therefore retains both the original text (`event_ts_raw`) and the safely parsed timezone-aware timestamp (`event_ts`). The additional `has_explicit_timezone_offset` flag gives downstream logic a separate way to identify missing-offset input.

## 5. Output columns

The output is the full `extracted` projection plus `has_explicit_timezone_offset` and `event_ts`.

| Column | Description |
|---|---|
| `raw_event_id` | Raw-table row identity |
| `ingestion_audit_id` | Ingestion audit record identifier |
| `batch_id` | Producer batch identifier |
| `source_bucket` | S3 bucket containing the source object |
| `source_object_key` | S3 key of the source object |
| `source_version_id` | S3 object version when supplied/available |
| `source_sha256` | Source file checksum recorded during ingestion |
| `source_row_number` | Source line/row number associated with this raw record |
| `event_id` | Extracted business event identifier |
| `user_id` | Extracted user identifier |
| `event_ts_raw` | Original event timestamp string from the payload |
| `event_name` | Extracted event type/name |
| `plan` | User plan value from the event snapshot |
| `region` | User region value from the event snapshot |
| `user_segment` | User segment value from the event snapshot |
| `properties` | Original nested `properties` value retained as VARIANT |
| `feature_name` | Extracted nested feature name |
| `has_plan_key` | Whether the top-level `plan` key exists in the payload object |
| `has_region_key` | Whether the top-level `region` key exists in the payload object |
| `has_user_segment_key` | Whether the top-level `user_segment` key exists in the payload object |
| `is_event_id_string` | Whether the original JSON `event_id` value is a string |
| `is_user_id_string` | Whether the original JSON `user_id` value is a string |
| `is_event_ts_string` | Whether the original JSON `event_ts` value is a string |
| `is_event_name_string` | Whether the original JSON `event_name` value is a string |
| `is_plan_string` | Whether the original JSON `plan` value is a string |
| `is_region_string` | Whether the original JSON `region` value is a string |
| `is_user_segment_string` | Whether the original JSON `user_segment` value is a string |
| `is_feature_name_valid_type` | Whether the `properties` object satisfies the feature-name type condition described above |
| `payload` | Complete original raw event payload |
| `ingested_at` | Raw ingestion timestamp |
| `has_explicit_timezone_offset` | Whether `event_ts_raw` has a supported explicit timezone suffix |
| `event_ts` | Safely parsed timezone-aware event timestamp, or NULL |

## 6. Example: how one payload is represented

Input payload (simplified):

```json
{
  "event_id": "evt-1001",
  "user_id": "user-42",
  "event_ts": "2026-12-01T10:15:30Z",
  "event_name": "feature_used",
  "plan": "premium",
  "region": "IN-AP",
  "user_segment": "smb",
  "properties": {
    "feature_name": "export_report",
    "source": "web"
  }
}
```

Important staging results:

| Output | Example result |
|---|---|
| `event_id` | `evt-1001` |
| `user_id` | `user-42` |
| `event_ts_raw` | `2026-12-01T10:15:30Z` |
| `event_ts` | Parsed `TIMESTAMP_TZ` value |
| `has_explicit_timezone_offset` | `TRUE` |
| `has_plan_key` | `TRUE` |
| `has_region_key` | `TRUE` |
| `has_user_segment_key` | `TRUE` |
| `is_event_id_string` | `TRUE` |
| `is_feature_name_valid_type` | `TRUE` |
| `feature_name` | `export_report` |
| `properties` | Original nested VARIANT object |

The staging model does not decide whether `premium`, `IN-AP`, `smb`, or `feature_used` belongs to the approved business domain. It only extracts these values and exposes the type/presence evidence. The Intermediate classification model applies the governed validation rules.

## 7. Relationship with the project macros

### `json_field`

Used for all payload path extraction in this model. It builds nested Snowflake `GET()` expressions and, by default, casts the result to `VARCHAR`. The `properties` field explicitly uses `output_type='variant'` to preserve its semi-structured type.

### `safe_ts`

Used to parse `event_ts_raw` safely. The Snowflake dispatch requires an explicit timezone suffix before calling `TRY_TO_TIMESTAMP_TZ()`. Invalid, blank, or timezone-naive values become NULL rather than causing the staging query to fail.

These macros centralize repeated SQL behavior. The staging model remains responsible for choosing which payload attributes to extract and which quality indicators to expose.

## 8. Downstream use

The project's Intermediate event-classification model consumes `stg_events` and uses the extracted values and indicators to apply the event contract. The indicators are particularly important for rules such as:

- missing or blank event/user identifiers;
- missing or unparseable timestamps;
- timestamps without an explicit timezone offset;
- missing required state keys;
- JSON values with incorrect scalar types;
- missing/unusable feature names for `feature_used` events; and
- unsupported event, plan, region, or user-segment values.

The result of classification is then separated into Silver models such as valid events, business duplicates, and error/conflicting events. This separation keeps the staging model focused on faithful extraction and the Intermediate layer focused on decisions.

## 9. What this model does not do

The attached SQL does not:

- filter out malformed or invalid source rows;
- remove blank rows or duplicate business event IDs;
- decide the canonical event when several raw rows share an `event_id`;
- enforce event-name, plan, region, or user-segment allow-lists;
- enforce that `feature_name` is populated for a feature event;
- create a UTC date column;
- join to user dimensions or derive a user surrogate key;
- write data back to `RAW.RAW_EVENTS`; or
- modify Snowflake database objects with DDL.

Those responsibilities are handled elsewhere in the pipeline or are not part of the attached model.

## 10. Data-quality and behavior notes

### Key presence is different from value validity

`has_plan_key = TRUE` does not mean `plan` is non-NULL or a supported string. For example, `{"plan": null}` has the key but fails `is_plan_string`. Downstream rules can therefore distinguish omission from an explicitly supplied but invalid value.

### String extraction can hide the original JSON type without the flags

`json_field` casts default outputs to `VARCHAR`. The `is_*_string` indicators preserve the original JSON type check so a number, boolean, array, or object is not silently treated as an acceptable string merely because the extraction expression can cast it.

### Timestamp offset and timestamp parsing are separate checks

`has_explicit_timezone_offset` describes the suffix shape. `event_ts` describes whether the safe parser could create a timezone-aware timestamp. Downstream consumers should use both when classifying timestamp quality.

### `properties` shape matters for `is_feature_name_valid_type`

The current expression requires `properties` itself to be a JSON object. A missing or non-object `properties` value produces FALSE for this indicator. When `properties` is an object, a missing `feature_name` key does not make the type indicator FALSE; the downstream missing/unusable check handles the absence of a usable feature name.

### The original payload remains available

Keeping `payload` alongside extracted columns supports audit investigations, future attribute extraction, and comparisons between the governed projection and the original record.

## 11. Suggested dbt tests

The attached SQL file does not define tests. The following are **recommendations**, not claims that tests are already configured:

- `not_null` on `raw_event_id`;
- uniqueness on `raw_event_id`, if this is guaranteed by the RAW table contract;
- `not_null` on `ingestion_audit_id`, `batch_id`, and source lineage fields if required by the ingestion contract;
- accepted values (`true`/`false`) or not-null assertions for the boolean quality indicators;
- a consistency test that `event_ts` is NULL when `has_explicit_timezone_offset` is FALSE;
- a test that non-NULL `event_ts` values have timezone-aware semantics; and
- row-count reconciliation between the raw source and staging relation for the same build/snapshot boundary.

Do not add `not_null` to `event_id`, `user_id`, `event_ts`, or `feature_name` at the staging layer unless the intention is to fail the model build. This model is designed to expose potentially bad records for downstream classification rather than discard them.

## 12. Running and inspecting the model

From the dbt project directory:

```bash
# Compile the staging model and inspect the generated SQL
dbt compile --select stg_events

# Build only this model (and any required parents if selected with +)
dbt run --select stg_events

# Build the model and its upstream dependencies
dbt run --select +stg_events

# Build this model and its downstream dependents
dbt run --select stg_events+
```

Useful Snowflake checks after a successful run:

```sql
-- Inspect recently ingested staging rows
SELECT
    raw_event_id,
    batch_id,
    source_object_key,
    source_row_number,
    event_id,
    user_id,
    event_ts_raw,
    event_ts,
    has_explicit_timezone_offset
FROM <target_schema>.STG_EVENTS
ORDER BY ingested_at DESC
LIMIT 100;

-- Review payload type and state-key indicators
SELECT
    has_plan_key,
    is_plan_string,
    has_region_key,
    is_region_string,
    has_user_segment_key,
    is_user_segment_string,
    COUNT(*) AS row_count
FROM <target_schema>.STG_EVENTS
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY row_count DESC;

-- Find timestamp values that were not safely parsed
SELECT
    event_ts_raw,
    has_explicit_timezone_offset,
    COUNT(*) AS row_count
FROM <target_schema>.STG_EVENTS
WHERE event_ts IS NULL
GROUP BY 1, 2
ORDER BY row_count DESC;
```

Replace `<target_schema>` with the schema selected by your active dbt target and model configuration.

## 13. Operational troubleshooting

| Symptom | Likely area to inspect |
|---|---|
| Source relation not found | dbt `sources` YAML, source database/schema, and privileges |
| `json_field` compilation/dispatch error | Macro availability, macro name, adapter dispatch configuration, and dbt compilation output |
| `safe_ts` compilation/dispatch error | Snowflake adapter dispatch implementation and installed dbt adapter |
| `event_ts` is NULL | Check whether `event_ts_raw` is blank, has an explicit supported offset, and is parseable by `TRY_TO_TIMESTAMP_TZ()` |
| `is_*_string` is FALSE | Inspect the original JSON type in `payload`; the extracted VARCHAR alone may hide that type |
| `has_*_key` is FALSE | Check whether the key is absent or the payload root is not an object |
| `is_feature_name_valid_type` is FALSE | Check whether `properties` exists as an object and whether a present `feature_name` is a string |
| Staging row count differs from RAW | Check source selection, target relation, dbt build timing, and whether the comparison uses the same source snapshot |

## 14. Summary

`stg_events` is a **loss-preserving, contract-aware extraction layer**. It converts selected fields from the raw semi-structured payload into query-friendly columns, keeps source lineage and the original payload, and publishes explicit indicators for downstream data-quality decisions. By avoiding filtering and business classification at this stage, it allows later models to distinguish missing data, incorrect JSON types, timestamp-contract failures, and business-rule violations without losing the original source evidence.
