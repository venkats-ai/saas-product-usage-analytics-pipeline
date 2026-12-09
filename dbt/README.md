# SaaS Product Usage Analytics — dbt Transformation Layer

This dbt project transforms raw semi-structured Snowflake event data (`RAW.RAW_EVENTS`) into governed event classifications, batch-level reconciliation controls, historical user dimensions (SCD Type 2), enriched event facts, and product analytics metrics.

- **Warehouse / Adapter:** Snowflake (`dbt-snowflake`)
- **Inventory:** 1 source (`raw.raw_events`), 13 table-materialized models across 5 layers, 3 custom macros
- **Pipeline Integration:** Executed by Airflow Stage **A3** (`dbt build`) under a least-privilege dbt role (`SAAS_DBT_TRANSFORMER`), then verified globally by Airflow Stage **A4** via `intermediate.int_batch_reconciliation`.

---

## Contents

- [1. Architecture & End-to-End Lineage](#1-architecture--end-to-end-lineage)
- [2. Model Inventory at a Glance](#2-model-inventory-at-a-glance)
- [3. Project Macros (`macros/`)](#3-project-macros-macros)
  - [3.1 `generate_schema_name`](#31-generate_schema_name)
  - [3.2 `json_field`](#32-json_field)
  - [3.3 `safe_ts`](#33-safe_ts)
- [4. Layer-by-Layer Model Reference](#4-layer-by-layer-model-reference)
  - [4.1 Staging (`models/staging/`)](#41-staging-modelsstaging)
  - [4.2 Intermediate (`models/intermediate/`)](#42-intermediate-modelsintermediate)
  - [4.3 Silver (`models/silver/`)](#43-silver-modelssilver)
  - [4.4 Gold (`models/gold/`)](#44-gold-modelsgold)
  - [4.5 Metrics (`models/metrics/`)](#45-metrics-modelsmetrics)
- [5. Configuration, RBAC & Execution](#5-configuration-rbac--execution)
- [6. Verification Queries & Recommended Tests](#6-verification-queries--recommended-tests)
- [7. Troubleshooting & Maintenance Notes](#7-troubleshooting--maintenance-notes)

---

## 1. Architecture & End-to-End Lineage

```mermaid
flowchart TD
    RAW[(Source: RAW.RAW_EVENTS)] --> STG[Staging: stg_events]
    RAW --> RECON[Intermediate: int_batch_reconciliation]

    STG --> CLASS[Intermediate: int_event_classification]
    CLASS --> RECON
    RECON -.->|Global Bronze-to-dbt gate| A4[Airflow Stage A4 Reconciliation]

    CLASS -->|VALID_UNIQUE| VALID[Silver: valid_events]
    CLASS -->|BUSINESS_DUPLICATE| DUP[Silver: duplicate_events]
    CLASS -->|INVALID / CONFLICTING_EVENT_ID| ERR[Silver: error_events]

    VALID --> AMB[Intermediate: int_user_state_ambiguities]
    VALID --> CHG[Intermediate: int_user_state_changes]
    AMB --> CHG

    CHG --> DIM[Gold: dim_users_scd]
    AMB --> DIM

    VALID --> FCT[Gold: fct_events]
    DIM --> FCT
    CHG --> FCT
    AMB --> FCT

    FCT --> M1[Metrics: fct_daily_metrics]
    FCT --> M2[Metrics: agg_user_activity]
    FCT --> M3[Metrics: fct_feature_usage_daily]
```

### Design Principles

1. **Separation of extraction and judgment:** Staging extracts JSON attributes and emits raw type/presence/timezone flags without filtering or deduplicating rows.
2. **Lossless classification:** Invalid rows, duplicates, and conflicting `event_id` groups are never silently dropped; every raw record receives exactly one classification and is routed to a queryable Silver table.
3. **Explicit ambiguity handling:** When a user has competing `(plan, region, user_segment)` tuples at the same timestamp, the pipeline preserves the conflict and withholds `user_sk` during the ambiguity window instead of guessing.
4. **Full-table materialization:** All 13 models are configured as `materialized='table'` (no incremental watermarks or merge logic).

---

## 2. Model Inventory at a Glance

| Layer | Model | Configured Schema | Materialization | Grain | Primary Responsibility |
|---|---|---|---|---|---|
| **Staging** | `stg_events` | Via `dbt_project.yml` / target | Table | 1 row per `RAW.RAW_EVENTS` row | Extract JSON attributes, keep lineage/payload, emit type/key/timezone indicators |
| **Intermediate** | `int_event_classification` | `intermediate` | Table | 1 row per staged/raw event | Validate contract, detect governed `event_id` conflicts, rank canonical survivors |
| **Intermediate** | `int_batch_reconciliation` | `intermediate` | Table | 1 row per `batch_id` | Verify 1:1 recognized classification coverage for every Bronze record |
| **Intermediate** | `int_user_state_ambiguities` | `intermediate` | Table | 1 row per ambiguous `(user_id, event_ts)` | Record competing `(plan, region, user_segment)` tuples at identical timestamps |
| **Intermediate** | `int_user_state_changes` | `intermediate` | Table | 1 row per unambiguous `(user_id, event_ts)` | Build ordered user-state timeline and flag changes and post-ambiguity transitions |
| **Silver** | `valid_events` | `silver` | Table | 1 row per canonical valid event | Publish `VALID_UNIQUE` rows for downstream analytics and user-state models |
| **Silver** | `duplicate_events` | `silver` | Table | 1 row per business duplicate | Publish `BUSINESS_DUPLICATE` rows with canonical linkage for monitoring |
| **Silver** | `error_events` | `silver` | Table | 1 row per invalid/conflicting event | Publish `INVALID` and `CONFLICTING_EVENT_ID` rows for remediation |
| **Gold** | `dim_users_scd` | `gold` | Table | 1 row per user-state version | Effective-dated SCD Type 2 user dimension with deterministic `user_sk` |
| **Gold** | `fct_events` | `gold` | Table | 1 row per valid event (`event_id`) | Enrich valid events with point-in-time `user_sk`, `event_date_utc`, and ambiguity status |
| **Metrics** | `fct_daily_metrics` | `metrics` | Table | 1 row per active `event_date_utc` | Daily Active Users (`dau`), total event rows, and first-observed new users |
| **Metrics** | `agg_user_activity` | `metrics` | Table | 1 row per `user_id` | Lifetime-to-date user activity summary (first/last seen, active days, unique features) |
| **Metrics** | `fct_feature_usage_daily` | `metrics` | Table | 1 row per `(metric_date_utc, feature_name)` | Daily feature usage volume and distinct users (excluding blank feature names) |

---

## 3. Project Macros (`macros/`)

| Macro | Signature | Dispatch | Output |
|---|---|---|---|
| `generate_schema_name` | `generate_schema_name(custom_schema_name, node)` | None (dbt hook) | Schema name string |
| `json_field` | `json_field(expression, path, output_type='text')` | `snowflake__json_field` | `VARCHAR` (default) or `VARIANT` SQL expression |
| `safe_ts` | `safe_ts(expression)` | `snowflake__safe_ts` | `TIMESTAMP_TZ` SQL expression (`NULL::TIMESTAMP_TZ` on failure) |

> **Adapter dispatch boundary:** Models must always call the generic wrappers (`safe_ts(...)`, `json_field(...)`), never `snowflake__*` directly. Only Snowflake implementations are supplied; running against another database requires adding adapter-specific macro implementations.

### 3.1 `generate_schema_name`

Overrides dbt's default schema concatenation behavior:

- When `custom_schema_name` is set (non-`None`), returns `custom_schema_name | trim` **directly without prefixing `target.schema`** (e.g., `silver` builds in `SILVER`, not `DEV_SILVER`).
- When `custom_schema_name` is `None`, falls back to `target.schema`.
- Does not inspect `node` and does not execute DDL to create schemas.

### 3.2 `json_field`

Builds nested Snowflake `GET()` expressions for semi-structured `VARIANT` navigation:

- **Single key:** `{{ json_field('payload', 'event_name') }}` compiles to `GET(payload, 'event_name')::VARCHAR`.
- **Nested path:** `{{ json_field('payload', ['properties', 'feature_name']) }}` compiles to `GET(GET(payload, 'properties'), 'feature_name')::VARCHAR`.
- **Output types:**
  - `'text'` *(default)*: appends `::VARCHAR`.
  - `'variant'` (or compatibility alias `'jsonb'`): returns the native Snowflake `VARIANT` without casting.
  - Any other value raises a dbt compiler error.
- **Rules & boundaries:**
  - Requires at least one path segment; empty paths raise a compiler error.
  - Escapes single quotes inside keys by doubling them.
  - **Dotted strings are not split automatically:** `'properties.feature_name'` looks up a single literal key containing a dot. Always pass nested paths as a list (`['properties', 'feature_name']`).
  - Does not support array-index navigation or default/coalesce fallbacks.

### 3.3 `safe_ts`

Defensively converts timestamp-like text into Snowflake `TIMESTAMP_TZ` while enforcing an explicit timezone offset:

1. Casts to `VARCHAR` and trims whitespace: `TRIM((expression)::VARCHAR)`.
2. Rejects `NULL` and empty strings via `NULLIF(..., '') IS NOT NULL`.
3. Requires a timezone marker matching `.*([Zz]|[+-][0-9]{2}:[0-9]{2})` (accepts `Z`, `z`, `+HH:MM`, `-HH:MM`; does **not** accept `+HHMM` or timezone-naive strings).
4. Calls `TRY_TO_TIMESTAMP_TZ(...)` when guards pass; returns `NULL::TIMESTAMP_TZ` when guards or parsing fail.

---

## 4. Layer-by-Layer Model Reference

### 4.1 Staging (`models/staging/`)

#### `stg_events`

- **Source:** `{{ source('raw', 'raw_events') }}`
- **Config:** `materialized='table'` (schema governed by `dbt_project.yml` + `generate_schema_name`).
- **Structure:**
  1. `raw_source` CTE: Preserves row identity (`raw_event_id`, `ingestion_audit_id`, `batch_id`), S3 lineage (`source_bucket`, `source_object_key`, `source_version_id`, `source_sha256`, `source_row_number`), original `payload`, and `ingested_at`.
  2. `extracted` CTE: Uses `json_field` to project `event_id`, `user_id`, `event_ts_raw` (`event_ts`), `event_name`, `plan`, `region`, `user_segment`, `feature_name` (`['properties', 'feature_name']`) as `VARCHAR`, and `properties` as `VARIANT`. Computes boolean quality flags (all wrapped in `COALESCE(..., FALSE)`):
     - **State-key presence (`OBJECT_KEYS` check on object root):** `has_plan_key`, `has_region_key`, `has_user_segment_key`. Distinguishes `{"plan": null}` (`TRUE`) from omitted key `{}` (`FALSE`).
     - **Original JSON scalar type (`IS_VARCHAR` before casting):** `is_event_id_string`, `is_user_id_string`, `is_event_ts_string`, `is_event_name_string`, `is_plan_string`, `is_region_string`, `is_user_segment_string`.
     - **Nested feature type:** `is_feature_name_valid_type` is `TRUE` only when `payload` is an object, `properties` is an object, and `feature_name` is either absent or a JSON string.
  3. Final `SELECT`: Adds `has_explicit_timezone_offset` (regex check for `Z`/`z`/`±HH:MM` suffix) and `event_ts` (`{{ safe_ts('e.event_ts_raw') }}`).
- **Not performed here:** No row filtering, deduplication, allowlist enforcement, UTC date derivation, or surrogate key generation.

---

### 4.2 Intermediate (`models/intermediate/`)

All four models configure `{{ config(schema='intermediate', materialized='table') }}`.

#### `int_event_classification`

- **Input:** `{{ ref('stg_events') }}`
- **Unmapped payload comparison (internal CTE):** Strips governed top-level keys (`event_id`, `user_id`, `event_ts`, `event_name`, `plan`, `region`, `user_segment`, `properties`) and nested `properties.feature_name` from `payload` to compute `unmapped_payload` internally for duplicate comparison (not projected in the final output).
- **Validation checks (`invalid_reasons` via `ARRAY_CONSTRUCT_COMPACT`):** All failing reasons are collected (no short-circuiting); `is_valid` is `ARRAY_SIZE(invalid_reasons) = 0`.
  - **Presence / Usability:** `missing_event_id`, `missing_user_id`, `invalid_or_missing_event_ts`, `missing_explicit_timezone_offset`, `missing_event_name`, `missing_plan_key`, `missing_region_key`, `missing_user_segment_key`, `missing_or_unusable_feature_name` (for `feature_used` events).
  - **JSON Scalar Types:** `event_id_not_string`, `user_id_not_string`, `event_ts_not_string`, `event_name_not_string`, `plan_not_string`, `region_not_string`, `user_segment_not_string`, `feature_name_not_string` (for `feature_used` events).
  - **Governed Allowlists (checked when non-null):**
    - `event_name`: `login`, `feature_used`, `page_view`, `settings_updated`, `logout` (`unsupported_event_name`)
    - `plan`: `free`, `premium`, `enterprise` (`unsupported_plan`)
    - `region`: `IN-KA`, `IN-AP`, `US-NY`, `US-CA`, `GB-LND`, `SG-01` (`unsupported_region`)
    - `user_segment`: `startup`, `individual`, `smb`, `enterprise` (`unsupported_user_segment`)
- **Conflict detection:** Counts distinct governed tuples `(event_id, user_id, event_ts, event_name, plan, region, user_segment, feature_name)` across valid rows per `event_id`. More than 1 distinct tuple sets `is_conflicting_event_id = TRUE`. Non-governed payload differences alone do not trigger a conflict.
- **Canonical survivor selection:** Valid rows are ranked per `event_id` ordered by `ingested_at ASC NULLS LAST, raw_event_id ASC`. Rank `1` is the canonical survivor.
- **Classification precedence & reasons:**

| Priority | Condition | `classification_status` | `classification_reason` | `canonical_raw_event_id` |
|---:|---|---|---|---|
| 1 | `is_valid = FALSE` | `INVALID` | Comma-separated `invalid_reasons` | `NULL` |
| 2 | Valid + multiple governed tuples for `event_id` | `CONFLICTING_EVENT_ID` | `multiple_distinct_governed_payloads_for_event_id` | `NULL` |
| 3 | Valid + non-conflicting + `survivor_rank = 1` | `VALID_UNIQUE` | `canonical_valid_event` | Own `raw_event_id` |
| 4 | Valid + non-conflicting + `survivor_rank > 1` | `BUSINESS_DUPLICATE` | `duplicate_of_canonical_event` | Survivor's `raw_event_id` |

- Also outputs `has_unmapped_payload_difference` (`TRUE` only on a `BUSINESS_DUPLICATE` whose `unmapped_payload` differs from its canonical survivor).

#### `int_batch_reconciliation`

- **Inputs:** `{{ source('raw', 'raw_events') }}` LEFT JOIN `{{ ref('int_event_classification') }}` on `raw_event_id`.
- **Per-batch outputs:** `batch_id`, `raw_record_count`, `valid_unique_count`, `business_duplicate_count`, `invalid_count`, `conflicting_count`, `unclassified_record_count`, `is_reconciled`.
- **Reconciliation criteria:** A raw record is unclassified if its joined classification row count != 1 or its recognized-status count != 1. `is_reconciled` is `TRUE` only when:
  ```sql
  raw_record_count = valid_unique_count + business_duplicate_count + invalid_count + conflicting_count
  AND unclassified_record_count = 0
  ```
- **Pipeline gate:** Airflow Stage A4 queries this table globally across all Bronze batches before marking `OPS.RUN_LOG` as `SUCCEEDED`.

#### `int_user_state_ambiguities`

- **Input:** `{{ ref('valid_events') }}`
- **Logic:** Deduplicates `(user_id, event_ts, plan, region, user_segment)` and keeps only `(user_id, event_ts)` groups where `COUNT(*) > 1` (preserving null-vs-value distinctions).
- **Outputs:**
  - `user_id`, `event_ts`
  - `conflicting_state_tuples`: Deterministic array (ordered by `TO_JSON(state_tuple)`) of JSON objects built with `OBJECT_CONSTRUCT_KEEP_NULL`.
  - `raw_event_ids`: Ordered array of contributing `raw_event_id` values.
  - `ambiguity_reason`: Constant `'multiple_distinct_state_tuples_for_same_user_timestamp'`.

#### `int_user_state_changes`

- **Inputs:** `{{ ref('valid_events') }}`, `{{ ref('int_user_state_ambiguities') }}`
- **Logic:**
  1. Groups `valid_events` by `(user_id, event_ts)` using a `HAVING` clause that retains only groups with exactly one distinct `(plan, region, user_segment)` tuple (checking both `MIN`/`MAX` equality and null/non-null mixes). Ambiguous timestamps are excluded as regular observations.
  2. Unions unambiguous observations (`is_ambiguity_marker = FALSE`) with ambiguity timestamps (`is_ambiguity_marker = TRUE`) into a unified timeline.
  3. Computes `last_ambiguity_ts_before` via windowed `MAX()` over `ORDER BY event_ts ASC, is_ambiguity_marker ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING`.
  4. Removes marker rows and applies `LAG()` per `user_id` ordered by `event_ts` to compare against `previous_event_ts`, `previous_plan`, `previous_region`, and `previous_user_segment` using `IS DISTINCT FROM`.
  5. Sets `has_ambiguity_since_previous = COALESCE(last_ambiguity_ts_before > previous_event_ts, FALSE)`.
- **Transition precedence (`is_state_change` is `TRUE` for priorities 1–3):**

| Priority | Condition | `state_change_type` | `is_state_change` |
|---:|---|---|---|
| 1 | No previous unambiguous observation for user | `INITIAL_STATE` | `TRUE` |
| 2 | Any of `plan`, `region`, or `user_segment` changed (`IS DISTINCT FROM`) | `STATE_CHANGED` | `TRUE` |
| 3 | No field change, but `has_ambiguity_since_previous = TRUE` | `STATE_AFTER_AMBIGUITY` | `TRUE` |
| 4 | None of the above | `STATE_UNCHANGED` | `FALSE` |

---

### 4.3 Silver (`models/silver/`)

All three models configure `{{ config(schema='silver', materialized='table') }}` and execute `SELECT * FROM {{ ref('int_event_classification') }}` with mutually exclusive status filters:

| Model | Filter Predicate | Purpose |
|---|---|---|
| `valid_events` | `classification_status = 'VALID_UNIQUE'` | Canonical clean event stream for Gold facts and Intermediate user-state models |
| `duplicate_events` | `classification_status = 'BUSINESS_DUPLICATE'` | Non-canonical valid duplicates retained for duplicate-rate tracking and canonical linkage |
| `error_events` | `classification_status IN ('INVALID', 'CONFLICTING_EVENT_ID')` | Invalid rows and governed `event_id` conflicts retained for investigation and remediation |

- **Partitioning property:** When all upstream rows hold one of the four recognized statuses, `COUNT(int_event_classification) = COUNT(valid_events) + COUNT(duplicate_events) + COUNT(error_events)`.
- **Reporting caution:** Always group `error_events` by `classification_status` so contract validation failures (`INVALID`) and competing governed payloads (`CONFLICTING_EVENT_ID`) stay distinct.
- **Schema coupling:** Because all three use `SELECT *`, any upstream column change in `int_event_classification` propagates automatically on rebuild.

---

### 4.4 Gold (`models/gold/`)

Both models configure `{{ config(schema='gold', materialized='table') }}`.

#### `dim_users_scd`

- **Inputs:** `{{ ref('int_user_state_changes') }}` (filtered to `is_state_change = TRUE`), `{{ ref('int_user_state_ambiguities') }}`
- **Tracked attributes:** `plan`, `region`, `user_segment`
- **Interval convention:** Half-open `[valid_from, valid_to)` where `valid_from = event_ts` and `valid_to = LEAD(valid_from) OVER (PARTITION BY user_id ORDER BY valid_from)`. The latest version has `valid_to = NULL` and `is_current = TRUE`.
- **Deterministic surrogate key (`user_sk`):**
  ```sql
  MD5(
      TO_JSON(
          ARRAY_CONSTRUCT(
              user_id,
              TO_CHAR(CONVERT_TIMEZONE('UTC', valid_from), 'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"')
          )
      )
  )
  ```
  Normalizing `valid_from` to UTC at microsecond precision (`FF6`) prevents Snowflake session timezone settings from altering `user_sk`.
- **Ambiguity flagging:** `has_ambiguous_gap = TRUE` when at least one `int_user_state_ambiguities` row for the user falls inside `[valid_from, valid_to)` (or `>= valid_from` when `valid_to IS NULL`). Ambiguity marks the window rather than splitting the dimension row.

#### `fct_events`

- **Inputs:** `{{ ref('valid_events') }}`, `{{ ref('dim_users_scd') }}`, `{{ ref('int_user_state_ambiguities') }}`, `{{ ref('int_user_state_changes') }}`
- **Derived date:** `event_date_utc = CAST(CONVERT_TIMEZONE('UTC', e.event_ts) AS DATE)` (retains original `event_ts` and event-level `plan`, `region`, `user_segment` attributes unchanged).
- **Point-in-time SCD join:** Counts non-null `user_sk` matches per `event_id` where `e.event_ts >= d.valid_from AND (e.event_ts < d.valid_to OR d.valid_to IS NULL)`. Only assigns `user_sk` when `dimension_match_count = 1`.
- **Ambiguity windows:** For each ambiguity row `(user_id, ambiguous_from)`, finds `resolved_at = MIN(s.event_ts)` from `int_user_state_changes` where `s.event_ts > a.event_ts` (note: this CTE does not filter `is_state_change = TRUE`). An event is ambiguous if `e.event_ts >= ambiguous_from AND (e.event_ts < resolved_at OR resolved_at IS NULL)`.
- **Attribution rules:**

| Condition | `user_sk` | `user_state_status` |
|---|---|---|
| Event falls inside an ambiguity window | `NULL` | `AMBIGUOUS` |
| Not ambiguous + exactly 1 SCD version match | Matched `user_sk` | `KNOWN` |
| Not ambiguous + 0 SCD version matches | `NULL` | `KNOWN` |
| Not ambiguous + >1 SCD version matches | `NULL` | `KNOWN` |

> **Important semantic nuance:** In the current SQL, `KNOWN` means "not inside an ambiguity window"—it does not guarantee a non-null `user_sk`. Monitor `COUNT_IF(user_state_status = 'KNOWN' AND user_sk IS NULL)` to catch missing or overlapping SCD intervals.

---

### 4.5 Metrics (`models/metrics/`)

All three models configure `{{ config(schema='metrics', materialized='table') }}` and read directly from `{{ ref('fct_events') }}` as independent siblings.

| Model | Columns | Key Definitions & Boundaries |
|---|---|---|
| **`fct_daily_metrics`** | `metric_date_utc`, `dau`, `total_events_count`, `new_users_count` | `dau = COUNT(DISTINCT user_id)`; `total_events_count = COUNT(*)` (row count, not `COUNT(DISTINCT event_id)`); `new_users_count` counts users on their earliest observed `event_date_utc` in `fct_events` (not account signup date). No date spine—zero-activity dates are omitted. |
| **`agg_user_activity`** | `user_id`, `first_seen_date_utc`, `last_seen_date_utc`, `total_events_count`, `active_days_count`, `unique_features_used_count` | Lifetime-to-date summary over all rows in `fct_events`. `unique_features_used_count = COUNT(DISTINCT NULLIF(TRIM(feature_name), ''))` (ignores NULL/blank, preserves case). Does not filter NULL `user_id`. |
| **`fct_feature_usage_daily`** | `metric_date_utc`, `feature_name`, `usage_count`, `unique_users_count` | Filters `WHERE NULLIF(TRIM(feature_name), '') IS NOT NULL`, groups by `(event_date_utc, TRIM(feature_name))`. `usage_count = COUNT(*)`; `unique_users_count = COUNT(DISTINCT user_id)`. Preserves case; no feature allowlist or date spine. |

**Cross-model interpretation rules:**
- `SUM(fct_feature_usage_daily.usage_count)` will typically be **less than** `fct_daily_metrics.total_events_count` because non-feature events (blank/null `feature_name`) are excluded from feature usage.
- `SUM(fct_feature_usage_daily.unique_users_count)` can **exceed** `fct_daily_metrics.dau` because one user can use multiple features on the same UTC date.

---

## 5. Configuration, RBAC & Execution

### Required Environment Variables (`profiles.yml`)

`dbt/profiles.yml` authenticates using dedicated least-privilege credentials—never `ACCOUNTADMIN` (`SNOW_USER` / `SNOW_PASSWORD` / `SNOW_ROLE`):

| Variable | Purpose |
|---|---|
| `SNOW_ACCOUNT` | Snowflake account identifier |
| `SNOW_WAREHOUSE` | Compute warehouse |
| `SNOW_DATABASE` | Target database (e.g., `SAAS_ANALYTICS`) |
| `SNOW_DBT_USER` | Dedicated dbt service user (e.g., `SAAS_DBT_TRANSFORMER`) |
| `SNOW_DBT_PASSWORD` | Password for the dbt service user |
| `SNOW_DBT_ROLE` | Dedicated dbt role with read-only access on `RAW`/`OPS` and write/DDL access on `STAGING`, `INTERMEDIATE`, `SILVER`, `GOLD`, `METRICS` |

### Running Locally (PowerShell)

Export your non-admin `.env` file into the current shell session before running dbt CLI commands from `dbt/`:

```powershell
Get-Content .env | Where-Object { $_ -match '^\s*[^#=\s]+=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim().Trim('"').Trim("'"), 'Process')
}

cd dbt
dbt debug
```

### Common dbt Commands

```bash
# Build all 13 models and any configured tests
dbt build

# Inspect compiled SQL for a specific model or macro output
dbt compile --select stg_events

# Run by layer
dbt run --select stg_events
dbt run --select path:models/intermediate
dbt run --select path:models/silver
dbt run --select dim_users_scd fct_events
dbt run --select path:models/metrics

# Run a model with all upstream (+) or downstream dependencies
dbt build --select +fct_events
dbt run --select stg_events+
```

### Airflow Execution Context

- **Stage A3 (`a3_run_dbt_build`):** Invokes `/home/airflow/dbt-venv/bin/dbt build` against `/opt/airflow/dbt` with per-run `--target-path` and `--log-path` directories under `/tmp` and a bounded subprocess timeout (`DBT_SUBPROCESS_TIMEOUT_SECONDS < DBT_TASK_TIMEOUT_SECONDS`).
- **Stage A4 (`a4_reconcile_and_mark_success`):** Runs under the orchestrator role (`SNOW_ORCHESTRATOR_ROLE`), which requires `USAGE` on `INTERMEDIATE` and `SELECT` on `INTERMEDIATE.INT_BATCH_RECONCILIATION` to validate every Bronze batch globally.

---

## 6. Verification Queries & Recommended Tests

### Post-Build Snowflake Checks

```sql
-- 1. Verify Silver partition matches int_event_classification
SELECT 'int_event_classification' AS relation_name, COUNT(*) AS row_count
FROM SAAS_ANALYTICS.INTERMEDIATE.INT_EVENT_CLASSIFICATION
UNION ALL
SELECT 'valid_events', COUNT(*) FROM SAAS_ANALYTICS.SILVER.VALID_EVENTS
UNION ALL
SELECT 'duplicate_events', COUNT(*) FROM SAAS_ANALYTICS.SILVER.DUPLICATE_EVENTS
UNION ALL
SELECT 'error_events', COUNT(*) FROM SAAS_ANALYTICS.SILVER.ERROR_EVENTS;

-- 2. Verify global batch reconciliation (must return 0 rows)
SELECT *
FROM SAAS_ANALYTICS.INTERMEDIATE.INT_BATCH_RECONCILIATION
WHERE is_reconciled = FALSE OR unclassified_record_count <> 0;

-- 3. Audit Gold attribution gaps (KNOWN events missing user_sk)
SELECT
    user_state_status,
    COUNT(*) AS event_count,
    COUNT(user_sk) AS with_user_sk,
    COUNT_IF(user_sk IS NULL) AS without_user_sk
FROM SAAS_ANALYTICS.GOLD.FCT_EVENTS
GROUP BY user_state_status;
```

### Recommended dbt Tests (Not Defined Inside Model SQL)

| Layer | Model(s) | Recommended Assertions |
|---|---|---|
| **Staging** | `stg_events` | `raw_event_id` unique & `not_null`; row count matches `RAW.RAW_EVENTS`; `event_ts IS NULL` whenever `has_explicit_timezone_offset = FALSE`. *(Do not put `not_null` on `event_id`/`user_id`/`event_ts` here—staging intentionally surfaces bad rows.)* |
| **Intermediate** | `int_event_classification`, `int_batch_reconciliation` | `raw_event_id` unique; `classification_status` restricted to the 4 statuses; `INVALID` rows have non-empty `invalid_reasons`; `batch_id` unique in reconciliation and `unclassified_record_count = 0` when `is_reconciled = TRUE`. |
| **Intermediate** | `int_user_state_ambiguities`, `int_user_state_changes` | Unique on `(user_id, event_ts)`; no `(user_id, event_ts)` appears in both models; ambiguity rows contain ≥2 tuples; first observation per user is `INITIAL_STATE`. |
| **Silver** | `valid_events`, `duplicate_events`, `error_events` | `raw_event_id` unique & `not_null`; each table contains only its target `classification_status`; `duplicate_events.canonical_raw_event_id` is `not_null`; singular test verifying zero unexpected statuses in `int_event_classification`. |
| **Gold** | `dim_users_scd`, `fct_events` | `user_sk` unique & `not_null`; no overlapping `[valid_from, valid_to)` intervals per user; at most one `is_current = TRUE` per user; `event_id` unique in `fct_events`; `AMBIGUOUS` rows have `user_sk IS NULL`; non-null `user_sk` references `dim_users_scd`. |
| **Metrics** | `fct_daily_metrics`, `agg_user_activity`, `fct_feature_usage_daily` | Unique keys (`metric_date_utc`; `user_id`; `(metric_date_utc, feature_name)`); non-negative counts; `dau <= total_events_count`; `first_seen_date_utc <= last_seen_date_utc`; `unique_users_count <= usage_count`. |

---

## 7. Troubleshooting & Maintenance Notes

### Troubleshooting Quick Reference

| Symptom | Likely Cause | Where to Check |
|---|---|---|
| `Could not find adapter type snowflake!` | `dbt-snowflake` missing from the `dbt` virtualenv | Verify `/home/airflow/dbt-venv/bin/python -c "import dbt.adapters.snowflake"` |
| `Missing required parameter 'user' / 'password'` | `SNOW_DBT_*` env vars unset in shell or `airflow-worker` | `dbt/profiles.yml`, `.env`, `docker-compose.yaml` (`airflow-worker.environment`) |
| `Schema 'SAAS_ANALYTICS.INTERMEDIATE' does not exist or not authorized` in A4 | Orchestrator role lacks `USAGE`/`SELECT` on `INTERMEDIATE` | Confirm `SNOW_ORCHESTRATOR_ROLE` grants in Snowflake |
| Custom schema is not prefixed with `target.schema` | Expected behavior of `generate_schema_name` | Review `macros/generate_schema_name.sql` before deploying multi-environment targets |
| `safe_ts` returns `NULL` for a timestamp string | Missing `Z`/`z`/`±HH:MM` suffix or invalid timestamp format | Inspect `event_ts_raw` and `has_explicit_timezone_offset` in `stg_events` |
| `json_field` returns `NULL` for nested key | Dotted string passed instead of path list | Use `['parent', 'child']`, not `'parent.child'` |
| `is_reconciled = FALSE` in `int_batch_reconciliation` | Missing, duplicated, or unrecognized classification rows | Compare `RAW.RAW_EVENTS` vs. `int_event_classification` by `raw_event_id` |
| `KNOWN` events have `user_sk IS NULL` in `fct_events` | Event fell outside all SCD intervals (0 matches) or matched overlapping versions (>1 matches) | Check `dim_users_scd` intervals and `int_user_state_changes` for duplicate timestamps |
| `fct_events` duplicates rows | Duplicate `event_id` in `valid_events` | Verify `event_id` uniqueness in `valid_events` (`fct_events` joins CTEs on `event_id`) |

### Maintenance Boundaries

- **Schema naming changes are deployment-impacting:** Modifying `generate_schema_name` relocates tables across schemas and impacts Airflow A4 and Snowflake RBAC grants.
- **Centralize policy changes:** Update validation allowlists, survivor ordering (`ingested_at ASC NULLS LAST, raw_event_id ASC`), and conflict rules only in `int_event_classification`—never in the Silver filter models.
- **Preserve null semantics:** Keep `IS DISTINCT FROM` and `OBJECT_CONSTRUCT_KEEP_NULL` in user-state models so `NULL` state values are never conflated with populated values or silently dropped.
- **Scaling note:** All 13 models perform full-table rebuilds. Moving to incremental materializations later requires carefully preserving cross-batch `event_id` conflict/duplicate detection, SCD Type 2 boundary recalculation, and `first_seen_date_utc` history.