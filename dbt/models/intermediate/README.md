# Intermediate dbt Models

This directory contains the intermediate transformation models that turn staged SaaS product-usage events into governed event classifications, batch-level completeness metrics, and a reliable user-state timeline.

The four SQL models documented here are:

| Model | Primary responsibility | Materialization |
|---|---|---|
| `int_event_classification` | Validate staged event attributes and classify every raw event as valid, duplicate, invalid, or conflicting | Table |
| `int_batch_reconciliation` | Reconcile every raw Bronze record against exactly one recognized classification and calculate batch totals | Table |
| `int_user_state_ambiguities` | Identify user/timestamp observations that contain multiple competing user-state tuples | Table |
| `int_user_state_changes` | Build an ordered timeline of unambiguous user-state observations and identify state transitions, including transitions after ambiguous gaps | Table |

All four models explicitly use `schema='intermediate'` and `materialized='table'` in their model configuration.

> **Scope:** This README describes the four SQL files supplied for this directory. It does not assume implementation details for upstream models such as `stg_events` or `valid_events`, because their SQL was not part of this set of attachments.

---

## 1. Why the intermediate layer exists

The intermediate layer is where raw and staged data is converted into explicit business classifications and analytical structures. It sits between ingestion/staging and the final Gold models.

In this project, it addresses four separate problems:

1. **Event trustworthiness:** Is an event structurally complete, correctly typed, and inside the allowed business domains? Is its `event_id` unique in meaning, or does it conflict with another payload?
2. **Batch completeness:** Does every raw Bronze record have exactly one recognized classification, and do the classification totals account for every raw record?
3. **User-state ambiguity:** At a given timestamp, is there exactly one defensible combination of `plan`, `region`, and `user_segment` for a user?
4. **User-state chronology:** Between two unambiguous observations, did the state change? Was there an ambiguous observation in between that prevents blindly carrying the previous state forward?

These responsibilities are deliberately separated. Event classification works at the individual raw-event level; batch reconciliation works at the batch level; ambiguity detection works at the user-and-timestamp level; and state-change detection works along each user's timeline.

## 2. Model lineage and dependencies

The following diagram shows only relationships visible in the supplied SQL and the downstream Gold model contracts discussed with these models. The `valid_events` model is referenced by both user-state models but was not included in the supplied files, so its internal implementation is intentionally left unspecified.

```mermaid
flowchart TD
    RAW[RAW.RAW_EVENTS source] --> BATCH[int_batch_reconciliation]
    RAW --> STG[stg_events]
    STG --> CLASS[int_event_classification]

    VALID[valid_events model] --> AMB[int_user_state_ambiguities]
    VALID --> CHANGES[int_user_state_changes]
    AMB --> CHANGES

    CLASS --> BATCH

    AMB --> GOLD_DIM[Gold: dim_users_scd]
    CHANGES --> GOLD_DIM
    AMB --> GOLD_FACT[Gold: fct_events]
    CHANGES --> GOLD_FACT
```

### Direct dependencies in the SQL

| Intermediate model | Direct dbt references / sources |
|---|---|
| `int_event_classification` | `{{ ref('stg_events') }}` |
| `int_batch_reconciliation` | `{{ source('raw', 'raw_events') }}`, `{{ ref('int_event_classification') }}` |
| `int_user_state_ambiguities` | `{{ ref('valid_events') }}` |
| `int_user_state_changes` | `{{ ref('valid_events') }}`, `{{ ref('int_user_state_ambiguities') }}` |

The user-state models use `valid_events` as their input relation. Do not assume that `valid_events` is identical to `int_event_classification`; inspect the SQL for `valid_events` separately to establish exactly how valid events are selected and exposed.

---

## 3. `int_event_classification.sql`

### Purpose

`int_event_classification` creates a record-level classification for rows in `stg_events`. It combines data-contract validation, governed-event conflict detection, canonical-record selection, and duplicate identification.

It does not simply remove bad rows. It retains the classification outcome and supporting metadata so downstream reconciliation and investigation can distinguish why each raw event was accepted or rejected.

### Processing stages

#### 3.1 Build `unmapped_payload`

The `validated` CTE first retains the staged columns and creates `unmapped_payload` by removing governed attributes from the original `payload` object:

- `event_id`
- `user_id`
- `event_ts`
- `event_name`
- `plan`
- `region`
- `user_segment`
- `properties`

When `properties` is an object, the macro also removes `feature_name` from that nested object and inserts the remaining `properties` object back into the unmapped payload. If `properties` is not an object, its value is retained as supplied by the expression.

This gives the model a way to compare payload information outside the governed field mapping. That comparison is later surfaced as `has_unmapped_payload_difference` for duplicate records.

#### 3.2 Collect validation reasons

`invalid_reasons` is assembled with `ARRAY_CONSTRUCT_COMPACT`. A reason is added when a corresponding condition is true. The SQL checks the following groups.

**Required values and key presence**

| Condition | Reason emitted |
|---|---|
| Empty or missing `event_id` | `missing_event_id` |
| Empty or missing `user_id` | `missing_user_id` |
| Missing or invalid parsed timestamp | `invalid_or_missing_event_ts` |
| Timestamp lacks an explicit timezone offset | `missing_explicit_timezone_offset` |
| Empty or missing `event_name` | `missing_event_name` |
| `plan` key absent | `missing_plan_key` |
| `region` key absent | `missing_region_key` |
| `user_segment` key absent | `missing_user_segment_key` |
| `feature_used` event without a usable feature name | `missing_or_unusable_feature_name` |

The `plan`, `region`, and `user_segment` checks distinguish key presence from value validity: the model separately checks whether each key exists, whether its value has the required JSON type, and whether a non-null value belongs to the allowed domain.

**JSON type checks**

| Field | Required type | Reason emitted when the type is wrong |
|---|---|---|
| `event_id` | String | `event_id_not_string` |
| `user_id` | String | `user_id_not_string` |
| `event_ts` | String | `event_ts_not_string` |
| `event_name` | String | `event_name_not_string` |
| `plan` | String | `plan_not_string` |
| `region` | String | `region_not_string` |
| `user_segment` | String | `user_segment_not_string` |
| `feature_name` for `feature_used` | Valid string type | `feature_name_not_string` |

**Governed domain / allowlist checks**

| Field | Allowed values in this SQL | Reason emitted |
|---|---|---|
| `event_name` | `login`, `feature_used`, `page_view`, `settings_updated`, `logout` | `unsupported_event_name` |
| `plan` | `free`, `premium`, `enterprise` | `unsupported_plan` |
| `region` | `IN-KA`, `IN-AP`, `US-NY`, `US-CA`, `GB-LND`, `SG-01` | `unsupported_region` |
| `user_segment` | `startup`, `individual`, `smb`, `enterprise` | `unsupported_user_segment` |

The allowlist comparisons are performed only when the relevant value is non-null. Key presence and JSON type are checked separately.

#### 3.3 Determine validity

The `validation_status` CTE derives:

```sql
ARRAY_SIZE(invalid_reasons) = 0 AS is_valid
```

A row is valid only when no validation reason was collected. A row can have more than one invalid reason; the model retains all reasons in the array rather than stopping at the first failure.

#### 3.4 Detect conflicting meanings for one `event_id`

The model creates `governed_variants` from valid rows and selects distinct combinations of:

- `event_id`
- `user_id`
- `event_ts`
- `event_name`
- `plan`
- `region`
- `user_segment`
- `feature_name`

It then counts distinct governed variants for each `event_id`.

If an `event_id` has more than one distinct governed tuple, `is_conflicting_event_id` is true. This is different from an ordinary duplicate:

- Same `event_id` and same governed tuple: potentially one canonical event plus business duplicates.
- Same `event_id` but different governed tuples: conflicting event identity; the rows are not safely interchangeable.

The governed-variant comparison does not include every source or payload column. In particular, the separately computed `unmapped_payload` is compared later and does not, by itself, define a governed event-ID conflict.

#### 3.5 Select a canonical raw record

`ranked_valid_events` uses window functions partitioned by `event_id` and ordered by:

1. `ingested_at ASC NULLS LAST`
2. `raw_event_id ASC`

`ROW_NUMBER()` assigns `survivor_rank`. The first row becomes the canonical source record. `FIRST_VALUE()` also carries its `raw_event_id` and `unmapped_payload` to the other valid rows for that `event_id`.

This makes canonical selection deterministic for a given input set, assuming `raw_event_id` provides a stable tie-breaker.

#### 3.6 Assign the final classification

The `classification_status` CASE expression applies this precedence:

| Priority | Condition | `classification_status` |
|---:|---|---|
| 1 | `is_valid` is false | `INVALID` |
| 2 | Event ID has multiple distinct governed variants | `CONFLICTING_EVENT_ID` |
| 3 | Valid row has `survivor_rank = 1` | `VALID_UNIQUE` |
| 4 | Other valid row with the same non-conflicting event ID | `BUSINESS_DUPLICATE` |

The precedence matters. Invalid rows are classified as `INVALID` even if other rows with the same `event_id` exist. For valid rows, an event-ID conflict takes precedence over canonical-survivor or duplicate ranking.

#### 3.7 Preserve canonical linkage and duplicate payload differences

The model also returns:

- `canonical_raw_event_id`: populated for valid rows whose event ID is not conflicting; null for invalid or conflicting rows.
- `has_unmapped_payload_difference`: true for a non-canonical duplicate when its `unmapped_payload` differs from the canonical record's unmapped payload; false otherwise.
- `classification_reason`: a human-readable reason aligned with the final classification.

The reason values are:

| Classification | Reason |
|---|---|
| `INVALID` | Comma-separated `invalid_reasons` |
| `CONFLICTING_EVENT_ID` | `multiple_distinct_governed_payloads_for_event_id` |
| `VALID_UNIQUE` | `canonical_valid_event` |
| `BUSINESS_DUPLICATE` | `duplicate_of_canonical_event` |

### Output contract

The final query selects all columns from the `classified` CTE. The explicit fields include raw ingestion lineage (`raw_event_id`, `ingestion_audit_id`, `batch_id`, source bucket/key/version/hash/row number), governed event attributes, original and parsed event timestamps, source payload, ingestion timestamp, validation flags, `invalid_reasons`, `is_valid`, `classification_status`, canonical linkage, unmapped-payload difference flag, and classification reason.

### Important interpretation

`VALID_UNIQUE` means the canonical valid representation of an `event_id` within this model's governed comparison. It does not mean every source row with that event ID is independently unique. Additional rows with the same governed meaning are `BUSINESS_DUPLICATE`; conflicting governed meanings produce `CONFLICTING_EVENT_ID` for the valid rows in that event-ID group.

---

## 4. `int_batch_reconciliation.sql`

### Purpose

`int_batch_reconciliation` provides a batch-level completeness control between the raw Bronze source and `int_event_classification`.

Its key question is: **for every raw Bronze record in a batch, is there exactly one classification row, and is that row one of the four recognized outcomes?**

### Processing stages

#### 4.1 Establish the raw population

The `raw_records` CTE selects `raw_event_id` and `batch_id` from the dbt source `raw.raw_events`. This is the population being reconciled; it is not limited to records that have a successful classification.

#### 4.2 Count classifications per raw record

`per_raw_record` left-joins `int_event_classification` on `raw_event_id`. A left join is important because a raw event with no classification must remain visible and become unclassified rather than disappearing from the reconciliation population.

For each raw event, the model calculates:

- `classification_row_count`: number of joined classification rows.
- `recognized_classification_count`: number of joined rows whose status is one of the recognized values.
- `valid_unique_count`: count of `VALID_UNIQUE` classification rows.
- `business_duplicate_count`: count of `BUSINESS_DUPLICATE` classification rows.
- `invalid_count`: count of `INVALID` classification rows.
- `conflicting_count`: count of `CONFLICTING_EVENT_ID` classification rows.

The recognized statuses are explicitly enumerated in the SQL. A null status, unknown status, missing row, or multiple classification rows will affect the classification counts and/or unclassified flag.

#### 4.3 Aggregate by batch

`batch_totals` groups the per-record values by `batch_id` and calculates:

| Output | Calculation |
|---|---|
| `raw_record_count` | Number of raw records in the batch |
| `valid_unique_count` | Sum of per-record `VALID_UNIQUE` counts |
| `business_duplicate_count` | Sum of per-record `BUSINESS_DUPLICATE` counts |
| `invalid_count` | Sum of per-record `INVALID` counts |
| `conflicting_count` | Sum of per-record `CONFLICTING_EVENT_ID` counts |
| `unclassified_record_count` | Number of raw records whose classification row count is not exactly one, or whose recognized classification count is not exactly one |

#### 4.4 Calculate `is_reconciled`

The final model marks a batch reconciled only when both conditions hold:

```sql
raw_record_count =
    valid_unique_count
    + business_duplicate_count
    + invalid_count
    + conflicting_count

AND unclassified_record_count = 0
```

The first condition verifies the classification categories account for the full raw-record count. The second condition enforces exactly one recognized classification for each raw row.

### Output contract

One row is produced per `batch_id` present in the raw source, with the raw count, four classification totals, unclassified count, and `is_reconciled` boolean.

### What this model does not claim

This model reconciles raw-record classifications. It does not itself verify producer manifest file checksums, S3 file counts, or Bronze-to-Gold business metrics. Those controls are handled in other parts of the pipeline.

---

## 5. `int_user_state_ambiguities.sql`

### Purpose

`int_user_state_ambiguities` identifies cases where the same user has more than one distinct state tuple at exactly the same event timestamp.

The state tuple consists of:

- `plan`
- `region`
- `user_segment`

When two or more different combinations are observed for the same `(user_id, event_ts)`, the model records the competing tuples and all contributing `raw_event_id` values. It does not arbitrarily choose one state.

### Processing stages

#### 5.1 Select the valid-event input

The `valid_events` CTE reads `raw_event_id`, `event_id`, `user_id`, `event_ts`, `plan`, `region`, and `user_segment` from `{{ ref('valid_events') }}`.

#### 5.2 Create distinct state tuples

`distinct_state_tuples` applies `SELECT DISTINCT` to:

```text
user_id, event_ts, plan, region, user_segment
```

This removes repeated observations with the same complete state tuple while retaining genuinely different tuples.

SQL `DISTINCT` treats rows with the same null pattern as duplicates for this purpose. A tuple with a null `region`, for example, remains distinguishable from a tuple with a populated `region`.

#### 5.3 Identify ambiguous user/timestamp keys

`ambiguous_keys` groups the distinct tuples by `(user_id, event_ts)` and retains only groups where:

```sql
COUNT(*) > 1
```

A user/timestamp with one distinct tuple is not ambiguous, even if many events report that same tuple. More than one distinct tuple is ambiguous.

#### 5.4 Preserve the competing states

`state_tuple_json` converts each competing tuple into an object using `OBJECT_CONSTRUCT_KEEP_NULL`. This intentionally retains null-valued attributes in the recorded conflict.

`aggregated_state_tuples` then collects the objects into `conflicting_state_tuples`, ordered by `TO_JSON(state_tuple)`. The ordering makes the returned array stable for the same set of tuples.

#### 5.5 Preserve contributing source records

`contributing_events` collects every contributing `raw_event_id` into `raw_event_ids`, ordered by `raw_event_id`.

### Output contract

Each output row represents one ambiguous `(user_id, event_ts)` and contains:

| Column | Meaning |
|---|---|
| `user_id` | User whose state is ambiguous |
| `event_ts` | Timestamp at which competing states were observed |
| `conflicting_state_tuples` | Ordered array of competing objects containing `plan`, `region`, and `user_segment` (including nulls) |
| `raw_event_ids` | Ordered array of raw source-event identifiers contributing to the ambiguity |
| `ambiguity_reason` | Constant reason: `multiple_distinct_state_tuples_for_same_user_timestamp` |

### Why preserve rather than resolve an ambiguity?

Choosing one of several state tuples at the same timestamp would invent a sequence that the source events do not establish. This model preserves the evidence and allows the downstream state timeline to mark the affected interval rather than silently selecting a potentially incorrect user state.

---

## 6. `int_user_state_changes.sql`

### Purpose

`int_user_state_changes` converts valid user events into an ordered set of unambiguous user-state observations and identifies where a user's state begins, changes, remains unchanged, or resumes after an ambiguous interval.

It is an intermediate timeline model. The supplied SQL does not itself generate the final SCD Type 2 dimension's surrogate key or `valid_to` boundaries; those are handled downstream in the Gold dimension model.

### Processing stages

#### 6.1 Group observations at the same user/timestamp

`grouped_observations` groups `valid_events` by `(user_id, event_ts)` and calculates:

- `MIN(plan)`, `MIN(region)`, and `MIN(user_segment)` as the grouped state values.
- `event_count` as the number of valid observations at that user/timestamp.
- `raw_event_ids` as an ordered array of the contributing raw IDs.
- `event_ids` as an ordered array of the contributing event IDs.

The `HAVING` condition ensures the group contains exactly one distinct complete `(plan, region, user_segment)` tuple. It checks both differences between non-null minimum and maximum values and mixtures of null and non-null values. This is important because `MIN` alone would otherwise hide competing values or null/value mixtures.

Consequently, ambiguous user/timestamp groups do not become normal state observations in this CTE.

#### 6.2 Create ambiguity markers

`ambiguity_timestamps` selects distinct `(user_id, event_ts)` keys from `int_user_state_ambiguities`.

`timeline` combines two kinds of rows with `UNION ALL`:

1. Real unambiguous observations (`is_ambiguity_marker = FALSE`), with their state values and event metadata.
2. Ambiguity markers (`is_ambiguity_marker = TRUE`), with null state and event metadata.

The marker does not invent a state. Its purpose is to record that the timeline passed through a timestamp where the state could not be uniquely determined.

#### 6.3 Find the last ambiguity before each timeline row

`timeline_with_last_ambiguity` calculates `last_ambiguity_ts_before` using a windowed `MAX()` over preceding timeline rows for each user.

The ordering is:

```sql
ORDER BY event_ts ASC, is_ambiguity_marker ASC
ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
```

Because `FALSE` sorts before `TRUE`, a real observation at a timestamp sorts before an ambiguity marker at that same timestamp. The `1 PRECEDING` frame therefore prevents a marker at the current observation's exact timestamp from being treated as an ambiguity that occurred before that observation.

The result records the latest ambiguity timestamp strictly before the current observation in this ordered timeline.

#### 6.4 Compare with the previous unambiguous observation

`previous_state` filters out marker rows and applies `LAG()` over the remaining observations, partitioned by user and ordered by `event_ts`.

It carries the previous:

- `event_ts`
- `plan`
- `region`
- `user_segment`

It also carries `last_ambiguity_ts_before` from the marker-aware timeline. This allows the model to compare consecutive unambiguous observations while still remembering ambiguity markers that occurred between them.

#### 6.5 Derive ambiguity and state-change flags

`has_ambiguity_since_previous` is true when the last ambiguity timestamp is later than `previous_event_ts`:

```sql
COALESCE(last_ambiguity_ts_before > previous_event_ts, FALSE)
```

`is_state_change` is true when any of the following is true:

- There is no previous unambiguous observation for the user (the initial state).
- `plan` differs from the previous plan.
- `region` differs from the previous region.
- `user_segment` differs from the previous segment.
- An ambiguity occurred after the previous unambiguous observation.

The comparisons use `IS DISTINCT FROM`, which treats null/non-null differences as changes while treating two nulls as equal.

#### 6.6 Assign `state_change_type`

The model uses this precedence:

| Priority | Condition | `state_change_type` |
|---:|---|---|
| 1 | No previous unambiguous observation | `INITIAL_STATE` |
| 2 | Any of `plan`, `region`, or `user_segment` changed | `STATE_CHANGED` |
| 3 | No state-field change, but an ambiguity occurred since the previous observation | `STATE_AFTER_AMBIGUITY` |
| 4 | None of the above | `STATE_UNCHANGED` |

Because `STATE_CHANGED` has precedence over `STATE_AFTER_AMBIGUITY`, an observation that both differs from the previous state and follows an ambiguous gap is labelled `STATE_CHANGED`. The separate `has_ambiguity_since_previous` flag still exposes the ambiguity information.

### Output contract

| Column | Meaning |
|---|---|
| `user_id` | User whose timeline is being described |
| `event_ts` | Current unambiguous observation timestamp |
| `plan`, `region`, `user_segment` | State values for the current observation |
| `event_count` | Number of valid events grouped into this observation |
| `raw_event_ids` | Ordered source raw-event IDs contributing to the observation |
| `event_ids` | Ordered event IDs contributing to the observation |
| `previous_event_ts` | Previous unambiguous observation timestamp for this user |
| `previous_plan` | Previous plan value |
| `previous_region` | Previous region value |
| `previous_user_segment` | Previous segment value |
| `has_ambiguity_since_previous` | Whether an ambiguity marker occurred after the previous observation and before this observation in the ordered timeline |
| `is_state_change` | Whether this observation starts a timeline, changes a state field, or follows an ambiguous gap |
| `state_change_type` | `INITIAL_STATE`, `STATE_CHANGED`, `STATE_AFTER_AMBIGUITY`, or `STATE_UNCHANGED` |

### Important behavior

- Ambiguous `(user_id, event_ts)` observations are not emitted as regular rows in `int_user_state_changes`.
- Their timestamps are retained as markers so a later unambiguous observation can be identified as following an ambiguous interval.
- `STATE_AFTER_AMBIGUITY` is not automatically a claim that one of the competing states was resolved. It means the current unambiguous observation follows an ambiguity marker and no state-field difference took precedence in the classification CASE expression.
- This model outputs the state timeline used downstream; it is not, by itself, the final SCD Type 2 dimension.

---

## 7. How the four models work together

The models solve complementary data-quality problems at different grains.

| Model | Grain | Main question answered |
|---|---|---|
| `int_event_classification` | One row per staged/raw event classification | Is this event valid, a duplicate, or conflicting? |
| `int_batch_reconciliation` | One row per batch | Does every raw Bronze record have exactly one recognized classification? |
| `int_user_state_ambiguities` | One row per ambiguous user and timestamp | Did the same user have multiple state tuples at the same timestamp? |
| `int_user_state_changes` | One row per unambiguous user/timestamp observation | How does the user's state evolve over time, including after ambiguity? |

### Example: event-level classification

Suppose three valid raw records share the same `event_id` and governed attributes. The earliest `ingested_at` record (with `raw_event_id` as a tie-breaker) is selected as `VALID_UNIQUE`; the remaining records become `BUSINESS_DUPLICATE`.

If those records instead contain two distinct governed tuples for the same `event_id`, the valid records are classified as `CONFLICTING_EVENT_ID`.

### Example: user-state ambiguity

Suppose a user has two valid observations at the same `event_ts`:

| Event | Plan | Region | User segment |
|---|---|---|---|
| Event A | premium | IN-AP | smb |
| Event B | enterprise | IN-AP | smb |

Those are two distinct state tuples for the same user/timestamp. `int_user_state_ambiguities` records both. `int_user_state_changes` excludes that timestamp as a normal observation but retains it as an ambiguity marker. A later unambiguous state observation can then be flagged as following an ambiguity.

---

## 8. Materialization and execution

Each supplied model starts with:

```sql
{{ config(schema='intermediate', materialized='table') }}
```

This means dbt builds each model as a table in the configured `intermediate` schema (subject to the project's schema-naming configuration). These files are not configured as incremental models.

Run all four models and their upstream dependencies from the dbt project root:

```bash
dbt build --select int_event_classification int_batch_reconciliation int_user_state_ambiguities int_user_state_changes
```

To run a single model with its upstream dependencies:

```bash
dbt run --select +int_event_classification
dbt run --select +int_batch_reconciliation
dbt run --select +int_user_state_ambiguities
dbt run --select +int_user_state_changes
```

To inspect compiled SQL for a model, use dbt's compile command:

```bash
dbt compile --select int_event_classification
```

These commands assume the dbt profile and target are already configured in the environment where dbt is executed.

---

## 9. Recommended data tests and review checks

The following are recommended checks derived from the models' intended contracts. They are not claimed to exist already as schema or data tests in the supplied SQL files.

### `int_event_classification`

- Verify `raw_event_id` is unique in the model output.
- Verify `classification_status` is limited to `VALID_UNIQUE`, `BUSINESS_DUPLICATE`, `INVALID`, and `CONFLICTING_EVENT_ID`.
- Verify `INVALID` rows have at least one entry in `invalid_reasons`.
- Verify valid, non-conflicting rows have a non-null `canonical_raw_event_id`.
- Verify a non-conflicting event-ID group has exactly one `VALID_UNIQUE` canonical row when it contains at least one valid row.
- Verify conflicting valid event-ID groups do not also emit `VALID_UNIQUE` or `BUSINESS_DUPLICATE` for those rows.

### `int_batch_reconciliation`

- Verify one row per `batch_id`.
- Verify `raw_record_count` equals the sum of all four classification counts for reconciled batches.
- Verify `unclassified_record_count = 0` whenever `is_reconciled = TRUE`.
- Investigate any raw event with zero or multiple classification rows.
- Compare total raw counts with the classification counts over the same batch population.

### `int_user_state_ambiguities`

- Verify one row per `(user_id, event_ts)`.
- Verify each output row contains at least two competing state tuples.
- Verify each `raw_event_id` in `raw_event_ids` belongs to the same user/timestamp represented by the ambiguity row.
- Verify all ambiguity rows use the documented `ambiguity_reason` value.

### `int_user_state_changes`

- Verify one row per `(user_id, event_ts)` in the output.
- Verify no output timestamp is also present in `int_user_state_ambiguities` for the same user.
- Verify the first observation per user is `INITIAL_STATE` and has `is_state_change = TRUE`.
- Verify `STATE_CHANGED` rows differ from the previous state in at least one state field.
- Verify `STATE_AFTER_AMBIGUITY` rows have `has_ambiguity_since_previous = TRUE` and no state-field difference that would take precedence.
- Verify `STATE_UNCHANGED` rows have no state-field changes and no ambiguity since the previous observation.

---

## 10. Troubleshooting guide

| Symptom | Likely area to inspect | What to check |
|---|---|---|
| Many `INVALID` rows | `int_event_classification` | `invalid_reasons`, staging type flags, explicit timezone flag, and current allowlists |
| Unexpected `CONFLICTING_EVENT_ID` rows | `int_event_classification` | Governed fields for all valid rows sharing the same `event_id` |
| Many `BUSINESS_DUPLICATE` rows | `int_event_classification` | Canonical event ordering (`ingested_at`, then `raw_event_id`) and repeated producer events |
| `has_unmapped_payload_difference = TRUE` | `int_event_classification` | Non-governed payload attributes in the duplicate versus canonical record |
| `unclassified_record_count` is non-zero | `int_batch_reconciliation` | Missing classification rows, multiple classification rows, or unrecognized statuses |
| `is_reconciled = FALSE` | `int_batch_reconciliation` | Difference between raw count and category totals, plus unclassified records |
| Unexpected user ambiguity | `int_user_state_ambiguities` | Distinct `plan`, `region`, or `user_segment` tuples at the same user/timestamp |
| User timeline has a state change after a gap | `int_user_state_changes` | Ambiguity markers between the previous and current unambiguous observations |
| A timestamp is absent from the state-change output | `int_user_state_changes` | Check whether the `(user_id, event_ts)` exists in `int_user_state_ambiguities` |

---

## 11. Design considerations and boundaries

1. **Do not silently pick a state during a same-timestamp conflict.** The ambiguity model keeps the competing tuples and contributing raw IDs for auditability.
2. **Do not confuse duplicates with conflicts.** Repeated events with one governed meaning are different from the same event ID carrying multiple governed meanings.
3. **Use the canonical selection rule consistently.** The current rule is earliest `ingested_at`, with `raw_event_id` as a tie-breaker.
4. **Preserve null semantics.** The ambiguity and state-change models deliberately distinguish null from populated state values; do not replace `IS DISTINCT FROM` with ordinary inequality without reviewing the behavior.
5. **Treat batch reconciliation as a completeness control.** A batch is not reconciled merely because category totals happen to add up; every raw row must also have exactly one recognized classification.
6. **Keep upstream contracts aligned.** Changes to field names, JSON types, timestamp normalization, allowlists, or classification statuses must be reflected in the dependent models and orchestration checks.
7. **Review the `valid_events` contract separately.** Both user-state models depend on it, but its definition is outside the four SQL files documented here.

---

## 12. Summary

The intermediate dbt layer provides the pipeline's governed event and user-state foundations:

- `int_event_classification` validates and classifies individual events while preserving canonical and conflict metadata.
- `int_batch_reconciliation` verifies complete, one-to-one classification coverage of raw records by batch.
- `int_user_state_ambiguities` records competing user-state tuples instead of making unsupported assumptions.
- `int_user_state_changes` constructs an unambiguous, ordered user-state timeline and explicitly tracks ambiguity gaps.

Together, these models make the downstream Gold fact and SCD Type 2 dimension models more reliable by exposing event quality, batch completeness, and user-state uncertainty as explicit data rather than hiding those conditions during transformation.
