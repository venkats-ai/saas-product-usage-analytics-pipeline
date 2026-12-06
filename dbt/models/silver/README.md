# Silver Layer — Event Classification Outputs

This directory contains three dbt models that publish separate, query-ready tables for the outcomes produced by the Intermediate event-classification model:

- `valid_events.sql`
- `duplicate_events.sql`
- `error_events.sql`

These files are **dbt SQL models, not Jinja macros**. Each model reads from `int_event_classification`, retains every column with `SELECT *`, filters on `classification_status`, and materializes the result as a table in the `SILVER` schema.

The purpose of this layer is to make the classification outcomes explicit and easy for downstream models, analysts, and data-quality investigations to consume. The actual event validation, conflict detection, and duplicate-survivor logic is implemented upstream in `int_event_classification`; the three Silver models do not recalculate those rules.

---

## 1. At a glance

| Silver model | Classification(s) retained | Intended meaning | Typical consumer |
|---|---|---|---|
| `valid_events` | `VALID_UNIQUE` | The canonical valid row for an event identity | Gold event fact and user-state models |
| `duplicate_events` | `BUSINESS_DUPLICATE` | A valid row treated as a duplicate of another canonical event row | Duplicate monitoring and audit analysis |
| `error_events` | `INVALID`, `CONFLICTING_EVENT_ID` | Rows that fail the event contract or belong to a conflicting event identity | Data-quality monitoring and remediation |

All three models use the same upstream relation:

```sql
FROM {{ ref('int_event_classification') }}
```

All three models are configured as:

```sql
{{ config(schema = 'silver', materialized='table') }}
```

Consequently, dbt builds three separate tables in the configured Silver schema. These models do not create database objects through custom DDL; dbt manages their table materialization.

## 2. Where Silver fits in the pipeline

The Intermediate layer determines how each ingested raw record should be classified. The Silver layer exposes those outcomes as three focused relations. Downstream transformations can then use the clean event stream without repeating classification predicates throughout the project.

```mermaid
flowchart TD
    A[RAW.RAW_EVENTS] --> B[stg_events]
    B --> C[int_event_classification]
    C -->|classification_status = VALID_UNIQUE| D[Silver: valid_events]
    C -->|classification_status = BUSINESS_DUPLICATE| E[Silver: duplicate_events]
    C -->|INVALID or CONFLICTING_EVENT_ID| F[Silver: error_events]
    D --> G[Gold event and user-state models]
    E --> H[Duplicate analysis / quality reporting]
    F --> I[Error analysis / remediation]
```

The diagram shows the project's logical flow. `int_event_classification` is the direct dbt dependency of all three Silver models; the three SQL files do not themselves query `RAW.RAW_EVENTS` or `stg_events`.

### Why split the outcomes?

Keeping the outcomes in separate tables creates a clear contract for each consumer:

- Analytical models can reference `valid_events` when they need the canonical valid event population.
- Data-quality reporting can inspect `duplicate_events` without mixing duplicates into normal event counts.
- Investigation workflows can query `error_events` to understand invalid records and conflicting event identities.

This separation is a classification boundary. It does not mean that duplicate or error rows are deleted from the pipeline; they remain queryable in their own Silver tables.

---

## 3. Shared behavior across all three models

The three SQL statements intentionally have the same shape:

1. Configure the output schema as `silver`.
2. Configure the model materialization as `table`.
3. Read the complete row from `int_event_classification`.
4. Apply a predicate on `classification_status`.
5. Persist the matching rows in the model's output table.

### `SELECT *` behavior

Each model selects `*`. Therefore, it carries through all columns returned by `int_event_classification` rather than defining a new, narrower Silver schema.

The upstream classification model currently exposes fields covering:

- **Raw-record lineage:** `raw_event_id`, `ingestion_audit_id`, `batch_id`, `source_bucket`, `source_object_key`, `source_version_id`, `source_sha256`, `source_row_number`.
- **Governed event attributes:** `event_id`, `user_id`, `event_ts_raw`, `event_ts`, `event_name`, `plan`, `region`, `user_segment`, `properties`, `feature_name`.
- **Validation metadata:** `has_plan_key`, `has_region_key`, `has_user_segment_key`, `has_explicit_timezone_offset`, `invalid_reasons`, `is_valid`.
- **Original payload and ingestion metadata:** `payload` and `ingested_at`. The upstream classification model uses an `unmapped_payload` CTE expression internally to compare non-governed fields, but it does not project that helper expression in its final output.
- **Classification metadata:** `classification_status`, `canonical_raw_event_id`, `has_unmapped_payload_difference`, and `classification_reason`.

The precise output schema is inherited from the current upstream model. If columns are added, renamed, or removed upstream, the Silver models' selected columns change with it because they use `SELECT *`.

### Row grain

The Silver models preserve the row-level grain of `int_event_classification`: they filter classified source records; they do not aggregate them into daily, user-level, or event-level metrics. In the current classification design, `raw_event_id` identifies the ingested raw record, while `event_id` is the business event identity used to detect duplicate or conflicting records.

### What is not performed here

These models do **not**:

- Parse the raw NDJSON payload.
- Validate event fields or allowed values.
- Determine whether two payloads conflict for the same `event_id`.
- Choose the canonical record among business duplicates.
- Deduplicate rows again.
- Repair, discard, or mutate source records.
- Aggregate events into business metrics.

Those decisions are made upstream or in downstream models. The Silver models only publish the upstream classifications as separate tables.

---

## 4. `valid_events.sql` — canonical valid events

### SQL

```sql
{{ config(schema = 'silver', materialized='table') }}

SELECT *
FROM {{ ref('int_event_classification') }}
WHERE classification_status = 'VALID_UNIQUE'
```

### Responsibility

`valid_events` contains only rows classified as `VALID_UNIQUE` by `int_event_classification`.

In the upstream classification logic, this status means:

- The record passed the governed event validation rules.
- Its `event_id` does not have multiple distinct governed payload variants.
- The row is the selected canonical survivor for that `event_id`.

When multiple valid raw records represent the same governed event, the Intermediate model ranks them using `ingested_at ASC NULLS LAST`, then `raw_event_id ASC`. The row ranked first is marked `VALID_UNIQUE`; later equivalent rows are marked `BUSINESS_DUPLICATE`.

The selection of the survivor is performed upstream. `valid_events.sql` does not perform a `ROW_NUMBER`, `DISTINCT`, `GROUP BY`, or additional deduplication step.

### Why this table matters

This table is the clean event input for downstream analytical transformations. In the current project, downstream references to `valid_events` include the Gold `fct_events` model and the Intermediate user-state models.

Using this relation prevents each downstream model from having to repeat:

```sql
WHERE classification_status = 'VALID_UNIQUE'
```

### Interpretation

A row in `valid_events` is the canonical valid representation selected by the upstream classification policy. It should not be interpreted as proof that every business concept derived from the event is correct beyond the validation rules implemented upstream.

---

## 5. `duplicate_events.sql` — valid business duplicates

### SQL

```sql
{{ config(schema = 'silver', materialized='table') }}

SELECT *
FROM {{ ref('int_event_classification') }}
WHERE classification_status = 'BUSINESS_DUPLICATE'
```

### Responsibility

`duplicate_events` contains rows classified as `BUSINESS_DUPLICATE` by `int_event_classification`.

These records passed the governed event validation checks and belong to an event identity for which a canonical valid row was selected. They are not the canonical survivor; they are classified as duplicates of that canonical row.

The upstream model supplies useful investigation fields, including:

- `event_id` — business event identity.
- `raw_event_id` — identity of this particular ingested raw record.
- `canonical_raw_event_id` — raw record selected as the canonical row for the event.
- `classification_reason` — reason the row was classified as a duplicate.
- `has_unmapped_payload_difference` — whether the duplicate's unmapped payload differs from the canonical row's unmapped payload.
- Source lineage fields such as `source_object_key`, `source_row_number`, and `batch_id`.

### Important distinction: duplicate versus conflict

A `BUSINESS_DUPLICATE` is not the same as a `CONFLICTING_EVENT_ID`:

- **Business duplicate:** the governed event attributes are equivalent under the upstream comparison policy, so one canonical row can represent the event.
- **Conflicting event ID:** the same `event_id` is associated with multiple distinct governed payload variants. The upstream model classifies these rows as conflicts rather than choosing one as the valid survivor.

The duplicate model does not delete or physically merge duplicate source records. It preserves them in a separate relation so they can be quantified, traced, and investigated.

### Unmapped payload differences

The upstream classification logic can identify a difference in payload attributes outside the governed field mapping while still classifying the row as a business duplicate. Therefore, a duplicate row may have `has_unmapped_payload_difference = TRUE` even though its governed event identity is considered equivalent under the implemented rules.

This flag is useful when deciding whether non-governed payload differences deserve additional review. It does not, by itself, change the row's classification status.

---

## 6. `error_events.sql` — invalid and conflicting records

### SQL

```sql
{{ config(schema = 'silver', materialized='table') }}

SELECT *
FROM {{ ref('int_event_classification') }}
WHERE classification_status IN (
    'INVALID',
    'CONFLICTING_EVENT_ID'
)
```

### Responsibility

`error_events` combines two non-analytical classification outcomes into one table:

1. `INVALID`
2. `CONFLICTING_EVENT_ID`

The table is useful as a common entry point for data-quality monitoring, but the two statuses have different meanings and should remain distinguishable in queries and reports.

### `INVALID`

An invalid row failed one or more of the validation rules applied by `int_event_classification`. The upstream model records the applicable reasons in `invalid_reasons` and exposes a readable `classification_reason`.

The upstream validation rules include checks such as:

- Required event and user identifiers are present and usable.
- Event timestamp is parseable and includes an explicit timezone offset.
- Event name is present and belongs to the allowed event-name set.
- Required plan, region, and user-segment keys are present.
- Governed attributes have the expected JSON/string types.
- Plan, region, and user-segment values belong to their configured allowed domains.
- `feature_name` is usable and correctly typed for `feature_used` events.

The authoritative rule set is the SQL in `int_event_classification`; this Silver model does not repeat those checks.

### `CONFLICTING_EVENT_ID`

A conflicting event ID occurs when otherwise valid records with the same `event_id` contain more than one distinct governed attribute combination. The upstream model marks the records for that event identity as `CONFLICTING_EVENT_ID` rather than selecting a canonical valid event from competing governed versions.

The upstream `classification_reason` for this case is:

```text
multiple_distinct_governed_payloads_for_event_id
```

The raw records remain available for investigation. The Silver model does not resolve the conflict or select a winner.

### Why combine these statuses?

Both categories are excluded from the canonical `valid_events` table, but they represent different remediation paths:

- Invalid records generally require producer/data-contract correction or an investigation of the specific invalid fields.
- Conflicting event identities require investigation of competing payloads for the same business `event_id`.

Always group by `classification_status` when reporting errors. Combining the rows into one table should not erase the distinction between invalidity and identity conflict.

---

## 7. Classification contract and partitioning

The three Silver predicates map directly to the four statuses emitted by the current Intermediate classification model:

| Upstream `classification_status` | Silver destination | Meaning |
|---|---|---|
| `VALID_UNIQUE` | `valid_events` | Valid canonical event row |
| `BUSINESS_DUPLICATE` | `duplicate_events` | Valid non-canonical duplicate row |
| `INVALID` | `error_events` | Row failed one or more governed validation checks |
| `CONFLICTING_EVENT_ID` | `error_events` | Multiple distinct governed payloads share an event identity |

Under the current upstream CASE expression, each classified row receives one status. The filters are mutually exclusive. If the upstream model emits only these four statuses, the three Silver tables together partition its rows into the valid, duplicate, and error outputs.

This is a logical partition created by the WHERE clauses, not a physical move of records. The upstream `int_event_classification` relation remains the shared source.

### Useful completeness checks

The following queries can be used to verify the classification split after a build.

**1. Compare upstream counts with the three Silver outputs**

```sql
SELECT 'int_event_classification' AS relation_name, COUNT(*) AS row_count
FROM <DATABASE>.INTERMEDIATE.INT_EVENT_CLASSIFICATION
UNION ALL
SELECT 'valid_events', COUNT(*)
FROM <DATABASE>.SILVER.VALID_EVENTS
UNION ALL
SELECT 'duplicate_events', COUNT(*)
FROM <DATABASE>.SILVER.DUPLICATE_EVENTS
UNION ALL
SELECT 'error_events', COUNT(*)
FROM <DATABASE>.SILVER.ERROR_EVENTS;
```

The expected relationship is:

```text
int_event_classification row count
    = valid_events row count
    + duplicate_events row count
    + error_events row count
```

This equality assumes all upstream rows have one of the four statuses captured by these three models. Check the status distribution below before relying on the equation.

**2. Inspect status distribution**

```sql
SELECT
    classification_status,
    COUNT(*) AS records_count
FROM <DATABASE>.INTERMEDIATE.INT_EVENT_CLASSIFICATION
GROUP BY classification_status
ORDER BY classification_status;
```

**3. Confirm that each output contains only its intended status**

```sql
SELECT classification_status, COUNT(*)
FROM <DATABASE>.SILVER.VALID_EVENTS
GROUP BY classification_status;

SELECT classification_status, COUNT(*)
FROM <DATABASE>.SILVER.DUPLICATE_EVENTS
GROUP BY classification_status;

SELECT classification_status, COUNT(*)
FROM <DATABASE>.SILVER.ERROR_EVENTS
GROUP BY classification_status;
```

---

## 8. Downstream usage guidance

| Requirement | Recommended relation | Reason |
|---|---|---|
| Build analytical event facts | `valid_events` | Contains canonical valid events |
| Build user-state timelines | `valid_events` | State transitions should be based on the accepted event stream |
| Measure duplicate rates | `duplicate_events` plus `int_event_classification` or total classified count | Retains duplicate rows and canonical linkage |
| Monitor invalid data | `error_events` filtered to `INVALID` | Exposes validation failures and reasons |
| Investigate event identity conflicts | `error_events` filtered to `CONFLICTING_EVENT_ID` | Exposes competing event records |
| Trace a record to its source file | Any of the three | Source bucket, object key, row number, checksum and batch metadata are passed through |

### Example: duplicate rate by batch

```sql
WITH classified AS (
    SELECT batch_id, COUNT(*) AS classified_rows
    FROM <DATABASE>.INTERMEDIATE.INT_EVENT_CLASSIFICATION
    GROUP BY batch_id
),
duplicates AS (
    SELECT batch_id, COUNT(*) AS duplicate_rows
    FROM <DATABASE>.SILVER.DUPLICATE_EVENTS
    GROUP BY batch_id
)
SELECT
    c.batch_id,
    c.classified_rows,
    COALESCE(d.duplicate_rows, 0) AS duplicate_rows,
    COALESCE(d.duplicate_rows, 0)::FLOAT
        / NULLIF(c.classified_rows, 0) AS duplicate_rate
FROM classified c
LEFT JOIN duplicates d USING (batch_id)
ORDER BY c.batch_id;
```

### Example: errors by batch and reason

```sql
SELECT
    batch_id,
    classification_status,
    classification_reason,
    COUNT(*) AS records_count
FROM <DATABASE>.SILVER.ERROR_EVENTS
GROUP BY
    batch_id,
    classification_status,
    classification_reason
ORDER BY
    batch_id,
    classification_status,
    records_count DESC;
```

### Example: inspect duplicate-to-canonical relationships

```sql
SELECT
    batch_id,
    event_id,
    raw_event_id AS duplicate_raw_event_id,
    canonical_raw_event_id,
    has_unmapped_payload_difference,
    classification_reason
FROM <DATABASE>.SILVER.DUPLICATE_EVENTS
ORDER BY batch_id, event_id, raw_event_id;
```

---

## 9. Recommended dbt tests

The supplied SQL files do not include YAML test definitions. The following are recommended tests to add to the relevant `schema.yml` file; they are recommendations, not tests already implemented by these three models.

### Tests for all three models

- `raw_event_id` should be `not_null`.
- `raw_event_id` should be `unique` within each output, provided the upstream classification grain is one row per raw record.
- `classification_status` should be `not_null`.
- `classification_status` should use the accepted values `VALID_UNIQUE`, `BUSINESS_DUPLICATE`, `INVALID`, and `CONFLICTING_EVENT_ID`.

### Model-specific tests

| Model | Suggested assertion |
|---|---|
| `valid_events` | Every row has `classification_status = 'VALID_UNIQUE'` and `is_valid = TRUE` |
| `duplicate_events` | Every row has `classification_status = 'BUSINESS_DUPLICATE'`, a non-null `canonical_raw_event_id`, and `is_valid = TRUE` |
| `error_events` | Every row has status `INVALID` or `CONFLICTING_EVENT_ID` |
| `error_events` | Rows with status `INVALID` should expose one or more invalid reasons |

For conflict rows, do not require a canonical raw event identifier: the upstream design intentionally does not select a winner for a conflicting governed event identity.

### Example singular test: no unexpected classification statuses

Save as a SQL test, for example `tests/silver_classification_partition.sql`:

```sql
SELECT raw_event_id, classification_status
FROM {{ ref('int_event_classification') }}
WHERE classification_status NOT IN (
    'VALID_UNIQUE',
    'BUSINESS_DUPLICATE',
    'INVALID',
    'CONFLICTING_EVENT_ID'
)
```

The test passes when it returns zero rows.

---

## 10. Build and run

Run these commands from the dbt project directory (the directory containing `dbt_project.yml`).

### Build the three Silver models

```bash
dbt run --select valid_events duplicate_events error_events
```

### Build the Silver directory

```bash
dbt run --select path:models/silver
```

### Build the upstream dependencies and these models

```bash
dbt build --select +valid_events +duplicate_events +error_events
```

The `+` prefix includes each selected model's upstream dependencies. `dbt build` also runs configured tests for selected resources and their included dependencies according to the selection.

### Inspect compiled SQL

```bash
dbt compile --select valid_events duplicate_events error_events
```

Review the compiled SQL under the dbt `target/` directory. This is useful for verifying the resolved database, schema, relation references, and final filters.

### Inspect the models known to dbt

```bash
dbt ls --select path:models/silver
```

---

## 11. Operational considerations and limitations

### Table materialization

All three models are configured with `materialized='table'`. They are persisted relations, not views. A normal dbt run rebuilds the selected table according to the adapter's table materialization behavior. They are not incremental models and do not contain a watermark or merge strategy.

### Upstream dependency

The three models depend on `int_event_classification`. If the upstream classification rules change, rebuild the Intermediate model and these Silver outputs so all relations reflect the same classification policy.

### `SELECT *` schema coupling

Because the models select every upstream column, an upstream schema change can flow into all three Silver tables without an explicit column-list edit in these files. This reduces repetitive SQL but makes the Silver schema coupled to the Intermediate model's output contract.

For a stable public data contract, consider replacing `SELECT *` with explicit column lists after the upstream schema is settled.

### Classification rules live upstream

Do not change the Silver WHERE clauses to implement new data-quality behavior. Update and test `int_event_classification` when the business classification policy changes, then rebuild the dependent Silver tables.

### Error rows are retained, not repaired

`error_events` is an investigation surface. These models do not correct bad values, replay source events, or send records back to ingestion. Remediation and reprocessing require a separate, explicitly designed workflow.

### Duplicate rows are retained, not deleted

`duplicate_events` preserves non-canonical raw rows and their link to the canonical record. Its existence does not imply the underlying Bronze records were physically removed.

---

## 12. Troubleshooting

| Symptom | Likely explanation | What to inspect |
|---|---|---|
| `valid_events` is empty | No rows currently have `VALID_UNIQUE`, or upstream classification did not build as expected | Status distribution in `int_event_classification`; dbt run results |
| `duplicate_events` is empty | No business duplicates were identified for the current data | Event ID repetition and upstream survivor ranking |
| `error_events` is unexpectedly large | Validation failures or conflicting governed payloads increased | `classification_status`, `classification_reason`, and `invalid_reasons` |
| Silver counts do not add up to Intermediate count | An unexpected status exists, or the models are out of sync with the upstream build | Full upstream status distribution and dbt dependency graph |
| A column is missing or changed | `SELECT *` reflects a changed upstream schema, or the Silver table has not been rebuilt | Compiled SQL, Intermediate model schema, and dbt build results |
| Duplicate points to an unexpected canonical record | The upstream ordering of `ingested_at` and `raw_event_id` selected a different survivor | Corresponding rows in `int_event_classification` |
| Conflict row has no canonical ID | Expected for conflicting governed variants | `classification_status` and `classification_reason` |

---

## 13. Design summary

The Silver layer is deliberately simple. It does not repeat the complex event-classification algorithm. Instead, it converts the output of `int_event_classification` into three distinct, materialized consumption tables:

- **Valid:** accepted canonical events for trusted downstream analytics.
- **Duplicate:** valid but non-canonical records retained for duplicate measurement and traceability.
- **Error:** invalid records and conflicting event identities retained for data-quality investigation.

This design keeps classification policy centralized in the Intermediate model while giving downstream consumers clear and consistent relations to use.
