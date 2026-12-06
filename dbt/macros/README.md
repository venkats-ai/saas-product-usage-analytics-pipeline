# dbt Macros

This directory contains three reusable dbt macros that centralize common SQL behavior for the SaaS Product Usage Analytics project:

1. **`safe_ts`** — safely converts timestamp-like input to Snowflake `TIMESTAMP_TZ`, while requiring an explicit timezone indicator.
2. **`generate_schema_name`** — controls the schema name dbt assigns to a model.
3. **`json_field`** — builds nested Snowflake `VARIANT` field extraction expressions and optionally casts the result to `VARCHAR`.

These macros reduce repeated SQL and make important transformation conventions explicit. The implementations supplied for this documentation include Snowflake-specific versions of `safe_ts` and `json_field`; `generate_schema_name` is a project-level dbt naming override.

> **Scope note:** This README describes the three macro implementations supplied with this change. It explains their behavior and intended use; it does not claim which individual models call them. Confirm actual usage by searching the project's `models/` directory.

---

## Contents

- [At a glance](#at-a-glance)
- [How adapter dispatch works](#how-adapter-dispatch-works)
- [`safe_ts` — timezone-aware timestamp parsing](#safe_ts--timezone-aware-timestamp-parsing)
- [`generate_schema_name` — dbt model schema naming](#generate_schema_name--dbt-model-schema-naming)
- [`json_field` — nested Snowflake VARIANT extraction](#json_field--nested-snowflake-variant-extraction)
- [How the macros fit together](#how-the-macros-fit-together)
- [Validation and troubleshooting](#validation-and-troubleshooting)
- [Maintenance notes](#maintenance-notes)

## At a glance

| Macro | Main responsibility | Input | Output |
|---|---|---|---|
| `safe_ts(expression)` | Accept only non-empty timestamp text with a timezone marker, then attempt a safe parse | A SQL expression | `TIMESTAMP_TZ` expression; `NULL` when the guard or parse fails |
| `generate_schema_name(custom_schema_name, node)` | Select the destination schema name for a dbt model | dbt's custom schema value and node | A schema name string |
| `json_field(expression, path, output_type='text')` | Extract one or more nested object keys from a Snowflake `VARIANT` expression | A SQL expression, a key or key list, and output type | `VARCHAR` by default, or the extracted `VARIANT` value |

## How adapter dispatch works

`safe_ts` and `json_field` are written as dispatch wrappers. Each wrapper calls:

```jinja
adapter.dispatch('<macro_name>')(...)
```

This lets dbt select an implementation appropriate to the active database adapter. The supplied files define these implementations:

- `snowflake__safe_ts`
- `snowflake__json_field`

The generic wrapper is the public macro that models should call. For example, models call `safe_ts(...)`, not `snowflake__safe_ts(...)` directly.

**Adapter support is not automatic.** The files provided contain Snowflake implementations only. Running the project against another adapter requires a compatible implementation and appropriate dispatch configuration. `generate_schema_name` does not use adapter dispatch in the supplied code.

---

## `safe_ts` — timezone-aware timestamp parsing

### Purpose

`safe_ts` provides a consistent, defensive way to convert a SQL expression into a Snowflake `TIMESTAMP_TZ`. It is designed for timestamp values arriving as text where a timezone indicator is required.

Instead of directly casting every value, the macro first checks that the value is non-empty and has a timezone marker. It then uses Snowflake's `TRY_TO_TIMESTAMP_TZ` conversion function.

### Public interface

```jinja
{{ safe_ts(expression) }}
```

- `expression` is a SQL expression supplied as a Jinja argument, such as a column name or another SQL expression.
- The expression is converted to `VARCHAR` for trimming and validation.
- The macro returns a SQL expression. It does not evaluate a timestamp in Python or during dbt rendering.

Example:

```jinja
select
    {{ safe_ts('event_timestamp') }} as event_timestamp
from {{ ref('stg_raw_events') }}
```

Here, `'event_timestamp'` is the macro argument containing the SQL expression. The generated SQL refers to the column `event_timestamp`; it is not a SQL string literal containing the column name.

### Snowflake implementation, step by step

The Snowflake implementation renders a `CASE` expression with two guards:

1. **Convert to text and trim whitespace.** It evaluates `TRIM((expression)::VARCHAR)`.
2. **Reject null or blank input.** `NULLIF(..., '') IS NOT NULL` ensures an empty string is not passed to the timestamp parser.
3. **Require a timezone marker.** `REGEXP_LIKE` checks the trimmed text against the pattern:

   ```regex
   .*([Zz]|[+-][0-9]{2}:[0-9]{2})
   ```

   The accepted marker forms represented by this pattern are `Z`, `z`, or a numeric offset in `+HH:MM` / `-HH:MM` form.
4. **Attempt conversion safely.** When both guards pass, the macro calls `TRY_TO_TIMESTAMP_TZ(trimmed_value)`.
5. **Return a typed null otherwise.** When the value is null, blank, or does not satisfy the timezone-marker check, the expression returns `NULL::TIMESTAMP_TZ`.

Conceptually, the SQL is:

```sql
CASE
    WHEN NULLIF(TRIM((event_timestamp)::VARCHAR), '') IS NOT NULL
     AND REGEXP_LIKE(
             TRIM((event_timestamp)::VARCHAR),
             '.*([Zz]|[+-][0-9]{2}:[0-9]{2})'
         )
    THEN TRY_TO_TIMESTAMP_TZ(TRIM((event_timestamp)::VARCHAR))
    ELSE NULL::TIMESTAMP_TZ
END
```

### Expected behavior

| Input example | Behavior from the macro's guards |
|---|---|
| `2026-11-18T15:00:00Z` | Passes the non-empty and `Z` marker checks; conversion is attempted |
| `2026-11-18T15:00:00+05:30` | Passes the non-empty and offset marker checks; conversion is attempted |
| `2026-11-18T15:00:00-04:00` | Passes the non-empty and offset marker checks; conversion is attempted |
| `NULL` | Returns `NULL::TIMESTAMP_TZ` |
| Empty or whitespace-only text | Returns `NULL::TIMESTAMP_TZ` |
| `2026-11-18 15:00:00` | Does not contain the required marker; returns `NULL::TIMESTAMP_TZ` |
| Text with a timezone marker but an invalid timestamp | `TRY_TO_TIMESTAMP_TZ` is attempted and can return `NULL` rather than raising a conversion error |

The examples describe the macro's validation path; successful parsing still depends on the value being valid input for Snowflake's timestamp parser.

### Why require a timezone marker?

A timestamp without an offset does not state which timezone its clock time belongs to. This macro deliberately avoids silently treating timezone-naive text as a timezone-aware timestamp. Values that do not carry one of the marker forms above are returned as typed `NULL` and should be investigated or handled by an explicit upstream policy.

### Important boundaries

- This macro does **not** infer a timezone for values that lack one.
- It does **not** repair malformed timestamp strings.
- It does **not** provide a fallback to `TIMESTAMP_NTZ` or `TIMESTAMP_LTZ`.
- It does **not** log rejected values; it produces SQL output only.
- It expects a SQL expression, not a Python datetime object.
- The accepted offset shape in the guard is specifically `+HH:MM` or `-HH:MM`; forms such as `+HHMM` are not represented by the supplied pattern.

---

## `generate_schema_name` — dbt model schema naming

### Purpose

`generate_schema_name` is dbt's project-level schema naming hook. dbt calls it when determining the schema in which a model should be built.

The supplied implementation uses a simple two-branch rule:

- If a model has a `custom_schema_name`, trim its leading and trailing whitespace and use that value as the schema name.
- If no custom schema is supplied (`None`), use `target.schema` from the active dbt target/profile.

### Implementation

```jinja
{% macro generate_schema_name(custom_schema_name, node) %}
    {% if custom_schema_name is not none %}
        {{ custom_schema_name | trim }}
    {% else %}
        {{ target.schema }}
    {% endif %}
{% endmacro %}
```

### Examples

Assume the active dbt target has:

```yaml
schema: ANALYTICS_DEV
```

| Model configuration | Value passed to macro | Resulting schema name |
|---|---|---|
| No custom schema configured | `None` | `ANALYTICS_DEV` |
| Custom schema configured as `STAGING` | `STAGING` | `STAGING` |
| Custom schema configured as `  MARTS  ` | `  MARTS  ` | `MARTS` |

### Important behavior: custom schema replaces the target schema

This implementation returns the custom schema by itself. It does **not** concatenate the target schema and custom schema. For example, custom schema `MARTS` produces `MARTS`, not `ANALYTICS_DEV_MARTS`.

That is a meaningful project convention and should be considered when configuring model-level `schema` values and when deploying to multiple environments. Environment separation must be provided by the target schema for models without a custom schema, or by the chosen custom schema itself for models that set one.

### What the macro does not do

- It does not append the target schema to a custom schema.
- It does not add prefixes or suffixes based on environment, package, folder, or model name.
- It does not inspect `node`; the second argument is accepted to satisfy dbt's macro interface but is unused in this implementation.
- It does not create the schema in Snowflake; schema creation and privileges are managed by the database/dbt execution environment.

---

## `json_field` — nested Snowflake VARIANT extraction

### Purpose

`json_field` standardizes extraction of fields from a Snowflake `VARIANT` expression. It supports a single object key or a sequence of nested object keys and allows the caller to request either text output or the native extracted `VARIANT` value.

This is useful when semi-structured event payloads have fields nested at different levels and models should not repeatedly hand-write nested `GET()` calls and casts.

### Public interface

```jinja
{{ json_field(expression, path, output_type='text') }}
```

| Argument | Meaning |
|---|---|
| `expression` | SQL expression representing the semi-structured value, for example `payload` |
| `path` | One key as a string, or an ordered list/sequence of nested key names |
| `output_type` | `text` by default; `variant` or the compatibility alias `jsonb` returns the extracted value without a text cast |

### Single-level extraction

```jinja
{{ json_field('payload', 'event_name') }}
```

Conceptual compiled SQL:

```sql
GET(payload, 'event_name')::VARCHAR
```

The default output type is `text`, so the result is cast to `VARCHAR`.

### Nested extraction

For nested fields, pass each object key as a separate path segment:

```jinja
{{ json_field('payload', ['context', 'device', 'type']) }}
```

Conceptual compiled SQL:

```sql
GET(GET(GET(payload, 'context'), 'device'), 'type')::VARCHAR
```

The macro builds the nested expression from left to right. Each path segment becomes another `GET(previous_expression, 'key')` call.

### Returning VARIANT instead of text

```jinja
{{ json_field('payload', ['context', 'device'], 'variant') }}
```

Conceptual compiled SQL:

```sql
GET(GET(payload, 'context'), 'device')
```

No `::VARCHAR` cast is appended for `variant` output. The extracted value remains a Snowflake semi-structured value, which can be further navigated or processed by Snowflake SQL.

### Supported output types

| `output_type` | Compiled result |
|---|---|
| `text` | Appends `::VARCHAR` to the nested `GET()` expression. This is the default. |
| `variant` | Returns the nested `GET()` expression without an explicit cast. |
| `jsonb` | Accepted as a migration/compatibility alias; behaves the same as `variant`. |
| Any other value | Raises a dbt compiler error. |

Although `jsonb` is accepted for compatibility with existing macro calls, it does not create a PostgreSQL JSONB value. The implementation is Snowflake-specific and returns Snowflake's `VARIANT` expression when this option is used.

### Path validation and key escaping

The Snowflake implementation applies the following rules:

1. If `path` is a string, it is converted into a one-element path list. For example, `'event_name'` means one key named `event_name`.
2. Otherwise, the supplied path is treated as a sequence of path segments.
3. An empty path raises a compiler error: `json_field requires at least one path segment.`
4. Each segment is converted to a string.
5. Single quotes inside a key are escaped by doubling them before the key is inserted as a SQL string literal.
6. The macro constructs one `GET()` call per segment.
7. The `text` output type appends `::VARCHAR`; `variant` and `jsonb` do not.

### Dotted strings are not split automatically

This call:

```jinja
{{ json_field('payload', 'context.device.type') }}
```

is treated as a request for one key whose literal name is `context.device.type`. It does **not** mean three nested keys.

For nested navigation, use:

```jinja
{{ json_field('payload', ['context', 'device', 'type']) }}
```

### Important boundaries

- The supplied implementation uses Snowflake `GET()` for key-based extraction.
- It does not parse dotted notation into path segments.
- It does not implement array-index navigation; each segment is rendered as a quoted key string.
- It does not apply fallback values, defaults, or `COALESCE` when a key is absent.
- It does not validate that the supplied `expression` is a `VARIANT` column; it generates SQL and relies on Snowflake to validate the expression at execution/compilation time.
- The `expression` argument is inserted as SQL. Pass a trusted SQL expression, not untrusted user input.

---

## How the macros fit together

The three macros solve different concerns in the dbt transformation layer:

```mermaid
flowchart TD
    A[dbt model SQL] --> B[json_field]
    A --> C[safe_ts]
    A --> D[generate_schema_name]
    B --> E[Extract fields from VARIANT]
    C --> F[Parse timezone-bearing timestamps]
    D --> G[Choose destination schema]
    E --> H[Compiled Snowflake SQL]
    F --> H
    G --> I[Model relation location]
    H --> I
```

A typical model may use `json_field` to read an event attribute and `safe_ts` to interpret a timestamp attribute. Separately, dbt uses `generate_schema_name` to determine the destination schema for the model. The examples below are illustrative; the supplied macro files alone do not establish which current project models invoke them.

```jinja
select
    {{ json_field('payload', ['actor', 'user_id']) }} as user_id,
    {{ json_field('payload', ['event', 'name']) }} as event_name,
    {{ safe_ts("GET(payload, 'event_timestamp')") }} as event_timestamp
from {{ ref('stg_raw_events') }}
```

In the illustrative example:

- `json_field` extracts nested values from a semi-structured expression.
- `safe_ts` applies the timezone-aware parsing rule to a timestamp expression.
- dbt separately invokes `generate_schema_name` when deciding where the model relation belongs.

---

## Validation and troubleshooting

### `safe_ts` produces NULL for a value that looks like a timestamp

Check whether the value includes a timezone marker accepted by the macro (`Z`, `z`, `+HH:MM`, or `-HH:MM`). A timezone-naive value is intentionally rejected by the guard. Also check whether the complete timestamp string is valid for `TRY_TO_TIMESTAMP_TZ`.

### A custom schema is not prefixed with the target schema

That is the current implementation's expected behavior. A non-`None` custom schema is returned directly after trimming. The macro does not append `target.schema`.

### `json_field` returns NULL or an unexpected value

Check the actual Snowflake `VARIANT` structure and confirm that every supplied path segment is an exact object key. If the intended path is nested, pass a list of segments instead of a dotted string. For example, use `['context', 'device']`, not `'context.device'`.

### dbt reports an unsupported output type

Only `text`, `variant`, and `jsonb` are accepted by the supplied implementation. The compiler error message mentions `text` and `variant`, but `jsonb` is also accepted as a compatibility alias in the conditional.

### Adapter dispatch cannot find an implementation

The supplied dispatch implementations are named for Snowflake. Confirm that the project is running with the Snowflake adapter and that the macros are in a dbt-discovered macros directory. Another adapter needs its own compatible implementation.

### Suggested checks after changing a macro

Run the project's normal dbt validation workflow after a macro change. At minimum, compile the affected models with the configured dbt profile and inspect the compiled SQL to confirm the generated `GET()`, timestamp `CASE`, casts, and destination schema are as intended. Run the relevant model tests/build in the target environment before merging.

---

## Maintenance notes

- Keep model-facing calls on the generic names `safe_ts` and `json_field`; this preserves the adapter-dispatch boundary.
- If adding another adapter, add and test that adapter's implementation rather than embedding adapter-specific SQL in the generic wrapper.
- If timestamp formats change, update the timezone-marker guard and add representative tests for accepted and rejected formats. Do not silently broaden parsing without agreeing on the project's timezone policy.
- If nested JSON array access is needed, add and test an explicit array-index strategy rather than assuming the current key-based `GET()` loop supports it.
- Changes to `generate_schema_name` can move relations between schemas. Treat naming changes as deployment-impacting changes and verify the compiled relation names for models with and without custom schemas.
- The macro files do not create database objects, grant permissions, or load source data; they generate SQL/Jinja output for dbt.

