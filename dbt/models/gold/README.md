# Gold Layer Models

This directory contains the Gold-layer dbt models that expose event-level analytics with historical user context.

The two models have complementary responsibilities:

- **`dim_users_scd`** builds a Type 2-style user dimension from detected user-state transitions. Each row represents one effective-dated version of a user's tracked attributes.
- **`fct_events`** builds an event-level fact table from validated events and attaches the historically applicable user version when the temporal match is unambiguous.

Both models explicitly configure dbt to create tables in the `gold` schema.

---

## 1. Models at a glance

| Model | Materialization | Grain | Main responsibility |
|---|---|---|---|
| `dim_users_scd` | Table | One row per user-state version | Preserve the history of `plan`, `region`, and `user_segment` with effective dates |
| `fct_events` | Table | One row per valid event, assuming `event_id` is unique | Enrich each event with its event-time user version and ambiguity status |

### Data lineage

```mermaid
flowchart TD
    A[valid_events] --> F[fct_events]
    B[int_user_state_changes] --> D[dim_users_scd]
    C[int_user_state_ambiguities] --> D
    D --> F
    B --> F
    C --> F
```

`fct_events` depends on `dim_users_scd`, so the dimension is a required upstream model for the fact model. Both models also consume intermediate state/ambiguity information, directly or through the dimension.

---

## 2. `dim_users_scd.sql` — Historical user dimension

### Purpose

`dim_users_scd` turns detected user-state changes into effective-dated user versions. Instead of storing only the latest observed values for a user, the model preserves each state that the upstream change model identifies as a genuine transition.

The tracked attributes in this model are:

- `plan`
- `region`
- `user_segment`

The output allows downstream models to ask which tracked user state was effective at a particular event timestamp.

### Input

| Input | How it is used |
|---|---|
| `int_user_state_changes` | Supplies user state observations. Only rows where `is_state_change = TRUE` become dimension versions. |
| `int_user_state_ambiguities` | Identifies ambiguity observations that fall inside a version's effective window. |

The model does not independently infer whether a state changed. It relies on the upstream `is_state_change` flag.

### Transformation logic

#### Step 1 — Select genuine state transitions

The `state_transitions` CTE reads `user_id`, `event_ts`, `plan`, `region`, and `user_segment` from `int_user_state_changes`, filters to `is_state_change = TRUE`, and renames `event_ts` to `valid_from`.

Each retained row starts a new version for that user.

#### Step 2 — Calculate version boundaries

The `version_boundaries` CTE uses:

```sql
LEAD(valid_from) OVER (
    PARTITION BY user_id
    ORDER BY valid_from
) AS valid_to
```

For each user, the next transition timestamp becomes the current version's `valid_to`.

The resulting interval convention is:

- `valid_from` is inclusive.
- `valid_to` is exclusive.
- The last version has `valid_to = NULL`, meaning that no later transition is currently present in the input history.

For example:

| user_id | valid_from | valid_to | Meaning |
|---|---|---|---|
| U-100 | 2026-01-01 09:00 | 2026-02-10 14:30 | First observed state version |
| U-100 | 2026-02-10 14:30 | 2026-04-05 11:15 | Second observed state version |
| U-100 | 2026-04-05 11:15 | `NULL` | Latest/current version |

The timestamps above are illustrative only.

#### Step 3 — Generate a deterministic version key

The `version_identity` CTE creates `user_sk` using an MD5 hash of a JSON array containing:

1. `user_id`
2. `valid_from`, formatted in UTC to microsecond precision (`FF6`) and rendered with a trailing `Z`

Conceptually:

```sql
MD5(
    TO_JSON(
        ARRAY_CONSTRUCT(
            user_id,
            TO_CHAR(
                CONVERT_TIMEZONE('UTC', valid_from),
                'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"'
            )
        )
    )
) AS user_sk
```

The UTC formatting is intended to prevent differences in Snowflake session time-zone settings from changing the generated version identity for the same logical user and effective timestamp.

This is a deterministic hash key, not a Snowflake sequence or identity column. A version's key is based on its user and start timestamp; changing the tracked attributes without changing those inputs does not, by itself, change the key.

#### Step 4 — Flag versions containing ambiguity observations

The `ambiguity_flags` CTE joins `int_user_state_ambiguities` to the generated version windows using the same half-open interval convention:

```sql
a.event_ts >= v.valid_from
AND (
    a.event_ts < v.valid_to
    OR v.valid_to IS NULL
)
```

A version receives `has_ambiguous_gap = TRUE` when at least one ambiguity observation for that user falls inside its effective window. The final `LEFT JOIN` and `COALESCE(..., FALSE)` make the flag false when no matching ambiguity row exists.

This flag marks the version window; it does not split the version into additional dimension rows.

### Output columns

| Column | Description |
|---|---|
| `user_sk` | Deterministic hash identifying this user version, derived from `user_id` and UTC-formatted `valid_from` |
| `user_id` | Business identifier for the user |
| `plan` | Plan value associated with this state version |
| `region` | Region value associated with this state version |
| `user_segment` | User segment associated with this state version |
| `valid_from` | Inclusive timestamp at which this version starts |
| `valid_to` | Exclusive timestamp at which this version ends; `NULL` for the final version |
| `is_current` | `TRUE` when `valid_to IS NULL`; otherwise `FALSE` |
| `has_ambiguous_gap` | `TRUE` when an ambiguity observation falls within this version's effective window |

### What this model provides

- Historical versions of the tracked user attributes.
- Effective dates that support point-in-time joins.
- A stable, deterministic identifier for each user version.
- A current-version indicator derived from the open-ended validity interval.
- An ambiguity indicator for versions whose effective window contains an ambiguity observation.

### Important assumptions and edge cases

1. **Transition timestamps should be unique per user.** The window orders only by `valid_from`. If two state-change rows for one user have the same timestamp, their relative order is not fully specified by this SQL and the resulting intervals may be ambiguous.
2. **The upstream state-change flag is authoritative.** Rows with `is_state_change = FALSE` are excluded from the dimension.
3. **A `NULL valid_to` means no later transition exists in the supplied history.** It does not prove that the user will never change again.
4. **Ambiguity does not create a new version.** The model attaches a boolean flag to an existing version window.
5. **The SQL does not deduplicate state transitions.** Any required deduplication must be handled upstream or added as an explicit rule.

---

## 3. `fct_events.sql` — Event fact with historical user attribution

### Purpose

`fct_events` creates the Gold event-level dataset. It starts with validated events and attempts to attach the `user_sk` for the user version that was effective when each event occurred.

The model deliberately avoids assigning a dimension key when an event falls inside a user-state ambiguity window. It also avoids choosing arbitrarily when the temporal dimension join returns more than one matching version.

### Inputs

| Input | How it is used |
|---|---|
| `valid_events` | Supplies the event rows and event/user attributes for the fact output |
| `dim_users_scd` | Supplies effective-dated user versions used for point-in-time attribution |
| `int_user_state_ambiguities` | Supplies timestamps at which user-state attribution became ambiguous |
| `int_user_state_changes` | Supplies subsequent timestamps used to determine when an ambiguity window ends |

### Transformation logic

#### Step 1 — Read validated events

The `valid_events` CTE selects these columns from `ref('valid_events')`:

- `event_id`
- `user_id`
- `event_ts`
- `event_name`
- `plan`
- `region`
- `user_segment`
- `feature_name`

This model does not repeat the upstream event-validation logic; it consumes the `valid_events` relation.

#### Step 2 — Count temporal dimension matches

The `dimension_match_counts` CTE left-joins each event to `dim_users_scd` using:

```sql
e.user_id = d.user_id
AND e.event_ts >= d.valid_from
AND (
    e.event_ts < d.valid_to
    OR d.valid_to IS NULL
)
```

This is a point-in-time join. An event matches a user version when the event timestamp is within that version's half-open validity interval.

For each `event_id`, the CTE calculates:

- `dimension_match_count` — number of matched non-null `user_sk` values.
- `matched_user_sk` — `MIN(user_sk)` from the matching dimension rows.

The final model uses `matched_user_sk` only when the match count is exactly one. It does not select an arbitrary version when multiple versions match.

#### Step 3 — Construct user-state ambiguity windows

The `ambiguity_windows` CTE reads ambiguity observations from `int_user_state_ambiguities` and looks for later timestamps in `int_user_state_changes` for the same user:

```sql
s.user_id = a.user_id
AND s.event_ts > a.event_ts
```

`MIN(s.event_ts)` becomes `resolved_at`, the first subsequent timestamp returned by `int_user_state_changes`.

Each ambiguity observation therefore defines a time window:

- Start: `ambiguous_from`, inclusive.
- End: `resolved_at`, exclusive.
- If there is no subsequent state-change timestamp, the window remains open-ended.

The query uses the first later timestamp from `int_user_state_changes`; it does not add an `is_state_change = TRUE` predicate in this CTE. The exact content of that upstream relation therefore matters to the resolution boundary.

#### Step 4 — Identify events inside ambiguity windows

The `ambiguous_events` CTE joins events to ambiguity windows by user and timestamp:

```sql
e.user_id = w.user_id
AND e.event_ts >= w.ambiguous_from
AND (
    e.event_ts < w.resolved_at
    OR w.resolved_at IS NULL
)
```

An event is considered ambiguous when it occurs at or after an ambiguity observation and before the first later resolution timestamp. If no resolution timestamp exists, all later events for that user remain inside that window.

The CTE groups by `event_id` so the final join can identify affected events.

#### Step 5 — Derive `user_sk` and `user_state_status`

The final `CASE` expressions apply the attribution rules:

| Condition | `user_sk` | `user_state_status` |
|---|---|---|
| Event is in an ambiguity window | `NULL` | `AMBIGUOUS` |
| Not ambiguous and exactly one SCD version matches | Matched `user_sk` | `KNOWN` |
| Not ambiguous and zero SCD versions match | `NULL` | `KNOWN` |
| Not ambiguous and multiple SCD versions match | `NULL` | `KNOWN` |

The last two rows are important: in the current SQL, `KNOWN` means that the event was **not identified as being inside an ambiguity window**. It does not guarantee that a dimension version was found. A missing or multiple temporal dimension match still produces `user_sk = NULL` and `user_state_status = 'KNOWN'`.

### Output columns

| Column | Description |
|---|---|
| `event_id` | Event identifier from `valid_events` |
| `user_id` | Business identifier for the event's user |
| `event_ts` | Original event timestamp |
| `event_date_utc` | Date derived after converting `event_ts` to UTC |
| `event_name` | Event name/type |
| `plan` | Plan attribute carried by the valid event |
| `region` | Region attribute carried by the valid event |
| `user_segment` | User segment carried by the valid event |
| `feature_name` | Feature associated with the event |
| `user_sk` | Matching SCD version key, or `NULL` when attribution is ambiguous or the temporal match count is not exactly one |
| `user_state_status` | `AMBIGUOUS` for events in ambiguity windows; `KNOWN` for all other events under the current CASE logic |

### UTC event date

The model calculates:

```sql
CAST(
    CONVERT_TIMEZONE('UTC', e.event_ts)
    AS DATE
) AS event_date_utc
```

This creates a date attribute using the UTC-converted event timestamp. It is separate from the original `event_ts`, which is also retained in the fact output.

### What this model provides

- An event-level analytical table sourced from `valid_events`.
- Event date in UTC for date-based reporting.
- Point-in-time attribution to a historically valid user dimension version.
- Protection against assigning a user version during identified ambiguity windows.
- A match-count guard that prevents an arbitrary `user_sk` choice when zero or multiple dimension versions match.

### Important assumptions and edge cases

1. **`event_id` should uniquely identify an event.** The model groups match counts and ambiguity flags by `event_id`, then joins those CTEs back to the event rows by `event_id`. Duplicate event IDs can combine match information across rows or multiply the result.
2. **The SCD interval convention is half-open.** Events at `valid_from` match that version; events exactly at `valid_to` do not match the version that just ended.
3. **No-match and multiple-match cases are not separately labelled.** Both return a null `user_sk`, but receive `KNOWN` unless the event is also in an ambiguity window.
4. **Ambiguity windows are inclusive at the start and exclusive at the end.** An event exactly at `resolved_at` is outside that particular window.
5. **A later row in `int_user_state_changes` closes the ambiguity window.** This model does not independently validate whether the subsequent row represents a qualifying state change; it trusts the contents of that intermediate relation.
6. **The final event rows are joined to `dimension_match_counts` using `event_id`.** This reinforces the need for event ID uniqueness in the input.

---

## 4. How the two models work together

The dimension and fact models solve different parts of historical attribution:

1. `dim_users_scd` turns true user-state transitions into effective-dated versions.
2. `fct_events` compares each event timestamp with those version intervals.
3. If exactly one version matches and the event is not ambiguous, the fact receives that version's `user_sk`.
4. If the event is ambiguous, the fact deliberately leaves `user_sk` null and labels the event `AMBIGUOUS`.
5. The fact retains the event's own `plan`, `region`, and `user_segment` columns from `valid_events`; the SQL does not replace those columns with the dimension attributes.

This design lets consumers distinguish the event's recorded attributes from the historical dimension version key assigned to the event.

---

## 5. Example analytical queries

### Count events by event date and event type

```sql
SELECT
    event_date_utc,
    event_name,
    COUNT(*) AS event_count
FROM gold.fct_events
GROUP BY event_date_utc, event_name
ORDER BY event_date_utc, event_name;
```

### Review event attribution status

```sql
SELECT
    user_state_status,
    COUNT(*) AS event_count,
    COUNT(user_sk) AS events_with_user_sk,
    COUNT_IF(user_sk IS NULL) AS events_without_user_sk
FROM gold.fct_events
GROUP BY user_state_status;
```

This query is useful because `KNOWN` does not currently imply a non-null `user_sk`.

### Inspect user history

```sql
SELECT
    user_id,
    user_sk,
    plan,
    region,
    user_segment,
    valid_from,
    valid_to,
    is_current,
    has_ambiguous_gap
FROM gold.dim_users_scd
WHERE user_id = '<user-id>'
ORDER BY valid_from;
```

### Measure events with no unambiguous SCD key

```sql
SELECT
    COUNT(*) AS total_events,
    COUNT_IF(user_sk IS NULL) AS events_without_user_sk,
    COUNT_IF(user_state_status = 'AMBIGUOUS') AS ambiguous_events,
    COUNT_IF(user_state_status = 'KNOWN' AND user_sk IS NULL)
        AS known_status_without_dimension_key
FROM gold.fct_events;
```

---

## 6. Building the Gold models

Run both models together from the dbt project directory:

```bash
dbt build --select dim_users_scd fct_events
```

The `ref('dim_users_scd')` dependency in `fct_events` tells dbt that the dimension is upstream of the fact, so dbt can build the selected models in dependency order.

To build only the dimension:

```bash
dbt build --select dim_users_scd
```

To build only the fact and any required upstream dependencies, use:

```bash
dbt build --select +fct_events
```

The commands above assume the dbt profile, target, and Snowflake connection are already configured for the intended environment.

---

## 7. Recommended data tests

The SQL files define the transformations described above. They do not themselves show dbt schema tests, so the following are **recommended tests to configure separately**, not claims about tests already present in this project.

### `dim_users_scd`

- `user_sk` is not null and unique.
- `user_id` is not null.
- `valid_from` is not null.
- `valid_to` is null or greater than `valid_from`.
- At most one row per user has `is_current = TRUE`.
- No overlapping validity intervals exist for a user.
- `is_current` agrees with whether `valid_to` is null.

### `fct_events`

- `event_id` is not null and unique, if that is the intended event grain.
- `user_id` and `event_ts` meet the upstream event contract.
- `user_state_status` is limited to `KNOWN` and `AMBIGUOUS`.
- Events marked `AMBIGUOUS` have `user_sk IS NULL`.
- A non-null `user_sk` relates to a row in `dim_users_scd`.
- Every non-null `user_sk` is temporally valid for the event timestamp.
- Track separately the count of `KNOWN` events with a null `user_sk` so missing/multiple dimension matches are visible.

### Cross-model reconciliation

- Compare `fct_events` row count with `valid_events` row count, provided `event_id` uniqueness holds and the intended fact grain is one row per valid event.
- Detect users with multiple current SCD versions.
- Detect duplicate state transitions for the same user and `valid_from` timestamp.
- Detect events with more than one temporal SCD match.
- Track event counts by `user_state_status` and by whether `user_sk` is null.

---

## 8. Operational and maintenance notes

- Both models use `{{ config(schema='gold', materialized='table') }}`. They are table-materialized models in the Gold schema, not incremental models in the supplied SQL.
- `fct_events` depends on `valid_events`, `dim_users_scd`, `int_user_state_ambiguities`, and `int_user_state_changes`.
- `dim_users_scd` depends on `int_user_state_changes` and `int_user_state_ambiguities`.
- Changes to the semantics of `is_state_change` can change the generated SCD versions and, consequently, event attribution.
- Changes to the contents or timing of ambiguity rows can change `has_ambiguous_gap` in the dimension and `user_state_status` in the fact.
- Changes to `user_id` or the UTC-normalized `valid_from` value change the generated `user_sk` input and therefore the resulting hash.
- Because `fct_events` uses event IDs to connect its CTEs, event ID uniqueness is a key modeling assumption.

### Design question to consider

The current `user_state_status` CASE distinguishes only `AMBIGUOUS` from `KNOWN`. It does not distinguish `KNOWN` with one valid dimension match from `KNOWN` with zero or multiple dimension matches. If downstream consumers need those states to be operationally distinct, consider adding explicit statuses such as `UNMATCHED` and `MULTIPLE_MATCHES` in a future model revision. That would be a change to model behavior, not merely a documentation update.

---

## 9. Summary

`dim_users_scd` preserves the history of selected user attributes as effective-dated versions. `fct_events` uses those versions to attach historical user context to valid events while withholding the dimension key for events inside detected ambiguity windows.

Together, these Gold models provide a point-in-time user attribution layer for SaaS product usage analytics, with explicit handling for ambiguous user-state periods and non-unique temporal dimension matches.
