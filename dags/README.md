# SaaS Product Usage Analytics – Airflow Ingestion Orchestration

## 1. Overview

This Airflow DAG orchestrates the end-to-end ingestion, transformation, and reconciliation workflow for the SaaS Product Usage Analytics pipeline. It coordinates the existing Python ingestion script, Snowflake audit and logging operations, dbt transformations, and independent data-completeness controls.

A batch is never marked `SUCCEEDED` in `OPS.RUN_LOG` until ingestion, summary validation, dbt transformations, producer-to-storage accounting, and global Bronze-to-dbt reconciliation all pass.

The DAG executes six sequential stages:

**A0 → A1 → A2 → A2.1 → A3 → A4**

### Key responsibilities

- Validate batch identity, manifest location, and replay authorization.
- Prevent duplicate successful executions using `OPS.RUN_LOG`.
- Wait for the expected S3 manifest via a deferrable sensor.
- Execute the existing ingestion Python script as an isolated subprocess.
- Validate the ingestion JSON summary and persist execution counters.
- Execute the existing dbt project in an isolated runtime directory.
- Reconcile producer-declared manifest files against Snowflake audit records.
- Verify every source record has exactly one terminal destination (Bronze or structural rejects).
- Perform global Bronze-to-dbt reconciliation across all historical batches.
- Commit `SUCCEEDED` to `OPS.RUN_LOG` only after all reconciliation checks pass.

### DAG properties

| Property | Value |
|---|---|
| DAG ID | `saas_product_usage_analytics_ingestion` |
| Owner | `data-engineering` |
| Schedule | Manual (`None`) |
| Catchup | Disabled |
| Maximum active runs | 1 |
| Start date | January 1, 2026 (UTC) |
| Source storage | Amazon S3 |
| Data warehouse | Snowflake |
| Transformation framework | dbt (`dbt-snowflake`) |
| Execution model | Sequential |

---

## Contents

- [1. Overview](#1-overview)
- [2. Architecture and execution flow](#2-architecture-and-execution-flow)
- [3. Batch identity and manifest resolution](#3-batch-identity-and-manifest-resolution)
- [4. Snowflake connection and transaction management](#4-snowflake-connection-and-transaction-management)
- [5. A0 – Idempotent RUN_LOG execution gate](#5-a0--idempotent-run_log-execution-gate)
- [6. A1 – Wait for S3 manifest](#6-a1--wait-for-s3-manifest)
- [7. A2 – Execute the existing ingestion script](#7-a2--execute-the-existing-ingestion-script)
- [8. A2.1 – Validate ingestion summary and update RUN_LOG](#8-a21--validate-ingestion-summary-and-update-run_log)
- [9. A3 – Execute the existing dbt project](#9-a3--execute-the-existing-dbt-project)
- [10. A4 – Independent data reconciliation](#10-a4--independent-data-reconciliation)
- [11. Final RUN_LOG success transition](#11-final-run_log-success-transition)
- [12. Task failure callback and RUN_LOG lifecycle](#12-task-failure-callback-and-run_log-lifecycle)
- [13. Retry and timeout strategy](#13-retry-and-timeout-strategy)
- [14. Idempotency and recovery design](#14-idempotency-and-recovery-design)
- [15. Environment variables and configuration](#15-environment-variables-and-configuration)
- [16. Required Airflow connections and runtime dependencies](#16-required-airflow-connections-and-runtime-dependencies)
- [17. Snowflake database objects and least-privilege grants](#17-snowflake-database-objects-and-least-privilege-grants)
- [18. Logging and observability](#18-logging-and-observability)
- [19. Scope boundaries](#19-scope-boundaries)

---

## 2. Architecture and execution flow

```mermaid
flowchart TD
    A["A0: Execution Gate<br/>(OPS.RUN_LOG -> STARTED)"] --> B["A1: Wait for S3 Manifest<br/>(Deferrable S3KeySensor)"]
    B --> C["A2: Execute Ingestion Script<br/>(Subprocess)"]
    C --> D["A2.1: Validate Summary &<br/>Update RUN_LOG Counters"]
    D --> E["A3: Execute dbt Build<br/>(dbt-venv Subprocess)"]
    E --> F["A4: Independent Reconciliation<br/>(Check A + Check B)"]
    F --> G["OPS.RUN_LOG: SUCCEEDED"]

    C -.->|JSON summary via XCom| D
    C -.->|JSON summary via XCom| F
    A -.->|Task failure callback| FAIL["OPS.RUN_LOG: FAILED"]
    B -.->|Task failure callback| FAIL
    C -.->|Task failure callback| FAIL
    D -.->|Task failure callback| FAIL
    E -.->|Task failure callback| FAIL
    F -.->|Task failure callback| FAIL
```

### Stage responsibilities

| Stage | Airflow task ID | Operator | Primary responsibility |
|---|---|---|---|
| A0 | `a0_execution_gate` | `ShortCircuitOperator` | Execution identity validation and `RUN_LOG` idempotency |
| A1 | `a1_wait_for_manifest` | `S3KeySensor` | Wait for the expected S3 manifest object |
| A2 | `a2_execute_ingestion` | `PythonOperator` | Execute the existing Python ingestion script |
| A2.1 | `a2_1_validate_ingestion_summary` | `PythonOperator` | Validate the A2 JSON summary and persist `RUN_LOG` counters |
| A3 | `a3_run_dbt_build` | `PythonOperator` | Execute `dbt build` on the existing dbt project |
| A4 | `a4_reconcile_and_mark_success` | `PythonOperator` | Reconcile audit, Bronze, rejects, and dbt; mark `RUN_LOG` `SUCCEEDED` |

Downstream tasks execute only after their upstream task succeeds.

---

## 3. Batch identity and manifest resolution

`batch_id` is the primary identifier for an ingestion execution. It is supplied via Airflow Trigger UI `params` (with `dag_run.conf` retained as a fallback for CLI/API triggers).

### Batch ID validation

Accepted identifier pattern:

```regex
^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$
```

Allowed characters: letters (`A-Z`, `a-z`), digits (`0-9`), periods (`.`), underscores (`_`), and hyphens (`-`). Spaces and path separators are rejected.

### Manifest resolution

The manifest location is derived from trusted deployment configuration rather than user-supplied parameters:

```text
Bucket: AIRFLOW_ALLOWED_MANIFEST_BUCKET
Key:    manifests/<batch_id>.json
```

Example: `s3://<configured-bucket>/manifests/batch_001.json`

If `manifest_bucket` or `manifest_key` is supplied in `dag_run.conf`, it is checked against the derived values and rejected on mismatch.

### Normal and replay execution identity

| Execution mode | Expected `dag_run_id` | Replay metadata (`replay_id`, `replay_reason`) |
|---|---|---|
| Normal CLI/API convention | `batch__<batch_id>` | Forbidden |
| Manual Airflow UI trigger | `manual__<timestamp>` (Airflow-generated) | Forbidden |
| Controlled replay | `batch__<batch_id>__replay__<replay_id>` | Both required (`replay_id` must match `_IDENTIFIER_PATTERN`, `replay_reason` must be non-empty) |

---

## 4. Snowflake connection and transaction management

Orchestration-level Snowflake queries (A0, A2.1, A4, and the failure callback) connect using `snowflake-connector-python` with `autocommit=False`, `login_timeout=15`, and `network_timeout=60`.

### Credential resolution priority

`_resolve_snowflake_auth()` resolves `(user, password, role)` as a matched tuple in the following priority order:

| Priority | Environment variables | Purpose |
|---:|---|---|
| 1 | `SNOW_ORCHESTRATOR_USER`, `SNOW_ORCHESTRATOR_PASSWORD`, `SNOW_ORCHESTRATOR_ROLE` | Dedicated least-privilege orchestration credentials *(recommended)* |
| 2 | `SNOW_LOADER_USER`, `SNOW_LOADER_PASSWORD`, `SNOW_LOADER_ROLE` | Fallback loader credentials (used only if all three are set) |
| 3 | `SNOW_USER`, `SNOW_PASSWORD`, `SNOW_ROLE` | Final fallback credentials |

If any `SNOW_ORCHESTRATOR_*` variable is set, all three must be provided or connection setup fails immediately.

> **RBAC security boundary:** In Docker and production deployments, always configure dedicated least-privilege `SNOW_ORCHESTRATOR_*` credentials. Never inject `ACCOUNTADMIN` (`SNOW_USER` / `SNOW_PASSWORD` / `SNOW_ROLE`) into Airflow containers.

Required connection parameters: `SNOW_ACCOUNT`, `SNOW_DATABASE`, `SNOW_WAREHOUSE`, plus the resolved `(user, password, role)` tuple.

### Transaction management

Database operations run inside an explicit context manager (`_snowflake_transaction`) with connections closed in `finally` blocks:

```mermaid
flowchart LR
    B[BEGIN] --> E[Execute SQL]
    E -->|Success| C[COMMIT]
    E -->|Exception| R[ROLLBACK]
    C --> CL[Close Cursor & Connection]
    R --> CL
```

---

## 5. A0 – Idempotent RUN_LOG execution gate

- **Function:** `execution_gate()`
- **Operator:** `ShortCircuitOperator`
- **Snowflake table:** `OPS.RUN_LOG`

### Execution process

1. Validate `batch_id`, `dag_run_id`, replay metadata, and trusted manifest location.
2. Connect to Snowflake and run `MERGE INTO ops.run_log` keyed on `(dag_id, dag_run_id)`.
   - When not matched, inserts `(dag_id, dag_run_id, batch_id, status='STARTED', started_at=CURRENT_TIMESTAMP())`.
   - When matched, leaves the existing record untouched.
3. Read back the persisted row and verify:
   - Exactly one row exists for `(dag_id, dag_run_id)`.
   - Persisted `dag_id` and `dag_run_id` match the current execution.
   - Persisted `batch_id` (if non-null) matches the supplied `batch_id`.
4. Evaluate persisted `status`:

| Existing `status` | A0 behavior |
|---|---|
| `STARTED` | Return `True` — proceed to downstream tasks |
| `SUCCEEDED` | Return `False` — short-circuit and skip downstream tasks |
| `FAILED` | Raise `AirflowFailException` — requires a new authorized replay DAG run |
| Any other status | Raise `AirflowFailException` |

---

## 6. A1 – Wait for S3 manifest

- **Task ID:** `a1_wait_for_manifest`
- **Operator:** `S3KeySensor`

| Configuration | Value |
|---|---|
| AWS connection ID | `aws_default` |
| Bucket | `AIRFLOW_ALLOWED_MANIFEST_BUCKET` (resolved at DAG parse time) |
| Object key | `{{ 'manifests/' ~ params['batch_id'] ~ '.json' }}` |
| Deferrable | `True` (executes on `airflow-triggerer`) |
| Poke interval | 15 seconds |
| Sensor timeout | 300 seconds (5 minutes) |
| Retries | 0 |

A1 verifies manifest availability only; manifest schema parsing and file validation are delegated to A2.

---

## 7. A2 – Execute the existing ingestion script

- **Function:** `run_ingestion()`
- **Operator:** `PythonOperator`

A2 invokes the existing ingestion script as a separate Python subprocess using `sys.executable`.

### Script location and invocation

- **Default path:** `/opt/airflow/scripts/ingestion/ingestion_S3-SF.py` *(override via `INGESTION_SCRIPT_PATH`)*
- **Command:**

```bash
python <INGESTION_SCRIPT_PATH> \
    --batch-id <batch_id> \
    --manifest-bucket <trusted_bucket> \
    --manifest-key manifests/<batch_id>.json \
    --execution-mode airflow
```

### Pre-execution checks

1. Re-validate batch and manifest identity.
2. Confirm worker `S3_BUCKET` is configured and matches `AIRFLOW_ALLOWED_MANIFEST_BUCKET`.
3. Confirm the ingestion script file exists inside the worker container.
4. Confirm `INGESTION_TIMEOUT_SECONDS` is a positive integer strictly less than `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS`.

### Subprocess isolation and exit-code handling

Runs with `shell=False`, `cwd="/opt/airflow"`, `stdin=subprocess.DEVNULL`, and separate `stdout`/`stderr` capture (UTF-8). `stdout` is reserved exclusively for the JSON summary; `stderr` is forwarded to the Airflow task logger with an `[ingestion]` prefix.

| Exit code | Interpretation | Airflow behavior |
|---|---|---|
| `0` | Ingestion succeeded | Parse single JSON object from `stdout` and return via XCom |
| `1` | Recognized transient infrastructure failure | Raise `AirflowException` (bounded retry permitted) |
| `2` or `3` | Non-retryable failure | Raise `AirflowFailException` (fail immediately) |
| `< 0` | Terminated by OS signal | Log signal name/number; raise `AirflowFailException` |
| Timeout (`INGESTION_TIMEOUT_SECONDS`) | Subprocess exceeded inner deadline | Forward `stderr`; raise `AirflowException` |
| Any other code | Unexpected failure | Raise `AirflowFailException` |

---

## 8. A2.1 – Validate ingestion summary and update RUN_LOG

- **Functions:** `validate_ingestion_summary()`, `validate_and_update_run_log()`
- **Operator:** `PythonOperator`
- **Snowflake table:** `OPS.RUN_LOG`

Pulls the JSON summary returned by `a2_execute_ingestion` via XCom and validates the complete contract before persisting counters.

### Contract validation rules

1. **Top-level structure:** Must be a JSON object containing `manifest_summary` and `invocation_summary` objects, and must **not** contain a duplicate top-level `batch_id`.
2. **Manifest summary:**
   - `batch_id` matches the validated DAG `batch_id`.
   - `schema_version` is in `SUPPORTED_MANIFEST_SCHEMA_VERSIONS` (default `1.0`).
   - `created_at` is a valid ISO-8601 timestamp.
   - `files` is a non-empty list with length ≤ `INGESTION_MAX_MANIFEST_FILE_ENTRIES`.
   - `expected_records_total` equals the sum of `files[].record_count` (within signed 64-bit BIGINT range).
3. **Per-file entries (`manifest_summary.files[]`):**
   - `file_key`: unique relative path (no leading `/`), starts with `<S3_SOURCE_PREFIX>/` (default `source/`), ends with `.ndjson`.
   - `record_count` and `size_bytes`: non-negative BIGINT integers.
   - `sha256`: 64-character hexadecimal string.
   - `version_id`: omitted/`None`, or a non-empty string.
4. **Invocation counters (`invocation_summary`):** All six counters (`files_discovered`, `files_loaded`, `files_skipped`, `files_failed`, `records_loaded_this_run`, `records_rejected_this_run`) must be non-negative BIGINT integers satisfying:
   - `files_discovered == len(files)`
   - `files_loaded + files_skipped + files_failed == files_discovered`
   - `files_failed == 0`
   - `ingestion_reconciliation_passed is True`
   - `records_loaded_this_run + records_rejected_this_run <= expected_records_total`
5. **XCom size bound:** `len(json.dumps(summary, ensure_ascii=True).encode("utf-8")) <= INGESTION_MAX_XCOM_SUMMARY_BYTES`.

### Conditional RUN_LOG update

Verifies all 15 expected columns exist in `INFORMATION_SCHEMA.COLUMNS` for `OPS.RUN_LOG`, then executes:

```sql
UPDATE ops.run_log
SET batch_id = %s,
    files_discovered = %s,
    files_loaded = %s,
    files_skipped = %s,
    files_failed = %s,
    records_loaded = %s,
    records_rejected = %s,
    updated_at = CURRENT_TIMESTAMP()
WHERE dag_id = %s
  AND dag_run_id = %s
  AND status = 'STARTED';
```

Exactly one row must be updated; otherwise the task inspects the persisted status and raises `AirflowFailException`.

---

## 9. A3 – Execute the existing dbt project

- **Function:** `run_dbt_build()`
- **Operator:** `PythonOperator`

Executes `dbt build` once using the dedicated dbt virtual environment so dbt dependencies remain isolated from Airflow.

### Execution setup

- **Project & profiles directories:** `DBT_PROJECT_DIR` and `DBT_PROFILES_DIR` (both default to `/opt/airflow/dbt`, verified to contain `dbt_project.yml` and `profiles.yml`).
- **Executable:** `DBT_EXECUTABLE` (default `/home/airflow/dbt-venv/bin/dbt`, verified executable).
- **Per-run isolated artifacts:**
  ```text
  /tmp/saas_product_analytics_dbt/<sanitized_dag_run_id>/target/
  /tmp/saas_product_analytics_dbt/<sanitized_dag_run_id>/logs/
  ```
- **Command:**
  ```bash
  <DBT_EXECUTABLE> build \
      --project-dir <project_dir> \
      --profiles-dir <profiles_dir> \
      --target-path <runtime_target_dir> \
      --log-path <runtime_log_dir> \
      --no-use-colors
  ```
- Combined `stdout`/`stderr` is streamed into Airflow task logs with a `[dbt]` prefix.

### Timeout and failure classification

- `DBT_SUBPROCESS_TIMEOUT_SECONDS` must be strictly less than `DBT_TASK_TIMEOUT_SECONDS`. A dbt subprocess timeout raises `AirflowFailException` (not retried).
- Non-zero exit codes are inspected against transient connectivity markers (`could not connect to snowflake`, `250001`, `connection refused`, `connection timed out`, `read timed out`, `timeout expired`, `connection reset by peer`, `connection aborted`, `failed to establish a new connection`, `temporary failure in name resolution`, `502 bad gateway`, `503 service unavailable`, `504 gateway timeout`, `429 too many requests`).
  - **Marker matched:** raises `AirflowException` (1 bounded retry permitted).
  - **All other failures (SQL, config, tests, unclassified):** raises `AirflowFailException` (no retry).

---

## 10. A4 – Independent data reconciliation

- **Function:** `reconcile_and_mark_success()`
- **Operator:** `PythonOperator`

Re-pulls and re-validates the A2 XCom summary via `validate_ingestion_summary()`, then runs Check A, Check B, and the final `RUN_LOG` update inside a single Snowflake transaction.

### 10.1 Check A1 – Exact manifest-to-audit completeness

**Table:** `OPS.INGESTION_AUDIT` (scoped to trusted `source_bucket`, current `batch_id`, and manifest `file_keys`)

- Every manifest file must have **exactly one** audit row.
- That audit row must belong to the current `batch_id` with `status = 'LOADED'`.
- No unexpected audit files may be registered under the current `batch_id`.
- Immutable metadata must match the manifest exactly (case-insensitive for `sha256`):

| Manifest field | `OPS.INGESTION_AUDIT` column |
|---|---|
| `schema_version` | `manifest_schema_version` |
| `record_count` | `expected_record_count` |
| `size_bytes` | `expected_size_bytes` |
| `sha256` | `source_sha256` |
| `version_id` | `source_version_id` |

### 10.2 Check A2/A3 – Terminal record accounting

**Tables:** `RAW.RAW_EVENTS` (Bronze) and `OPS.INGEST_REJECTS` (structural rejects)

Combines Bronze and reject records by source-row identity `(source_object_key, source_row_number)` for the current manifest files and enforces:

- Zero duplicate Bronze identities (`bronze_occurrences > 1`).
- Zero duplicate reject identities (`reject_occurrences > 1`).
- Zero cross-table overlaps (`bronze_occurrences > 0 AND reject_occurrences > 0`).
- Per-file exact accounting: `bronze_distinct_records + reject_distinct_records == expected_record_count`.
- Batch aggregate accounting: `current_batch_bronze_total + current_batch_reject_total == expected_records_total`.

### 10.3 Check B – Global Bronze-to-dbt reconciliation

**Tables:** `RAW.RAW_EVENTS` LEFT JOIN `INTERMEDIATE.INT_BATCH_RECONCILIATION` by `batch_id`

Unlike Check A (current batch only), Check B evaluates **every batch currently present in Bronze**. Every Bronze batch must satisfy:

1. `reconciliation_row_count == 1`
2. `model_raw_record_count == actual_raw_record_count`
3. `all_rows_reconciled is True` (`BOOLAND_AGG(is_reconciled)`)
4. Non-negative, non-null integer classification counts balancing exactly:
   ```text
   valid_unique_count + business_duplicate_count + invalid_count + conflicting_count == actual_raw_record_count
   ```
5. `unclassified_record_count == 0`

**Zero-Bronze all-reject batches:** Validated completely by Check A; because no rows enter `RAW.RAW_EVENTS`, they do not require a row in `INT_BATCH_RECONCILIATION`.

---

## 11. Final RUN_LOG success transition

Inside the same Snowflake transaction, after Check A and Check B pass, A4 updates `OPS.RUN_LOG`:

```sql
UPDATE ops.run_log
SET status = 'SUCCEEDED',
    ended_at = CURRENT_TIMESTAMP(),
    reconciliation_passed = TRUE,
    updated_at = CURRENT_TIMESTAMP()
WHERE dag_id = %s
  AND dag_run_id = %s
  AND status = 'STARTED';
```

### Idempotent success handling

If `rowcount != 1`, A4 reads the persisted `status`:

| Persisted `status` | Behavior |
|---|---|
| `SUCCEEDED` | Returns `run_log_status = "SUCCEEDED_IDEMPOTENT"` (handles worker crash after commit before Airflow acknowledgment) |
| `FAILED` | Raises `AirflowFailException` (requires a new authorized replay DAG run) |
| Missing or other | Raises `AirflowFailException` |

---

## 12. Task failure callback and RUN_LOG lifecycle

`mark_run_log_failed()` is registered in `default_args["on_failure_callback"]`, making it a **task-level failure callback inherited by every task in the DAG**. It fires whenever a task enters final failure (after exhausting retries or immediately upon `AirflowFailException`).

### Behavior

1. Resolves `dag_id`, `dag_run_id`, `batch_id`, and the exception message (null bytes escaped, truncated to 4,000 characters).
2. Conditionally updates `OPS.RUN_LOG` only when `status = 'STARTED'`:
   ```sql
   UPDATE ops.run_log
   SET batch_id = COALESCE(batch_id, %s),
       status = 'FAILED',
       ended_at = CURRENT_TIMESTAMP(),
       reconciliation_passed = FALSE,
       error_message = %s,
       updated_at = CURRENT_TIMESTAMP()
   WHERE dag_id = %s
     AND dag_run_id = %s
     AND status = 'STARTED';
   ```
3. Never overwrites a terminal `SUCCEEDED` or `FAILED` row.
4. Catches and logs any Snowflake error on a best-effort basis so it never masks the original Airflow task failure.

---

## 13. Retry and timeout strategy

| Task | Retries | Retry delay | Timeout configuration |
|---|---:|---:|---|
| A0 (`a0_execution_gate`) | 2 | 30s | Airflow default |
| A1 (`a1_wait_for_manifest`) | 0 | N/A | 300s sensor timeout (`execution_timeout` default) |
| A2 (`a2_execute_ingestion`) | 2 | 30s | `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` (inner: `INGESTION_TIMEOUT_SECONDS`) |
| A2.1 (`a2_1_validate_ingestion_summary`) | 2 | 30s | 2 minutes |
| A3 (`a3_run_dbt_build`) | 1 | 60s | `DBT_TASK_TIMEOUT_SECONDS` (inner: `DBT_SUBPROCESS_TIMEOUT_SECONDS`) |
| A4 (`a4_reconcile_and_mark_success`) | 1 | 30s | 15 minutes |

- **Retryable (`AirflowException`):** Snowflake connection/operational errors (A0, A2.1, A4), ingestion exit code `1` or timeout (A2), recognized transient dbt Snowflake connectivity errors (A3).
- **Non-retryable (`AirflowFailException`):** Invalid batch/replay identity, malformed XCom summary, ingestion exit codes `2`/`3`/signal, missing scripts or `dbt` binary, dbt SQL/config/test/timeout failures, A4 reconciliation mismatches, and Snowflake SQL/privilege errors (`ProgrammingError`).

---

## 14. Idempotency and recovery design

1. **Execution gate (A0):** `(dag_id, dag_run_id)` uniquely identifies each execution in `OPS.RUN_LOG`; already-`SUCCEEDED` runs short-circuit cleanly.
2. **State-guarded transitions:** A2.1, A4, and `mark_run_log_failed` all restrict updates to `WHERE status = 'STARTED'`.
3. **Immutable `FAILED` runs:** Clearing/retrying a task on a run already marked `FAILED` in `OPS.RUN_LOG` is blocked by A0 and A4. Recovery requires triggering a new DAG run (`manual__...` or controlled replay `batch__<batch_id>__replay__<replay_id>`).
4. **Post-commit retry safety:** A4 treats an already-committed `SUCCEEDED` row for the same `dag_run_id` as `SUCCEEDED_IDEMPOTENT`.

---

## 15. Environment variables and configuration

### 15.1 DAG processor (required at DAG parse time)

| Variable | Requirement | Purpose |
|---|---|---|
| `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` | Required (`> 0`) | Outer A2 Airflow `execution_timeout` |
| `DBT_TASK_TIMEOUT_SECONDS` | Required (`> 0`) | Outer A3 Airflow `execution_timeout` |
| `DBT_SUBPROCESS_TIMEOUT_SECONDS` | Required (`> 0`, `< DBT_TASK_TIMEOUT_SECONDS`) | Inner dbt subprocess timeout |
| `AIRFLOW_ALLOWED_MANIFEST_BUCKET` | Required | Trusted S3 bucket bound into A1's `S3KeySensor` at parse time |

### 15.2 Airflow worker (A2 / A2.1 / A4 runtime)

| Variable | Requirement | Default / rule |
|---|---|---|
| `AIRFLOW_ALLOWED_MANIFEST_BUCKET` | Required | Trusted manifest bucket |
| `S3_BUCKET` | Required | Must match `AIRFLOW_ALLOWED_MANIFEST_BUCKET` |
| `INGESTION_TIMEOUT_SECONDS` | Required | Positive integer `< AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` |
| `INGESTION_MAX_MANIFEST_FILE_ENTRIES` | Required | Positive integer upper bound on manifest files |
| `INGESTION_MAX_XCOM_SUMMARY_BYTES` | Required | Positive integer upper bound on serialized XCom JSON |
| `INGESTION_SCRIPT_PATH` | Optional | Default: `/opt/airflow/scripts/ingestion/ingestion_S3-SF.py` |
| `SUPPORTED_MANIFEST_SCHEMA_VERSIONS` | Optional | Default: `1.0` (comma-separated list) |
| `S3_SOURCE_PREFIX` | Optional | Default: `source` |

### 15.3 AWS credentials (`airflow-triggerer` and `airflow-worker`)

| Variable | Purpose |
|---|---|
| `AWS_ACCESS_KEY_ID` | IAM access key for deferrable S3 sensor (A1) and S3 ingestion (A2) |
| `AWS_SECRET_ACCESS_KEY` | IAM secret key |
| `AWS_DEFAULT_REGION` / `AWS_REGION` | AWS region for the S3 bucket |
| `AIRFLOW_CONN_AWS_DEFAULT` | Configured as `aws://` to use the Boto3 environment credential chain |

### 15.4 Snowflake orchestration credentials (`airflow-worker`)

| Variable | Purpose |
|---|---|
| `SNOW_ACCOUNT`, `SNOW_DATABASE`, `SNOW_WAREHOUSE` | Shared Snowflake target settings |
| `SNOW_ORCHESTRATOR_USER`, `SNOW_ORCHESTRATOR_PASSWORD`, `SNOW_ORCHESTRATOR_ROLE` | Dedicated orchestration credentials *(preferred; all three required if any is set)* |
| `SNOW_LOADER_USER`, `SNOW_LOADER_PASSWORD`, `SNOW_LOADER_ROLE` | Loader credentials (used by A2 ingestion script; fallback for orchestration only if `SNOW_ORCHESTRATOR_*` is unset) |
| `SNOW_USER`, `SNOW_PASSWORD`, `SNOW_ROLE` | Code-level fallback only — **do not inject `ACCOUNTADMIN` credentials into Docker containers** |

### 15.5 dbt configuration (`airflow-worker`)

| Variable | Requirement | Default / purpose |
|---|---|---|
| `DBT_PROJECT_DIR` | Optional | Default: `/opt/airflow/dbt` |
| `DBT_PROFILES_DIR` | Optional | Default: `/opt/airflow/dbt` |
| `DBT_EXECUTABLE` | Optional | Default: `/home/airflow/dbt-venv/bin/dbt` |
| `SNOW_DBT_USER`, `SNOW_DBT_PASSWORD`, `SNOW_DBT_ROLE` | Required by `profiles.yml` | Dedicated least-privilege dbt credentials (e.g., `SAAS_DBT_TRANSFORMER`) |

---

## 16. Required Airflow connections and runtime dependencies

- **Airflow Connection:** `aws_default` (configured via `AIRFLOW_CONN_AWS_DEFAULT=aws://`) with `s3:ListBucket` / `s3:GetObject` access to `AIRFLOW_ALLOWED_MANIFEST_BUCKET`.
- **Airflow Python environment:** `apache-airflow`, `apache-airflow-providers-amazon`, `apache-airflow-providers-standard`, `snowflake-connector-python`, plus ingestion script dependencies (`boto3`, `python-dotenv`).
- **Isolated dbt environment (`/home/airflow/dbt-venv`):** `dbt-core` and `dbt-snowflake`, with `/opt/airflow/dbt` mounted containing `dbt_project.yml` and `profiles.yml`.

---

## 17. Snowflake database objects and least-privilege grants

The DAG assumes these Snowflake objects already exist (provisioned separately by infrastructure setup and dbt). It executes no DDL.

| Schema | Object | Used by | Minimum `SNOW_ORCHESTRATOR_ROLE` privilege |
|---|---|---|---|
| `OPS` | `RUN_LOG` | A0, A2.1, A4, failure callback | `SELECT`, `INSERT`, `UPDATE` |
| `OPS` | `INGESTION_AUDIT` | A4 (Check A1) | `SELECT` |
| `OPS` | `INGEST_REJECTS` | A4 (Check A2/A3) | `SELECT` |
| `RAW` | `RAW_EVENTS` | A4 (Check A2/A3, Check B) | `SELECT` |
| `INTERMEDIATE` | `INT_BATCH_RECONCILIATION` | A4 (Check B) | `SELECT` (plus `USAGE` on schema `INTERMEDIATE` and future tables) |

The orchestrator role also requires `USAGE` on the target warehouse, database, and the `OPS`, `RAW`, and `INTERMEDIATE` schemas.

---

## 18. Logging and observability

- Standard Python `logging` with `[ingestion]` (A2) and `[dbt]` (A3) prefixes on forwarded subprocess output.
- Structured milestone logs emit `dag_run_id`, `batch_id`, manifest bucket/key, timeouts, serialized XCom byte size, per-batch Bronze/reject counts, globally reconciled Bronze batch counts, and final `run_log_status`.
- `show_return_value_in_logs=False` is set on all four `PythonOperator` tasks (**A2, A2.1, A3, and A4**) to prevent dumping large payloads into task logs.

---

## 19. Scope boundaries

| Component | Owned responsibilities | Explicitly excluded |
|---|---|---|
| **Airflow DAG** | Identity validation, S3 manifest sensing, `RUN_LOG` lifecycle, subprocess orchestration & timeouts, XCom summary validation, A4 independent reconciliation | Manifest JSON parsing, S3 NDJSON reading, `COPY INTO`, dbt SQL modeling, Snowflake DDL |
| **Ingestion Script (A2)** | Manifest parsing, SHA-256/size/row-count validation, S3-to-Snowflake loading, `INGESTION_AUDIT` & `INGEST_REJECTS` writes, returning JSON summary on `stdout` | `OPS.RUN_LOG` management, dbt execution |
| **dbt Project (A3)** | Staging, Intermediate classification & batch reconciliation, Silver partitioning, Gold SCD/fact models, Metrics aggregations | Ingestion orchestration, S3 file checks, `OPS.RUN_LOG` status transitions |