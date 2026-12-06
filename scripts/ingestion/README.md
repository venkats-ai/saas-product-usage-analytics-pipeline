# S3 NDJSON to Snowflake Bronze Ingestion

A manifest-driven Python ingestion utility that reads immutable NDJSON objects from Amazon S3, validates each source file and record, and loads accepted records into Snowflake Bronze while preserving rejected records and maintaining a per-file audit trail.

The same script supports two execution modes:

- **Standalone mode** discovers all eligible manifests beneath the configured S3 manifest prefix and manages its own `OPS.RUN_LOG` lifecycle.
- **Airflow mode** processes exactly one explicitly identified manifest. Airflow owns the DAG-level `OPS.RUN_LOG` lifecycle, while this script returns a bounded JSON execution summary through standard output.

> **Scope:** This script performs ingestion and read-only schema validation. It does not create or alter Snowflake databases, schemas, tables, constraints, ownership, or privileges. Those infrastructure responsibilities belong to `pre_infra_setup.py`.

---

## Table of contents

1. [Purpose and responsibilities](#1-purpose-and-responsibilities)
2. [Architecture](#2-architecture)
3. [Execution modes](#3-execution-modes)
4. [S3 manifest contract](#4-s3-manifest-contract)
5. [End-to-end processing lifecycle](#5-end-to-end-processing-lifecycle)
6. [NDJSON record validation](#6-ndjson-record-validation)
7. [Snowflake loading strategy](#7-snowflake-loading-strategy)
8. [Audit state, immutability, and concurrency](#8-audit-state-immutability-and-concurrency)
9. [Reconciliation and data-quality guarantees](#9-reconciliation-and-data-quality-guarantees)
10. [Snowflake schema dependencies](#10-snowflake-schema-dependencies)
11. [Configuration reference](#11-configuration-reference)
12. [Prerequisites and dependencies](#12-prerequisites-and-dependencies)
13. [Running the ingestion script](#13-running-the-ingestion-script)
14. [Airflow integration contract](#14-airflow-integration-contract)
15. [Logging and exit codes](#15-logging-and-exit-codes)
16. [Failure handling and recovery](#16-failure-handling-and-recovery)
17. [Operational troubleshooting](#17-operational-troubleshooting)
18. [Security and operational considerations](#18-security-and-operational-considerations)
19. [Implementation boundaries](#19-implementation-boundaries)

---

## 1. Purpose and responsibilities

The script implements the ingestion boundary between producer-generated S3 files and Snowflake Bronze.

Its responsibilities are:

- Discover eligible manifests in standalone mode, or accept one explicit manifest in Airflow mode.
- Validate manifest structure, schema version, timestamps, file paths, record counts, byte sizes, SHA-256 checksums, and optional S3 version IDs.
- Treat `(SOURCE_BUCKET, SOURCE_OBJECT_KEY)` as the immutable source-file identity.
- Register new files in `OPS.INGESTION_AUDIT` before loading them.
- Download source objects and verify their size, checksum, and non-empty-line count against the manifest.
- Parse NDJSON records using strict JSON handling and validate whether each record can be represented in Snowflake `VARIANT`.
- Separate valid records from structural or Snowflake-incompatible records.
- Bulk-load valid records into `RAW.RAW_EVENTS` and preserve rejected rows in `OPS.INGEST_REJECTS`.
- Use Snowflake transactions and an audit-row DML lock to prevent concurrent workers from loading the same file at the same time.
- Read back the loaded row counts and reconcile them against the manifest and validation counts.
- Mark the file audit row `LOADED` only after the load and count checks succeed.
- Reconcile the exact file set and persisted per-file counts for each batch.
- In standalone mode, write run-level status and counters to `OPS.RUN_LOG`.
- In Airflow mode, emit a JSON summary suitable for the DAG's XCom validation and run-log update steps.

### What this script does not do

- It does not generate synthetic events or publish source files/manifests to S3.
- It does not transform Bronze data into Silver or Gold models.
- It does not execute dbt; the Airflow DAG runs dbt separately.
- It does not create or repair Snowflake infrastructure.
- It does not implement the Airflow DAG itself.

---

## 2. Architecture

### High-level data flow

```mermaid
flowchart TD
    P[Producer publishes immutable NDJSON objects] --> M[Producer publishes batch manifest]
    M --> D[Ingestion reads manifest]
    D --> V[Validate manifest contract]
    V --> A[Register or inspect OPS.INGESTION_AUDIT]
    A --> S[Download source object from S3]
    S --> I[Verify size, SHA-256 and record count]
    I --> R[Parse and validate NDJSON records]
    R -->|Valid records| VS[Write valid CSV spool]
    R -->|Rejected records| RS[Write reject CSV spool]
    VS --> ST[Upload spool files to Snowflake user stage @~]
    RS --> ST
    ST --> L[Acquire audit-row DML lock]
    L --> C1[COPY valid rows to RAW.RAW_EVENTS]
    L --> C2[COPY rejected rows to OPS.INGEST_REJECTS]
    C1 --> RC[Read back counts and reconcile]
    C2 --> RC
    RC --> U[Update OPS.INGESTION_AUDIT to LOADED]
    U --> BR[Reconcile manifest file set and batch totals]
    BR --> OUT[Return success / execution summary]
```

### Main Snowflake objects

| Object | Role in this script |
|---|---|
| `RAW.RAW_EVENTS` | Stores accepted source records as `VARIANT`, together with batch, file, row, hash, version, and audit lineage. |
| `OPS.INGEST_REJECTS` | Stores raw representations and rejection reasons for records that cannot be loaded into the Bronze `VARIANT` column. |
| `OPS.INGESTION_AUDIT` | Tracks one immutable source-file identity, its manifest metadata, processing state, attempt count, persisted record counts, and reconciliation result. |
| `OPS.RUN_LOG` | Tracks an execution at DAG-run level. Standalone mode manages this lifecycle; Airflow mode leaves it to the DAG. |

### Source identity

A source file is identified by the pair:

```text
(SOURCE_BUCKET, SOURCE_OBJECT_KEY)
```

The object key is not treated as a mutable filename. Once a file identity is registered, incoming manifest metadata is compared with the stored audit metadata. A changed file should be published under a **new S3 object key**, rather than replacing the content associated with an existing key.

---

## 3. Execution modes

The CLI supports `standalone` and `airflow` modes.

| Behavior | Standalone mode | Airflow mode |
|---|---|---|
| Manifest selection | Lists objects under `S3_MANIFEST_PREFIX` and filters by `S3_MANIFEST_SUFFIX`. | Receives one `--manifest-key` and processes only that manifest. |
| Batch selection | Processes every valid manifest discovered in the configured prefix. | Processes the single requested `--batch-id`. |
| Run log ownership | Creates and updates its own `OPS.RUN_LOG` row when not running in an Airflow-managed context. | Airflow owns `OPS.RUN_LOG`; the script does not create or finalize the DAG run row. |
| File audit | Uses `OPS.INGESTION_AUDIT` for each file. | Uses the same file-level audit table. |
| Batch reconciliation | Runs for each manifest that has no file-processing failure. | Runs for the selected manifest before returning success. |
| Output | Human-readable logs on standard error and process exit status. | Human-readable logs on standard error and one JSON summary on standard output after success. |
| Failure contract | Returns `0` for a successful run and `1` for a failed run. | Returns `0`, `1`, `2`, or `3` so the Airflow wrapper can distinguish retryable from non-retryable failures. |

### Standalone mode

Standalone mode is intended for direct execution and controlled local or operational runs. It:

1. Validates Snowflake settings and opens a Snowflake connection.
2. Initializes the `RunLog` adapter and starts a run row unless Airflow context variables indicate that Airflow owns run-log state.
3. Checks the required Snowflake ingestion tables and columns.
4. Validates S3 settings and lists manifest objects using the S3 paginator.
5. Reads and validates each discovered manifest. A malformed manifest is recorded as a run error; other valid manifests can still be processed.
6. Rejects duplicate `batch_id` values published by more than one manifest.
7. Processes each file in each accepted manifest.
8. Runs batch-to-audit reconciliation for a batch only if none of its files failed processing.
9. Updates `OPS.RUN_LOG` with the final status, file counters, record counters, reconciliation flag, and any error summary.

The standalone run is `FAILED` when manifest errors, file failures, or reconciliation failures are present. The script returns `1` in that case.

### Airflow mode

Airflow mode is intended to be called by the `a2_execute_ingestion` task in the orchestration DAG. It:

1. Requires an explicit batch ID, manifest bucket, and manifest key.
2. Validates that the requested bucket equals the configured `S3_BUCKET`.
3. Validates that the manifest key matches the configured manifest prefix, batch ID, and suffix.
4. Reads and validates only that manifest and checks that its body `batch_id` equals the requested batch ID.
5. Checks XCom inventory capacity before downloading any event-data object.
6. Processes the manifest's files and reconciles the batch.
7. Returns a structured JSON summary on standard output only after the batch succeeds.

Airflow mode does not scan the whole manifest prefix and does not own the DAG-level `OPS.RUN_LOG` lifecycle.

---

## 4. S3 manifest contract

The script ingests only files explicitly listed in a valid manifest. It does not infer batch membership by scanning the source prefix.

### S3 layout

The default prefixes and suffix are:

```text
s3://<S3_BUCKET>/
├── manifests/
│   └── <batch_id>.json
└── source/
    └── <producer-generated-file>.ndjson
```

These values are configurable:

- `S3_MANIFEST_PREFIX` defaults to `manifests/`.
- `S3_MANIFEST_SUFFIX` defaults to `.json`.
- `S3_SOURCE_PREFIX` defaults to `source/`.

Prefixes are normalized to have no leading slash and exactly one trailing slash when non-empty.

### Required manifest structure

The manifest root must be a JSON object with:

| Field | Requirement |
|---|---|
| `batch_id` | Non-empty string identifying the producer batch. |
| `schema_version` | String included in `SUPPORTED_MANIFEST_SCHEMA_VERSIONS`. |
| `created_at` | Non-empty ISO-8601 timestamp with an explicit timezone offset. |
| `files` | Non-empty array of file-entry objects. |

Each `files[]` entry must contain:

| Field | Requirement |
|---|---|
| `file_key` | Relative S3 object key under the configured source prefix; must end in `.ndjson`; must be unique within the manifest. |
| `record_count` | Non-negative signed 64-bit integer representing the number of non-empty NDJSON lines. |
| `size_bytes` | Non-negative signed 64-bit integer representing the exact object size in bytes. |
| `sha256` | 64-character hexadecimal SHA-256 checksum. |
| `version_id` | Optional non-empty S3 object version ID. |

The code parses manifest JSON without accepting non-standard JSON constants such as `NaN` or `Infinity`.

### Example manifest

The following is an illustrative contract example. Replace the values with metadata for the actual S3 object; in particular, the byte count, record count, SHA-256, and optional version ID must match the source object.

```json
{
  "batch_id": "batch_2026_12_06_001",
  "schema_version": "1.0",
  "created_at": "2026-12-06T08:30:00+05:30",
  "files": [
    {
      "file_key": "source/events_001.ndjson",
      "record_count": 2,
      "size_bytes": 184,
      "sha256": "<64-character-hexadecimal-sha256>",
      "version_id": "<optional-s3-version-id>"
    }
  ]
}
```

### Manifest validation rules

The script rejects a manifest when any of these conditions is true:

- The document root is not a JSON object.
- `batch_id` is missing, blank, or not a string.
- The schema version is not supported.
- `created_at` is invalid or has no timezone offset.
- `files` is missing, not an array, or empty.
- A file entry is not an object.
- A file key is blank, absolute (starts with `/`), outside the configured source prefix, or does not end in `.ndjson`.
- The same file key appears more than once in a manifest.
- A record count or size is not a non-negative 64-bit integer. Boolean values are not accepted as integers.
- A SHA-256 value is not exactly 64 hexadecimal characters.
- An optional version ID is present but blank or not a string.

`record_count` is validated against the number of non-empty lines in the downloaded object. Blank lines are ignored for that logical record count.

---

## 5. End-to-end processing lifecycle

### 5.1 Load configuration

The script resolves configuration from process environment variables and loads a project-root `.env` file using `python-dotenv`.

Settings are represented by the `Settings` dataclass. Snowflake and S3 validation are separated so that execution can validate the systems at the appropriate stage.

### 5.2 Validate Snowflake schema (read-only)

Before loading, the script queries the configured database's `INFORMATION_SCHEMA.COLUMNS` and checks the required columns in:

- `RAW.RAW_EVENTS`
- `OPS.INGESTION_AUDIT`
- `OPS.INGEST_REJECTS`

It also verifies that `RAW.RAW_EVENTS.PAYLOAD` is `VARIANT` and checks for mandatory, non-null columns that are not covered by the ingestion mapping, a default, or an identity definition.

A mismatch raises `SchemaContractError`. The script reports the mismatch and does not issue DDL to repair it.

### 5.3 Discover or resolve a manifest

- Standalone mode paginates `ListObjectsV2` results under `S3_MANIFEST_PREFIX`, retaining keys whose lowercase suffix matches `S3_MANIFEST_SUFFIX`.
- Airflow mode validates and reads the one manifest key supplied on the command line.

The manifest is downloaded as UTF-8 and parsed using strict manifest JSON parsing.

### 5.4 Check source-file audit identity

For each manifest file, the script queries `OPS.INGESTION_AUDIT` by `SOURCE_BUCKET` and `SOURCE_OBJECT_KEY`.

If an audit record exists:

- More than one matching row is treated as a data-integrity error.
- Manifest metadata is compared with the stored metadata.
- If status is `LOADED` and metadata matches, the file is skipped.
- If status is `PENDING` or `FAILED`, the file is eligible to be processed again.
- Any other status is treated as unexpected.

If no record exists, the script inserts a `PENDING` audit record using an atomic `MERGE`, then reads it back and verifies its metadata.

### 5.5 Download and verify the S3 object

The source object is downloaded into a temporary working directory.

If the manifest includes `version_id`, the S3 download requests that specific object version. The transfer configuration uses:

- Multipart threshold: 8 MiB.
- Multipart chunk size: 8 MiB.
- Maximum download concurrency: 8.
- Download retry attempts: 5.

After download, the script calculates:

- Actual byte size.
- SHA-256 checksum.
- Number of non-empty lines.

All three values must match the manifest. A mismatch raises `FileIntegrityError` and prevents the file from being loaded.

### 5.6 Validate and split records

The script reads the downloaded file in binary mode, one physical line at a time. It creates two local CSV spool files:

- `valid.csv` for records that can be loaded into Snowflake `VARIANT`.
- `rejects.csv` for records that fail structural or Snowflake compatibility validation.

Each non-empty source line is assigned its original physical line number for lineage. The pre-load accounting rule is:

```text
non-empty source lines = valid records + rejected records
```

### 5.7 Upload spool files to Snowflake stage

The script uploads each non-empty spool file to a unique path under the Snowflake loader user's personal stage, `@~`.

The stage path includes a generated UUID so concurrent work does not reuse the same staging directory. The valid and reject spool files are stored in separate subdirectories.

`PUT` happens before the Snowflake DML transaction because stage upload is not part of the table transaction.

### 5.8 Claim the audit row and load atomically

Before loading rows, the script sets the Snowflake session lock timeout using `AUDIT_ROW_LOCK_TIMEOUT_MS` and starts a transaction.

It attempts to claim the audit row by updating only a row whose status is `PENDING` or `FAILED`. This DML update acquires a lock on the audit row. The implementation uses this approach because Snowflake does not provide `SELECT FOR UPDATE`.

Within the same transaction, the script:

1. Re-reads the audit row after the claim.
2. Revalidates immutable manifest metadata.
3. Skips if another worker has already committed the file as `LOADED`.
4. Copies valid records into `RAW.RAW_EVENTS` when there are valid records.
5. Copies rejected records into `OPS.INGEST_REJECTS` when there are rejected records.
6. Reads back the Bronze and reject counts for the current `INGESTION_AUDIT_ID`.
7. Compares read-back counts with the pre-load validation counts and manifest total.
8. Updates the audit row to `LOADED`, stores the counts, sets `RECONCILIATION_PASSED = TRUE`, and clears the error message.

If an exception occurs inside the transaction, the transaction is rolled back. The script then attempts to persist the audit state as `FAILED`, except that a lock-timeout path preserves the committed audit state for retry.

### 5.9 Clean up temporary resources

The local working directory is managed with `TemporaryDirectory` and is removed when the file-processing block exits.

If a stage upload occurred, the script attempts to remove the generated stage prefix using `REMOVE @~/<stage-root>`. Stage cleanup failure is logged as a warning and does not silently replace the original processing result.

### 5.10 Reconcile the complete batch

After processing all files in a manifest, `reconcile_batch()` verifies the exact relationship between the manifest file set and `OPS.INGESTION_AUDIT` for that batch.

The reconciliation requirements are described in [Reconciliation and data-quality guarantees](#9-reconciliation-and-data-quality-guarantees).

---

## 6. NDJSON record validation

The script validates both JSON structure and Snowflake `VARIANT` compatibility.

### Accepted record shape

Each non-empty NDJSON line must:

- Decode as strict UTF-8.
- Parse as strict JSON.
- Have a JSON object (`{...}`) at its root.
- Contain values supported by the script's Snowflake compatibility validator.
- Not exceed the 16 MiB field/payload limit enforced by the implementation.

JSON numeric tokens are parsed as `Decimal`, rather than being immediately converted to binary floating-point values. The validator rejects non-finite or out-of-range numeric values that cannot safely be represented by the supported Snowflake numeric/float path.

### Rejection conditions

A non-empty line is routed to `OPS.INGEST_REJECTS` when it has one of the following issues:

- Invalid UTF-8 encoding.
- Invalid JSON syntax.
- A JSON root that is not an object.
- A payload larger than the 16 MiB limit.
- A string containing the null Unicode code point (`U+0000`).
- A non-finite or out-of-range numeric value.
- A parsed value type not supported by the validator.

Nested objects and arrays are traversed recursively. Object keys are validated as strings as well.

### Preserving rejected source content

`RAW_RECORD` is stored as text when it is safe for Snowflake `VARCHAR`.

The implementation uses a Base64 representation with a `base64:` prefix when the original line:

- Is not valid UTF-8.
- Contains `U+0000`.
- Contains embedded carriage-return or newline characters.

When the encoded representation exceeds Snowflake's 16 MiB `VARCHAR` limit, it is shortened to a prefix and annotated with the original byte count and SHA-256 digest. The rejection reason records why the representation was encoded or truncated.

### Record accounting

For every processed file:

```text
actual_record_count = valid_record_count + rejected_record_count
bronze_rows_inserted = valid_record_count
```

Blank lines do not count as records. `SOURCE_ROW_NUMBER` retains the original one-based physical line number, so blank lines can cause gaps between stored row numbers.

---

## 7. Snowflake loading strategy

### Valid records: `RAW.RAW_EVENTS`

Valid records are staged as CSV rows and loaded using `COPY INTO RAW.RAW_EVENTS`.

The `PAYLOAD` value is converted with `PARSE_JSON($8)` and stored as `VARIANT`. The table also receives the file and record lineage fields:

- `INGESTION_AUDIT_ID`
- `BATCH_ID`
- `SOURCE_BUCKET`
- `SOURCE_OBJECT_KEY`
- `SOURCE_VERSION_ID`
- `SOURCE_SHA256`
- `SOURCE_ROW_NUMBER`
- `INGESTED_AT`

The load uses `ON_ERROR = ABORT_STATEMENT` and `FORCE = TRUE`. The script's audit-row lock and prior audit-state checks provide the file-level duplicate protection; `FORCE` is used in the generated COPY command rather than relying on Snowflake's load-history skip behavior.

### Rejected records: `OPS.INGEST_REJECTS`

Rejected rows are staged separately and loaded with `COPY INTO OPS.INGEST_REJECTS`.

The reject table stores:

- File and batch lineage.
- Original source row number.
- A text-safe representation of the original record.
- A rejection reason.
- Rejection timestamp.

### Why stage first and commit second?

The `PUT` operation uploads files to the Snowflake user stage and is performed before opening the DML transaction. The transaction then groups the table changes together:

- Bronze `COPY` operation.
- Reject `COPY` operation.
- Read-back count validation.
- Final `LOADED` audit update.

This ensures the table load and final file-audit state are committed together. A failed DML transaction does not leave a committed `LOADED` state for a partially completed table load.

---

## 8. Audit state, immutability, and concurrency

### File-level audit lifecycle

The implemented file lifecycle is:

```mermaid
stateDiagram-v2
    [*] --> PENDING: New manifest file registered
    PENDING --> LOADED: Load and read-back reconciliation commit
    PENDING --> FAILED: Processing error persisted
    FAILED --> PENDING: Retry claims the file
    LOADED --> [*]: Matching manifest is skipped
```

A file already marked `LOADED` is not loaded again when its manifest metadata matches the audit record.

### Immutable metadata checks

The script compares the incoming manifest with the existing audit row for:

- `BATCH_ID`
- `MANIFEST_SCHEMA_VERSION`
- `EXPECTED_RECORD_COUNT`
- `EXPECTED_SIZE_BYTES`
- `SOURCE_SHA256`
- `SOURCE_VERSION_ID` when a stored source version ID exists

If metadata conflicts, `ManifestContractViolation` is raised. The script preserves the original audit record and instructs the producer to publish changed content under a new S3 object key.

### Concurrent workers

The processing logic is designed to avoid two workers successfully loading the same source file concurrently:

1. A new source object is durably registered through `MERGE`.
2. Before table loading, a worker conditionally updates the audit row only when its status is `PENDING` or `FAILED`.
3. That DML operation obtains the row lock.
4. The worker re-reads the audit row after claiming it.
5. If another worker has already committed `LOADED`, the competing worker skips the file.
6. The Bronze and reject loads and the final `LOADED` transition happen in the same transaction.

Lock timeouts are detected using Snowflake error numbers and lock-related messages. They are allowed to propagate as retryable failures in Airflow mode, without blindly changing the audit row to `FAILED`.

### Attempt count

A new audit record is registered with `ATTEMPT_COUNT = 1`. When an existing `PENDING` or `FAILED` record is claimed for another processing attempt, the implementation increments the count. Failure-state updates can also account for a retry attempt.

---

## 9. Reconciliation and data-quality guarantees

The script performs validation at several levels.

### 9.1 Source-object integrity

After S3 download:

```text
Downloaded bytes       = manifest size_bytes
Downloaded SHA-256     = manifest sha256
Non-empty line count   = manifest record_count
```

If any check fails, the file is not copied into the target tables.

### 9.2 Pre-load record accounting

After NDJSON validation:

```text
non-empty source records = valid records + rejected records
```

The script also confirms that the logical record count produced during validation equals the manifest `record_count`.

### 9.3 Post-load database read-back

After COPY, the script queries Snowflake by `INGESTION_AUDIT_ID` and checks:

```text
RAW.RAW_EVENTS count       = validated valid_count
OPS.INGEST_REJECTS count   = validated rejected_count
Bronze count + reject count = manifest record_count
```

Only after those checks pass does it update the audit row to `LOADED`.

### 9.4 Exact manifest-to-audit file-set reconciliation

`reconcile_batch()` queries audit rows for the configured source bucket and batch ID. It checks:

- No duplicate audit rows exist for a source object key.
- The audit file-key set exactly equals the manifest file-key set.
- No manifest file is missing from the audit table.
- No unexpected audit file is associated with the batch.
- Every corresponding audit row has status `LOADED`.
- Immutable metadata still matches the manifest.
- Persisted actual, valid, rejected, and Bronze counts are present.
- `RECONCILIATION_PASSED` is `TRUE`.
- Persisted actual count equals manifest record count.
- Valid plus rejected count equals actual count.
- Bronze rows inserted equals valid record count.

The batch-level totals are calculated from the persisted audit records, not merely from in-memory counters.

### Reconciliation equations

| Check | Required equation |
|---|---|
| Source count | `manifest.record_count = actual_record_count` |
| Record classification | `actual_record_count = valid_record_count + rejected_record_count` |
| Bronze count | `bronze_rows_inserted = valid_record_count` |
| Batch totals | `sum(valid) + sum(rejected) = sum(manifest record_count)` |

---

## 10. Snowflake schema dependencies

The script expects the physical objects to have been created by `pre_infra_setup.py`.

### `RAW.RAW_EVENTS`

Required columns:

- `INGESTION_AUDIT_ID`
- `SOURCE_BUCKET`
- `SOURCE_OBJECT_KEY`
- `SOURCE_VERSION_ID`
- `SOURCE_SHA256`
- `SOURCE_ROW_NUMBER`
- `BATCH_ID`
- `PAYLOAD`
- `INGESTED_AT`

`PAYLOAD` must be a `VARIANT` column.

### `OPS.INGESTION_AUDIT`

Required columns:

- `INGESTION_AUDIT_ID`
- `SOURCE_BUCKET`
- `SOURCE_OBJECT_KEY`
- `BATCH_ID`
- `MANIFEST_SCHEMA_VERSION`
- `EXPECTED_RECORD_COUNT`
- `EXPECTED_SIZE_BYTES`
- `SOURCE_SHA256`
- `SOURCE_VERSION_ID`
- `STATUS`
- `ATTEMPT_COUNT`
- `ACTUAL_RECORD_COUNT`
- `VALID_RECORD_COUNT`
- `REJECTED_RECORD_COUNT`
- `BRONZE_ROWS_INSERTED`
- `COMPLETED_AT`
- `RECONCILIATION_PASSED`
- `REGISTERED_AT`
- `LAST_ATTEMPT_AT`
- `ERROR_MESSAGE`

### `OPS.INGEST_REJECTS`

Required columns:

- `INGESTION_AUDIT_ID`
- `BATCH_ID`
- `SOURCE_BUCKET`
- `SOURCE_OBJECT_KEY`
- `SOURCE_VERSION_ID`
- `SOURCE_SHA256`
- `SOURCE_ROW_NUMBER`
- `RAW_RECORD`
- `REJECTION_REASON`
- `REJECTED_AT`

### `OPS.RUN_LOG`

`RunLog` validates this table in standalone mode. It requires:

- `DAG_ID`
- `DAG_RUN_ID`
- `BATCH_ID`
- `STATUS`
- `STARTED_AT`
- `ENDED_AT`
- `FILES_DISCOVERED`
- `FILES_LOADED`
- `FILES_SKIPPED`
- `FILES_FAILED`
- `RECORDS_LOADED`
- `RECORDS_REJECTED`
- `RECONCILIATION_PASSED`
- `ERROR_MESSAGE`
- `UPDATED_AT`

The primary key must be `(DAG_ID, DAG_RUN_ID)` in that order.

> Airflow mode does not initialize or update `OPS.RUN_LOG`; the Airflow DAG owns that lifecycle. It still uses `OPS.INGESTION_AUDIT` for file-level state.

---

## 11. Configuration reference

The script loads a `.env` file from the project root calculated relative to the script path, and it also reads the process environment.

Do not commit credentials or populated secret values to source control.

### Snowflake settings

| Variable | Required? | Default / behavior | Purpose |
|---|---:|---|---|
| `SNOW_ACCOUNT` | Yes | No default | Snowflake account identifier. |
| `SNOW_WAREHOUSE` | Yes | No default; normalized to uppercase | Warehouse used for ingestion. |
| `SNOW_DATABASE` | Yes | No default; normalized to uppercase | Database containing `RAW` and `OPS` schemas. |
| `SNOW_LOADER_ROLE` | Yes (defaulted) | `SAAS_INGEST_LOADER_ROLE`; normalized to uppercase | Runtime loader role. |
| `SNOW_LOADER_USER` | Yes (defaulted) | Defaults to the loader role; normalized to uppercase | Runtime loader user. |
| `SNOW_LOADER_PASSWORD` | Yes | No default | Password for the loader user. |
| `SNOW_LOGIN_TIMEOUT` | No | Uses `SNOW_CONNECT_TIMEOUT`, otherwise `30` | Snowflake login timeout in seconds. |
| `SNOW_CONNECT_TIMEOUT` | No | `30` fallback when `SNOW_LOGIN_TIMEOUT` is absent | Backward-compatible timeout setting. |
| `SNOW_PORT` | No | Not set by default; only `443` is passed to the connector | If set to a non-443 value, the script logs a warning and ignores it. |
| `SNOW_SSLMODE` | No | Not set by default | Explicit `disable` is rejected; the script does not permit disabling TLS. |

This ingestion script uses `SNOW_LOADER_USER`, `SNOW_LOADER_PASSWORD`, and `SNOW_LOADER_ROLE`. It does not use `SNOW_USER` or `SNOW_PASSWORD` for its runtime loader connection.

### S3 and AWS settings

| Variable | Required? | Default / behavior | Purpose |
|---|---:|---|---|
| `S3_BUCKET` | Yes | No default | Bucket containing manifests and source NDJSON objects. |
| `S3_SOURCE_PREFIX` | No | `source/` | Required prefix for every manifest `file_key`. |
| `S3_MANIFEST_PREFIX` | No | `manifests/` | Prefix used for standalone manifest discovery and expected Airflow manifest key. |
| `S3_MANIFEST_SUFFIX` | No | `.json` | Suffix used to select manifest objects; normalized to lowercase and must start with `.`. |
| `AWS_REGION` | No | `AWS_DEFAULT_REGION`, then `ap-southeast-2` | AWS region used by the boto3 session. |
| `AWS_DEFAULT_REGION` | No | Used only as a fallback for `AWS_REGION` | Standard AWS region fallback. |
| `AWS_PROFILE` | No | Default credential resolution when absent | Optional named AWS profile. |

When no explicit profile is configured, the script creates a boto3 session using the standard AWS credential provider chain available in its runtime environment.

### Validation and operational settings

| Variable | Required? | Default / behavior | Used by |
|---|---:|---|---|
| `LOG_LEVEL` | No | `INFO` | Logging threshold. |
| `SUPPORTED_MANIFEST_SCHEMA_VERSIONS` | No | `1.0` | Comma-separated manifest schema versions accepted by the validator. Must not be empty. |
| `AUDIT_ROW_LOCK_TIMEOUT_MS` | Yes when processing a file | No default; must be a positive integer | Converted to a whole-second Snowflake session `LOCK_TIMEOUT`. |
| `INGESTION_MAX_MANIFEST_FILE_ENTRIES` | Airflow mode | No default; must be a positive integer | Maximum number of file entries allowed in the XCom inventory. |
| `INGESTION_MAX_XCOM_SUMMARY_BYTES` | Airflow mode | No default; must be a positive integer | Maximum serialized JSON summary size passed back to Airflow. |

### Example `.env` template

This template contains placeholder values only. Replace them in your local or deployment environment; do not commit real credentials.

```dotenv
# Snowflake loader connection
SNOW_ACCOUNT=your_account_identifier
SNOW_WAREHOUSE=SAAS_INGEST_WH
SNOW_DATABASE=SAAS_PRODUCT_ANALYTICS
SNOW_LOADER_ROLE=SAAS_INGEST_LOADER_ROLE
SNOW_LOADER_USER=SAAS_INGEST_LOADER_USER
SNOW_LOADER_PASSWORD=replace_with_secret
SNOW_LOGIN_TIMEOUT=30

# S3 source and manifest layout
S3_BUCKET=your-ingestion-bucket
S3_SOURCE_PREFIX=source/
S3_MANIFEST_PREFIX=manifests/
S3_MANIFEST_SUFFIX=.json
AWS_REGION=ap-southeast-2
# AWS_PROFILE=your_profile_name

# Manifest and execution controls
SUPPORTED_MANIFEST_SCHEMA_VERSIONS=1.0
AUDIT_ROW_LOCK_TIMEOUT_MS=60000
INGESTION_MAX_MANIFEST_FILE_ENTRIES=1000
INGESTION_MAX_XCOM_SUMMARY_BYTES=500000
LOG_LEVEL=INFO
```

The numeric values above are examples, not recommended production limits. Choose the two Airflow XCom limits based on the actual Airflow deployment and summary-size policy. `AUDIT_ROW_LOCK_TIMEOUT_MS` must be positive.

---

## 12. Prerequisites and dependencies

### Runtime services

- An S3 bucket containing the configured manifest and source prefixes.
- AWS credentials available to the Python process, with access to list/read the required S3 objects.
- A Snowflake account, warehouse, database, and loader role/user.
- The `RAW` and `OPS` schemas and required tables created before ingestion.
- A Snowflake personal user stage (`@~`) available to the loader user for `PUT`, `COPY`, and `REMOVE` operations.

### Python packages used directly

The source imports these third-party packages:

```text
boto3
python-dotenv
snowflake-connector-python
```

The remaining imports are from the Python standard library.

A basic installation command is:

```bash
pip install boto3 python-dotenv snowflake-connector-python
```

For a reproducible deployment, pin tested dependency versions in the project's dependency file or image build rather than relying on unbounded upgrades.

### Permissions

The AWS runtime identity needs permissions to list the configured manifest prefix and read/download the manifest and source objects. If the manifest refers to versioned S3 objects, it must also be allowed to read the specified versions.

The Snowflake loader identity needs the database/schema/table permissions required for the operations performed by the code, including querying metadata, reading and writing the audit table, uploading to and removing files from its user stage, and executing the target `COPY INTO` statements. Exact grants are defined by the infrastructure setup and deployment policy, not by this script.

---

## 13. Running the ingestion script

The script's Airflow default path is `/opt/airflow/scripts/ingestion/ingestion_S3-SF.py`. The examples below use the corresponding repository-relative path, `scripts/ingestion/ingestion_S3-SF.py`.

### Standalone mode: discover all manifests

```bash
python scripts/ingestion/ingestion_S3-SF.py --execution-mode standalone
```

The default mode is `standalone`, so this is equivalent:

```bash
python scripts/ingestion/ingestion_S3-SF.py
```

Standalone mode lists eligible manifest objects under the configured prefix and processes each valid manifest it discovers.

### Airflow mode: process one manifest

```bash
python scripts/ingestion/ingestion_S3-SF.py \
  --execution-mode airflow \
  --batch-id batch_2026_12_06_001 \
  --manifest-bucket your-ingestion-bucket \
  --manifest-key manifests/batch_2026_12_06_001.json
```

The bucket and key must match the deployment configuration. The script rejects a bucket that differs from `S3_BUCKET` or a key that differs from the configured manifest prefix + batch ID + suffix.

### Useful operational guidance

- Ensure the `.env` file or equivalent environment variables are available to the process.
- Verify the manifest exists and is valid before starting a run.
- Confirm that the source object keys in the manifest are under `S3_SOURCE_PREFIX`.
- Confirm that the Snowflake infrastructure has already been deployed.
- Inspect standard error for the script's progress and diagnostic logs.
- In Airflow mode, keep standard output reserved for the JSON summary; the script sends logs to standard error.

---

## 14. Airflow integration contract

Airflow mode is a subprocess interface between the ingestion script and the orchestration DAG.

### Command-line inputs

| Argument | Meaning |
|---|---|
| `--execution-mode airflow` | Select one-manifest Airflow execution. |
| `--batch-id` | Expected batch identifier. |
| `--manifest-bucket` | Must equal the configured `S3_BUCKET`. |
| `--manifest-key` | Must equal `<S3_MANIFEST_PREFIX><batch_id><S3_MANIFEST_SUFFIX>`. |

The manifest body's `batch_id` must also equal the requested batch ID.

### Pre-flight XCom capacity checks

Before any event-data object is downloaded, Airflow mode:

1. Reads `INGESTION_MAX_MANIFEST_FILE_ENTRIES` and `INGESTION_MAX_XCOM_SUMMARY_BYTES` as positive integers.
2. Rejects a manifest whose file-entry count exceeds the configured maximum.
3. Sums the manifest's file `record_count` values and ensures the total fits a signed 64-bit integer.
4. Builds a manifest inventory summary.
5. Measures a conservative summary-size probe and rejects it if the configured XCom byte limit would be exceeded.

This avoids ingesting source data only to discover later that the resulting manifest inventory cannot be returned through XCom.

### Successful JSON summary

On success, standard output contains a JSON object with this structure:

```json
{
  "manifest_summary": {
    "batch_id": "batch_2026_12_06_001",
    "schema_version": "1.0",
    "created_at": "2026-12-06T08:30:00+05:30",
    "expected_records_total": 2,
    "files": [
      {
        "file_key": "source/events_001.ndjson",
        "record_count": 2,
        "size_bytes": 184,
        "sha256": "<64-character-hexadecimal-sha256>"
      }
    ]
  },
  "invocation_summary": {
    "files_discovered": 1,
    "files_loaded": 1,
    "files_skipped": 0,
    "files_failed": 0,
    "records_loaded_this_run": 2,
    "records_rejected_this_run": 0
  },
  "ingestion_reconciliation_passed": true
}
```

The values are illustrative. `expected_records_total` is derived by summing manifest file counts. An optional `version_id` is included in an individual file inventory entry when present in the manifest.

Important counter semantics:

- `files_loaded` counts files newly loaded in this invocation.
- `files_skipped` counts files already `LOADED` with matching immutable metadata, including a file another worker completed before this worker claimed it.
- `records_loaded_this_run` and `records_rejected_this_run` count records from files loaded in this invocation. They do not add records from skipped files.
- The script reconciles the complete persisted batch separately, including previously loaded files, before returning success.

### Exit-code contract

| Exit code | Meaning | Airflow interpretation |
|---:|---|---|
| `0` | Success; a valid JSON summary is written to standard output. | Continue to the DAG's next task. |
| `1` | Recognized transient infrastructure/connection/lock failure. | Retry may be permitted by the DAG. |
| `2` | Permanent manifest, file-integrity, immutable-contract, schema-contract, or recognized access/configuration failure. | Do not retry without correcting the cause or publishing a controlled new execution. |
| `3` | Unclassified failure. | Treated as non-retryable by the current orchestration wrapper. |

The script writes diagnostic exception details to standard error. It does not write a success JSON summary when Airflow-mode processing fails.

---

## 15. Logging and exit codes

### Logging

The logger name is `s3_snowflake_ingestion`. Log records use this format:

```text
2026-12-06 08:30:00,000 | INFO | message
```

`LOG_LEVEL` controls the root logging threshold and defaults to `INFO`. Snowflake connector internal logs are reduced to `WARNING` to keep task output readable.

Operational messages include manifest discovery, file skip/load results, reconciliation outcomes, and failures. Reject row details are stored in Snowflake rather than intentionally printed as full payloads in normal progress messages.

### Standalone exit status

- `0`: all discovered/accepted work completed without recorded errors and all applicable reconciliations passed.
- `1`: run-level validation, manifest, file-processing, or reconciliation failure.

### Airflow exit status

Airflow mode uses the four-code mapping described in [Airflow integration contract](#14-airflow-integration-contract). The Airflow DAG wrapper interprets the code and raises a retryable or non-retryable Airflow exception accordingly.

---

## 16. Failure handling and recovery

### Failure categories

| Failure | Script behavior | Recovery direction |
|---|---|---|
| Invalid manifest structure or unsupported schema version | Rejects the manifest. In Airflow mode this is classified as permanent. | Correct and republish a valid manifest according to the producer contract. |
| Duplicate `batch_id` across discovered standalone manifests | Records a manifest error; the run is failed even if other valid manifests are processed. | Keep one manifest per batch ID. |
| Source size, checksum, or record-count mismatch | Raises `FileIntegrityError`; file is not loaded. | Investigate producer publication or object replacement; publish corrected content under a new object key. |
| Manifest metadata conflicts with an existing audit identity | Raises `ManifestContractViolation`; original audit record is preserved. | Do not mutate an existing object identity; use a new object key for changed content. |
| Invalid individual NDJSON record | Stores the record and reason in `OPS.INGEST_REJECTS`; the file can still load if all file-level checks pass. | Review reject reasons and address upstream data quality if appropriate. |
| Snowflake audit lock timeout | Propagates as a retryable failure in Airflow mode and preserves the committed audit state. | Retry according to orchestration policy after lock contention subsides. |
| S3 or Snowflake transient connectivity issue | Airflow mode classifies recognized transient errors as exit code `1`. | Use the bounded retry policy in the calling DAG. |
| Snowflake schema mismatch | Raises `SchemaContractError`; no DDL is applied. | Run or correct the infrastructure deployment separately, then retry. |
| COPY or read-back count mismatch | Rolls back the DML transaction and attempts to mark the file `FAILED`. | Inspect the Snowflake COPY result, target rows, audit state, and task logs before retrying. |
| Stage cleanup failure | Logs a warning; does not mask the original processing outcome. | Investigate and clean up the affected user-stage prefix using an authorized operational procedure. |

### Retry behavior

The ingestion script itself does not implement a general retry loop around every operation. It configures the S3 transfer object's download retry behavior and classifies exceptions for Airflow. The Airflow DAG decides whether a failed subprocess invocation should be retried.

A retry is safe only when the source identity remains immutable and the audit state is consistent. A file with status `LOADED` and matching metadata is skipped. A file with status `PENDING` or `FAILED` can be claimed for processing again.

### Recovery principles

1. Do not edit the contents of an already registered source object while retaining the same bucket/key identity.
2. Check `OPS.INGESTION_AUDIT` before manually changing any state.
3. Check whether the file is already `LOADED` before initiating a manual replay.
4. Investigate any immutable metadata mismatch rather than deleting or overwriting the original audit evidence.
5. Use the Airflow DAG's controlled replay process for DAG-level failed executions; the ingestion script does not authorize DAG replay identities itself.
6. Do not manually insert or delete Bronze/reject rows without reconciling them against the corresponding audit row and source manifest.

---

## 17. Operational troubleshooting

| Symptom / error | Likely cause to investigate | What to check |
|---|---|---|
| `Missing required .env setting(s)` | One or more Snowflake connection settings are absent. | `SNOW_ACCOUNT`, `SNOW_WAREHOUSE`, `SNOW_DATABASE`, `SNOW_LOADER_ROLE`, `SNOW_LOADER_USER`, and `SNOW_LOADER_PASSWORD`. |
| `Missing required .env setting: S3_BUCKET` | Bucket configuration is absent. | `S3_BUCKET` in the process environment or project-root `.env`. |
| Manifest prefix returns no objects | Wrong bucket, prefix, suffix, region, or AWS identity. | `S3_BUCKET`, `S3_MANIFEST_PREFIX`, `S3_MANIFEST_SUFFIX`, AWS region, and list permissions. |
| `created_at must include a timezone offset` | Producer emitted a timezone-naive timestamp. | Ensure the manifest timestamp includes `Z` or an explicit UTC offset. |
| `file_key ... must be ... under` | Manifest file key is outside the configured source prefix or is absolute. | `S3_SOURCE_PREFIX` and each `files[].file_key`. |
| `SHA-256 mismatch` or `Size mismatch` | The S3 object does not match published manifest metadata. | Producer checksum calculation, object replacement, upload completeness, and manifest/object pairing. |
| `Immutable-file contract violation` | Existing bucket/key audit identity has different batch or integrity metadata. | Audit row versus manifest; publish changed content under a new key. |
| `PAYLOAD must be VARIANT` | Target table physical type does not match the ingestion contract. | `RAW.RAW_EVENTS.PAYLOAD` and the infrastructure setup. |
| `unmapped mandatory column` | A target table contains a required non-null column without a default/identity or ingestion mapping. | Table DDL and `pre_infra_setup.py` mappings. |
| `AUDIT_ROW_LOCK_TIMEOUT_MS` missing/invalid | Lock timeout is unset or not a positive integer. | Set a positive integer in milliseconds. |
| File remains `FAILED` | A prior attempt failed after the pending audit record was committed. | `ERROR_MESSAGE`, `ATTEMPT_COUNT`, last attempt timestamp, task logs, and source object integrity. |
| Airflow summary exceeds configured maximum | Manifest file inventory exceeds the deployed XCom entry or byte limit. | `INGESTION_MAX_MANIFEST_FILE_ENTRIES`, `INGESTION_MAX_XCOM_SUMMARY_BYTES`, and manifest size. |
| Airflow exits with code `1` | A recognized transient S3/Snowflake/lock/network failure occurred. | Task stderr and provider/service availability; allow only the DAG's bounded retry. |
| Airflow exits with code `2` | A recognized permanent contract or access/configuration failure occurred. | Correct the manifest, file identity, schema, or access setup before a new run. |
| Stage cleanup warning | `REMOVE @~/<stage-root>` did not complete. | User-stage permissions and the logged stage prefix. |

---

## 18. Security and operational considerations

- Keep `.env` out of Git and provide secrets through an approved secret-management mechanism in deployed environments.
- Use a dedicated Snowflake loader user and role rather than broad administrative credentials.
- Do not expose `SNOW_LOADER_PASSWORD` or AWS secret material in logs, command-line arguments, or committed configuration files.
- Use the trusted bucket and prefix settings to constrain which source objects the process is allowed to ingest.
- Treat the manifest as a producer contract, not as permission to read arbitrary S3 keys: every file key must remain under `S3_SOURCE_PREFIX`.
- Retain the source object, manifest, file audit row, and reject records long enough to support the project's recovery and audit requirements.
- Review the size of the Airflow XCom manifest inventory; the script intentionally enforces configured upper bounds.
- Review Snowflake stage cleanup warnings. Stage files are temporary operational artifacts and should not be treated as the durable source of truth.
- Remember that standard output is a machine-readable interface in Airflow mode. Keep diagnostic logging on standard error.

---

## 19. Implementation boundaries

This section makes explicit which component owns each responsibility in the wider pipeline.

| Responsibility | Owning component |
|---|---|
| Generate synthetic or producer SaaS usage events | Producer / data-generation component |
| Publish immutable NDJSON objects and batch manifests | Producer / S3 landing component |
| Discover and validate source manifests | This ingestion script (standalone discovery) or the Airflow DAG + this script (one-manifest mode) |
| Validate source bytes and individual NDJSON records | This ingestion script |
| Load valid events into Bronze | This ingestion script |
| Persist structural rejects | This ingestion script |
| Maintain file-level audit state | This ingestion script using `OPS.INGESTION_AUDIT` |
| Maintain run-level status in standalone execution | This ingestion script using `OPS.RUN_LOG` |
| Maintain run-level status in Airflow execution | Airflow DAG |
| Create Snowflake infrastructure | `pre_infra_setup.py` |
| Transform and model data after Bronze | dbt project, invoked separately by the Airflow DAG |
| Perform final DAG-wide and Bronze-to-dbt reconciliation | Airflow DAG's reconciliation task |

### Important distinction: file reconciliation versus pipeline reconciliation

This script's `reconcile_batch()` verifies the selected manifest's exact file set against `OPS.INGESTION_AUDIT`, and it validates each file's persisted record totals. In Airflow mode, the orchestration DAG performs additional reconciliation across Bronze, rejects, and downstream dbt batch reconciliation models before marking the DAG run successful.

The ingestion script's success therefore means that its own file-level and batch-to-audit contract passed. It does not, by itself, mean that downstream dbt transformations or the complete end-to-end analytics pipeline have passed.

---

## Summary

This ingestion component provides a manifest-governed, auditable path from immutable S3 NDJSON objects into Snowflake Bronze. It separates valid and rejected records, verifies source integrity, uses file-level audit locking and transactional loading, and reconciles persisted data against the producer's manifest before reporting success.

Its key design contract is:

```text
Only manifest-declared files are eligible for ingestion.
A source bucket/key identity is immutable.
Valid records go to RAW.RAW_EVENTS.
Rejected records go to OPS.INGEST_REJECTS.
A file is LOADED only after transactional read-back reconciliation.
A batch succeeds only after exact manifest-to-audit reconciliation.
```
