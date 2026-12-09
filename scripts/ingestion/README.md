# Manifest-Driven S3 to Snowflake Bronze Ingestion

`scripts/ingestion/ingestion_S3-SF.py` ingests immutable NDJSON (`.ndjson` / `.ndjson.gz`) files from Amazon S3 into Snowflake Bronze (`RAW.RAW_EVENTS`) using a **Hybrid Fast-Path** architecture:

- **Default fast path (`copy_into`):** Verifies object metadata via S3 `HeadObject` (zero worker download) and loads directly from `@RAW.S3_SOURCE_STAGE` with in-transaction SQL assertions.
- **Automatic exact fallback (`python_fallback`):** On recoverable data/contract errors (invalid UTF-8, malformed JSON, non-object root, `U+0000`, count mismatch, or pinned historical `VersionId`), rolls back the fast-path transaction and reprocesses the file in Python with byte-level SHA-256 verification, strict record validation, and `OPS.INGEST_REJECTS` quarantine.

The script performs zero DDL. All warehouse, database, schema, table, stage, file format, and RBAC provisioning is owned by `scripts/pre-infra-setup/pre_infra_setup.py`.

---

## 1. Architecture & Hybrid Load Flow

```mermaid
flowchart TD
    S3[(Amazon S3<br/>manifests/ & source/)] --> Disc[Discover & Validate Manifest]
    Disc --> AuditCheck{Check OPS.INGESTION_AUDIT<br/>Bucket + Object Key}
    AuditCheck -->|LOADED & metadata matches| Skip[Skip File]
    AuditCheck -->|Metadata conflict| FailContract[Raise ManifestContractViolation]
    AuditCheck -->|New / PENDING / FAILED| Reg[Atomic MERGE Register PENDING<br/>Separate Committed TX]

    Reg --> Mode{load_mode}

    %% Fast Path
    Mode -->|copy_into default| Head[S3 HeadObject Verify<br/>size, optional ETag, latest VersionId]
    Head --> FastTX[BEGIN TX & Lock Audit Row<br/>External Stage COPY INTO RAW.RAW_EVENTS<br/>In-TX Contract Assertions]
    FastTX -->|FastPathDataError| Rollback[ROLLBACK TX]
    Rollback --> PyDown
    FastTX -->|Assertions pass| FastAudit[Update Audit LOADED & COMMIT TX]

    %% Python Path
    Mode -->|python| PyDown[Download Pinned S3 Object<br/>Verify Size -> SHA-256 -> Record Count]
    PyDown --> PyVal[Strict UTF-8 / JSON / VARIANT Validation<br/>Spool valid.csv & rejects.csv]
    PyVal --> Put[PUT Spools to User Stage @~<br/>Non-Transactional]
    Put --> PyTX[BEGIN TX & Lock Audit Row<br/>COPY Bronze & Rejects -> Read-Back Counts<br/>Update Audit LOADED & COMMIT TX]
    PyTX --> Clean[REMOVE @~/s3_snowflake_ingest/uuid]

    FastAudit --> Recon[Batch-Level Reconciliation<br/>reconcile_batch]
    Clean --> Recon
    Skip --> Recon
    Recon --> Report[Update OPS.RUN_LOG standalone<br/>or Emit XCom JSON stdout airflow]
```

### Core Components

| Component | Responsibility |
|---|---|
| **Amazon S3** | Stores immutable `.ndjson`/`.ndjson.gz` files under `S3_SOURCE_PREFIX` and batch manifests under `S3_MANIFEST_PREFIX`. |
| **Python Ingestion Script** | Coordinates manifest validation, audit registration, fast-path dispatch, strict fallback validation, and batch reconciliation via `boto3` and `snowflake-connector-python`. |
| **`RAW.S3_SOURCE_STAGE`** | External S3 stage read directly by Snowflake on the `copy_into` fast path using `RAW.NDJSON_SOURCE_FMT`. |
| **Snowflake User Stage (`@~`)** | Ephemeral staging for UUID-scoped `valid.csv` and `rejects.csv` spools during Python/fallback loads. |
| **`RAW.RAW_EVENTS`** | Bronze target table storing valid JSON object records in `PAYLOAD VARIANT` with file provenance. |
| **`OPS.INGEST_REJECTS`** | Record-level quarantine table preserving malformed source lines (raw text, Base64, or truncated digest) and rejection reasons. |
| **`OPS.INGESTION_AUDIT`** | File-level state machine (`PENDING` / `LOADED` / `FAILED`), attempt counter, immutable metadata, and persisted reconciliation counts. |
| **`OPS.RUN_LOG`** | Run-level tracking owned by standalone runs (owned by the Airflow DAG in Airflow mode). |

---

## 2. Manifest & Source Contract

The pipeline never scans `S3_SOURCE_PREFIX` for arbitrary files; only files explicitly declared in valid manifests under `S3_MANIFEST_PREFIX` are eligible.

### Expected S3 Layout
```text
s3://<S3_BUCKET>/
├── source/
│   ├── batch_001/events_001.ndjson
│   └── batch_001/events_002.ndjson.gz
└── manifests/
    └── batch_001.json
```

### Manifest Schema (`schema_version: "1.0"`)
```json
{
  "batch_id": "batch_001",
  "schema_version": "1.0",
  "created_at": "2026-12-09T08:00:00+05:30",
  "files": [
    {
      "file_key": "source/batch_001/events_001.ndjson",
      "version_id": "optional-s3-version-id",
      "record_count": 1000,
      "size_bytes": 250000,
      "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "etag": "optional-s3-etag"
    }
  ]
}
```

### Validation & Immutability Rules
- **Manifest contract:** Root must be a JSON object (no `NaN`/`Infinity`); `batch_id` non-empty; `schema_version` in `SUPPORTED_MANIFEST_SCHEMA_VERSIONS`; timezone-aware ISO-8601 `created_at`; non-empty `files` array with unique relative `.ndjson`/`.ndjson.gz` keys under `S3_SOURCE_PREFIX`; non-negative 64-bit integer `record_count`/`size_bytes`; 64-char hex `sha256`. Standalone discovery also rejects duplicate `batch_id` values across manifest files.
- **Immutable identity `(SOURCE_BUCKET, SOURCE_OBJECT_KEY)`:** Once registered in `OPS.INGESTION_AUDIT`, any subsequent manifest referencing the same key with a different `batch_id`, `schema_version`, `record_count`, `size_bytes`, `sha256`, or pinned `version_id` raises `ManifestContractViolation`. The original audit record is preserved; updated data must be published under a new S3 object key.

---

## 3. Prerequisites & Runtime Security

### Environment Isolation
- Loads **runtime `.env` only** (or `SNOW_RUNTIME_ENV_FILE`) with `override=False`—never `.env.admin`.
- Fails fast if any admin or stage-key variable (`SNOW_USER`, `SNOW_PASSWORD`, `SNOW_ADMIN_PRIVATE_KEY_PATH`, `SNOW_STAGE_AWS_KEY_ID`, `SNOW_STAGE_AWS_SECRET_KEY`) is detected in the runtime env file.
- Authenticates to Snowflake strictly as `SNOW_LOADER_USER` / `SNOW_LOADER_ROLE` using `SNOW_LOADER_PRIVATE_KEY_PATH` (PKCS8 DER key-pair) or `SNOW_LOADER_PASSWORD`.
- Rejects `SNOW_SSLMODE=disable`, ignores non-443 `SNOW_PORT` overrides, validates Snowflake identifiers against `^[A-Za-z_][A-Za-z0-9_$]{0,254}$`, and escapes SQL string literals.
- AWS S3 uses `AWS_PROFILE` if set, otherwise Boto3's standard credential chain in `AWS_REGION` (default `ap-southeast-2`).

### Read-Only Startup Contract Verification
Before reading any event data:
- `validate_core_schema()` queries `INFORMATION_SCHEMA.COLUMNS` to verify required columns in `RAW.RAW_EVENTS` (`PAYLOAD` must be `VARIANT`), `OPS.INGESTION_AUDIT`, and `OPS.INGEST_REJECTS`, and rejects unmapped non-nullable columns without defaults/identity.
- `validate_stage_contract()` (in `copy_into` mode) verifies `RAW.<SNOW_FILE_FORMAT_NAME>` (`TYPE = JSON`) and `RAW.<SNOW_STAGE_NAME>` (`EXTERNAL`, URL matching `s3://<S3_BUCKET>/<S3_SOURCE_PREFIX>`).

---

## 4. Hybrid Load Paths

### 4.1 Fast Path (`--load-mode copy_into`, Default)
1. **Metadata pre-check (`head_verify`):** Calls S3 `HeadObject` (no download) to verify `size_bytes`, optional `etag`, and whether the latest S3 `VersionId` matches the manifest's pinned `version_id`.
2. **External-stage `COPY INTO`:** Inside the locked audit transaction, runs `COPY INTO RAW.RAW_EVENTS` from `@<DB>.RAW.<STAGE>` for the single manifest-listed `FILES = (<rel_key>)` using `METADATA$FILE_ROW_NUMBER`, `$1::VARIANT`, `ON_ERROR = ABORT_STATEMENT`, and no `FORCE` by default.
3. **In-transaction assertions (`assert_fast_path_contract`):** Before `COMMIT`, verifies `rows_loaded == expected_record_count`, Bronze row read-back count matches, every `PAYLOAD` satisfies `IS_OBJECT(PAYLOAD)`, and zero payloads contain `U+0000`.
4. **Atomic commit:** Updates `OPS.INGESTION_AUDIT` to `LOADED` (`REJECTED_RECORD_COUNT = 0`) and commits.

### 4.2 Controlled Fallback Boundary
When `copy_into` raises `FastPathDataError`, `sf_transaction()` rolls back all Bronze writes and `process_file()` invokes `_run_python_load_path(is_fallback=True)` without double-counting `ATTEMPT_COUNT`.

| Triggers Automatic Python Fallback (`FastPathDataError`) | Fails Immediately (Never Falls Back) |
|---|---|
| Snowflake COPY parsing/UTF-8/JSON/size errnos (`SNOWFLAKE_COPY_DATA_ERRNOS`) | S3/IAM auth, `AccessDenied`, `NoSuchKey`, privilege errors |
| Non-object JSON root or `U+0000` detected by post-COPY assertion | Snowflake stage/file-format contract or warehouse/network errors |
| `rows_loaded` or Bronze read-back count mismatch | `CopyZeroFilesProcessedError` (Snowflake 64-day load history skip) |
| Manifest pinned `version_id` differs from latest S3 version | `HeadObject` `size_bytes` or `etag` mismatch (`FileIntegrityError`) |
| `record_count == 0` files | Audit lock timeout (`LOCK_TIMEOUT`) or `ManifestContractViolation` |

### 4.3 Exact Python Validation Path (`--load-mode python` or `python_fallback`)
1. **Download & verify (`download_and_verify`):** Downloads the exact pinned `VersionId` (8 MB multipart, 8 concurrent threads, 5 retries) to a temporary directory and validates in order: **file size** -> **SHA-256** (on compressed bytes for `.gz`) -> **non-empty logical record count** (on decompressed stream for `.gz`). Any mismatch raises `FileIntegrityError`.
2. **Strict validation & CSV spooling (`validate_and_spool_records`):**
   - Ignores blank lines while preserving physical `SOURCE_ROW_NUMBER`.
   - Enforces strict UTF-8 decoding, 16 MB Snowflake field ceiling, `Decimal`-parsed JSON (rejecting `NaN`/`Infinity`), JSON object root (`dict`), and recursive validation rejecting `U+0000` and non-finite/overflowing numbers.
   - Writes valid rows to `valid.csv` and rejected rows to `rejects.csv` (UTF-8, `QUOTE_ALL`, LF). Rejects containing invalid UTF-8, `U+0000`, or embedded newlines are stored with a `base64:` prefix; oversized rejects (>16 MB) are truncated with their SHA-256 digest and byte length.
3. **Stage, atomic load & cleanup:** `PUT`s spools with `AUTO_COMPRESS=TRUE` to `@~/s3_snowflake_ingest/<uuid>/{valid,rejects}/` before opening the DB transaction (since `PUT` is non-transactional). Inside the transaction, acquires the audit lock, bulk-loads `RAW.RAW_EVENTS` (`PARSE_JSON($8)`) and `OPS.INGEST_REJECTS` via `COPY INTO`, verifies read-back counts balance (`bronze + rejects == manifest`), updates `OPS.INGESTION_AUDIT` to `LOADED`, and commits. `finally` removes `@~/s3_snowflake_ingest/<uuid>` (warnings logged if cleanup fails).

---

## 5. Transaction Atomicity, Concurrency & Reconciliation

### Audit Lifecycle & Two-Transaction Design
- **Durable registration (`register_pending`):** Committed separately via atomic `MERGE` into `OPS.INGESTION_AUDIT` with `STATUS = 'PENDING'` and `ATTEMPT_COUNT = 1`.
- **Atomic load (`sf_transaction`):** Bronze rows, reject rows (Python path), and the `STATUS = 'LOADED'` audit update commit or roll back together.
- **Failure handling (`mark_audit_failed`):** Persists `STATUS = 'FAILED'` and sanitized `ERROR_MESSAGE` (`WHERE STATUS <> 'LOADED'`) so a failed worker never overwrites a concurrent worker's `LOADED` commit.

### Concurrent Worker Protection
`configure_lock_timeout()` sets Snowflake session `LOCK_TIMEOUT` from `AUDIT_ROW_LOCK_TIMEOUT_MS`. Inside the load transaction, `claim_audit_row_in_tx()` issues an `UPDATE OPS.INGESTION_AUDIT ... WHERE STATUS IN ('PENDING', 'FAILED')` to acquire a DML lock:
- If Worker B waits behind Worker A and Worker A commits `LOADED`, Worker B observes `claimed_rows == 0` with `STATUS == 'LOADED'` and cleanly skips the file.
- If a lock timeout occurs, the committed audit state is preserved untouched and the error propagates as retryable.

### Batch-Level Reconciliation (`reconcile_batch`)
After all files in a manifest finish, `reconcile_batch()` queries `OPS.INGESTION_AUDIT` for `(SOURCE_BUCKET, BATCH_ID)` and enforces all 7 checks:
1. Exact file-set match (zero missing, unexpected, or duplicate audit rows).
2. Every file has `STATUS = 'LOADED'`.
3. Persisted metadata matches the manifest.
4. `ACTUAL_RECORD_COUNT == manifest.record_count`.
5. `VALID_RECORD_COUNT + REJECTED_RECORD_COUNT == ACTUAL_RECORD_COUNT`.
6. `BRONZE_ROWS_INSERTED == VALID_RECORD_COUNT`.
7. `RECONCILIATION_PASSED = TRUE` on every file.

---

## 6. Execution Modes & CLI

### Standalone Mode (`--execution-mode standalone`, Default)
Discovers all manifests under `S3_MANIFEST_PREFIX`, rejects duplicate `batch_id`s, owns its `OPS.RUN_LOG` lifecycle (`DAG_ID = 'standalone_s3_to_snowflake'`, `DAG_RUN_ID = 'manual__<uuid>'`, unless `AIRFLOW_CTX_DAG_ID`/`AIRFLOW_CTX_DAG_RUN_ID` are both set), and returns exit code `0` on full success or `1` on failure.

### Airflow Subprocess Mode (`--execution-mode airflow`)
Processes **one explicit manifest** (`--batch-id`, `--manifest-bucket`, `--manifest-key`), leaves `OPS.RUN_LOG` ownership to the Airflow DAG, enforces XCom payload limits (`INGESTION_MAX_MANIFEST_FILE_ENTRIES`, `INGESTION_MAX_XCOM_SUMMARY_BYTES`) before touching event data, and prints a single JSON summary line (`manifest_summary`, `invocation_summary`, `ingestion_reconciliation_passed: true`) to `stdout`.

| Airflow Exit Code | Category | Triggers |
|---|---|---|
| `0` | Success | Batch loaded/skipped and `reconcile_batch()` passed. |
| `1` | Transient (retryable) | Audit lock timeout, Snowflake operational/5xx/connection errors, Boto3 network/timeout, S3 `SlowDown`/5xx. |
| `2` | Permanent / contract | `ManifestError`, `ManifestContractViolation`, `FileIntegrityError`, `SchemaContractError`, `CopyZeroFilesProcessedError`, Snowflake auth/forbidden (`3001`, `390100`, `390114`, `390201`), S3 `AccessDenied`/`NoSuchKey`/403/404. *(Note: `FastPathDataError` is caught internally to trigger Python fallback and does not exit unless the fallback path itself hits a permanent error.)* |
| `3` | Unexpected | Any unclassified exception. |

### CLI Examples
Run from the repository root:

```bash
# Default: standalone + hybrid copy_into fast path
uv run scripts/ingestion/ingestion_S3-SF.py

# Explicit copy_into mode
uv run scripts/ingestion/ingestion_S3-SF.py --execution-mode standalone --load-mode copy_into

# Exact Python validation path (forces download + SHA-256 verification for all files)
uv run scripts/ingestion/ingestion_S3-SF.py --execution-mode standalone --load-mode python

# Dev-only override: pass FORCE=TRUE to external-stage COPY INTO after intentional table resets
uv run scripts/ingestion/ingestion_S3-SF.py --execution-mode standalone --load-mode copy_into --force-copy

# Airflow subprocess invocation (one explicit manifest)
uv run scripts/ingestion/ingestion_S3-SF.py \
    --execution-mode airflow \
    --load-mode copy_into \
    --batch-id batch_001 \
    --manifest-bucket saas-post-bucket \
    --manifest-key manifests/batch_001.json
```

---

## 7. Configuration Reference

| Variable | Default | Scope / Notes |
|---|---|---|
| `SNOW_RUNTIME_ENV_FILE` | `<repo>/.env` | Optional runtime env file path (must not contain admin/stage keys) |
| `SNOW_ACCOUNT`, `SNOW_WAREHOUSE`, `SNOW_DATABASE` | Required | Target Snowflake coordinates |
| `SNOW_LOADER_ROLE`, `SNOW_LOADER_USER` | `SAAS_INGEST_LOADER_ROLE` | Dedicated loader identity |
| `SNOW_LOADER_PASSWORD` / `SNOW_LOADER_PRIVATE_KEY_PATH` | One required | Loader auth (`SNOW_LOADER_PRIVATE_KEY_PASSPHRASE` optional) |
| `SNOW_LOGIN_TIMEOUT` / `SNOW_CONNECT_TIMEOUT` | `30` | Login timeout in seconds |
| `SNOW_PORT`, `SNOW_SSLMODE` | `None` | Only port `443` is passed; `disable` TLS is rejected |
| `SNOW_STAGE_NAME`, `SNOW_FILE_FORMAT_NAME` | `S3_SOURCE_STAGE`, `NDJSON_SOURCE_FMT` | External stage & JSON format in `RAW` |
| `INGESTION_LOAD_MODE` | `copy_into` | `copy_into` or `python` |
| `SNOW_COPY_FORCE_DEV_OVERRIDE` | `false` | Dev-only `FORCE=TRUE` toggle for external-stage `COPY INTO` |
| `S3_BUCKET` | Required | Source S3 bucket |
| `S3_SOURCE_PREFIX`, `S3_MANIFEST_PREFIX`, `S3_MANIFEST_SUFFIX` | `source/`, `manifests/`, `.json` | S3 key prefixes and manifest suffix |
| `AWS_REGION` / `AWS_DEFAULT_REGION`, `AWS_PROFILE` | `ap-southeast-2`, `None` | AWS SDK settings |
| `SUPPORTED_MANIFEST_SCHEMA_VERSIONS` | `1.0` | Comma-separated allowed manifest versions |
| `AUDIT_ROW_LOCK_TIMEOUT_MS` | Required during load | Converted (`ceil(ms/1000)`) to session `LOCK_TIMEOUT` |
| `INGESTION_MAX_MANIFEST_FILE_ENTRIES`, `INGESTION_MAX_XCOM_SUMMARY_BYTES` | Required in Airflow mode | XCom payload guards checked prior to file downloads |
| `AIRFLOW_CTX_DAG_ID`, `AIRFLOW_CTX_DAG_RUN_ID` | `None` | Both set signals Airflow-managed `RUN_LOG` ownership |
| `LOG_LEVEL` | `INFO` | Logs written to `stderr` (keeps Airflow `stdout` clean for XCom JSON) |

---

## 8. Integrity Guarantees Matrix

| Check / Guarantee | `copy_into` Fast Path | `python` / `python_fallback` Path |
|---|---|---|
| S3 `size_bytes` verification | Yes (`HeadObject`) | Yes (downloaded bytes) |
| Optional `etag` verification | Yes (`HeadObject`) | No (uses SHA-256 instead) |
| S3 `VersionId` pinning | Verified against latest; historical version triggers fallback | Downloads exact pinned `VersionId` |
| Byte-level SHA-256 recomputation | **No** (persisted from manifest) | **Yes** (recomputed on source bytes) |
| Manifest `record_count` check | Yes (via `rows_loaded` & Bronze read-back) | Yes (verified on download & spool) |
| Strict UTF-8 & JSON syntax | Delegated to Snowflake `COPY INTO` (`ON_ERROR=ABORT_STATEMENT`) | Enforced line-by-line in Python |
| JSON object root & zero `U+0000` | Post-COPY in-transaction SQL assertion | Validated before staging |
| Record-level reject quarantine (`OPS.INGEST_REJECTS`) | No (rolls back to `python_fallback` on data errors) | Yes (raw text, Base64, or truncated digest) |
| Atomic Bronze + Rejects + Audit `LOADED` | Yes | Yes |
| Exact batch-level reconciliation | Yes | Yes |

---

## 9. Observed Run Profile

Verified standalone benchmark recorded in `OPS.RUN_LOG` (`--load-mode copy_into`, `XSMALL` warehouse `SAAS_WH`):

| Metric | Observed Result |
|---|---|
| Manifests / files discovered | 14 manifests / 17 files |
| Files loaded (`copy_into` fast path) | **14** (e.g., 5,000-row `events-5k_B05_schema_evolution.ndjson` in `6.965s`) |
| Files loaded (`python_fallback`) | **2** (e.g., `events_B06b-bad_utf8_corrupt.ndjson` hit `errno=100069` on invalid UTF-8 `0xFF`, rolled back cleanly, and quarantined 1 bad row / loaded 99 valid rows) |
| Files failed (negative integrity test) | **1** (`events_B07-bad_corrupt.ndjson` rejected on SHA-256 mismatch and marked `FAILED` in `OPS.INGESTION_AUDIT`) |
| Reconciled records | **1,192,614 valid** / **501 rejected** |
| Total wall-clock runtime | **154.581s** (2m 35s) |

---

## 10. Known Scope & Operational Limitations

- **No DDL management:** Expects all tables, stage, file format, and grants to be provisioned beforehand by `pre_infra_setup.py`.
- **Fast-path SHA-256 trade-off:** `copy_into` verifies `size_bytes`, latest `VersionId`, and optional `etag` via `HeadObject` without downloading the file. A same-size tampered file with valid JSON and no `etag` in the manifest will not fail SHA-256 on the fast path; include `etag` in manifests (or run `--load-mode python`) when cryptographic verification on every clean file is required.
- **Snowflake 64-day load history:** Re-running `copy_into` against the same S3 key after a manual table truncate triggers `CopyZeroFilesProcessedError` instead of falling back. Use `--force-copy` strictly in dev after intentional resets.
- **Local temp disk on Python path:** `python` and `python_fallback` require temporary disk space for the downloaded source object and uncompressed CSV spools until `PUT` completes.
- **Blank lines:** Whitespace-only lines in NDJSON files are ignored when counting logical records, while physical line numbers are retained for `SOURCE_ROW_NUMBER`.