# Native Snowflake Infrastructure Bootstrap & Verification

`scripts/pre-infra-setup/pre_infra_setup.py` provisions, reconciles, and verifies the Snowflake infrastructure required by the SaaS Product Usage Analytics Pipeline from a clean account with zero manual SQL.

It uses the native Snowflake Python Connector to:
- Enforce Snowflake role separation (`ACCOUNTADMIN`, `SYSADMIN`, `SECURITYADMIN`).
- Provision compute, credit governance, database, schemas, core ingestion tables, and S3 external stage/file format.
- Create isolated service identities for **Loader**, **Orchestrator**, and **dbt**, with diff-based least-privilege grants.
- Verify schema contracts, object ownership, secret redaction, and live operational capabilities via rollback-only probes before exiting `0`.

---

## 1. Architecture & Role Separation

Infrastructure ownership is separated from service execution across three Snowflake roles (switched programmatically from the admin bootstrap session):

| Snowflake Role | Scope & Responsibility |
|---|---|
| `ACCOUNTADMIN` | Account governance only: Resource Monitor (`SAAS_RM`) creation/warehouse attachment, Storage Integration (`SAAS_S3_SOURCE_INT`) in `integration` mode, and ownership transfers when required. |
| `SYSADMIN` | Owns all data and compute objects: warehouse, database, `RAW`/`OPS` and dbt schemas, core tables, JSON file format, and external S3 stage. |
| `SECURITYADMIN` | Owns identity and access control: dedicated service roles/users, role isolation checks, diff-based grants, and schema-level `FUTURE` grants. |

```mermaid
flowchart LR
    S3[(AWS S3<br/>s3://bucket/source/)] -->|Storage Integration or<br/>Scoped Read-Only Keys| Stage[RAW.S3_SOURCE_STAGE<br/>+ RAW.NDJSON_SOURCE_FMT]

    subgraph Snowflake [Snowflake: SAAS_ANALYTICS]
        Stage -->|COPY INTO<br/>triggered by Loader| RAW[RAW.RAW_EVENTS]
        OPS[OPS Schema<br/>INGESTION_AUDIT<br/>INGEST_REJECTS<br/>RUN_LOG]
        DBT[dbt Schemas<br/>STAGING · INTERMEDIATE<br/>SILVER · GOLD · METRICS]
        RAW -->|Read-only| DBT
        OPS -->|Read-only| DBT
    end

    Loader[SAAS_INGEST_LOADER] -.->|Triggers COPY INTO +<br/>Python Fallback & Audit Writes| Snowflake
    Orch[SAAS_ORCHESTRATOR] -.->|Reads RAW/OPS/INTERMEDIATE<br/>Writes OPS.RUN_LOG| Snowflake
    DbtUser[SAAS_DBT_TRANSFORMER] -.->|Builds Models| DBT
```

> This script provisions and verifies the Snowflake objects and RBAC boundaries above. Data ingestion (`scripts/ingestion/ingestion_S3-SF.py`), Airflow orchestration, and dbt model builds run separately.

---

## 2. Service Principals & RBAC Model

Three distinct, non-system service principals are supported. Dedicated service roles must not inherit other roles, and each service user must hold only its own role.

| Principal | Required | Default Schema | Access Summary |
|---|---|---|---|
| **Loader** | Yes | `RAW` | Warehouse `USAGE, OPERATE`; DB/RAW/OPS `USAGE`; `SELECT` on all 4 core tables; `INSERT` on `RAW_EVENTS` & `INGEST_REJECTS`; `INSERT, UPDATE` on `INGESTION_AUDIT` & `RUN_LOG`; `USAGE` on `RAW.S3_SOURCE_STAGE` & `RAW.NDJSON_SOURCE_FMT`. |
| **Orchestrator** | No | `OPS` | Warehouse `USAGE, OPERATE`; DB/RAW/OPS `USAGE`; `SELECT` on `RAW_EVENTS`, `INGESTION_AUDIT`, `INGEST_REJECTS`; `SELECT, INSERT, UPDATE` on `OPS.RUN_LOG`; `USAGE` + `SELECT` on `ALL` and `FUTURE` tables/views in `INTERMEDIATE`. |
| **dbt** | No | First dbt schema | Warehouse `USAGE, OPERATE`; DB `USAGE, CREATE SCHEMA`; read-only `USAGE` + `SELECT` (`ALL`/`FUTURE`) on `RAW` and `OPS`; full DDL (`CREATE TABLE/TEMPORARY TABLE/VIEW/STAGE/FILE FORMAT/SEQUENCE/FUNCTION/PROCEDURE`) and table DML (`SELECT, INSERT, UPDATE, DELETE, TRUNCATE`) on `ALL`/`FUTURE` objects in configured dbt schemas. |

### Authentication
- **RSA Key-Pair (Recommended):** Provisions `TYPE = SERVICE` users and syncs `RSA_PUBLIC_KEY` from the configured private key.
- **Password Auth (Supported Fallback):** Creates users with `MUST_CHANGE_PASSWORD = FALSE`. On reruns, existing passwords are verified via login before issuing `ALTER USER ... SET PASSWORD` so Snowflake's `PRIOR_USE` password history policy does not break idempotency.

---

## 3. Compute, Database & Core Tables

### Warehouse & Credit Protection
Provisioned under `SYSADMIN` with `ACCOUNTADMIN` attaching the monthly Resource Monitor:

| Parameter | Default | Notes |
|---|---|---|
| `SNOW_WAREHOUSE_SIZE` | `XSMALL` | Applied on creation |
| `SNOW_WAREHOUSE_AUTO_SUSPEND` | `60` | Synchronized on reruns (`AUTO_RESUME = TRUE`, `INITIALLY_SUSPENDED = TRUE`) |
| `SNOW_STATEMENT_TIMEOUT_SECONDS` | `1800` | Synchronized and verified on reruns |
| `SNOW_RESOURCE_MONITOR_NAME` | `SAAS_RM` | Created if missing (`80% NOTIFY`, `100% SUSPEND`, `110% SUSPEND_IMMEDIATE`); warehouse attachment verified |
| `SNOW_RESOURCE_MONITOR_CREDIT_QUOTA` | `10` | Monthly credit cap applied on creation |

### Database & Schemas
- **Ingestion schemas:** `RAW`, `OPS`
- **Analytical schemas (`SNOW_DBT_SCHEMAS`):** `STAGING, INTERMEDIATE, SILVER, GOLD, METRICS` (configurable; reserved schemas `RAW`, `OPS`, `INFORMATION_SCHEMA`, `PUBLIC` are rejected).
- Existing databases must already be owned by `SYSADMIN`; ownership mismatches fail fast rather than transferring silently.

### Core Tables
| Table | Grain / Key | Purpose |
|---|---|---|
| `RAW.RAW_EVENTS` | `PK (RAW_EVENT_ID)`, `UQ (SOURCE_BUCKET, SOURCE_OBJECT_KEY, SOURCE_ROW_NUMBER)` | Bronze NDJSON records stored in `PAYLOAD VARIANT` with file provenance (`INGESTION_AUDIT_ID`, `BATCH_ID`, `SOURCE_VERSION_ID`, `SOURCE_SHA256`, `INGESTED_AT`). |
| `OPS.INGESTION_AUDIT` | `PK (INGESTION_AUDIT_ID)`, `UQ (SOURCE_BUCKET, SOURCE_OBJECT_KEY)` | File-level manifest metadata, load status (`PENDING`/`LOADED`/`FAILED`), attempt counter, record counts, and reconciliation flag. |
| `OPS.INGEST_REJECTS` | `PK (REJECTION_ID)`, `UQ (SOURCE_BUCKET, SOURCE_OBJECT_KEY, SOURCE_ROW_NUMBER)` | Malformed/contract-violating rows stored as raw text (`RAW_RECORD`) alongside `REJECTION_REASON`. |
| `OPS.RUN_LOG` | `PK (DAG_ID, DAG_RUN_ID)` | Pipeline execution tracking across standalone and Airflow runs (`BATCH_ID`, `STATUS`, file/record totals, `RECONCILIATION_PASSED`, `ERROR_MESSAGE`). |

> **Snowflake Constraint Caveat:** Declared `PRIMARY KEY`, `UNIQUE`, and `FOREIGN KEY` constraints on standard Snowflake tables are informational metadata only and are **not enforced** by Snowflake. Downstream A4 reconciliation must still perform explicit duplicate detection and distinct-count checks.

---

## 4. AWS S3 Stage & File Format

Controlled by `SNOW_PROVISION_S3_STAGE` (default `true`). Stage URL format: `s3://<S3_BUCKET>/<S3_SOURCE_PREFIX>/` (default prefix: `source/`).

### Stage Authentication Modes (`SNOW_STAGE_AUTH_MODE`)
1. **`integration` (Default / Production Target):**
   - Creates/verifies `STORAGE INTEGRATION` (`SAAS_S3_SOURCE_INT`) as `ACCOUNTADMIN`, grants `USAGE` to `SYSADMIN`, validates `ENABLED`, `STORAGE_PROVIDER`, `STORAGE_AWS_ROLE_ARN`, and `STORAGE_ALLOWED_LOCATIONS`, and logs the exact AWS IAM Trust Policy JSON (`STORAGE_AWS_IAM_USER_ARN` + `STORAGE_AWS_EXTERNAL_ID`) to apply to your IAM role.
   - Does not create or mutate AWS IAM roles or bucket policies.
2. **`keys` (Dev Fallback when cross-account `sts:AssumeRole` is blocked):**
   - Skips `STORAGE INTEGRATION` and attaches a dedicated read-only IAM user's credentials (`SNOW_STAGE_AWS_KEY_ID` / `SNOW_STAGE_AWS_SECRET_KEY` from `.env.admin` only) to `RAW.<SNOW_STAGE_NAME>`.
   - Rejects reuse of the runtime `AWS_ACCESS_KEY_ID`.
   - Scans the last 20 queries in `INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION` to confirm Snowflake redacted `AWS_SECRET_KEY`.
   - Delete this IAM user once `STORAGE INTEGRATION` is enabled.

### File Format & External Stage Contract
- **File Format (`RAW.NDJSON_SOURCE_FMT`):** `TYPE = JSON`, `COMPRESSION = AUTO`, `STRIP_OUTER_ARRAY = FALSE`, `STRIP_NULL_VALUES = FALSE`, `REPLACE_INVALID_CHARACTERS = FALSE`, `IGNORE_UTF8_ERRORS = FALSE`, `ALLOW_DUPLICATE = TRUE`, `ENABLE_OCTAL = FALSE`. Existing incompatible formats fail fast instead of being silently altered.
- **External Stage (`RAW.S3_SOURCE_STAGE`):** Bound to the S3 URL, auth mode, and `RAW.NDJSON_SOURCE_FMT`. Automatically replaces/alters the stage when switching between `integration` and `keys` modes or updating the URL in `keys` mode.

---

## 5. Configuration & Secret Isolation

Configuration is split into two files loaded with `override=False` (exported process environment variables take precedence):

- **`.env.admin` (Host-only — never mounted into Airflow containers):** Holds `ACCOUNTADMIN` credentials and stage-provisioning settings.
- **`.env` (Runtime — safe for Airflow containers):** Holds account/database coordinates and least-privilege service credentials (`LOADER`, `ORCHESTRATOR`, `DBT`).

The script inspects `.env` before connecting and **refuses to run** if any protected key (`SNOW_USER`, `SNOW_PASSWORD`, `SNOW_ADMIN_PRIVATE_KEY_PATH`, `SNOW_STAGE_AWS_KEY_ID`, `SNOW_STAGE_AWS_SECRET_KEY`) is present.

### Example `.env.admin`
```dotenv
SNOW_USER=ADMIN_USER
SNOW_PASSWORD=YOUR_ADMIN_PASSWORD
SNOW_ADMIN_ROLE=ACCOUNTADMIN

# Optional key-pair admin auth (preferred over SNOW_PASSWORD)
# SNOW_ADMIN_PRIVATE_KEY_PATH=keys/snowflake_admin_key.p8
# SNOW_ADMIN_PRIVATE_KEY_PASSPHRASE=YOUR_KEY_PASSPHRASE

# Stage auth: 'integration' (prod) or 'keys' (dev fallback)
SNOW_STAGE_AUTH_MODE=integration
SNOW_STORAGE_AWS_ROLE_ARN=arn:aws:iam::123456789012:role/snowflake-s3-reader

# Required only when SNOW_STAGE_AUTH_MODE=keys (dedicated read-only IAM user)
# SNOW_STAGE_AWS_KEY_ID=AKIA...
# SNOW_STAGE_AWS_SECRET_KEY=...
```

### Example `.env`
```dotenv
SNOW_ACCOUNT=YOUR_ACCOUNT_IDENTIFIER
SNOW_WAREHOUSE=SAAS_WH
SNOW_DATABASE=SAAS_ANALYTICS

SNOW_LOADER_ROLE=SAAS_INGEST_LOADER
SNOW_LOADER_USER=SAAS_INGEST_LOADER
SNOW_LOADER_PASSWORD=YOUR_LOADER_PASSWORD
# Or: SNOW_LOADER_PRIVATE_KEY_PATH=keys/loader_key.p8

SNOW_ORCHESTRATOR_ROLE=SAAS_ORCHESTRATOR
SNOW_ORCHESTRATOR_USER=SAAS_ORCHESTRATOR
SNOW_ORCHESTRATOR_PASSWORD=YOUR_ORCHESTRATOR_PASSWORD

SNOW_DBT_ROLE=SAAS_DBT_TRANSFORMER
SNOW_DBT_USER=SAAS_DBT_TRANSFORMER
SNOW_DBT_PASSWORD=YOUR_DBT_PASSWORD
SNOW_DBT_SCHEMAS=STAGING,INTERMEDIATE,SILVER,GOLD,METRICS

S3_BUCKET=your-source-bucket
S3_SOURCE_PREFIX=source
```

---

## 6. Environment Variables Reference

| Variable | Default | Description |
|---|---|---|
| `SNOW_ACCOUNT` | Required | Snowflake account identifier |
| `SNOW_WAREHOUSE` | Required | Target warehouse name |
| `SNOW_DATABASE` | Required | Target database name |
| `SNOW_USER` | Required | Administrative username (`.env.admin`) |
| `SNOW_PASSWORD` / `SNOW_ADMIN_PRIVATE_KEY_PATH` | One required | Admin authentication (`.env.admin`) |
| `SNOW_ADMIN_PRIVATE_KEY_PASSPHRASE` | `None` | Passphrase for encrypted admin private key (`.env.admin`) |
| `SNOW_ADMIN_ROLE` / `SNOW_ROLE` | `ACCOUNTADMIN` | Account governance role |
| `SNOW_OBJECT_OWNER_ROLE` | `SYSADMIN` | Owner role for compute/data objects |
| `SNOW_SECURITY_ROLE` | `SECURITYADMIN` | Identity and RBAC management role |
| `SNOW_WAREHOUSE_SIZE` | `XSMALL` | Warehouse size on creation |
| `SNOW_WAREHOUSE_AUTO_SUSPEND` | `60` | Auto-suspend timeout (seconds) |
| `SNOW_STATEMENT_TIMEOUT_SECONDS` | `1800` | Statement timeout (seconds) |
| `SNOW_RESOURCE_MONITOR_NAME` | `SAAS_RM` | Monthly Resource Monitor name |
| `SNOW_RESOURCE_MONITOR_CREDIT_QUOTA` | `10` | Monthly credit quota on creation |
| `SNOW_LOADER_ROLE` | Required | Dedicated loader role |
| `SNOW_LOADER_USER` | `SNOW_LOADER_ROLE` | Dedicated loader user |
| `SNOW_LOADER_PASSWORD` / `SNOW_LOADER_PRIVATE_KEY_PATH` | One required | Loader auth (`*_PRIVATE_KEY_PASSPHRASE` optional) |
| `SNOW_ORCHESTRATOR_ROLE` / `USER` / `PASSWORD` / `PRIVATE_KEY_PATH` | `None` | Optional dedicated orchestrator principal |
| `SNOW_DBT_ROLE` / `USER` / `PASSWORD` / `PRIVATE_KEY_PATH` | `None` | Optional dedicated dbt principal |
| `SNOW_DBT_SCHEMAS` | `STAGING,INTERMEDIATE,SILVER,GOLD,METRICS` | Comma-separated dbt schemas |
| `SNOW_PROVISION_LOADER_ROLE` | `TRUE` | Allow creating missing service roles/users (applies to all principals) |
| `SNOW_PROVISION_S3_STAGE` | `TRUE` | Enable S3 file format and external stage provisioning |
| `SNOW_STAGE_AUTH_MODE` | `integration` | `integration` or `keys` |
| `SNOW_STORAGE_INTEGRATION` | `SAAS_S3_SOURCE_INT` | Storage Integration name |
| `SNOW_STORAGE_AWS_ROLE_ARN` | Required in `integration` | AWS IAM role ARN for Storage Integration |
| `SNOW_STAGE_AWS_KEY_ID` / `SNOW_STAGE_AWS_SECRET_KEY` | Required in `keys` | Dedicated read-only IAM user keys (`.env.admin` only) |
| `SNOW_STAGE_NAME` | `S3_SOURCE_STAGE` | External stage name under `RAW` |
| `SNOW_FILE_FORMAT_NAME` | `NDJSON_SOURCE_FMT` | JSON file format name under `RAW` |
| `S3_BUCKET` | Required if stage enabled | Source S3 bucket name |
| `S3_SOURCE_PREFIX` | `source` | Source prefix inside `S3_BUCKET` |
| `SNOW_VERIFY_STAGE_LIST` | `TRUE` | Run live `LIST @RAW.<SNOW_STAGE_NAME>` during loader probe |
| `SNOW_CONNECT_TIMEOUT` / `SNOW_LOGIN_TIMEOUT` | `30` | Connection timeout (seconds) |
| `SNOW_PORT` | `None` | Optional connector port override |
| `SNOW_SSLMODE` | `None` | Non-empty disables OCSP response cache filename |
| `SNOW_ADMIN_ENV_FILE` / `SNOW_RUNTIME_ENV_FILE` | `.env.admin` / `.env` | Custom env file paths |
| `LOG_LEVEL` | `INFO` | Python logging level |

---

## 7. Verification, Grant Reconciliation & Live Probes

Least-privilege restrictions are enforced through metadata grant checks, while operational readiness is validated through live service connections.

### Structural & Ownership Checks
- **Legacy Table Guard:** Fails fast if `<DATABASE>.RAW.LANDING_EVENTS` exists (logs row count, owner, and grants without dropping it).
- **Schema Contract:** Verifies required columns, Snowflake data types (`VARIANT`, `NUMBER`, `TEXT`, `TIMESTAMP_TZ`, `BOOLEAN`), `NOT NULL` flags, and `IDENTITY` columns across all four core tables.
- **Metadata Constraints:** Verifies declared PK, UNIQUE, and FK metadata via `SHOW PRIMARY/UNIQUE/IMPORTED KEYS`.
- **Ownership:** Confirms `SYSADMIN` owns warehouse, database, schemas, core tables, file format, and stage (and `ACCOUNTADMIN` owns the storage integration in `integration` mode).

### Diff-Based Grant Reconciliation (Zero Privilege-Drop Window)
- **Loader & Orchestrator:** Grants missing required privileges **first**, then revokes only unexpected grants outside the allowed contract (`ALL` + `FUTURE` read-only `SELECT` on `INTERMEDIATE` permitted for Orchestrator), then re-reads `SHOW GRANTS TO ROLE` to verify exact compliance.
- **dbt:** Applies additive `ALL` and `FUTURE` grants on dbt schemas, enforces read-only access on `RAW`/`OPS` (revoking any write privileges on `RAW`/`OPS` and any `INTEGRATION` grants), and verifies all required grants exist.
- **Role Isolation:** Verifies every service role inherits zero roles and every service user holds only its assigned role.

### Live Capability Probes
| Principal | Probe Operations | Cleanup |
|---|---|---|
| **Loader** | Checks file format & stage visibility; runs live `LIST @RAW.<STAGE>` (when enabled); executes `INSERT`/`SELECT`/`UPDATE` across `INGESTION_AUDIT`, `RAW_EVENTS`, `INGEST_REJECTS`, and `RUN_LOG` with a unique probe ID. | Full transaction `ROLLBACK` (`LIST` is read-only). |
| **Orchestrator** | Executes `INSERT`/`UPDATE` on `OPS.RUN_LOG`, `SELECT COUNT(*)` on `INGESTION_AUDIT`, `INGEST_REJECTS`, `RAW_EVENTS`, and `SHOW TABLES`/`SHOW VIEWS` in `INTERMEDIATE`. | Full transaction `ROLLBACK`. |
| **dbt** | Runs `SELECT COUNT(*)` on `RAW.RAW_EVENTS` and `OPS.INGESTION_AUDIT`, then creates and drops a temporary table in every configured dbt schema. | Autocommit with explicit `DROP TABLE`. |

---

## 8. Running the Script

### Prerequisites
- Python 3.10+ and `uv` installed.
- Snowflake admin user holding `ACCOUNTADMIN` (inheriting `SYSADMIN` and `SECURITYADMIN`).
- AWS S3 bucket and matching IAM role (`integration` mode) or dedicated read-only IAM user (`keys` mode).
- `.env.admin` and `.env` populated and ignored by `.gitignore` and `.dockerignore`.

### Execute
From the repository root:

```bash
uv sync
uv run scripts/pre-infra-setup/pre_infra_setup.py
```

On success, the script logs every verification stage (`LIVE STAGE LIST PASSED`, grant reconciliation summaries, and all service probes) and exits with code `0`. Any validation, DDL, ownership, grant, or probe error logs the failure and exits with code `1`.

---

## 9. Idempotency Behavior

The script is safe to rerun between DAG executions, though it is not a general-purpose DDL migration tool:

| Object | Behavior When Object Already Exists |
|---|---|
| Warehouse | Transfers ownership to `SYSADMIN` if needed; syncs `AUTO_SUSPEND`, `AUTO_RESUME`, `STATEMENT_TIMEOUT_IN_SECONDS`, and `RESOURCE_MONITOR`. |
| Resource Monitor | Kept as-is (`CREATE ... IF NOT EXISTS`); verifies warehouse attachment only. |
| Database | Verified; ownership mismatch fails fast. |
| Schemas & Core Tables | Created if missing; columns, types, nullability, identity, and constraint metadata verified. |
| File Format | Created if missing; incompatible properties fail fast. |
| Storage Integration | Created if missing; property mismatches fail fast. |
| External Stage | Ownership transferred if needed; replaced/altered when switching auth modes or updating URL/keys. |
| Service Users | Ownership transferred to `SECURITYADMIN` if needed; defaults synced; RSA key updated or password synced only when login check fails. |
| Service Grants | Reconciled additively first, then extra/prohibited grants revoked. |

---

## 10. Security Guidelines & Known Scope/Limitations

### Security Rules
- Never commit `.env.admin`, `.env`, private keys, or AWS credentials to Git, and keep `.env*` in both `.gitignore` and `.dockerignore`.
- Never mount `.env.admin` into Airflow containers; use `SNOW_DBT_*` for dbt and `SNOW_ORCHESTRATOR_*` for Airflow DAG tasks instead of `ACCOUNTADMIN`.
- Prefer `SNOW_STAGE_AUTH_MODE=integration` and `TYPE = SERVICE` key-pair auth for production.

### Scope & Implementation Caveats
- **Out of scope:** Does not create AWS S3 buckets or IAM roles/users, apply AWS trust policies, run `COPY INTO` ingestion, orchestrate Airflow DAGs, run dbt models, or migrate incompatible existing tables.
- **`SNOW_PROVISION_LOADER_ROLE`:** Controls missing role/user creation for all configured principals (Loader, Orchestrator, and dbt), not just Loader.
- **`SNOW_ADMIN_PRIVATE_KEY_PASSPHRASE`:** Keep this in `.env.admin`; it is not currently included in `ADMIN_ONLY_ENV_KEYS` leak checking.
- **`SNOW_SSLMODE`:** Read into `Settings`, but not passed as a TLS mode flag to the connector; a non-empty value only sets `ocsp_response_cache_filename = None`.
- **Resource Monitor drift:** Existing Resource Monitor credit quotas and trigger thresholds are not reconciled after initial creation.
- **dbt grant scope:** `reconcile_dbt_permissions()` enforces read-only `RAW`/`OPS` and revokes `INTEGRATION` grants, but does not perform full exact-set revocation on dbt-owned schemas.
- **Extra columns:** Core table verification enforces all required columns and types but does not reject additional columns.
- **Future grants:** Requires `MANAGE GRANTS` (held by `SECURITYADMIN` / `ACCOUNTADMIN`).