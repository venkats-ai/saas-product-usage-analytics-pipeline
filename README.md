# SaaS Product Usage Analytics Pipeline

An end-to-end, manifest-driven batch analytics pipeline for SaaS product-usage events (NDJSON), orchestrated with **Apache Airflow 3** and powered by **Amazon S3**, **Snowflake**, and **dbt** across a full **Medallion Architecture** (`RAW` → `STAGING` → `INTERMEDIATE` → `SILVER` → `GOLD` → `METRICS`).

Engineered for production reliability: immutable S3 landing, **hybrid S3 External Stage `COPY INTO` ingestion with atomic Python reject fallback**, two-tier fault quarantine, late-arriving **SCD Type 2** user history with same-timestamp ambiguity isolation, and strict mathematical batch reconciliation.

---

## Key Engineering Achievements

- **18.3× Faster 1M-Row Ingestion (`9m 47s` → `32s`):** Re-architected Snowflake loading from worker-side Python validation + `@~` staging to a **Hybrid Fast-Path** using direct S3 External Stage `COPY INTO` (`ON_ERROR = ABORT_STATEMENT`) with atomic rollback to Python quarantine only on data faults.
- **9.9× End-to-End Speedup Across Warehouse Generations:** Reduced `1M`-row (`271 MB` NDJSON) end-to-end runtime from **`14m 55s` (`894.5s`)** on PostgreSQL and **`11m 20s` (`680s`)** on Snowflake v1 to **`1m 30s` (`90s`)** in `OPS.RUN_LOG` (`1m 34s` Airflow wall time) on a Snowflake `X-SMALL` warehouse.
- **Zero-Loss Two-Tier Quarantine:** Separates Tier 1 structural/encoding faults (`OPS.INGEST_REJECTS`, including lossless `base64:` preservation of invalid `0xff` UTF-8 bytes and `U+0000` NUL bytes) from Tier 2 semantic violations, exact business duplicates (`SILVER.DUPLICATE_EVENTS`), and conflicting `event_id` payloads (`SILVER.ERROR_EVENTS`).
- **Deterministic SCD Type 2 with Ambiguity Protection:** Reconstructs user attribute history (`plan`, `region`, `user_segment`) across backdated events with `0` overlapping windows, `0` inverted intervals, and explicit isolation of same-timestamp conflicting states (`INTERMEDIATE.INT_USER_STATE_AMBIGUITIES`) so facts never receive guessed dimension keys.
- **100% Mathematical Layer Conservation:** Every batch is gated by `INTERMEDIATE.INT_BATCH_RECONCILIATION` and Airflow task `A4`, enforcing `RAW.RAW_EVENTS = VALID_EVENTS + DUPLICATE_EVENTS + ERROR_EVENTS` with `UNCLASSIFIED_RECORD_COUNT = 0`.

---

## Tech Stack

| Layer | Technology | Role in Pipeline |
| :--- | :--- | :--- |
| **Landing & Contracts** | Amazon S3 (`boto3`) | Immutable NDJSON storage (`source/`) and create-only (`IfNoneMatch="*"`) SHA-256 batch manifests (`manifests/`) |
| **Orchestration (Control Plane)** | Apache Airflow `3.3.2`, CeleryExecutor, Redis `7.2`, PostgreSQL `16`, Docker Compose | Distributed control plane (`api-server`, `scheduler`, `dag-processor`, `celery worker`, `triggerer` for deferrable S3 sensors) |
| **Ingestion Engine** | Python `3.13`, `uv`, `snowflake-connector-python` | Manifest validation, `OPS.INGESTION_AUDIT` DML row-locking, hybrid S3 External Stage `COPY INTO` + atomic Python fallback |
| **Data Warehouse (Data Plane)** | Snowflake (`SAAS_ANALYTICS`, `X-SMALL` WH) | `VARIANT` Bronze storage, External Stage (`@RAW.S3_SOURCE_STAGE`), role-separated service accounts (`ORCHESTRATOR`, `LOADER`, `DBT`) |
| **Transformations & Modeling** | dbt (`dbt-snowflake`) | 13 SQL models + 3 reusable Jinja macros (`json_field`, `safe_ts`, `generate_schema_name`) across Medallion layers |

---

## System Architecture

Airflow acts strictly as the **control plane** (manifest sensing, task orchestration, retries, and `OPS.RUN_LOG` lifecycle). Snowflake acts as the **data plane** (MPP ingestion, semi-structured `VARIANT` storage, classification, SCD Type 2, and metrics).

```mermaid
flowchart LR
    subgraph PRODUCER["Producer & S3 Landing"]
        GEN["Event & Manifest Generators<br/>(Python / NDJSON)"]
        S3[("Amazon S3<br/>source/*.ndjson (immutable)<br/>manifests/*.json (IfNoneMatch='*')")]
        GEN --> S3
    end

    subgraph AIRFLOW["Apache Airflow 3 (Docker Compose) — Control Plane"]
        A0["A0. Init OPS.RUN_LOG<br/>(STARTED)"]
        A1["A1. Wait for Manifest<br/>(Deferrable S3 Sensor)"]
        A2["A2. Hybrid Ingestion<br/>(copy_into fast-path /<br/>python_fallback)"]
        A3["A3. dbt build<br/>(13 models + tests)"]
        A4["A4. Reconcile Counts<br/>(Mark SUCCEEDED)"]
        FAIL["DAG on_failure_callback<br/>(Mark FAILED)"]
        A0 --> A1 --> A2 --> A3 --> A4
        A4 -. On exhausted retries .-> FAIL
    end

    subgraph SNOWFLAKE["Snowflake (SAAS_ANALYTICS) — Data Plane"]
        STAGE["External Stage<br/>@RAW.S3_SOURCE_STAGE"]
        RAW[("BRONZE<br/>RAW.RAW_EVENTS (VARIANT)")]
        REJ[("OPS.INGEST_REJECTS<br/>(Tier 1: Bad JSON / NUL / Base64 UTF-8)")]
        AUDIT[("OPS.INGESTION_AUDIT &<br/>OPS.RUN_LOG")]

        STG["STAGING.STG_EVENTS<br/>(Loss-preserving extraction + type/TZ flags)"]
        INT["INTERMEDIATE<br/>int_event_classification<br/>int_batch_reconciliation<br/>int_user_state_ambiguities<br/>int_user_state_changes"]

        VALID[("SILVER.VALID_EVENTS")]
        DUP[("SILVER.DUPLICATE_EVENTS")]
        ERR[("SILVER.ERROR_EVENTS<br/>(Tier 2: Invalid & Conflicting IDs)")]

        SCD[("GOLD.DIM_USERS_SCD<br/>(SCD Type 2 + Ambiguity Flags)")]
        FCT[("GOLD.FCT_EVENTS<br/>(Point-in-Time Attribution)")]
        MET[("METRICS<br/>fct_daily_metrics<br/>agg_user_activity<br/>fct_feature_usage_daily")]

        STAGE -->|"Fast-Path COPY INTO<br/>(ON_ERROR=ABORT_STATEMENT)"| RAW
        RAW --> STG --> INT
        INT -->|VALID_UNIQUE| VALID
        INT -->|BUSINESS_DUPLICATE| DUP
        INT -->|INVALID / CONFLICTING_EVENT_ID| ERR
        VALID --> SCD
        VALID --> FCT
        SCD --> FCT
        FCT --> MET
    end

    S3 --> STAGE
    A0 -.-> AUDIT
    A2 -.->|"Fast-Path SQL /<br/>Atomic Rollback -> @~ PUT"| RAW
    A2 -.->|"On FastPathDataError"| REJ
    A2 -.-> AUDIT
    A3 -.-> STG
    A4 -.->|"Verify 1:1 Balance"| INT
    A4 -.-> AUDIT
    FAIL -.-> AUDIT
```

---

## Medallion Architecture & Data Products

| Medallion Layer | Snowflake Schema | Physical Objects | Purpose & Design Contract |
| :--- | :--- | :--- | :--- |
| **Operational Control** | `OPS` | `RUN_LOG`, `INGESTION_AUDIT`, `INGEST_REJECTS` | Orchestration run ledger, immutable `(SOURCE_BUCKET, SOURCE_OBJECT_KEY)` file audit & DML lock target, and Tier 1 structural/UTF-8 quarantine. |
| **Bronze (Raw)** | `RAW` | `RAW_EVENTS` | Append-only landing table storing raw NDJSON records in `PAYLOAD` (`VARIANT`) with full S3 lineage (`source_object_key`, `source_version_id`, `source_sha256`, `source_row_number`, `batch_id`) and monotonic `raw_event_id`. |
| **Staging** | `STAGING` | `STG_EVENTS` | Loss-preserving extraction via `json_field` and `safe_ts` macros. Emits key-presence flags (`has_*_key`), original JSON scalar-type flags (`is_*_string`, `is_feature_name_valid_type`), and `has_explicit_timezone_offset` without dropping any rows. |
| **Intermediate** | `INTERMEDIATE` | `INT_EVENT_CLASSIFICATION`, `INT_BATCH_RECONCILIATION`, `INT_USER_STATE_AMBIGUITIES`, `INT_USER_STATE_CHANGES` | Central business-rule engine: validates contracts & enum allowlists, detects conflicting `event_id`s, picks canonical survivors (`ingested_at ASC, raw_event_id ASC`), flags `has_unmapped_payload_difference`, verifies 1:1 batch completeness, and builds an ambiguity-aware user-state timeline. |
| **Silver (Curated)** | `SILVER` | `VALID_EVENTS`, `DUPLICATE_EVENTS`, `ERROR_EVENTS` | Clean partitioning of classified events: canonical valid events (`VALID_UNIQUE`), exact duplicates linked via `canonical_raw_event_id` (`BUSINESS_DUPLICATE`), and Tier 2 quarantine (`INVALID`, `CONFLICTING_EVENT_ID`). |
| **Gold (Dimensional)** | `GOLD` | `DIM_USERS_SCD`, `FCT_EVENTS` | Effective-dated SCD Type 2 user dimension (`[valid_from, valid_to)`, deterministic UTC MD5 `user_sk`, `has_ambiguous_gap`) and event-level fact table with point-in-time `user_sk` attribution and `user_state_status` (`KNOWN` / `AMBIGUOUS`). |
| **Metrics (Serving)** | `METRICS` | `FCT_DAILY_METRICS`, `AGG_USER_ACTIVITY`, `FCT_FEATURE_USAGE_DAILY` | Business-ready product analytics tables built over `GOLD.FCT_EVENTS`. |

### Gold & Metrics Data Products

| Data Product | Grain | Key Fields |
| :--- | :--- | :--- |
| `GOLD.DIM_USERS_SCD` | 1 row per user state version | `user_sk`, `user_id`, `plan`, `region`, `user_segment`, `valid_from`, `valid_to`, `is_current`, `has_ambiguous_gap` |
| `GOLD.FCT_EVENTS` | 1 row per valid unique event | `event_id`, `user_id`, `event_ts`, `event_date_utc`, `event_name`, `plan`, `region`, `user_segment`, `feature_name`, `user_sk`, `user_state_status` |
| `METRICS.FCT_DAILY_METRICS` | 1 row per active UTC date | `metric_date_utc`, `dau`, `total_events_count`, `new_users_count` |
| `METRICS.AGG_USER_ACTIVITY` | 1 row per user (lifetime) | `user_id`, `first_seen_date_utc`, `last_seen_date_utc`, `total_events_count`, `active_days_count`, `unique_features_used_count` |
| `METRICS.FCT_FEATURE_USAGE_DAILY` | 1 row per UTC date + feature | `metric_date_utc`, `feature_name`, `usage_count`, `unique_users_count` |

---

## Hybrid Fast-Path Ingestion Design

To get native Snowflake MPP throughput on clean files **without** sacrificing lossless byte-level quarantine on corrupt files, `scripts/ingestion/ingestion_S3-SF.py` implements a **Hybrid Fast-Path** under `--load-mode copy_into` (default):

1. **Fast Path (`_run_copy_into_fast_path` → `LOADED [copy_into]`):**
   - Runs zero-download S3 `HeadObject` verification (`size_bytes`, latest `VersionId`, optional `ETag`).
   - Opens an explicit Snowflake transaction, acquires a DML row lock on `OPS.INGESTION_AUDIT`, and executes direct `COPY INTO RAW.RAW_EVENTS FROM @SAAS_ANALYTICS.RAW.S3_SOURCE_STAGE` with `ON_ERROR = ABORT_STATEMENT`.
   - Executes in-transaction SQL contract assertions (`exact row count`, `IS_OBJECT(PAYLOAD)`, `zero U+0000`) before committing `STATUS = 'LOADED'`.
2. **Atomic Fallback Path (`_run_python_load_path` → `LOADED [python_fallback]`):**
   - Triggered **strictly** on `FastPathDataError` (Snowflake JSON/UTF-8 parse errors such as `errno=100069` on `0xFF`, non-object roots, `U+0000`, count mismatch, 0-record files, or pinned historical S3 `VersionId`).
   - Rolls back the fast-path transaction cleanly (`0` partial Bronze rows), downloads the file, verifies full byte-level SHA-256, validates line-by-line, spools valid and rejected CSVs (preserving invalid UTF-8 bytes as `base64:<encoded>`), `PUT`s to user stage `@~`, and bulk-loads `RAW.RAW_EVENTS` and `OPS.INGEST_REJECTS` atomically.
   - **Fail-fast safety:** Infrastructure, IAM/auth, stage, schema-contract, and lock-timeout errors never fall back—they surface immediately with structured Airflow exit codes (`1` transient/retryable, `2` permanent, `3` unclassified).
3. **Permanent Replay Idempotency:** Snowflake's native `COPY INTO` load history expires after 64 days and Snowflake does not enforce `PK`/`UNIQUE` constraints at write time. Application-level gating on `OPS.INGESTION_AUDIT` guarantees permanent idempotency and prevents concurrent worker double-loads via transactional DML row locking.

---

## Benchmarks & Verified Test Results

### 1M-Row (`271 MB` NDJSON) Architecture Progression

| Pipeline Generation | Ingestion Time (`A2`) | End-to-End Runtime (`OPS.RUN_LOG`) | Speedup |
| :--- | :---: | :---: | :--- |
| **PostgreSQL Baseline** (Local Docker) | — | `894.5s` (`14m 55s`) | Baseline |
| **Snowflake v1** (Python download + `@~` PUT) | `587s` (`9m 47s`) | `680.0s` (`11m 20s`) | `1.3×` vs. Postgres |
| **Snowflake v2 (Final — Hybrid `COPY INTO` Fast-Path)** | **`32s`** | **`90.0s` (`1m 30s`)** *(Airflow wall: `1m 34s`)* | **`18.3×` faster ingestion / `7.6×` faster vs. v1 / `9.9×` vs. Postgres** |

### Verified Snowflake Validation Matrix

All functional, quarantine, schema-evolution, SCD2, and scale test batches are documented in detail in [`data/synthetic-events/README.md`](data/synthetic-events/README.md).

| Batch | Scenario | Rows | Ingestion Path | Verified Outcome |
| :--- | :--- | :---: | :---: | :--- |
| **B00** | Smoke test & replay idempotency | `15` | `copy_into` | `13` Valid, `1` Duplicate, `1` Error; replay skips loaded object (`FILES_SKIPPED = 1`, `0` new rows) |
| **B03** | Deduplication & conflicting `event_id`s | `5,000` | `copy_into` | `3,800` Valid, `1,000` Business Duplicates, `200` Conflicting IDs quarantined (`0` leaked to Gold) |
| **B04** | Late-arriving data & SCD2 history | `5,000` | `copy_into` | Backdated events (`2023-12-30` to `2024-01-11`); `18` same-timestamp ambiguities isolated; `0` overlapping/inverted SCD2 windows |
| **B05** | Schema evolution & semantic rules | `5,000` | `copy_into` | `4,000` Valid (`2,000` v2.0 rows retaining additive keys in `VARIANT`); `1,000` Semantic Errors across `19` rule combinations |
| **B06a** | Structural & NUL-byte quarantine | `5,000` | `python_fallback` | Fast-path rolled back cleanly; `4,500` Bronze rows (`0` leakage) + `500` `OPS.INGEST_REJECTS` (`150` non-object, `150` `U+0000`, `200` bad JSON) |
| **B06b** | Invalid UTF-8 byte preservation | `100` | `python_fallback` | Hit `errno=100069` on `0xFF`, rolled back cleanly; `99` Bronze rows (`1..100`, row 10 absent) + `1` `base64:` reject |
| **B07** | Partial batch failure & recovery | `2,000+` | `copy_into` | Failed corrupt file isolated; replacement published under immutable new S3 key; replay skipped loaded files |
| **B10** | 1M-row scale benchmark (`271 MB`) | `1,000,000` | `copy_into` | `1,000,000` Valid (`32s` ingest / `90s` E2E), `5,000` DAU, `0` SCD2 violations, `IS_RECONCILED = TRUE` |

---

## Event & Manifest Contracts

### NDJSON Event Contract
Events are UTF-8 newline-delimited JSON objects (one compact JSON object per line, no `U+0000` NUL bytes):

```ndjson
{"event_id":"evt_b005_evo_0867","user_id":"u_2317","event_ts":"2024-01-12T12:36:55Z","event_name":"feature_used","plan":"premium","region":"GB-LND","user_segment":"individual","properties":{"feature_name":"analytics_dashboard","latency_ms":106,"ui_variant":"dark_v2"},"app_version":"2.3.0-beta","device_type":"android","schema_version":"2.0"}
```

- **Governed fields:** `event_id`, `user_id`, `event_ts` (explicit timezone offset `Z` or `±HH:MM`), `event_name` (`login`, `feature_used`, `page_view`, `settings_updated`, `logout`), `plan` (`free`, `premium`, `enterprise`), `region` (`IN-KA`, `IN-AP`, `US-NY`, `US-CA`, `GB-LND`, `SG-01`), `user_segment` (`startup`, `individual`, `smb`, `enterprise`), and `properties.feature_name` (required string for `feature_used`).
- **Additive evolution:** Extra attributes (`app_version`, `device_type`, `schema_version`, extra `properties` keys) pass into `RAW.RAW_EVENTS.PAYLOAD` intact and are compared on duplicates via `has_unmapped_payload_difference`.

### S3 Batch Manifest Contract
Published under `s3://<S3_BUCKET>/manifests/<batch_id>.json` using create-only `IfNoneMatch="*"` writes:

```json
{
  "batch_id": "auto_71983aec674a8cd0",
  "schema_version": "1.0",
  "created_at": "2026-12-01T14:59:33Z",
  "files": [
    {
      "file_key": "source/events-1m_B10_scale.ndjson",
      "record_count": 1000000,
      "size_bytes": 278418774,
      "sha256": "05072b71bf7fb980e91ad81613490192d0ef68287c05e60b3227e08b3e3dc324"
    }
  ]
}
```

---

## Repository Structure

```text
venkats-ai-saas-product-usage-analytics-pipeline/
├── docker-compose.yaml                  # Airflow 3.3.2 stack (API, Scheduler, DAG Processor, Celery Worker, Triggerer, Redis, Postgres 16)
├── Dockerfile                           # Custom Airflow worker image with isolated dbt-snowflake venv
├── pyproject.toml / uv.lock             # Python 3.13 project & dependency management (uv)
├── dags/                                # Airflow DAG orchestration (A0 -> A1 -> A2 -> A3 -> A4 + failure callback)
├── data/
│   ├── manifests/                       # Published SHA-256 batch manifests (auto_* and manual_*)
│   └── synthetic-events/                # Deterministic NDJSON test suite & catalog (see README.md)
├── dbt/
│   ├── dbt_project.yml / profiles.yml   # Snowflake dbt configuration (env-var driven)
│   ├── macros/                          # json_field, safe_ts, generate_schema_name (+ README.md)
│   └── models/
│       ├── staging/                     # stg_events.sql, sources.yml (+ README.md)
│       ├── intermediate/                # int_event_classification, int_batch_reconciliation, int_user_state_* (+ README.md)
│       ├── silver/                      # valid_events, duplicate_events, error_events (+ README.md)
│       ├── gold/                        # dim_users_scd, fct_events (+ README.md)
│       └── metrics/                     # fct_daily_metrics, agg_user_activity, fct_feature_usage_daily (+ README.md)
├── scripts/
│   ├── events-generator/                # Baseline & 50k / 100k / 1M NDJSON generators
│   ├── ingestion/                       # Hybrid S3 -> Snowflake ingestion engine (+ README.md)
│   └── manifest-generator/              # Immutable S3 manifest publisher (generate_manifest.py + README.md)
└── src/
    └── saas_product_usage_analytics_pipeline/
```

---

## Quickstart & Execution

### 1. Environment Configuration
## Security & Least-Privilege RBAC

Credentials are split across two environment files to enforce a strict boundary between **infrastructure provisioning** and **pipeline runtime** (neither file is committed to Git; `.env.admin` is also excluded via `.dockerignore` and is never mounted into Docker containers):

| File | Scope & Mount Policy | Roles / Identities | Permitted Operations |
| :--- | :--- | :--- | :--- |
| **`.env.admin`** | Host-only; used exclusively by `pre_infra_setup.py` (never mounted in Docker) | `SNOW_USER` / `SNOW_ROLE` (admin), `SNOW_STORAGE_AWS_ROLE_ARN` (prod Storage Integration) or `SNOW_STAGE_AWS_*` (dev read-only IAM fallback) | One-time DDL: database, schemas, permanent `RAW`/`OPS` tables, external stage `@RAW.S3_SOURCE_STAGE`, role hierarchy, and grants |
| **`.env`** | Mounted read-only (`:ro`) into Airflow workers; zero DDL or admin privileges | **3 separated Snowflake runtime roles:**<br>• `SNOW_ORCHESTRATOR_ROLE` (`A0`, `A4`)<br>• `SNOW_LOADER_ROLE` (`A2` ingestion)<br>• `SNOW_DBT_ROLE` (`A3` dbt build) | • Orchestrator: `OPS.RUN_LOG` lifecycle & read-only reconciliation<br>• Loader: `RAW.RAW_EVENTS`, `OPS.INGESTION_AUDIT`, `OPS.INGEST_REJECTS`, stage usage<br>• dbt: build/test only within `SNOW_DBT_SCHEMAS` (`STAGING`, `INTERMEDIATE`, `SILVER`, `GOLD`, `METRICS`) |

### Configuration Templates

Create `.env.admin` (for one-time infra bootstrap) and `.env` (for Airflow/runtime execution) from `.env.admin.example` and `.env.example`.

* **`.env.admin` keys:** `SNOW_USER`, `SNOW_PASSWORD`, `SNOW_ROLE`, `SNOW_STAGE_AUTH_MODE`, `SNOW_STORAGE_AWS_ROLE_ARN`, `SNOW_STAGE_AWS_KEY_ID`, `SNOW_STAGE_AWS_SECRET_KEY`.
* **`.env` keys:** Snowflake runtime (`SNOW_ACCOUNT`, `SNOW_PORT`, `SNOW_WAREHOUSE`, `SNOW_DATABASE`, `SNOW_LOGIN_TIMEOUT`, `SNOW_SSLMODE`, `SNOW_ORCHESTRATOR_*`, `SNOW_LOADER_*`, `SNOW_DBT_*`), S3/AWS (`S3_BUCKET`, `S3_SOURCE_PREFIX`, `S3_MANIFEST_PREFIX`, `S3_MANIFEST_SUFFIX`, `AWS_*`), Airflow 3 stack (`AIRFLOW_*`), and operational guardrails (`AUDIT_ROW_LOCK_TIMEOUT_MS`, `INGESTION_MAX_MANIFEST_FILE_ENTRIES`, `INGESTION_MAX_XCOM_SUMMARY_BYTES`, `INGESTION_TIMEOUT_SECONDS`, `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS`, `DBT_TASK_TIMEOUT_SECONDS`, `DBT_SUBPROCESS_TIMEOUT_SECONDS`).

### 2. Start the Airflow 3 Stack
```bash
docker compose up -d --build
```
Airflow UI runs on `http://localhost:8080`.

### 3. Generate Events, Publish Manifest & Trigger Pipeline
```bash
# Generate synthetic scale batch (50k, 100k, or 1m — excluded from Git due to 100 MB limit)
uv run python scripts/events-generator/events-scaleup-50k_100k_1M.py --tier 1m

# Discover unmanifested S3 source objects and publish an immutable manifest (IfNoneMatch="*")
uv run python scripts/manifest-generator/generate_manifest.py

# Or run ingestion directly in standalone mode (hybrid COPY INTO default)
uv run python scripts/ingestion/ingestion_S3-SF.py --execution-mode standalone --load-mode copy_into
```

Trigger the Airflow DAG with the generated `batch_id` to execute `A0 → A1 → A2 → A3 (dbt build) → A4 (reconciliation)`.

---

## Architectural Trade-Offs & Production Roadmap

| Area | Current Implementation & Trade-Off | Production Upgrade Path |
| :--- | :--- | :--- |
| **Fast-Path Integrity Verification** | On the `copy_into` fast path, `head_verify()` checks `size_bytes`, latest `VersionId`, and optional `ETag` via S3 `HeadObject` to keep worker I/O at zero. Byte-level SHA-256 verification executes on `--load-mode python` and on `python_fallback`. | Upload producer files with S3 native `ChecksumAlgorithm='SHA256'` so `HeadObject(ChecksumMode='ENABLED')` verifies `ChecksumSHA256` with zero file download. |
| **External Stage Authentication** | `pre_infra_setup.py` implements AWS `STORAGE INTEGRATION` (IAM role trust policy) as the production path, with `SNOW_STAGE_AUTH_MODE=keys` (dedicated read-only IAM user isolated to `.env.admin` + `QUERY_HISTORY` redaction checks) as a dev fallback. | Enforce `STORAGE INTEGRATION` exclusively in staging/production with AWS Secrets Manager / OIDC for Airflow workers. |
| **dbt Materialization Strategy** | All 13 dbt models currently materialize as full-refresh tables (`materialized='table'`), completing 1M rows in under a minute on Snowflake `X-SMALL`. | Convert `STG_EVENTS`, `INT_EVENT_CLASSIFICATION`, `VALID_EVENTS`, and `FCT_EVENTS` to incremental models clustered by `(event_date_utc, batch_id)`, and scope SCD2 rebuilds to `user_id`s touched by incoming batches. |
| **Manifest XCom Ceiling** | Airflow mode enforces pre-flight `INGESTION_MAX_MANIFEST_FILE_ENTRIES` and `INGESTION_MAX_XCOM_SUMMARY_BYTES` guards before loading. | Pass only the S3 manifest URI and `batch_id` through XCom for manifests containing thousands of files. |