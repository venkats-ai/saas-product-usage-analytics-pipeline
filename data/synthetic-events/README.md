# Synthetic Event Test Suite (`data/synthetic-events`)

Deterministic **NDJSON** (`.ndjson`, newline-delimited JSON) datasets used to validate end-to-end correctness, contract enforcement, partial-failure recovery, replay idempotency, and scale across the **SaaS Product Usage Analytics Pipeline** (S3 -> Python / Airflow 3 -> PostgreSQL & Snowflake -> dbt).

---

## NDJSON Format & Event Contract

All source files are **UTF-8 NDJSON**—one compact, single-line JSON object per physical line (`\n`-delimited), not multi-line JSON arrays. NDJSON allows line-by-line streaming, deterministic `source_row_number` lineage, and row-level quarantine without discarding valid records in the same file.

```ndjson
{"event_id":"evt_0001","user_id":"usr_001","event_ts":"2024-01-12T10:15:30+00:00","event_name":"feature_used","plan":"pro","region":"us-east","user_segment":"smb","properties":{"feature_name":"export_csv"}}
{"event_id":"evt_0002","user_id":"usr_002","event_ts":"2024-01-12T10:16:05+00:00","event_name":"feature_used","plan":"enterprise","region":"eu-west","user_segment":"enterprise","properties":{"feature_name":"sso_login"},"app_version":"2.1.0","device_type":"web","schema_version":"2.0"}
```

* **Encoding & structure:** Strict UTF-8, no `U+0000` NUL bytes, JSON object root per non-blank line.
* **Required typed fields:** `event_id`, `user_id`, `event_ts` (ISO-8601 string with explicit timezone offset), `event_name`, `plan`, `region`, `user_segment`.
* **Conditional field:** `properties.feature_name` (valid string required for feature-usage events).
* **Schema evolution:** Additive keys (e.g., `app_version`, `device_type`, `schema_version`) are preserved intact in Bronze (`JSONB` / `VARIANT`) without breaking downstream models.

---

## Test Batch Catalog

### Functional, Edge-Case & Recovery Batches (`B00`–`B07`)

| Batch | File | Rows | Test Objective | Expected Routing / Behavior |
| :--- | :--- | :---: | :--- | :--- |
| **B00** | `events_B00-15_initial1dup.ndjson` | `15` | Smoke test & replay idempotency | `13` Valid, `1` Duplicate, `1` Error; re-running skips file (`FILES_SKIPPED = 1`, `0` new rows) |
| **B01a** | `events_B01a-5k_clean.ndjson` | `5,000` | Clean baseline load (part 1) | `5,000` Valid events establishing initial user and metric state |
| **B01b** | `events_B01b-5k_clean.ndjson` | `5,000` | Clean baseline load (part 2) | `5,000` Valid events verifying multi-file baseline accumulation |
| **B01c** | `events_B01c-5k_clean.ndjson` | `5,000` | Clean baseline load (part 3) | `5,000` Valid events completing the clean baseline dataset |
| **B02** | `events_B02-5k_incremental.ndjson` | `5,000` | Incremental batch append | Appends new events onto existing state without altering prior reconciled batches |
| **B03** | `events_B03-5k_dup.ndjson` | `5,000` | Deduplication & payload conflicts | `3,800` Valid, `1,000` Business Duplicates, `200` Conflicting `event_id`s quarantined (`0` leaked to Gold) |
| **B04** | `events_B04-5k_late-arriving.ndjson` | `5,000` | Late-arriving data & SCD2 ordering | Backdated timestamps (`2023-12-30` to `2024-01-11`), cross-batch collisions, `18` SCD2 ambiguous gaps flagged, `0` overlapping windows |
| **B05** | `events_B05-5k_schema_evolution.ndjson` | `5,000` | Additive schema evolution & semantic errors | `4,000` Valid (`2,000` v2.0 rows retaining extra keys in `VARIANT`/`JSONB`), `1,000` Semantic Errors across 19 rule combinations |
| **B06a** | `events_B06a-5k_row_rejects.ndjson` | `5,000` | Structural & NUL-byte quarantine | `4,500` Bronze rows, `500` `OPS.INGEST_REJECTS` (`150` non-object roots, `150` `U+0000` NUL bytes, `200` malformed NDJSON lines) |
| **B06b** | `events_B06b-bad_utf8_corrupt.ndjson` | `100` | Invalid UTF-8 byte preservation | `99` Bronze rows, `1` `OPS.INGEST_REJECTS` (row 10 invalid `0xff` byte stored losslessly with `base64:` prefix) |
| **B07 (Run 1 - Good)** | `events_B07-1k_good_run1_partial_fail.ndjson` | `1,000` | Partial-failure batch (valid file) | Loads atomically and commits `LOADED` in `OPS.INGESTION_AUDIT` even when sibling file fails |
| **B07 (Run 1 - Bad)** | `events_B07-bad_corrupt.ndjson` | — | File-level integrity / contract failure | Fails manifest/file verification and marks `OPS.INGESTION_AUDIT` and `OPS.RUN_LOG` as `FAILED` (`0` partial Bronze rows) |
| **B07 (Run 2 - Fix)** | `events_B07-1k_fixed.ndjson` | `1,000` | Immutable-key remediation | Corrected replacement published under a new S3 object key; loads cleanly without mutating failed audit history |
| **B07 (Run 2 - Replay)** | `events_B07-1k_good_run2_recovery_replay.ndjson` | `1,000` | Recovery & idempotent replay | Re-run processes new/fixed files while skipping already-`LOADED` objects with `0` duplicate Bronze inserts |

### Scale Benchmark Batches (`B08`–`B10`)

| Batch | Scale Tier | File | Rows (Size) | Event Date (UTC) | Benchmark Objective & Verified Results |
| :--- | :---: | :--- | :---: | :---: | :--- |
| **B08** | `50k` | `events-50k_B08_scale.ndjson` | `50,000` | `2024-01-15` | Scale tier 1 (`1,000` DAU, `450` new users; exposed & verified SCD2 window-query optimization on Postgres) |
| **B09** | `100k` | `events-100k_B09_scale.ndjson` | `100,000` | `2024-01-16` | Scale tier 2 (`2,000` DAU, `1,000` new users; Postgres end-to-end `79.7s`) |
| **B10** | `1M` | `events-1m_B10_scale.ndjson` | `1,000,000` (`271 MB`) | `2024-01-17` | Scale tier 3 (`5,000` DAU; Postgres `894.5s` vs. Snowflake `X-SMALL` `680s`, 100% reconciliation parity) |

---

## Two-Tier Quarantine Coverage

### Tier 1 — Ingestion Structural Rejects (`OPS.INGEST_REJECTS`)
Caught before Bronze load so corrupt lines never fail valid rows or break `JSONB` / `VARIANT` parsing:
* **Non-object JSON roots** (arrays, primitives) — `150` rows (`B06a`)
* **Forbidden NUL code point (`U+0000`)** — `150` rows (`B06a`)
* **Malformed JSON syntax** (missing delimiters, unquoted keys, trailing data) — `200` rows (`B06a`)
* **Invalid UTF-8 byte sequences (`0xff`)** — `1` row (`B06b`), preserved as `base64:<encoded_bytes>`

### Tier 2 — Silver Semantic & Deduplication Quarantine (`SILVER.DUPLICATE_EVENTS` / `SILVER.ERROR_EVENTS`)
Classified in dbt (`STAGING.STG_EVENTS` -> `INTERMEDIATE.INT_EVENT_CLASSIFICATION`) after landing in Bronze:
* **Exact business duplicates:** Identical `event_id` and payload -> `SILVER.DUPLICATE_EVENTS` (`B00`, `B03`, `B04`).
* **Conflicting `event_id`s:** Same `event_id` with mismatched payload within or across batches -> `SILVER.ERROR_EVENTS` with `0` leakage to `SILVER.VALID_EVENTS` or `GOLD.FCT_EVENTS` (`B03`, `B04`).
* **Contract & type violations (`19` rule combinations in `B05`):** Missing/non-string required fields, invalid `event_ts` or missing timezone offset, unsupported enum values (`plan`, `region`, `user_segment`, `event_name`), and missing/non-string `feature_name`.

---

## Global Invariants Verified Per Batch

1. **Ingestion balance:** `EXPECTED_RECORD_COUNT = VALID_RECORD_COUNT + REJECTED_RECORD_COUNT` and `BRONZE_ROWS_INSERTED = VALID_RECORD_COUNT`.
2. **Layer conservation:** `RAW.RAW_EVENTS = SILVER.VALID_EVENTS + SILVER.DUPLICATE_EVENTS + SILVER.ERROR_EVENTS` (`UNCLASSIFIED_RECORD_COUNT = 0`).
3. **Fact & metric parity:** `GOLD.FCT_EVENTS = SILVER.VALID_EVENTS` and `SUM(METRICS.FCT_DAILY_METRICS.TOTAL_EVENTS_COUNT) = SILVER.VALID_EVENTS`.
4. **SCD Type 2 integrity (`GOLD.DIM_USERS_SCD`):** `0` users with multiple `IS_CURRENT = TRUE` rows, `0` inverted intervals (`VALID_FROM >= VALID_TO`), and `0` overlapping windows (`VALID_TO > next VALID_FROM`).
5. **Audit & failure safety:** Every Airflow run closes cleanly (`SUCCEEDED` or `FAILED`, `0` orphaned `STARTED` rows), failed files roll back atomically, and replays skip already-loaded S3 objects.

---

## Large File Policy & Execution

Large scale `.ndjson` files (including the `271 MB` `1M` file) are excluded from Git via `.gitignore` to stay under GitHub's 100 MB limit.

To execute any batch:
1. Upload the target `.ndjson` file(s) to `s3://<S3_BUCKET>/source/`.
2. Generate the immutable SHA-256 manifest:
   ```bash
   uv run scripts/manifests/generate_manifest.py
   ```
3. Trigger the Airflow DAG with the generated `batch_id`.