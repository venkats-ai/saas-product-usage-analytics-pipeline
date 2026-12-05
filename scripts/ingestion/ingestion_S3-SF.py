#!/usr/bin/env python3
"""Manifest-driven S3 NDJSON ingestion into Snowflake Bronze.

Architecture contract:
- Only manifests discovered under S3_MANIFEST_PREFIX trigger ingestion.
- Each manifest lists exact S3 object keys under S3_SOURCE_PREFIX.
- Files are immutable and identified by (SOURCE_BUCKET, SOURCE_OBJECT_KEY).
- Valid records are staged to the loader user stage (@~) and COPYed into RAW.RAW_EVENTS.
- Structural / Snowflake-VARIANT-incompatible records go to OPS.INGEST_REJECTS.
- Audit registration is committed separately via atomic MERGE; Bronze + rejects +
  LOADED update are committed atomically after acquiring a DML lock on OPS.INGESTION_AUDIT.

This script does not create or alter database objects. pre_infra_setup.py remains
responsible for warehouse, database, schemas, tables, constraints, ownership, and privileges.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import logging
import math
import os
import sys
import tempfile
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator

import boto3
from boto3.exceptions import RetriesExceededError
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    ConnectTimeoutError,
    EndpointConnectionError,
    IncompleteReadError,
    ReadTimeoutError,
    ResponseStreamingError,
)
from dotenv import load_dotenv
import snowflake.connector
from snowflake.connector import SnowflakeConnection
from snowflake.connector import errors as sf_errors


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

SNOWFLAKE_MAX_FIELD_BYTES = 16 * 1024 * 1024  # 16 MB Snowflake VARIANT/VARCHAR ceiling
MAX_SIGNED_INT64 = (1 << 63) - 1


def env_text(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def env_int(name: str, default: int) -> int:
    value = env_text(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer; received {value!r}") from exc


def required_positive_env_int(name: str) -> int:
    value = env_text(name)
    if not value:
        raise RuntimeError(f"Required deployment setting {name} is missing")
    try:
        parsed = int(value)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive integer; received {value!r}") from exc
    if parsed <= 0:
        raise RuntimeError(f"{name} must be a positive integer; received {parsed}")
    return parsed


def normalized_prefix(value: str) -> str:
    value = value.strip().strip("/")
    return f"{value}/" if value else ""


def _default_snow_loader_role() -> str:
    return (env_text("SNOW_LOADER_ROLE") or "SAAS_INGEST_LOADER_ROLE").upper()


def _default_snow_loader_user() -> str:
    return (env_text("SNOW_LOADER_USER") or _default_snow_loader_role()).upper()


def _default_snow_login_timeout() -> int:
    if env_text("SNOW_LOGIN_TIMEOUT"):
        return env_int("SNOW_LOGIN_TIMEOUT", 30)
    return env_int("SNOW_CONNECT_TIMEOUT", 30)


def _default_aws_region() -> str:
    return env_text("AWS_REGION") or env_text("AWS_DEFAULT_REGION") or "ap-southeast-2"


@dataclass(frozen=True)
class Settings:
    snow_account: str = field(default_factory=lambda: env_text("SNOW_ACCOUNT"))
    snow_port: str = field(default_factory=lambda: env_text("SNOW_PORT"))
    snow_warehouse: str = field(default_factory=lambda: env_text("SNOW_WAREHOUSE").upper())
    snow_database: str = field(default_factory=lambda: env_text("SNOW_DATABASE").upper())
    snow_loader_role: str = field(default_factory=_default_snow_loader_role)
    snow_loader_user: str = field(default_factory=_default_snow_loader_user)
    snow_loader_password: str = field(default_factory=lambda: env_text("SNOW_LOADER_PASSWORD"))
    snow_login_timeout: int = field(default_factory=_default_snow_login_timeout)
    snow_sslmode: str = field(default_factory=lambda: env_text("SNOW_SSLMODE"))
    s3_bucket: str = field(default_factory=lambda: env_text("S3_BUCKET"))
    s3_source_prefix: str = field(default_factory=lambda: normalized_prefix(env_text("S3_SOURCE_PREFIX", "source")))
    s3_manifest_prefix: str = field(default_factory=lambda: normalized_prefix(env_text("S3_MANIFEST_PREFIX", "manifests")))
    s3_manifest_suffix: str = field(default_factory=lambda: env_text("S3_MANIFEST_SUFFIX", ".json").lower())
    aws_region: str = field(default_factory=_default_aws_region)
    aws_profile: str = field(default_factory=lambda: env_text("AWS_PROFILE"))
    log_level: str = field(default_factory=lambda: env_text("LOG_LEVEL", "INFO").upper())
    supported_manifest_versions: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            item.strip()
            for item in env_text("SUPPORTED_MANIFEST_SCHEMA_VERSIONS", "1.0").split(",")
            if item.strip()
        )
    )

    def validate_snowflake(self) -> None:
        missing = [
                    name
                    for name, val in (
                        ("SNOW_ACCOUNT", self.snow_account),
                        ("SNOW_WAREHOUSE", self.snow_warehouse),
                        ("SNOW_DATABASE", self.snow_database),
                        ("SNOW_LOADER_ROLE", self.snow_loader_role),
                        ("SNOW_LOADER_USER", self.snow_loader_user),
                        ("SNOW_LOADER_PASSWORD", self.snow_loader_password),
                    )
                    if not val
                ]
        if missing:
            raise RuntimeError(
                "Missing required .env setting(s): "
                + ", ".join(missing)
                + ". Runtime ingestion uses SNOW_LOADER_ROLE / SNOW_LOADER_PASSWORD; "
                "SNOW_USER / SNOW_PASSWORD are not used here."
            )
        if self.snow_login_timeout < 1:
            raise RuntimeError("SNOW_LOGIN_TIMEOUT must be a positive integer")
        if self.snow_sslmode and self.snow_sslmode.lower() == "disable":
            raise RuntimeError("SNOW_SSLMODE=disable is not permitted; Snowflake requires TLS.")

    def validate_s3(self) -> None:
        if not self.s3_bucket:
            raise RuntimeError("Missing required .env setting: S3_BUCKET")
        if not self.s3_manifest_suffix.startswith("."):
            raise RuntimeError("S3_MANIFEST_SUFFIX must start with '.', for example .json")
        if not self.supported_manifest_versions:
            raise RuntimeError("SUPPORTED_MANIFEST_SCHEMA_VERSIONS cannot be empty")

    def validate(self) -> None:
        """Validate all settings for callers that do not need staged startup."""
        self.validate_snowflake()
        self.validate_s3()


SETTINGS = Settings()


# ---------------------------------------------------------------------------
# Logging and errors
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=getattr(logging, SETTINGS.log_level, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
    stream=sys.stderr,
)
# Keep Snowflake connector internals quiet so Airflow stderr stays readable.
logging.getLogger("snowflake.connector").setLevel(logging.WARNING)
logger = logging.getLogger("s3_snowflake_ingestion")


class ManifestError(Exception):
    """Invalid manifest or unsupported producer contract."""


class ManifestContractViolation(Exception):
    """A previously registered immutable S3 file has conflicting metadata."""


class FileIntegrityError(Exception):
    """Downloaded object does not match the manifest contract."""


class SchemaContractError(Exception):
    """Actual Snowflake schema does not satisfy the documented contract."""


@dataclass
class FileResult:
    outcome: str  # LOADED or SKIPPED
    valid_records: int = 0
    rejected_records: int = 0
    source_object_key: str = ""


@dataclass
class RunStats:
    manifests_discovered: int = 0
    files_discovered: int = 0
    files_loaded: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    valid_records: int = 0
    rejected_records: int = 0
    errors: list[str] = field(default_factory=list)
    reconciliation_passed: bool = True


@dataclass(frozen=True)
class BatchReconciliationResult:
    """Persisted per-file record totals, returned only after exact batch validation."""

    files_reconciled: int
    valid_records: int
    rejected_records: int


# ---------------------------------------------------------------------------
# AWS / Snowflake connections and transactions
# ---------------------------------------------------------------------------


def create_s3_client():
    profile_name = (SETTINGS.aws_profile or "").strip()
    session_kwargs: dict[str, Any] = {"region_name": SETTINGS.aws_region}

    if profile_name:
        session_kwargs["profile_name"] = profile_name
    else:
        for variable in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
            if not os.environ.get(variable, "").strip():
                os.environ.pop(variable, None)

    session = boto3.Session(**session_kwargs)
    return session.client("s3")


def create_snowflake_connection() -> SnowflakeConnection:
    SETTINGS.validate_snowflake()

    conn_kwargs: dict[str, Any] = {
        "account": SETTINGS.snow_account,
        "user": SETTINGS.snow_loader_user,
        "password": SETTINGS.snow_loader_password,
        "role": SETTINGS.snow_loader_role,
        "warehouse": SETTINGS.snow_warehouse,
        "database": SETTINGS.snow_database,
        "login_timeout": SETTINGS.snow_login_timeout,
        "autocommit": True,
        "enable_server_session_keep_alive_auto_detection": False,
        "application": "s3_snowflake_ingestion",
    }

    if SETTINGS.snow_port:
        try:
            parsed_port = int(SETTINGS.snow_port)
        except ValueError as exc:
            raise RuntimeError(f"SNOW_PORT must be an integer; received {SETTINGS.snow_port!r}") from exc
        if parsed_port == 443:
            conn_kwargs["port"] = 443
        else:
            logger.warning(
                "Ignoring non-HTTPS SNOW_PORT=%s; Snowflake endpoints use HTTPS port 443.",
                parsed_port,
            )

    return snowflake.connector.connect(**conn_kwargs)


@contextmanager
def sf_transaction(conn: SnowflakeConnection) -> Iterator[None]:
    """Explicit multi-statement Snowflake transaction with guaranteed rollback on error."""
    with conn.cursor() as cur:
        cur.execute("BEGIN")
    try:
        yield
    except Exception:
        try:
            with conn.cursor() as cur:
                cur.execute("ROLLBACK")
        except Exception:
            logger.exception("Failed to roll back Snowflake transaction")
        raise
    else:
        with conn.cursor() as cur:
            cur.execute("COMMIT")


def is_snowflake_lock_timeout(exc: BaseException) -> bool:
    if not isinstance(exc, sf_errors.Error):
        return False
    errno = getattr(exc, "errno", None)
    msg = str(exc).lower()
    if errno in {625, 626, 630}:
        return True
    return "lock" in msg and ("timeout" in msg or "timed out" in msg or "lock_timeout" in msg)


# ---------------------------------------------------------------------------
# Snowflake schema inspection (read-only; no DDL)
# ---------------------------------------------------------------------------


def table_columns(
    conn: SnowflakeConnection, schema_name: str, table_name: str
) -> dict[str, dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT, IS_IDENTITY
            FROM {SETTINGS.snow_database}.INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            ORDER BY ORDINAL_POSITION
            """,
            (schema_name.upper(), table_name.upper()),
        )
        rows = cur.fetchall()
    return {
        str(row[0]).lower(): {
            "data_type": str(row[1]).upper(),
            "nullable": str(row[2]).upper() == "YES",
            "default": row[3],
            "identity": str(row[4]).upper() == "YES",
        }
        for row in rows
    }


def validate_core_schema(
    conn: SnowflakeConnection,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Validate the exact physical contract created by pre_infra_setup.py.

    This is read-only. The ingestion process never repairs or alters database DDL.
    """
    raw_cols = table_columns(conn, "RAW", "RAW_EVENTS")
    audit_cols = table_columns(conn, "OPS", "INGESTION_AUDIT")
    reject_cols = table_columns(conn, "OPS", "INGEST_REJECTS")

    required_raw = {
        "ingestion_audit_id", "source_bucket", "source_object_key",
        "source_version_id", "source_sha256", "source_row_number",
        "batch_id", "payload", "ingested_at",
    }
    required_audit = {
        "ingestion_audit_id", "source_bucket", "source_object_key", "batch_id",
        "manifest_schema_version", "expected_record_count", "expected_size_bytes",
        "source_sha256", "source_version_id", "status", "attempt_count",
        "actual_record_count", "valid_record_count", "rejected_record_count",
        "bronze_rows_inserted", "completed_at", "reconciliation_passed",
        "registered_at", "last_attempt_at", "error_message",
    }
    required_reject = {
        "ingestion_audit_id", "batch_id", "source_bucket", "source_object_key",
        "source_version_id", "source_sha256", "source_row_number",
        "raw_record", "rejection_reason", "rejected_at",
    }

    missing: list[str] = []
    for relation, columns, required in (
        ("RAW.RAW_EVENTS", raw_cols, required_raw),
        ("OPS.INGESTION_AUDIT", audit_cols, required_audit),
        ("OPS.INGEST_REJECTS", reject_cols, required_reject),
    ):
        absent = sorted(required - columns.keys())
        if absent:
            missing.append(f"{relation} missing: {', '.join(absent)}")
    if missing:
        raise SchemaContractError(
            "Snowflake objects do not match pre_infra_setup.py: "
            + " | ".join(missing)
            + ". No database objects were changed."
        )

    if raw_cols["payload"]["data_type"] != "VARIANT":
        raise SchemaContractError(
            f"RAW.RAW_EVENTS.PAYLOAD must be VARIANT; found {raw_cols['payload']['data_type']}."
        )

    reject_mapping = {
        "columns": reject_cols,
        "raw_text": "raw_record",
        "reason": "rejection_reason",
        "timestamp": "rejected_at",
    }

    for relation, columns, supplied in (
        ("RAW.RAW_EVENTS", raw_cols, required_raw),
        ("OPS.INGESTION_AUDIT", audit_cols, required_audit),
        ("OPS.INGEST_REJECTS", reject_cols, required_reject),
    ):
        unmapped = [
            name
            for name, meta in columns.items()
            if not meta["nullable"]
            and not meta["default"]
            and not meta["identity"]
            and name not in supplied
        ]
        if unmapped:
            raise SchemaContractError(
                f"{relation} has unmapped mandatory column(s): " + ", ".join(unmapped)
            )

    logger.info("Snowflake target tables and required columns verified (read-only).")
    return raw_cols, audit_cols, reject_mapping


# ---------------------------------------------------------------------------
# Manifest discovery and validation
# ---------------------------------------------------------------------------


def reject_json_constant(value: str):
    raise ValueError(f"Non-standard JSON numeric constant {value!r} is not valid JSON")


def strict_json_loads(text: str) -> Any:
    """Parse event JSON without binary-float conversion of numeric tokens."""
    return json.loads(
        text,
        parse_constant=reject_json_constant,
        parse_int=Decimal,
        parse_float=Decimal,
    )


def strict_manifest_json_loads(text: str) -> Any:
    """Parse manifests with native integer values for count/size validation."""
    return json.loads(text, parse_constant=reject_json_constant)


def list_manifest_keys(s3) -> list[str]:
    paginator = s3.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=SETTINGS.s3_bucket, Prefix=SETTINGS.s3_manifest_prefix):
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.lower().endswith(SETTINGS.s3_manifest_suffix):
                keys.append(key)
    return sorted(keys)


def parse_created_at(value: Any, manifest_key: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"Manifest {manifest_key}: created_at must be a non-empty ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ManifestError(f"Manifest {manifest_key}: created_at is not valid ISO-8601: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ManifestError(f"Manifest {manifest_key}: created_at must include a timezone offset")


def validate_manifest(document: Any, manifest_key: str) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise ManifestError(f"Manifest {manifest_key}: JSON root must be an object")

    batch_id = document.get("batch_id")
    schema_version = document.get("schema_version")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ManifestError(f"Manifest {manifest_key}: batch_id must be a non-empty string")
    if not isinstance(schema_version, str) or schema_version not in SETTINGS.supported_manifest_versions:
        raise ManifestError(
            f"Manifest {manifest_key}: unsupported schema_version {schema_version!r}; "
            f"supported: {', '.join(SETTINGS.supported_manifest_versions)}"
        )
    parse_created_at(document.get("created_at"), manifest_key)

    files = document.get("files")
    if not isinstance(files, list) or not files:
        raise ManifestError(f"Manifest {manifest_key}: files must be a non-empty array")

    validated_files: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for index, entry in enumerate(files):
        if not isinstance(entry, dict):
            raise ManifestError(f"Manifest {manifest_key}: files[{index}] must be an object")

        file_key = entry.get("file_key")
        if not isinstance(file_key, str) or not file_key:
            raise ManifestError(f"Manifest {manifest_key}: files[{index}].file_key must be a non-empty string")
        if file_key.startswith("/") or not file_key.startswith(SETTINGS.s3_source_prefix):
            raise ManifestError(
                f"Manifest {manifest_key}: file_key {file_key!r} must be a relative S3 key under "
                f"{SETTINGS.s3_source_prefix!r}"
            )
        if not file_key.lower().endswith(".ndjson"):
            raise ManifestError(f"Manifest {manifest_key}: source file must have .ndjson extension: {file_key}")
        if file_key in seen_keys:
            raise ManifestError(f"Manifest {manifest_key}: duplicate file_key {file_key!r}")
        seen_keys.add(file_key)

        record_count = entry.get("record_count")
        size_bytes = entry.get("size_bytes")
        sha256 = entry.get("sha256")
        version_id = entry.get("version_id")
        if (
            isinstance(record_count, bool)
            or not isinstance(record_count, int)
            or record_count < 0
            or record_count > MAX_SIGNED_INT64
        ):
            raise ManifestError(
                f"Manifest {manifest_key}: files[{index}].record_count must be a non-negative 64-bit integer"
            )
        if (
            isinstance(size_bytes, bool)
            or not isinstance(size_bytes, int)
            or size_bytes < 0
            or size_bytes > MAX_SIGNED_INT64
        ):
            raise ManifestError(
                f"Manifest {manifest_key}: files[{index}].size_bytes must be a non-negative 64-bit integer"
            )
        if (
            not isinstance(sha256, str)
            or len(sha256) != 64
            or any(ch not in "0123456789abcdefABCDEF" for ch in sha256)
        ):
            raise ManifestError(
                f"Manifest {manifest_key}: files[{index}].sha256 must be a 64-character hexadecimal SHA-256"
            )
        if version_id is not None and (not isinstance(version_id, str) or not version_id.strip()):
            raise ManifestError(
                f"Manifest {manifest_key}: files[{index}].version_id must be omitted or a non-empty string"
            )

        validated_files.append(
            {
                "file_key": file_key,
                "version_id": version_id,
                "record_count": record_count,
                "size_bytes": size_bytes,
                "sha256": sha256.lower(),
            }
        )

    return {
        "batch_id": batch_id,
        "schema_version": schema_version,
        "created_at": document["created_at"],
        "files": validated_files,
        "manifest_key": manifest_key,
    }


def read_manifest(s3, manifest_key: str) -> dict[str, Any]:
    response = s3.get_object(Bucket=SETTINGS.s3_bucket, Key=manifest_key)
    raw = response["Body"].read()
    try:
        text = raw.decode("utf-8")
        document = strict_manifest_json_loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ManifestError(f"Manifest {manifest_key}: cannot parse strict UTF-8 JSON: {exc}") from exc
    return validate_manifest(document, manifest_key)


# ---------------------------------------------------------------------------
# File audit identity and immutable metadata checks
# ---------------------------------------------------------------------------

AUDIT_METADATA_SELECT = """
SELECT INGESTION_AUDIT_ID, STATUS, BATCH_ID, MANIFEST_SCHEMA_VERSION,
       EXPECTED_RECORD_COUNT, EXPECTED_SIZE_BYTES, SOURCE_SHA256, SOURCE_VERSION_ID
FROM OPS.INGESTION_AUDIT
WHERE SOURCE_BUCKET = %s AND SOURCE_OBJECT_KEY = %s
"""


def fetch_audit_row(conn: SnowflakeConnection, file_key: str) -> tuple[Any, ...] | None:
    with conn.cursor() as cur:
        cur.execute(AUDIT_METADATA_SELECT, (SETTINGS.s3_bucket, file_key))
        rows = cur.fetchall()
    if len(rows) > 1:
        raise RuntimeError(
            f"Data integrity error: found {len(rows)} OPS.INGESTION_AUDIT rows for "
            f"s3://{SETTINGS.s3_bucket}/{file_key}."
        )
    return rows[0] if rows else None


def compare_manifest_metadata(
    row: tuple[Any, ...], manifest: dict[str, Any], entry: dict[str, Any]
) -> None:
    # row: audit_id, status, batch_id, schema_version, expected_count,
    #      expected_size, sha256, source_version_id
    stored_version_id = row[7]
    comparisons = {
        "batch_id": (row[2], manifest["batch_id"]),
        "manifest_schema_version": (row[3], manifest["schema_version"]),
        "expected_record_count": (int(row[4]), entry["record_count"]),
        "expected_size_bytes": (int(row[5]), entry["size_bytes"]),
        "source_sha256": (str(row[6]).lower(), entry["sha256"].lower()),
    }
    if stored_version_id is not None:
        comparisons["source_version_id"] = (stored_version_id, entry.get("version_id"))

    conflicts = [name for name, (stored, incoming) in comparisons.items() if stored != incoming]
    if conflicts:
        raise ManifestContractViolation(
            f"Immutable-file contract violation for s3://{SETTINGS.s3_bucket}/{entry['file_key']}: "
            f"mismatched metadata field(s): {', '.join(conflicts)}. "
            "The original audit record is preserved; publish changed content under a new S3 object key."
        )


def register_pending(
    conn: SnowflakeConnection,
    manifest: dict[str, Any],
    entry: dict[str, Any],
) -> bool:
    """Durably register a new source object using atomic MERGE; return True only if inserted."""
    with sf_transaction(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                MERGE INTO OPS.INGESTION_AUDIT AS target
                USING (
                    SELECT %s AS SOURCE_BUCKET, %s AS SOURCE_OBJECT_KEY
                ) AS src
                ON target.SOURCE_BUCKET = src.SOURCE_BUCKET
                   AND target.SOURCE_OBJECT_KEY = src.SOURCE_OBJECT_KEY
                WHEN NOT MATCHED THEN
                    INSERT (
                        SOURCE_BUCKET, SOURCE_OBJECT_KEY, BATCH_ID,
                        MANIFEST_SCHEMA_VERSION, EXPECTED_RECORD_COUNT,
                        EXPECTED_SIZE_BYTES, SOURCE_SHA256, SOURCE_VERSION_ID,
                        STATUS, ATTEMPT_COUNT, RECONCILIATION_PASSED,
                        ERROR_MESSAGE, REGISTERED_AT, LAST_ATTEMPT_AT
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s,
                        'PENDING', 1, FALSE, NULL,
                        CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
                    )
                """,
                (
                    SETTINGS.s3_bucket,
                    entry["file_key"],
                    SETTINGS.s3_bucket,
                    entry["file_key"],
                    manifest["batch_id"],
                    manifest["schema_version"],
                    entry["record_count"],
                    entry["size_bytes"],
                    entry["sha256"],
                    entry.get("version_id"),
                ),
            )
            return cur.rowcount == 1


def mark_audit_failed(
    conn: SnowflakeConnection,
    file_key: str,
    error_message: str,
    *,
    count_retry_attempt: bool = False,
) -> int:
    """Persist FAILED unless another worker has already committed LOADED."""
    with sf_transaction(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE OPS.INGESTION_AUDIT
                SET STATUS = 'FAILED',
                    ATTEMPT_COUNT = ATTEMPT_COUNT + %s,
                    ERROR_MESSAGE = %s,
                    LAST_ATTEMPT_AT = CURRENT_TIMESTAMP()
                WHERE SOURCE_BUCKET = %s
                  AND SOURCE_OBJECT_KEY = %s
                  AND STATUS <> 'LOADED'
                """,
                (
                    1 if count_retry_attempt else 0,
                    error_message.replace("\x00", r"\u0000")[:4000],
                    SETTINGS.s3_bucket,
                    file_key,
                ),
            )
            affected_rows = cur.rowcount
    logger.info("Failure-state update for %s affected %s row(s).", file_key, affected_rows)
    return affected_rows


def update_audit_loaded(
    conn: SnowflakeConnection,
    audit_id: int,
    valid_count: int,
    rejected_count: int,
    total_count: int,
    audit_cols: dict[str, Any],
) -> None:
    required = {
        "status", "actual_record_count", "valid_record_count",
        "rejected_record_count", "bronze_rows_inserted",
        "completed_at", "reconciliation_passed",
    }
    missing = sorted(required - audit_cols.keys())
    if missing:
        raise SchemaContractError(
            "OPS.INGESTION_AUDIT cannot satisfy the LOADED-state contract; missing: "
            + ", ".join(missing)
        )

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE OPS.INGESTION_AUDIT
            SET STATUS = 'LOADED',
                ACTUAL_RECORD_COUNT = %s,
                VALID_RECORD_COUNT = %s,
                REJECTED_RECORD_COUNT = %s,
                BRONZE_ROWS_INSERTED = %s,
                COMPLETED_AT = CURRENT_TIMESTAMP(),
                RECONCILIATION_PASSED = TRUE,
                LAST_ATTEMPT_AT = CURRENT_TIMESTAMP(),
                ERROR_MESSAGE = NULL
            WHERE INGESTION_AUDIT_ID = %s
            """,
            (total_count, valid_count, rejected_count, valid_count, audit_id),
        )
        if cur.rowcount != 1:
            raise RuntimeError(f"Expected to update one INGESTION_AUDIT row; updated {cur.rowcount}")


# ---------------------------------------------------------------------------
# S3 object download and integrity verification
# ---------------------------------------------------------------------------


def download_and_verify(s3, entry: dict[str, Any], destination: Path) -> int:
    extra_args: dict[str, Any] = {}
    if entry.get("version_id"):
        extra_args["VersionId"] = entry["version_id"]

    transfer_config = TransferConfig(
        multipart_threshold=8 * 1024 * 1024,
        multipart_chunksize=8 * 1024 * 1024,
        max_concurrency=8,
        num_download_attempts=5,
    )
    s3.download_file(
        Bucket=SETTINGS.s3_bucket,
        Key=entry["file_key"],
        Filename=str(destination),
        ExtraArgs=extra_args or None,
        Config=transfer_config,
    )

    digest = hashlib.sha256()
    actual_size = 0
    actual_records = 0
    with destination.open("rb") as source:
        for line in source:
            actual_size += len(line)
            digest.update(line)
            if line.strip():
                actual_records += 1

    if actual_size != entry["size_bytes"]:
        raise FileIntegrityError(
            f"Size mismatch for {entry['file_key']}: manifest={entry['size_bytes']}, downloaded={actual_size}"
        )
    actual_sha = digest.hexdigest()
    if actual_sha.lower() != entry["sha256"].lower():
        raise FileIntegrityError(
            f"SHA-256 mismatch for {entry['file_key']}: manifest={entry['sha256']}, downloaded={actual_sha}"
        )
    if actual_records != entry["record_count"]:
        raise FileIntegrityError(
            f"Record-count mismatch for {entry['file_key']}: "
            f"manifest={entry['record_count']}, downloaded={actual_records}"
        )
    return actual_records


# ---------------------------------------------------------------------------
# Strict JSON / Snowflake VARIANT compatibility validation
# ---------------------------------------------------------------------------


def validate_variant_value(value: Any) -> None:
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("Payload cannot contain the null Unicode code point (U+0000)")
        return

    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Non-finite JSON numeric value: {value!r}")
        try:
            as_float = float(value)
        except (OverflowError, ValueError) as exc:
            raise ValueError(f"JSON number overflows Snowflake numeric/float range: {value!r}") from exc
        if not math.isfinite(as_float):
            raise ValueError(f"JSON number overflows Snowflake numeric/float range: {value!r}")
        return

    if isinstance(value, dict):
        for key, child in value.items():
            validate_variant_value(key)
            validate_variant_value(child)
        return

    if isinstance(value, list):
        for child in value:
            validate_variant_value(child)
        return

    if value is None or isinstance(value, bool):
        return
    raise ValueError(f"Unsupported parsed JSON value type: {type(value).__name__}")


def encode_reject_raw_record(record_bytes: bytes, record_text: str | None) -> tuple[str, str | None]:
    """Return Snowflake-VARCHAR-safe text preserving original bytes."""
    if record_text is None:
        encoded = "base64:" + base64.b64encode(record_bytes).decode("ascii")
        note = "raw_record stored as Base64 because the source row is not valid UTF-8"
    elif "\x00" in record_text:
        encoded = "base64:" + base64.b64encode(record_bytes).decode("ascii")
        note = "raw_record stored as Base64 because the source row contains U+0000"
    elif "\r" in record_text or "\n" in record_text:
        encoded = "base64:" + base64.b64encode(record_bytes).decode("ascii")
        note = "raw_record stored as Base64 because the source row contains embedded line breaks"
    else:
        encoded = record_text
        note = None

    encoded_bytes = encoded.encode("utf-8")
    if len(encoded_bytes) > SNOWFLAKE_MAX_FIELD_BYTES:
        digest = hashlib.sha256(record_bytes).hexdigest()
        prefix = encoded_bytes[: 4096].decode("utf-8", errors="ignore")
        return (
            f"truncated(sha256={digest},bytes={len(record_bytes)}):{prefix}",
            "raw_record truncated because it exceeded Snowflake's 16 MB VARCHAR limit",
        )
    return encoded, note


def database_safe_text(value: str) -> str:
    return value.replace("\x00", r"\u0000").replace("\r", " ").replace("\n", " ")[:4000]


def validate_and_spool_records(
    source_path: Path,
    valid_spool_path: Path,
    reject_spool_path: Path,
    audit_id: int,
    manifest: dict[str, Any],
    entry: dict[str, Any],
) -> tuple[int, int, int]:
    """Validate NDJSON lines and write Snowflake COPY-ready CSV spool files."""
    valid_count = 0
    rejected_count = 0
    total_count = 0

    batch_id = manifest["batch_id"]
    source_bucket = SETTINGS.s3_bucket
    source_key = entry["file_key"]
    source_version_id = entry.get("version_id") or ""
    source_sha256 = entry["sha256"]

    with (
        valid_spool_path.open("w", encoding="utf-8", newline="") as valid_file,
        reject_spool_path.open("w", encoding="utf-8", newline="") as reject_file,
    ):
        valid_writer = csv.writer(
            valid_file,
            delimiter=",",
            quotechar='"',
            quoting=csv.QUOTE_ALL,
            doublequote=True,
            lineterminator="\n",
        )
        reject_writer = csv.writer(
            reject_file,
            delimiter=",",
            quotechar='"',
            quoting=csv.QUOTE_ALL,
            doublequote=True,
            lineterminator="\n",
        )

        with source_path.open("rb") as source:
            for line_number, raw_bytes in enumerate(source, start=1):
                if not raw_bytes.strip():
                    continue
                total_count += 1
                if raw_bytes.endswith(b"\r\n"):
                    record_bytes = raw_bytes[:-2]
                elif raw_bytes.endswith((b"\n", b"\r")):
                    record_bytes = raw_bytes[:-1]
                else:
                    record_bytes = raw_bytes

                try:
                    record_text = record_bytes.decode("utf-8", errors="strict")
                except UnicodeDecodeError as exc:
                    rejected_count += 1
                    stored_raw, storage_note = encode_reject_raw_record(record_bytes, None)
                    reason = database_safe_text(f"Invalid UTF-8 encoding: {exc}; {storage_note}")
                    reject_writer.writerow(
                        (
                            audit_id, batch_id, source_bucket, source_key,
                            source_version_id, source_sha256, line_number,
                            stored_raw, reason,
                        )
                    )
                    continue

                try:
                    if len(record_bytes) > SNOWFLAKE_MAX_FIELD_BYTES:
                        raise ValueError("JSON payload exceeds Snowflake 16 MB VARIANT limit")
                    parsed = strict_json_loads(record_text)
                    if not isinstance(parsed, dict):
                        raise ValueError("JSON root must be an object")
                    validate_variant_value(parsed)
                except (json.JSONDecodeError, ValueError, InvalidOperation) as exc:
                    rejected_count += 1
                    stored_raw, storage_note = encode_reject_raw_record(record_bytes, record_text)
                    reason_text = str(exc)
                    if storage_note:
                        reason_text = f"{reason_text}; {storage_note}"
                    reject_writer.writerow(
                        (
                            audit_id, batch_id, source_bucket, source_key,
                            source_version_id, source_sha256, line_number,
                            stored_raw, database_safe_text(reason_text),
                        )
                    )
                else:
                    valid_count += 1
                    valid_writer.writerow(
                        (
                            audit_id, batch_id, source_bucket, source_key,
                            source_version_id, source_sha256, line_number,
                            record_text,
                        )
                    )

    return total_count, valid_count, rejected_count


# ---------------------------------------------------------------------------
# Snowflake user-stage (@~) upload, bulk COPY, and cleanup
# ---------------------------------------------------------------------------

CSV_COPY_FILE_FORMAT = """
FILE_FORMAT = (
    TYPE = CSV
    FIELD_DELIMITER = ','
    RECORD_DELIMITER = '\\n'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    ESCAPE = NONE
    ESCAPE_UNENCLOSED_FIELD = NONE
    EMPTY_FIELD_AS_NULL = FALSE
    NULL_IF = ()
    ENCODING = 'UTF8'
)
"""


def stage_spool_file(conn: SnowflakeConnection, local_path: Path, stage_subpath: str) -> None:
    posix_path = local_path.resolve().as_posix().replace("'", "''")
    with conn.cursor() as cur:
        cur.execute(
            f"PUT 'file://{posix_path}' @~/{stage_subpath} "
            "AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
        )


def cleanup_stage_prefix(conn: SnowflakeConnection, stage_root: str) -> None:
    try:
        with conn.cursor() as cur:
            cur.execute(f"REMOVE @~/{stage_root}")
    except Exception:
        logger.warning("Failed to clean up Snowflake user stage prefix @~/%s", stage_root, exc_info=True)


def copy_valid_records(conn: SnowflakeConnection, stage_subpath: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            COPY INTO RAW.RAW_EVENTS (
                INGESTION_AUDIT_ID, BATCH_ID, SOURCE_BUCKET, SOURCE_OBJECT_KEY,
                SOURCE_VERSION_ID, SOURCE_SHA256, SOURCE_ROW_NUMBER,
                PAYLOAD, INGESTED_AT
            )
            FROM (
                SELECT
                    $1::NUMBER(38, 0),
                    $2::VARCHAR,
                    $3::VARCHAR,
                    $4::VARCHAR,
                    NULLIF($5::VARCHAR, ''),
                    $6::VARCHAR,
                    $7::NUMBER(38, 0),
                    PARSE_JSON($8),
                    CURRENT_TIMESTAMP()
                FROM @~/{stage_subpath}
            )
            {CSV_COPY_FILE_FORMAT}
            ON_ERROR = ABORT_STATEMENT
            FORCE = TRUE
            """
        )


def copy_reject_records(conn: SnowflakeConnection, stage_subpath: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            COPY INTO OPS.INGEST_REJECTS (
                INGESTION_AUDIT_ID, BATCH_ID, SOURCE_BUCKET, SOURCE_OBJECT_KEY,
                SOURCE_VERSION_ID, SOURCE_SHA256, SOURCE_ROW_NUMBER,
                RAW_RECORD, REJECTION_REASON, REJECTED_AT
            )
            FROM (
                SELECT
                    $1::NUMBER(38, 0),
                    $2::VARCHAR,
                    $3::VARCHAR,
                    $4::VARCHAR,
                    NULLIF($5::VARCHAR, ''),
                    $6::VARCHAR,
                    $7::NUMBER(38, 0),
                    $8::VARCHAR,
                    $9::VARCHAR,
                    CURRENT_TIMESTAMP()
                FROM @~/{stage_subpath}
            )
            {CSV_COPY_FILE_FORMAT}
            ON_ERROR = ABORT_STATEMENT
            FORCE = TRUE
            """
        )


# ---------------------------------------------------------------------------
# Atomic file processing and reconciliation
# ---------------------------------------------------------------------------


def process_file(
    conn: SnowflakeConnection,
    s3,
    manifest: dict[str, Any],
    entry: dict[str, Any],
    audit_cols: dict[str, Any],
) -> FileResult:
    file_key = entry["file_key"]
    preflight_row = fetch_audit_row(conn, file_key)

    if preflight_row:
        compare_manifest_metadata(preflight_row, manifest, entry)
        if preflight_row[1] == "LOADED":
            logger.info("SKIP: already LOADED with matching manifest metadata: %s", file_key)
            return FileResult("SKIPPED", source_object_key=file_key)
        if preflight_row[1] not in ("PENDING", "FAILED"):
            raise RuntimeError(f"Unexpected audit status {preflight_row[1]!r} for {file_key}")

    # Durable registration is committed before download/validation and before
    # the atomic load transaction.
    inserted_audit_row = False
    if not preflight_row:
        inserted_audit_row = register_pending(conn, manifest, entry)
        preflight_row = fetch_audit_row(conn, file_key)
        if not preflight_row:
            raise RuntimeError(f"Audit row missing immediately after registration for {file_key}")
        compare_manifest_metadata(preflight_row, manifest, entry)
        if preflight_row[1] == "LOADED":
            logger.info("SKIP: another worker completed %s during registration", file_key)
            return FileResult("SKIPPED", source_object_key=file_key)

    audit_id = int(preflight_row[0])
    retry_attempt = not inserted_audit_row
    stage_root = f"s3_snowflake_ingest/{uuid.uuid4().hex}"
    valid_stage_subpath = f"{stage_root}/valid/"
    reject_stage_subpath = f"{stage_root}/rejects/"
    staged_any = False

    try:
        with tempfile.TemporaryDirectory(prefix="s3_snow_ingest_") as work_dir:
            work_path = Path(work_dir)
            source_path = work_path / "source.ndjson"
            valid_spool_path = work_path / "valid.csv"
            reject_spool_path = work_path / "rejects.csv"

            download_and_verify(s3, entry, source_path)
            total_count, valid_count, rejected_count = validate_and_spool_records(
                source_path, valid_spool_path, reject_spool_path, audit_id, manifest, entry
            )
            if total_count != entry["record_count"]:
                raise FileIntegrityError(
                    f"Logical record count changed during validation for {file_key}: "
                    f"manifest={entry['record_count']}, validation={total_count}"
                )
            if valid_count + rejected_count != total_count:
                raise RuntimeError(
                    f"Pre-load reconciliation failed for {file_key}: "
                    f"total={total_count}, valid={valid_count}, rejected={rejected_count}"
                )

            # Stage files to @~ before opening the Snowflake transaction (PUT is non-transactional).
            if valid_count > 0:
                stage_spool_file(conn, valid_spool_path, valid_stage_subpath)
                staged_any = True
            if rejected_count > 0:
                stage_spool_file(conn, reject_spool_path, reject_stage_subpath)
                staged_any = True

        # Configure Snowflake DML lock wait timeout (seconds) from AUDIT_ROW_LOCK_TIMEOUT_MS.
        audit_row_lock_timeout_ms = required_positive_env_int("AUDIT_ROW_LOCK_TIMEOUT_MS")
        lock_timeout_seconds = max(1, math.ceil(audit_row_lock_timeout_ms / 1000))
        with conn.cursor() as cur:
            cur.execute(f"ALTER SESSION SET LOCK_TIMEOUT = {lock_timeout_seconds}")

        with sf_transaction(conn):
            # Acquire DML lock on OPS.INGESTION_AUDIT before reading/loading (Snowflake has no SELECT FOR UPDATE).
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE OPS.INGESTION_AUDIT
                    SET ATTEMPT_COUNT = ATTEMPT_COUNT + %s,
                        LAST_ATTEMPT_AT = CURRENT_TIMESTAMP(),
                        STATUS = 'PENDING',
                        ERROR_MESSAGE = NULL
                    WHERE SOURCE_BUCKET = %s
                      AND SOURCE_OBJECT_KEY = %s
                      AND STATUS IN ('PENDING', 'FAILED')
                    """,
                    (1 if retry_attempt else 0, SETTINGS.s3_bucket, file_key),
                )
                claimed_rows = cur.rowcount

            locked_row = fetch_audit_row(conn, file_key)
            if not locked_row:
                raise RuntimeError(f"Audit row disappeared before processing: {file_key}")
            compare_manifest_metadata(locked_row, manifest, entry)

            locked_audit_id, status = int(locked_row[0]), locked_row[1]
            if claimed_rows == 0:
                if status == "LOADED":
                    logger.info("SKIP after lock: another worker completed %s", file_key)
                    return FileResult("SKIPPED", source_object_key=file_key)
                raise RuntimeError(f"Locked audit status {status!r} cannot be processed for {file_key}")

            if locked_audit_id != audit_id:
                raise RuntimeError(
                    f"Audit ID changed unexpectedly for {file_key}: "
                    f"staged={audit_id}, locked={locked_audit_id}"
                )

            if valid_count > 0:
                copy_valid_records(conn, valid_stage_subpath)
            if rejected_count > 0:
                copy_reject_records(conn, reject_stage_subpath)

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM RAW.RAW_EVENTS WHERE INGESTION_AUDIT_ID = %s",
                    (audit_id,),
                )
                bronze_actual = int(cur.fetchone()[0])
                cur.execute(
                    "SELECT COUNT(*) FROM OPS.INGEST_REJECTS WHERE INGESTION_AUDIT_ID = %s",
                    (audit_id,),
                )
                rejects_actual = int(cur.fetchone()[0])

            if bronze_actual != valid_count or rejects_actual != rejected_count:
                raise RuntimeError(
                    f"Database read-back reconciliation failed for {file_key}: "
                    f"valid expected/actual={valid_count}/{bronze_actual}; "
                    f"rejects expected/actual={rejected_count}/{rejects_actual}"
                )
            if bronze_actual + rejects_actual != entry["record_count"]:
                raise RuntimeError(
                    f"Total record reconciliation failed for {file_key}: "
                    f"manifest={entry['record_count']}, database={bronze_actual + rejects_actual}"
                )

            update_audit_loaded(
                conn, audit_id, valid_count, rejected_count, total_count, audit_cols
            )

        logger.info(
            "LOADED: %s | valid=%s | rejected=%s | total=%s",
            file_key, valid_count, rejected_count, total_count,
        )
        return FileResult("LOADED", valid_count, rejected_count, file_key)

    except ManifestContractViolation:
        raise
    except Exception as exc:
        if is_snowflake_lock_timeout(exc):
            logger.warning(
                "Audit lock timeout for %s; preserving the committed audit state for retry.",
                file_key,
            )
            raise
        try:
            affected_rows = mark_audit_failed(
                conn, file_key, str(exc), count_retry_attempt=retry_attempt
            )
            if affected_rows == 0:
                current_row = fetch_audit_row(conn, file_key)
                if current_row and current_row[1] == "LOADED":
                    logger.info(
                        "SKIP after failed attempt: another worker committed LOADED for %s",
                        file_key,
                    )
                    return FileResult("SKIPPED", source_object_key=file_key)
                logger.warning(
                    "Failure update affected zero rows for %s, but current audit status is %s; "
                    "retaining the original processing failure.",
                    file_key, current_row[1] if current_row else "MISSING",
                )
        except Exception:
            logger.exception("Could not persist/reconcile FAILED state for %s", file_key)
        raise
    finally:
        if staged_any:
            cleanup_stage_prefix(conn, stage_root)


# ---------------------------------------------------------------------------
# Exact batch-to-audit reconciliation
# ---------------------------------------------------------------------------


def reconcile_batch(
    conn: SnowflakeConnection, manifest: dict[str, Any]
) -> BatchReconciliationResult:
    """Verify the exact manifest/audit file set, then return persisted totals."""
    expected = {entry["file_key"]: entry for entry in manifest["files"]}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT SOURCE_OBJECT_KEY, STATUS, BATCH_ID, MANIFEST_SCHEMA_VERSION,
                   EXPECTED_RECORD_COUNT, EXPECTED_SIZE_BYTES, SOURCE_SHA256, SOURCE_VERSION_ID,
                   ACTUAL_RECORD_COUNT, VALID_RECORD_COUNT, REJECTED_RECORD_COUNT,
                   BRONZE_ROWS_INSERTED, RECONCILIATION_PASSED
            FROM OPS.INGESTION_AUDIT
            WHERE SOURCE_BUCKET = %s AND BATCH_ID = %s
            """,
            (SETTINGS.s3_bucket, manifest["batch_id"]),
        )
        rows = cur.fetchall()

    actual: dict[str, tuple[Any, ...]] = {}
    for row in rows:
        key = row[0]
        if key in actual:
            raise RuntimeError(
                f"Batch {manifest['batch_id']} has duplicate OPS.INGESTION_AUDIT rows for {key}"
            )
        actual[key] = row

    expected_keys = set(expected)
    actual_keys = set(actual)
    missing = sorted(expected_keys - actual_keys)
    unexpected = sorted(actual_keys - expected_keys)
    if missing or unexpected:
        raise RuntimeError(
            f"Batch file-set reconciliation failed for {manifest['batch_id']}: "
            f"missing={missing}, unexpected={unexpected}"
        )

    valid_total = 0
    rejected_total = 0
    for file_key, entry in expected.items():
        row = actual[file_key]
        if row[1] != "LOADED":
            raise RuntimeError(f"Batch {manifest['batch_id']} contains non-LOADED file {file_key}: {row[1]}")
        audit_tuple = (None, row[1], row[2], row[3], row[4], row[5], row[6], row[7])
        compare_manifest_metadata(audit_tuple, manifest, entry)

        actual_count, valid_count, rejected_count, bronze_count, reconciliation_passed = row[8:13]
        persisted_counts = (actual_count, valid_count, rejected_count, bronze_count)
        if any(value is None for value in persisted_counts):
            raise RuntimeError(
                f"Batch {manifest['batch_id']} has incomplete persisted reconciliation counts for {file_key}: "
                f"{persisted_counts!r}"
            )
        actual_count = int(actual_count)
        valid_count = int(valid_count)
        rejected_count = int(rejected_count)
        bronze_count = int(bronze_count)

        if reconciliation_passed is not True:
            raise RuntimeError(
                f"Batch {manifest['batch_id']} has RECONCILIATION_PASSED != TRUE for {file_key}"
            )
        if actual_count != entry["record_count"]:
            raise RuntimeError(
                f"Batch {manifest['batch_id']} has ACTUAL_RECORD_COUNT={actual_count} for {file_key}; "
                f"manifest expects {entry['record_count']}"
            )
        if valid_count + rejected_count != actual_count:
            raise RuntimeError(
                f"Batch {manifest['batch_id']} persisted counts do not balance for {file_key}: "
                f"valid={valid_count}, rejected={rejected_count}, actual={actual_count}"
            )
        if bronze_count != valid_count:
            raise RuntimeError(
                f"Batch {manifest['batch_id']} BRONZE_ROWS_INSERTED={bronze_count} "
                f"does not equal VALID_RECORD_COUNT={valid_count} for {file_key}"
            )
        valid_total += valid_count
        rejected_total += rejected_count

    result = BatchReconciliationResult(
        files_reconciled=len(expected),
        valid_records=valid_total,
        rejected_records=rejected_total,
    )
    logger.info(
        "BATCH RECONCILIATION PASSED: %s | files=%s | valid=%s | rejected=%s",
        manifest["batch_id"], result.files_reconciled,
        result.valid_records, result.rejected_records,
    )
    return result


# ---------------------------------------------------------------------------
# Airflow subprocess mode: one manifest, no RunLog ownership, JSON stdout
# ---------------------------------------------------------------------------


def classify_airflow_exception(exc: BaseException) -> int:
    """Map known transient failures to 1, permanent contract failures to 2, else 3."""
    if isinstance(exc, (ManifestError, ManifestContractViolation, FileIntegrityError, SchemaContractError)):
        return 2

    if is_snowflake_lock_timeout(exc):
        return 1

    if isinstance(exc, sf_errors.Error):
        errno = getattr(exc, "errno", None)
        state = getattr(exc, "sqlstate", None) or ""
        if isinstance(
            exc,
            (
                sf_errors.OperationalError,
                sf_errors.ServiceUnavailableError,
                sf_errors.GatewayTimeoutError,
                sf_errors.RequestTimeoutError,
                sf_errors.TooManyRequests,
            ),
        ):
            return 1
        if state.startswith("08") or errno in {250001, 250002, 250003, 250005, 250006, 250007, 250008}:
            return 1
        if isinstance(exc, sf_errors.ForbiddenError) or errno in {3001, 390100, 390114, 390201}:
            return 2
        return 3

    if isinstance(
        exc,
        (
            EndpointConnectionError,
            ConnectTimeoutError,
            ReadTimeoutError,
            ResponseStreamingError,
            IncompleteReadError,
            ConnectionClosedError,
            RetriesExceededError,
        ),
    ):
        return 1

    if isinstance(exc, ClientError):
        error = exc.response.get("Error", {})
        metadata = exc.response.get("ResponseMetadata", {})
        code = error.get("Code", "")
        status = metadata.get("HTTPStatusCode", 0) or 0
        try:
            status = int(status)
        except (TypeError, ValueError):
            status = 0
        if code in {"SlowDown", "RequestTimeout", "InternalError", "ServiceUnavailable"} or status >= 500:
            return 1
        if code in {
            "AccessDenied", "NoSuchKey", "NoSuchBucket", "InvalidAccessKeyId",
            "SignatureDoesNotMatch", "ExpiredToken",
        }:
            return 2

    return 3


def make_manifest_summary(manifest: dict[str, Any], expected_records_total: int) -> dict[str, Any]:
    """Create the complete, bounded producer inventory passed through XCom."""
    file_inventory: list[dict[str, Any]] = []
    for entry in manifest["files"]:
        item = {
            "file_key": entry["file_key"],
            "record_count": entry["record_count"],
            "size_bytes": entry["size_bytes"],
            "sha256": entry["sha256"],
        }
        if entry.get("version_id") is not None:
            item["version_id"] = entry["version_id"]
        file_inventory.append(item)

    return {
        "batch_id": manifest["batch_id"],
        "schema_version": manifest["schema_version"],
        "created_at": manifest["created_at"],
        "expected_records_total": expected_records_total,
        "files": file_inventory,
    }


def make_airflow_summary(
    manifest_summary: dict[str, Any],
    *,
    files_discovered: int,
    files_loaded: int,
    files_skipped: int,
    files_failed: int,
    records_loaded_this_run: int,
    records_rejected_this_run: int,
) -> dict[str, Any]:
    return {
        "manifest_summary": manifest_summary,
        "invocation_summary": {
            "files_discovered": files_discovered,
            "files_loaded": files_loaded,
            "files_skipped": files_skipped,
            "files_failed": files_failed,
            "records_loaded_this_run": records_loaded_this_run,
            "records_rejected_this_run": records_rejected_this_run,
        },
        "ingestion_reconciliation_passed": True,
    }


def serialized_xcom_summary_size(summary: dict[str, Any]) -> int:
    return len(json.dumps(summary, ensure_ascii=True).encode("utf-8"))


def validate_xcom_summary_capacity(manifest: dict[str, Any]) -> tuple[dict[str, Any], int]:
    """Enforce both deployed XCom limits before any event-data object is retrieved."""
    max_file_entries = required_positive_env_int("INGESTION_MAX_MANIFEST_FILE_ENTRIES")
    max_summary_bytes = required_positive_env_int("INGESTION_MAX_XCOM_SUMMARY_BYTES")

    files = manifest["files"]
    file_count = len(files)
    if file_count > max_file_entries:
        raise ManifestError(
            f"Manifest contains {file_count} file entries; configured maximum is {max_file_entries}. "
            "No event-data file was processed."
        )

    expected_records_total = sum(entry["record_count"] for entry in files)
    if expected_records_total > MAX_SIGNED_INT64:
        raise ManifestError(
            "Manifest expected_records_total exceeds 64-bit integer capacity for RUN_LOG counters."
        )

    manifest_summary = make_manifest_summary(manifest, expected_records_total)

    size_probe = make_airflow_summary(
        manifest_summary,
        files_discovered=file_count,
        files_loaded=file_count,
        files_skipped=file_count,
        files_failed=file_count,
        records_loaded_this_run=expected_records_total,
        records_rejected_this_run=expected_records_total,
    )
    measured_bytes = serialized_xcom_summary_size(size_probe)
    if measured_bytes > max_summary_bytes:
        raise ManifestError(
            f"Serialized XCom summary requires {measured_bytes} bytes; configured maximum is "
            f"{max_summary_bytes}. No event-data file was processed."
        )

    logger.info(
        "XCom summary capacity validated: file_entries=%s/%s serialized_bytes=%s/%s",
        file_count, max_file_entries, measured_bytes, max_summary_bytes,
    )
    return manifest_summary, expected_records_total


def validate_airflow_manifest_identity(
    batch_id: str | None,
    manifest_bucket: str | None,
    manifest_key: str | None,
) -> tuple[str, str, str]:
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ManifestError("Airflow mode requires a non-empty --batch-id")
    if not isinstance(manifest_bucket, str) or not manifest_bucket.strip():
        raise ManifestError("Airflow mode requires a non-empty --manifest-bucket")
    if not isinstance(manifest_key, str) or not manifest_key.strip():
        raise ManifestError("Airflow mode requires a non-empty --manifest-key")

    if manifest_bucket != SETTINGS.s3_bucket:
        raise ManifestError(
            f"Manifest bucket {manifest_bucket!r} does not match configured S3_BUCKET {SETTINGS.s3_bucket!r}"
        )

    expected_key = f"{SETTINGS.s3_manifest_prefix}{batch_id}{SETTINGS.s3_manifest_suffix}"
    if manifest_key != expected_key:
        raise ManifestError(
            f"Manifest key {manifest_key!r} does not match expected key {expected_key!r} for batch_id {batch_id!r}"
        )

    return batch_id, manifest_bucket, manifest_key


def run_airflow_mode(args: argparse.Namespace) -> int:
    """Process exactly one manifest; Airflow owns OPS.RUN_LOG and terminal run state."""
    conn: SnowflakeConnection | None = None
    try:
        SETTINGS.validate()
        batch_id, manifest_bucket, manifest_key = validate_airflow_manifest_identity(
            args.batch_id, args.manifest_bucket, args.manifest_key
        )
        required_positive_env_int("AUDIT_ROW_LOCK_TIMEOUT_MS")

        logger.info(
            "Starting Airflow-mode Snowflake ingestion for batch_id=%s manifest=s3://%s/%s",
            batch_id, manifest_bucket, manifest_key,
        )
        s3 = create_s3_client()
        manifest = read_manifest(s3, manifest_key)
        if manifest["batch_id"] != batch_id:
            raise ManifestError(
                f"Manifest body batch_id {manifest['batch_id']!r} does not match requested batch_id {batch_id!r}"
            )

        manifest_summary, expected_records_total = validate_xcom_summary_capacity(manifest)

        conn = create_snowflake_connection()
        _, audit_cols, _ = validate_core_schema(conn)

        files_discovered = len(manifest["files"])
        files_loaded = 0
        files_skipped = 0
        records_loaded_this_run = 0
        records_rejected_this_run = 0

        for entry in manifest["files"]:
            result = process_file(conn, s3, manifest, entry, audit_cols)
            if result.outcome == "LOADED":
                files_loaded += 1
                records_loaded_this_run += result.valid_records
                records_rejected_this_run += result.rejected_records
            elif result.outcome == "SKIPPED":
                files_skipped += 1
            else:
                raise RuntimeError(
                    f"process_file returned unsupported outcome {result.outcome!r} for {entry['file_key']}"
                )

        batch_totals = reconcile_batch(conn, manifest)
        if batch_totals.files_reconciled != files_discovered:
            raise RuntimeError(
                f"Batch reconciliation returned {batch_totals.files_reconciled} files; "
                f"manifest contains {files_discovered}"
            )
        if batch_totals.valid_records + batch_totals.rejected_records != expected_records_total:
            raise RuntimeError(
                "Batch reconciliation totals do not equal manifest expected_records_total: "
                f"reconciled={batch_totals.valid_records + batch_totals.rejected_records}, "
                f"expected={expected_records_total}"
            )

        summary = make_airflow_summary(
            manifest_summary,
            files_discovered=files_discovered,
            files_loaded=files_loaded,
            files_skipped=files_skipped,
            files_failed=0,
            records_loaded_this_run=records_loaded_this_run,
            records_rejected_this_run=records_rejected_this_run,
        )
        final_size = serialized_xcom_summary_size(summary)
        max_summary_bytes = required_positive_env_int("INGESTION_MAX_XCOM_SUMMARY_BYTES")
        if final_size > max_summary_bytes:
            raise RuntimeError(
                f"Final XCom summary size {final_size} exceeds configured maximum {max_summary_bytes}"
            )

        sys.stdout.write(json.dumps(summary, ensure_ascii=True) + "\n")
        return 0

    except Exception as exc:
        logger.exception("Airflow-mode ingestion failed")
        return classify_airflow_exception(exc)
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------------------
# Run-log integration (exact physical DDL; standalone lifecycle only)
# ---------------------------------------------------------------------------


class RunLog:
    """Adapter for the exact composite primary key in pre_infra_setup.py."""

    REQUIRED_COLUMNS = {
        "dag_id", "dag_run_id", "batch_id", "status", "started_at", "ended_at",
        "files_discovered", "files_loaded", "files_skipped", "files_failed",
        "records_loaded", "records_rejected", "reconciliation_passed",
        "error_message", "updated_at",
    }

    def __init__(self, conn: SnowflakeConnection):
        self.conn = conn
        self.columns = table_columns(conn, "OPS", "RUN_LOG")
        if not self.columns:
            raise SchemaContractError("Required table OPS.RUN_LOG was not found; infrastructure was not modified")
        missing = sorted(self.REQUIRED_COLUMNS - self.columns.keys())
        if missing:
            raise SchemaContractError(
                "OPS.RUN_LOG is missing required infrastructure columns: " + ", ".join(missing)
            )

        with conn.cursor() as cur:
            cur.execute(f"SHOW PRIMARY KEYS IN TABLE {SETTINGS.snow_database}.OPS.RUN_LOG")
            col_names = [col[0].lower() for col in (cur.description or [])]
            pk_rows = [dict(zip(col_names, row)) for row in cur.fetchall()]
        primary_key = [
            str(r["column_name"]).lower()
            for r in sorted(pk_rows, key=lambda item: int(item["key_sequence"]))
        ]
        if primary_key != ["dag_id", "dag_run_id"]:
            raise SchemaContractError(
                "OPS.RUN_LOG primary key must be (DAG_ID, DAG_RUN_ID) as defined by pre_infra_setup.py; "
                f"found {tuple(primary_key)!r}. No database objects were changed."
            )

        airflow_dag_id = env_text("AIRFLOW_CTX_DAG_ID")
        airflow_run_id = env_text("AIRFLOW_CTX_DAG_RUN_ID")
        if bool(airflow_dag_id) != bool(airflow_run_id):
            raise SchemaContractError(
                "AIRFLOW_CTX_DAG_ID and AIRFLOW_CTX_DAG_RUN_ID must either both be set or both be empty."
            )
        self.airflow_managed = bool(airflow_dag_id and airflow_run_id)
        if self.airflow_managed:
            self.dag_id = airflow_dag_id
            self.dag_run_id = airflow_run_id
        else:
            self.dag_id = "standalone_s3_to_snowflake"
            self.dag_run_id = f"manual__{uuid.uuid4().hex}"

    def start(self, batch_id: str | None = None) -> None:
        with sf_transaction(self.conn):
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO OPS.RUN_LOG (DAG_ID, DAG_RUN_ID, BATCH_ID, STATUS)
                    VALUES (%s, %s, %s, 'STARTED')
                    """,
                    (self.dag_id, self.dag_run_id, batch_id),
                )

    def set_batch_id(self, batch_id: str | None) -> None:
        if self.airflow_managed or not batch_id:
            return
        with sf_transaction(self.conn):
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE OPS.RUN_LOG
                    SET BATCH_ID = %s, UPDATED_AT = CURRENT_TIMESTAMP()
                    WHERE DAG_ID = %s AND DAG_RUN_ID = %s AND STATUS = 'STARTED'
                    """,
                    (batch_id, self.dag_id, self.dag_run_id),
                )
                if cur.rowcount != 1:
                    raise RuntimeError("Could not attach BATCH_ID to the STARTED OPS.RUN_LOG row")

    def finish(self, status: str, stats: RunStats, error_message: str = "") -> None:
        if self.airflow_managed:
            return
        reconciliation_passed = bool(stats.reconciliation_passed and status == "SUCCEEDED")
        safe_error = error_message.replace("\x00", r"\u0000")[:4000] if error_message else None
        with sf_transaction(self.conn):
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE OPS.RUN_LOG
                    SET STATUS = %s,
                        ENDED_AT = CURRENT_TIMESTAMP(),
                        FILES_DISCOVERED = %s,
                        FILES_LOADED = %s,
                        FILES_SKIPPED = %s,
                        FILES_FAILED = %s,
                        RECORDS_LOADED = %s,
                        RECORDS_REJECTED = %s,
                        RECONCILIATION_PASSED = %s,
                        ERROR_MESSAGE = %s,
                        UPDATED_AT = CURRENT_TIMESTAMP()
                    WHERE DAG_ID = %s AND DAG_RUN_ID = %s
                    """,
                    (
                        status, stats.files_discovered, stats.files_loaded, stats.files_skipped,
                        stats.files_failed, stats.valid_records, stats.rejected_records,
                        reconciliation_passed, safe_error, self.dag_id, self.dag_run_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise RuntimeError(
                        "Could not update OPS.RUN_LOG row for composite key "
                        f"(DAG_ID={self.dag_id!r}, DAG_RUN_ID={self.dag_run_id!r})"
                    )


# ---------------------------------------------------------------------------
# Main run orchestration
# ---------------------------------------------------------------------------


def main() -> int:
    stats = RunStats()
    conn: SnowflakeConnection | None = None
    run_log: RunLog | None = None
    run_log_started = False

    try:
        SETTINGS.validate_snowflake()
        logger.info("Starting manifest-driven S3 to Snowflake ingestion")
        conn = create_snowflake_connection()

        run_log = RunLog(conn)
        if not run_log.airflow_managed:
            run_log.start()
            run_log_started = True
        else:
            logger.info("Airflow context detected; DAG owns OPS.RUN_LOG lifecycle.")

        _, audit_cols, _ = validate_core_schema(conn)

        SETTINGS.validate_s3()
        logger.info(
            "S3 bucket=%s region=%s source_prefix=%s manifest_prefix=%s manifest_suffix=%s",
            SETTINGS.s3_bucket, SETTINGS.aws_region, SETTINGS.s3_source_prefix,
            SETTINGS.s3_manifest_prefix, SETTINGS.s3_manifest_suffix,
        )
        logger.info(
            "Snowflake account=%s warehouse=%s database=%s loader_role=%s loader_user=%s",
            SETTINGS.snow_account, SETTINGS.snow_warehouse, SETTINGS.snow_database,
            SETTINGS.snow_loader_role, SETTINGS.snow_loader_user,
        )

        s3 = create_s3_client()
        manifest_keys = list_manifest_keys(s3)
        stats.manifests_discovered = len(manifest_keys)

        manifests: list[dict[str, Any]] = []
        seen_batch_ids: dict[str, str] = {}
        for key in manifest_keys:
            try:
                manifest = read_manifest(s3, key)
                previous = seen_batch_ids.get(manifest["batch_id"])
                if previous:
                    raise ManifestError(
                        f"Duplicate batch_id {manifest['batch_id']!r} is published by both {previous} and {key}; "
                        "publish one manifest per batch_id."
                    )
                seen_batch_ids[manifest["batch_id"]] = key
                manifests.append(manifest)
                stats.files_discovered += len(manifest["files"])
            except Exception as exc:
                stats.errors.append(f"Manifest {key}: {exc}")
                stats.reconciliation_passed = False
                logger.exception("Manifest rejected: %s", key)

        if run_log and not run_log.airflow_managed:
            distinct_batch_ids = {manifest["batch_id"] for manifest in manifests}
            run_log.set_batch_id(next(iter(distinct_batch_ids)) if len(distinct_batch_ids) == 1 else None)

        for manifest in manifests:
            batch_file_failed = False
            for entry in manifest["files"]:
                try:
                    result = process_file(conn, s3, manifest, entry, audit_cols)
                    if result.outcome == "LOADED":
                        stats.files_loaded += 1
                    else:
                        stats.files_skipped += 1
                except ManifestContractViolation as exc:
                    batch_file_failed = True
                    stats.files_failed += 1
                    stats.errors.append(str(exc))
                    stats.reconciliation_passed = False
                    logger.error("NON-RETRYABLE CONTRACT VIOLATION: %s", exc)
                except Exception as exc:
                    batch_file_failed = True
                    stats.files_failed += 1
                    stats.errors.append(f"File {entry['file_key']}: {exc}")
                    stats.reconciliation_passed = False
                    logger.exception("File processing failed: %s", entry["file_key"])

            if not batch_file_failed:
                try:
                    batch_totals = reconcile_batch(conn, manifest)
                    stats.valid_records += batch_totals.valid_records
                    stats.rejected_records += batch_totals.rejected_records
                except Exception as exc:
                    stats.reconciliation_passed = False
                    stats.errors.append(f"Batch {manifest['batch_id']} reconciliation: {exc}")
                    logger.exception("Batch reconciliation failed: %s", manifest["batch_id"])

        overall_status = (
            "FAILED"
            if stats.errors or stats.files_failed or not stats.reconciliation_passed
            else "SUCCEEDED"
        )
        summary_error = " | ".join(stats.errors)
        if run_log:
            run_log.finish(overall_status, stats, summary_error)

        logger.info(
            "Run %s | manifests=%s files_discovered=%s loaded=%s skipped=%s failed=%s "
            "reconciled_valid_records=%s reconciled_rejected_records=%s reconciliation=%s",
            overall_status, stats.manifests_discovered, stats.files_discovered,
            stats.files_loaded, stats.files_skipped, stats.files_failed,
            stats.valid_records, stats.rejected_records,
            "PASSED" if stats.reconciliation_passed else "FAILED",
        )
        if summary_error:
            logger.error("Run errors: %s", summary_error)
        return 0 if overall_status == "SUCCEEDED" else 1

    except Exception as exc:
        stats.errors.append(str(exc))
        stats.reconciliation_passed = False
        logger.exception("Ingestion run could not complete")
        if run_log and run_log_started:
            try:
                run_log.finish("FAILED", stats, " | ".join(stats.errors))
            except Exception:
                logger.exception("Could not mark OPS.RUN_LOG as FAILED")
        return 1
    finally:
        if conn is not None:
            conn.close()


def cli_main() -> int:
    parser = argparse.ArgumentParser(
        description="Manifest-driven S3 NDJSON ingestion into Snowflake Bronze"
    )
    parser.add_argument(
        "--execution-mode",
        choices=("standalone", "airflow"),
        default="standalone",
        help="standalone discovers manifests and owns its RunLog; airflow processes one explicit manifest",
    )
    parser.add_argument("--batch-id")
    parser.add_argument("--manifest-bucket")
    parser.add_argument("--manifest-key")
    args = parser.parse_args()

    if args.execution_mode == "airflow":
        return run_airflow_mode(args)
    return main()


if __name__ == "__main__":
    raise SystemExit(cli_main())