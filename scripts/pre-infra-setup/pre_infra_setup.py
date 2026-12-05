#!/usr/bin/env python3
"""Provision and verify Native Snowflake infrastructure for Part 1: Data Ingestion.

Target objects:
    Warehouse: SNOW_WAREHOUSE (created if missing; XSMALL, 60s auto-suspend by default)
    Database:  SNOW_DATABASE  (created if missing)
    Schemas:   RAW, OPS
    Tables:    RAW.RAW_EVENTS, OPS.INGESTION_AUDIT, OPS.INGEST_REJECTS, OPS.RUN_LOG
    Access:    Dedicated least-privilege loader role and user

Design guarantees:
- Only additive/non-destructive provisioning is performed (note: Snowflake DDL auto-commits).
- No landing table is created or dropped.
- A legacy RAW.LANDING_EVENTS table is detected and reported; provisioning stops
  until it is removed through a deliberate, reviewed migration.
- Snowflake enforces UTF-8 natively for VARCHAR and VARIANT columns.
- Standard Snowflake tables do NOT support CHECK constraints or B-tree indexes, and
  do NOT enforce PRIMARY KEY, UNIQUE, or FOREIGN KEY constraints (only NOT NULL is
  enforced). Keys are declared as metadata constraints and verified; data-quality and
  uniqueness enforcement belong in the ingestion script (MERGE) and dbt tests.
- The dedicated runtime loader role is not an object owner and receives only the
  minimum privileges required by the ingestion workflow.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import snowflake.connector
from dotenv import load_dotenv
from snowflake.connector import SnowflakeConnection
from snowflake.connector.cursor import SnowflakeCursor


PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOGGER = logging.getLogger("setup_snowflake_infrastructure")

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,254}$")

VALID_WAREHOUSE_SIZES = {
    "XSMALL",
    "SMALL",
    "MEDIUM",
    "LARGE",
    "XLARGE",
    "2XLARGE",
    "3XLARGE",
    "4XLARGE",
    "5XLARGE",
    "6XLARGE",
}

TABLES: dict[tuple[str, str], tuple[str, ...]] = {
    ("RAW", "RAW_EVENTS"): ("SELECT", "INSERT"),
    ("OPS", "INGESTION_AUDIT"): ("SELECT", "INSERT", "UPDATE"),
    ("OPS", "INGEST_REJECTS"): ("SELECT", "INSERT"),
    ("OPS", "RUN_LOG"): ("SELECT", "INSERT", "UPDATE"),
}

IDENTITY_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("RAW", "RAW_EVENTS", "RAW_EVENT_ID"),
    ("OPS", "INGESTION_AUDIT", "INGESTION_AUDIT_ID"),
    ("OPS", "INGEST_REJECTS", "REJECTION_ID"),
)


@dataclass(frozen=True)
class Settings:
    account: str
    warehouse: str
    warehouse_size: str
    warehouse_auto_suspend: int
    database: str
    admin_user: str
    admin_password: str
    admin_role: str
    loader_role: str
    loader_user: str
    loader_password: str
    provision_loader_role: bool
    connect_timeout: int
    port: int | None
    sslmode: str | None

    def _base_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "account": self.account,
            "login_timeout": self.connect_timeout,
            "enable_server_session_keep_alive_auto_detection": False,
        }
        if self.port is not None:
            kwargs["port"] = self.port
        if self.sslmode:
            kwargs["ocsp_response_cache_filename"] = None
        return kwargs

    def admin_connection_kwargs(
        self,
        include_database: bool = True,
        include_warehouse: bool = True,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            **self._base_kwargs(),
            "user": self.admin_user,
            "password": self.admin_password,
            "role": self.admin_role,
            "application": "s3_snowflake_infrastructure_setup",
        }
        if include_warehouse:
            kwargs["warehouse"] = self.warehouse
        if include_database:
            kwargs["database"] = self.database
        return kwargs

    def loader_connection_kwargs(self) -> dict[str, Any]:
        return {
            **self._base_kwargs(),
            "user": self.loader_user,
            "password": self.loader_password,
            "role": self.loader_role,
            "warehouse": self.warehouse,
            "database": self.database,
            "autocommit": False,
            "application": "s3_snowflake_loader_permission_probe",
        }


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or not value.strip():
        raise ValueError(f"Required environment variable {name} is missing or empty.")
    return value


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean value (true/false).")


def _validate_identifier(name: str, value: str) -> str:
    cleaned = value.strip().upper()
    if not IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(
            f"{name}={value!r} must be a valid unquoted Snowflake identifier "
            "(1-255 chars, starting with letter/underscore, containing only A-Z, 0-9, _, $)."
        )
    return cleaned


def _validate_warehouse_size(value: str) -> str:
    normalized = value.strip().upper().replace("-", "")
    if normalized not in VALID_WAREHOUSE_SIZES:
        raise ValueError(
            f"SNOW_WAREHOUSE_SIZE={value!r} is invalid. "
            f"Allowed values: {', '.join(sorted(VALID_WAREHOUSE_SIZES))}."
        )
    return normalized


def _fetch_dicts(cur: SnowflakeCursor) -> list[dict[str, Any]]:
    columns = [col[0].lower() for col in (cur.description or [])]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def load_settings() -> Settings:
    env_file = PROJECT_ROOT / ".env"
    load_dotenv(env_file, override=False)
    LOGGER.info("Loaded local environment configuration from project root: %s", env_file)

    account = _required_env("SNOW_ACCOUNT").strip()
    warehouse = _validate_identifier("SNOW_WAREHOUSE", _required_env("SNOW_WAREHOUSE"))
    warehouse_size = _validate_warehouse_size(os.getenv("SNOW_WAREHOUSE_SIZE", "XSMALL"))
    database = _validate_identifier("SNOW_DATABASE", _required_env("SNOW_DATABASE"))
    admin_user = _validate_identifier("SNOW_USER", _required_env("SNOW_USER"))
    admin_password = _required_env("SNOW_PASSWORD")
    admin_role = _validate_identifier(
        "SNOW_ADMIN_ROLE",
        os.getenv("SNOW_ADMIN_ROLE") or os.getenv("SNOW_ROLE") or "ACCOUNTADMIN",
    )
    loader_role = _validate_identifier(
        "SNOW_LOADER_ROLE", _required_env("SNOW_LOADER_ROLE")
    )
    loader_user = _validate_identifier(
        "SNOW_LOADER_USER", os.getenv("SNOW_LOADER_USER") or loader_role
    )
    loader_password = _required_env("SNOW_LOADER_PASSWORD")
    provision_loader_role = _env_bool("SNOW_PROVISION_LOADER_ROLE", True)

    try:
        warehouse_auto_suspend = int(os.getenv("SNOW_WAREHOUSE_AUTO_SUSPEND", "60"))
    except ValueError as exc:
        raise ValueError("SNOW_WAREHOUSE_AUTO_SUSPEND must be an integer.") from exc
    if warehouse_auto_suspend < 0:
        raise ValueError("SNOW_WAREHOUSE_AUTO_SUSPEND must be >= 0.")

    timeout_raw = os.getenv("SNOW_CONNECT_TIMEOUT") or os.getenv("SNOW_LOGIN_TIMEOUT") or "30"
    try:
        connect_timeout = int(timeout_raw)
    except ValueError as exc:
        raise ValueError("SNOW_CONNECT_TIMEOUT / SNOW_LOGIN_TIMEOUT must be an integer.") from exc
    if connect_timeout < 1:
        raise ValueError("Timeout must be a positive integer.")

    port_raw = (os.getenv("SNOW_PORT") or "").strip()
    port: int | None = None
    if port_raw:
        try:
            port = int(port_raw)
        except ValueError as exc:
            raise ValueError("SNOW_PORT must be an integer.") from exc
        if not 1 <= port <= 65535:
            raise ValueError("SNOW_PORT must be between 1 and 65535.")

    sslmode = (os.getenv("SNOW_SSLMODE") or "").strip() or None

    if loader_user == admin_user:
        raise ValueError("SNOW_LOADER_USER must differ from SNOW_USER.")
    if loader_role == admin_role:
        raise ValueError("SNOW_LOADER_ROLE must differ from SNOW_ADMIN_ROLE.")

    return Settings(
        account=account,
        warehouse=warehouse,
        warehouse_size=warehouse_size,
        warehouse_auto_suspend=warehouse_auto_suspend,
        database=database,
        admin_user=admin_user,
        admin_password=admin_password,
        admin_role=admin_role,
        loader_role=loader_role,
        loader_user=loader_user,
        loader_password=loader_password,
        provision_loader_role=provision_loader_role,
        connect_timeout=connect_timeout,
        port=port,
        sslmode=sslmode,
    )


def ensure_role_granted(cur: SnowflakeCursor, role_name: str, user_name: str) -> None:
    """Grant a Snowflake role to a user idempotently (safe to re-run)."""
    role_ident = _validate_identifier("role_name", role_name)
    user_ident = _validate_identifier("user_name", user_name)
    cur.execute(f"GRANT ROLE {role_ident} TO USER {user_ident}")
    LOGGER.info("Granted role '%s' to user '%s'.", role_ident, user_ident)


def ensure_warehouse_exists(cur: SnowflakeCursor, settings: Settings) -> None:
    """Create target warehouse if missing, verify owner, and set it active."""
    wh = settings.warehouse

    cur.execute(f"SHOW WAREHOUSES LIKE '{wh}'")
    warehouses = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == wh]

    if not warehouses:
        cur.execute(
            f"""
            CREATE WAREHOUSE IF NOT EXISTS {wh}
            WITH
                WAREHOUSE_SIZE = '{settings.warehouse_size}'
                AUTO_SUSPEND = {settings.warehouse_auto_suspend}
                AUTO_RESUME = TRUE
                INITIALLY_SUSPENDED = TRUE
            """
        )
        LOGGER.info(
            "Created warehouse '%s' (size=%s, auto_suspend=%ss).",
            wh,
            settings.warehouse_size,
            settings.warehouse_auto_suspend,
        )
        cur.execute(f"SHOW WAREHOUSES LIKE '{wh}'")
        warehouses = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == wh]
        if not warehouses:
            raise RuntimeError(
                f"Warehouse '{wh}' could not be verified after creation by '{settings.admin_role}'."
            )
    else:
        LOGGER.info("Verified target warehouse '%s' exists.", wh)

    wh_owner = str(warehouses[0].get("owner", "")).upper()
    if wh_owner == settings.loader_role:
        raise RuntimeError(
            f"Loader role '{settings.loader_role}' must not own warehouse '{wh}'."
        )

    cur.execute(f"USE WAREHOUSE {wh}")


def ensure_database_exists(cur: SnowflakeCursor, settings: Settings) -> None:
    """Create target database if missing and verify it is not owned by the loader role."""
    db = settings.database

    cur.execute(f"SHOW DATABASES LIKE '{db}'")
    databases = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == db]

    if not databases:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        LOGGER.info("Created target database '%s'.", db)
        cur.execute(f"SHOW DATABASES LIKE '{db}'")
        databases = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == db]
        if not databases:
            raise RuntimeError(
                f"Database '{db}' could not be verified after creation by '{settings.admin_role}'."
            )
    else:
        LOGGER.info("Verified target database '%s' exists.", db)

    db_owner = str(databases[0].get("owner", "")).upper()
    if db_owner == settings.loader_role:
        raise RuntimeError(
            f"Loader role '{settings.loader_role}' must not own database '{db}'."
        )
    LOGGER.info("Confirmed target database '%s' owner=%s.", db, db_owner)


def verify_role_isolation(cur: SnowflakeCursor, settings: Settings) -> None:
    """Ensure loader role inherits no other roles and loader user only holds loader role."""
    cur.execute(f"SHOW GRANTS TO ROLE {settings.loader_role}")
    inherited_roles = [
        str(r["name"]).upper()
        for r in _fetch_dicts(cur)
        if str(r.get("granted_on", "")).upper() == "ROLE"
    ]
    if inherited_roles:
        raise RuntimeError(
            f"Loader role '{settings.loader_role}' must not inherit any roles; "
            f"found: {', '.join(sorted(inherited_roles))}."
        )

    cur.execute(f"SHOW GRANTS TO USER {settings.loader_user}")
    user_roles = {str(r["role"]).upper() for r in _fetch_dicts(cur)}
    unexpected_roles = sorted(user_roles - {settings.loader_role})
    if unexpected_roles:
        raise RuntimeError(
            f"Loader user '{settings.loader_user}' has unexpected role grants: "
            f"{', '.join(unexpected_roles)}. Only '{settings.loader_role}' is permitted."
        )
    if settings.loader_role not in user_roles:
        raise RuntimeError(
            f"Loader user '{settings.loader_user}' does not hold role '{settings.loader_role}'."
        )

    LOGGER.info(
        "Verified role isolation: '%s' inherits no roles; user '%s' holds only '%s'.",
        settings.loader_role,
        settings.loader_user,
        settings.loader_role,
    )


def verify_database_warehouse_and_loader(settings: Settings) -> None:
    """Create/verify target warehouse, target database, and loader role & user."""
    LOGGER.info(
        "Connecting to Snowflake account '%s' as '%s' (%s).",
        settings.account,
        settings.admin_user,
        settings.admin_role,
    )

    with snowflake.connector.connect(
        **settings.admin_connection_kwargs(include_database=False, include_warehouse=False)
    ) as conn:
        with conn.cursor() as cur:
            ensure_warehouse_exists(cur, settings)
            ensure_database_exists(cur, settings)

            # Verify or create dedicated loader ROLE
            cur.execute(f"SHOW ROLES LIKE '{settings.loader_role}'")
            roles = [
                r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == settings.loader_role
            ]
            if not roles:
                if not settings.provision_loader_role:
                    raise RuntimeError(
                        f"Loader role '{settings.loader_role}' does not exist and "
                        "SNOW_PROVISION_LOADER_ROLE is false."
                    )
                cur.execute(f"CREATE ROLE {settings.loader_role}")
                LOGGER.info("Created dedicated loader role '%s'.", settings.loader_role)
            else:
                LOGGER.info("Verified loader role '%s' exists.", settings.loader_role)

            # Verify or create dedicated loader USER
            cur.execute(f"SHOW USERS LIKE '{settings.loader_user}'")
            users = [
                r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == settings.loader_user
            ]
            if not users:
                if not settings.provision_loader_role:
                    raise RuntimeError(
                        f"Loader user '{settings.loader_user}' does not exist and "
                        "SNOW_PROVISION_LOADER_ROLE is false."
                    )
                cur.execute(
                    f"""
                    CREATE USER {settings.loader_user}
                        PASSWORD = %s
                        DEFAULT_ROLE = {settings.loader_role}
                        DEFAULT_WAREHOUSE = {settings.warehouse}
                        DEFAULT_NAMESPACE = {settings.database}.RAW
                        MUST_CHANGE_PASSWORD = FALSE
                    """,
                    (settings.loader_password,),
                )
                LOGGER.info("Created dedicated loader user '%s'.", settings.loader_user)
            else:
                if str(users[0].get("disabled", "")).lower() == "true":
                    raise RuntimeError(
                        f"Existing loader user '{settings.loader_user}' is disabled. "
                        "Enable it before provisioning."
                    )
                LOGGER.info("Verified loader user '%s' exists.", settings.loader_user)

            # Grant loader role to loader user
            ensure_role_granted(cur, settings.loader_role, settings.loader_user)
            verify_role_isolation(cur, settings)


def create_schemas(cur: SnowflakeCursor, settings: Settings) -> None:
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {settings.database}.RAW")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {settings.database}.OPS")
    LOGGER.info("Created or verified schemas: %s.RAW, %s.OPS.", settings.database, settings.database)


def inspect_legacy_landing_table(cur: SnowflakeCursor, settings: Settings) -> None:
    """Fail safely if legacy RAW.LANDING_EVENTS exists; never drop it."""
    cur.execute(f"SHOW TABLES LIKE 'LANDING_EVENTS' IN SCHEMA {settings.database}.RAW")
    matches = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == "LANDING_EVENTS"]
    if not matches:
        LOGGER.info("Verified legacy table %s.RAW.LANDING_EVENTS is absent.", settings.database)
        return

    table_meta = matches[0]
    owner = table_meta.get("owner")
    kind = table_meta.get("kind")

    cur.execute(f"SELECT COUNT(*) FROM {settings.database}.RAW.LANDING_EVENTS")
    row_count = cur.fetchone()[0]

    cur.execute(f"SHOW GRANTS ON TABLE {settings.database}.RAW.LANDING_EVENTS")
    grants = _fetch_dicts(cur)
    grant_summary = "; ".join(
        f"{g.get('grantee_name')}: {g.get('privilege')}"
        for g in grants
    ) or "no explicit grants returned"

    raise RuntimeError(
        f"Legacy {settings.database}.RAW.LANDING_EVENTS was found. Normal provisioning will not drop it or its data. "
        f"Kind={kind!r}; owner={owner!r}; rows={row_count}; grants={grant_summary}. "
        "Inspect its contents and grants, remove it through a deliberate one-time migration, then rerun provisioning."
    )


def create_tables(cur: SnowflakeCursor, settings: Settings) -> None:
    db = settings.database
    statements = [
        f"""
        CREATE TABLE IF NOT EXISTS {db}.OPS.INGESTION_AUDIT (
            INGESTION_AUDIT_ID NUMBER(38, 0) AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
            BATCH_ID VARCHAR NOT NULL,
            SOURCE_BUCKET VARCHAR NOT NULL,
            SOURCE_OBJECT_KEY VARCHAR NOT NULL,
            SOURCE_VERSION_ID VARCHAR,
            SOURCE_SHA256 VARCHAR NOT NULL,
            MANIFEST_SCHEMA_VERSION VARCHAR NOT NULL,
            EXPECTED_RECORD_COUNT NUMBER(38, 0) NOT NULL,
            EXPECTED_SIZE_BYTES NUMBER(38, 0) NOT NULL,
            ACTUAL_RECORD_COUNT NUMBER(38, 0),
            VALID_RECORD_COUNT NUMBER(38, 0),
            REJECTED_RECORD_COUNT NUMBER(38, 0),
            BRONZE_ROWS_INSERTED NUMBER(38, 0),
            STATUS VARCHAR NOT NULL DEFAULT 'PENDING',
            ATTEMPT_COUNT NUMBER(38, 0) NOT NULL DEFAULT 1,
            REGISTERED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            LAST_ATTEMPT_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            COMPLETED_AT TIMESTAMP_TZ,
            RECONCILIATION_PASSED BOOLEAN NOT NULL DEFAULT FALSE,
            ERROR_MESSAGE VARCHAR,
            CONSTRAINT PK_INGESTION_AUDIT PRIMARY KEY (INGESTION_AUDIT_ID),
            CONSTRAINT UQ_INGESTION_AUDIT_SOURCE_OBJECT UNIQUE (SOURCE_BUCKET, SOURCE_OBJECT_KEY)
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {db}.RAW.RAW_EVENTS (
            RAW_EVENT_ID NUMBER(38, 0) AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
            INGESTION_AUDIT_ID NUMBER(38, 0) NOT NULL,
            BATCH_ID VARCHAR NOT NULL,
            SOURCE_BUCKET VARCHAR NOT NULL,
            SOURCE_OBJECT_KEY VARCHAR NOT NULL,
            SOURCE_VERSION_ID VARCHAR,
            SOURCE_SHA256 VARCHAR NOT NULL,
            SOURCE_ROW_NUMBER NUMBER(38, 0) NOT NULL,
            PAYLOAD VARIANT NOT NULL,
            INGESTED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            CONSTRAINT PK_RAW_EVENTS PRIMARY KEY (RAW_EVENT_ID),
            CONSTRAINT UQ_RAW_EVENTS_FILE_ROW UNIQUE (SOURCE_BUCKET, SOURCE_OBJECT_KEY, SOURCE_ROW_NUMBER),
            CONSTRAINT FK_RAW_EVENTS_INGESTION_AUDIT
                FOREIGN KEY (INGESTION_AUDIT_ID)
                REFERENCES {db}.OPS.INGESTION_AUDIT (INGESTION_AUDIT_ID)
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {db}.OPS.INGEST_REJECTS (
            REJECTION_ID NUMBER(38, 0) AUTOINCREMENT START 1 INCREMENT 1 ORDER NOT NULL,
            INGESTION_AUDIT_ID NUMBER(38, 0) NOT NULL,
            BATCH_ID VARCHAR NOT NULL,
            SOURCE_BUCKET VARCHAR NOT NULL,
            SOURCE_OBJECT_KEY VARCHAR NOT NULL,
            SOURCE_VERSION_ID VARCHAR,
            SOURCE_SHA256 VARCHAR NOT NULL,
            SOURCE_ROW_NUMBER NUMBER(38, 0) NOT NULL,
            RAW_RECORD VARCHAR NOT NULL,
            REJECTION_REASON VARCHAR NOT NULL,
            REJECTED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            CONSTRAINT PK_INGEST_REJECTS PRIMARY KEY (REJECTION_ID),
            CONSTRAINT UQ_INGEST_REJECTS_FILE_ROW UNIQUE (SOURCE_BUCKET, SOURCE_OBJECT_KEY, SOURCE_ROW_NUMBER),
            CONSTRAINT FK_INGEST_REJECTS_INGESTION_AUDIT
                FOREIGN KEY (INGESTION_AUDIT_ID)
                REFERENCES {db}.OPS.INGESTION_AUDIT (INGESTION_AUDIT_ID)
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {db}.OPS.RUN_LOG (
            DAG_ID VARCHAR NOT NULL,
            DAG_RUN_ID VARCHAR NOT NULL,
            BATCH_ID VARCHAR,
            STATUS VARCHAR NOT NULL DEFAULT 'STARTED',
            STARTED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            ENDED_AT TIMESTAMP_TZ,
            FILES_DISCOVERED NUMBER(38, 0) NOT NULL DEFAULT 0,
            FILES_LOADED NUMBER(38, 0) NOT NULL DEFAULT 0,
            FILES_SKIPPED NUMBER(38, 0) NOT NULL DEFAULT 0,
            FILES_FAILED NUMBER(38, 0) NOT NULL DEFAULT 0,
            RECORDS_LOADED NUMBER(38, 0) NOT NULL DEFAULT 0,
            RECORDS_REJECTED NUMBER(38, 0) NOT NULL DEFAULT 0,
            RECONCILIATION_PASSED BOOLEAN,
            ERROR_MESSAGE VARCHAR,
            UPDATED_AT TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            CONSTRAINT PK_RUN_LOG PRIMARY KEY (DAG_ID, DAG_RUN_ID)
        )
        """,
    ]
    for statement in statements:
        cur.execute(statement)
    LOGGER.info("Created or verified INGESTION_AUDIT, RAW_EVENTS, INGEST_REJECTS, and RUN_LOG tables.")


def verify_required_columns_and_types(cur: SnowflakeCursor, settings: Settings) -> None:
    expected: dict[tuple[str, str], dict[str, str]] = {
        ("OPS", "INGESTION_AUDIT"): {
            "INGESTION_AUDIT_ID": "NUMBER",
            "BATCH_ID": "TEXT",
            "SOURCE_BUCKET": "TEXT",
            "SOURCE_OBJECT_KEY": "TEXT",
            "SOURCE_VERSION_ID": "TEXT",
            "SOURCE_SHA256": "TEXT",
            "MANIFEST_SCHEMA_VERSION": "TEXT",
            "EXPECTED_RECORD_COUNT": "NUMBER",
            "EXPECTED_SIZE_BYTES": "NUMBER",
            "ACTUAL_RECORD_COUNT": "NUMBER",
            "VALID_RECORD_COUNT": "NUMBER",
            "REJECTED_RECORD_COUNT": "NUMBER",
            "BRONZE_ROWS_INSERTED": "NUMBER",
            "STATUS": "TEXT",
            "ATTEMPT_COUNT": "NUMBER",
            "REGISTERED_AT": "TIMESTAMP_TZ",
            "LAST_ATTEMPT_AT": "TIMESTAMP_TZ",
            "COMPLETED_AT": "TIMESTAMP_TZ",
            "RECONCILIATION_PASSED": "BOOLEAN",
            "ERROR_MESSAGE": "TEXT",
        },
        ("RAW", "RAW_EVENTS"): {
            "RAW_EVENT_ID": "NUMBER",
            "INGESTION_AUDIT_ID": "NUMBER",
            "BATCH_ID": "TEXT",
            "SOURCE_BUCKET": "TEXT",
            "SOURCE_OBJECT_KEY": "TEXT",
            "SOURCE_VERSION_ID": "TEXT",
            "SOURCE_SHA256": "TEXT",
            "SOURCE_ROW_NUMBER": "NUMBER",
            "PAYLOAD": "VARIANT",
            "INGESTED_AT": "TIMESTAMP_TZ",
        },
        ("OPS", "INGEST_REJECTS"): {
            "REJECTION_ID": "NUMBER",
            "INGESTION_AUDIT_ID": "NUMBER",
            "BATCH_ID": "TEXT",
            "SOURCE_BUCKET": "TEXT",
            "SOURCE_OBJECT_KEY": "TEXT",
            "SOURCE_VERSION_ID": "TEXT",
            "SOURCE_SHA256": "TEXT",
            "SOURCE_ROW_NUMBER": "NUMBER",
            "RAW_RECORD": "TEXT",
            "REJECTION_REASON": "TEXT",
            "REJECTED_AT": "TIMESTAMP_TZ",
        },
        ("OPS", "RUN_LOG"): {
            "DAG_ID": "TEXT",
            "DAG_RUN_ID": "TEXT",
            "BATCH_ID": "TEXT",
            "STATUS": "TEXT",
            "STARTED_AT": "TIMESTAMP_TZ",
            "ENDED_AT": "TIMESTAMP_TZ",
            "FILES_DISCOVERED": "NUMBER",
            "FILES_LOADED": "NUMBER",
            "FILES_SKIPPED": "NUMBER",
            "FILES_FAILED": "NUMBER",
            "RECORDS_LOADED": "NUMBER",
            "RECORDS_REJECTED": "NUMBER",
            "RECONCILIATION_PASSED": "BOOLEAN",
            "ERROR_MESSAGE": "TEXT",
            "UPDATED_AT": "TIMESTAMP_TZ",
        },
    }

    expected_not_null: dict[tuple[str, str], set[str]] = {
        ("OPS", "INGESTION_AUDIT"): {
            "INGESTION_AUDIT_ID", "BATCH_ID", "SOURCE_BUCKET", "SOURCE_OBJECT_KEY",
            "SOURCE_SHA256", "MANIFEST_SCHEMA_VERSION", "EXPECTED_RECORD_COUNT",
            "EXPECTED_SIZE_BYTES", "STATUS", "ATTEMPT_COUNT", "REGISTERED_AT",
            "LAST_ATTEMPT_AT", "RECONCILIATION_PASSED",
        },
        ("RAW", "RAW_EVENTS"): {
            "RAW_EVENT_ID", "INGESTION_AUDIT_ID", "BATCH_ID", "SOURCE_BUCKET",
            "SOURCE_OBJECT_KEY", "SOURCE_SHA256", "SOURCE_ROW_NUMBER", "PAYLOAD", "INGESTED_AT",
        },
        ("OPS", "INGEST_REJECTS"): {
            "REJECTION_ID", "INGESTION_AUDIT_ID", "BATCH_ID", "SOURCE_BUCKET",
            "SOURCE_OBJECT_KEY", "SOURCE_SHA256", "SOURCE_ROW_NUMBER", "RAW_RECORD",
            "REJECTION_REASON", "REJECTED_AT",
        },
        ("OPS", "RUN_LOG"): {
            "DAG_ID", "DAG_RUN_ID", "STATUS", "STARTED_AT", "FILES_DISCOVERED",
            "FILES_LOADED", "FILES_SKIPPED", "FILES_FAILED", "RECORDS_LOADED",
            "RECORDS_REJECTED", "UPDATED_AT",
        },
    }

    identity_lookup = {(s, t): col for s, t, col in IDENTITY_COLUMNS}

    for (schema_name, table_name), expected_cols in expected.items():
        cur.execute(
            f"""
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, IS_IDENTITY
            FROM {settings.database}.INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            """,
            (schema_name, table_name),
        )
        rows = cur.fetchall()
        actual_types = {r[0].upper(): r[1].upper() for r in rows}
        actual_nullable = {r[0].upper(): r[2].upper() for r in rows}
        actual_identity = {r[0].upper(): r[3].upper() for r in rows}

        missing = sorted(set(expected_cols) - set(actual_types))
        wrong_types = {
            col: (actual_types[col], exp_type)
            for col, exp_type in expected_cols.items()
            if col in actual_types and actual_types[col] != exp_type
        }
        nullable_required = sorted(
            col
            for col in expected_not_null[(schema_name, table_name)]
            if col in actual_nullable and actual_nullable[col] != "NO"
        )
        identity_col = identity_lookup.get((schema_name, table_name))
        identity_error = (
            identity_col is not None and actual_identity.get(identity_col) != "YES"
        )

        if missing or wrong_types or nullable_required or identity_error:
            details: list[str] = []
            if missing:
                details.append("missing columns: " + ", ".join(missing))
            if wrong_types:
                details.append(
                    "wrong types: "
                    + ", ".join(f"{c}={a} (expected {e})" for c, (a, e) in wrong_types.items())
                )
            if nullable_required:
                details.append("columns must be NOT NULL: " + ", ".join(nullable_required))
            if identity_error:
                details.append(f"{identity_col} must be AUTOINCREMENT/IDENTITY")
            raise RuntimeError(
                f"{schema_name}.{table_name} does not match the Snowflake contract: "
                + "; ".join(details)
            )

    LOGGER.info("Verified required columns, Snowflake data types, NOT NULL flags, and IDENTITY columns.")


def _group_key_columns(
    rows: list[dict[str, Any]], name_field: str, col_field: str
) -> dict[str, list[str]]:
    grouped: dict[str, list[tuple[int, str]]] = {}
    for row in rows:
        cname = str(row[name_field]).upper()
        seq = int(row["key_sequence"])
        col = str(row[col_field]).upper()
        grouped.setdefault(cname, []).append((seq, col))
    return {
        cname: [col for _, col in sorted(items, key=lambda pair: pair[0])]
        for cname, items in grouped.items()
    }


def verify_metadata_constraints(cur: SnowflakeCursor, settings: Settings) -> None:
    """Verify declared PK, UNIQUE, and FK metadata constraints exist on all tables."""
    db = settings.database

    expected_pks = {
        ("OPS", "INGESTION_AUDIT"): ["INGESTION_AUDIT_ID"],
        ("RAW", "RAW_EVENTS"): ["RAW_EVENT_ID"],
        ("OPS", "INGEST_REJECTS"): ["REJECTION_ID"],
        ("OPS", "RUN_LOG"): ["DAG_ID", "DAG_RUN_ID"],
    }
    for (schema_name, table_name), expected_cols in expected_pks.items():
        cur.execute(f"SHOW PRIMARY KEYS IN TABLE {db}.{schema_name}.{table_name}")
        pks = _group_key_columns(_fetch_dicts(cur), "constraint_name", "column_name")
        matches = [cols for cols in pks.values() if cols == expected_cols]
        if len(matches) != 1:
            raise RuntimeError(
                f"{schema_name}.{table_name} must declare PRIMARY KEY {expected_cols}; found {list(pks.values())}."
            )

    expected_uniques = {
        ("OPS", "INGESTION_AUDIT"): ["SOURCE_BUCKET", "SOURCE_OBJECT_KEY"],
        ("RAW", "RAW_EVENTS"): ["SOURCE_BUCKET", "SOURCE_OBJECT_KEY", "SOURCE_ROW_NUMBER"],
        ("OPS", "INGEST_REJECTS"): ["SOURCE_BUCKET", "SOURCE_OBJECT_KEY", "SOURCE_ROW_NUMBER"],
    }
    for (schema_name, table_name), expected_cols in expected_uniques.items():
        cur.execute(f"SHOW UNIQUE KEYS IN TABLE {db}.{schema_name}.{table_name}")
        uqs = _group_key_columns(_fetch_dicts(cur), "constraint_name", "column_name")
        matches = [cols for cols in uqs.values() if cols == expected_cols]
        if len(matches) != 1:
            raise RuntimeError(
                f"{schema_name}.{table_name} must declare UNIQUE {expected_cols}; found {list(uqs.values())}."
            )

    for schema_name, table_name in (("RAW", "RAW_EVENTS"), ("OPS", "INGEST_REJECTS")):
        cur.execute(f"SHOW IMPORTED KEYS IN TABLE {db}.{schema_name}.{table_name}")
        rows = _fetch_dicts(cur)
        matching_fks = [
            r for r in rows
            if str(r.get("fk_column_name", "")).upper() == "INGESTION_AUDIT_ID"
            and str(r.get("pk_database_name", "")).upper() == db
            and str(r.get("pk_schema_name", "")).upper() == "OPS"
            and str(r.get("pk_table_name", "")).upper() == "INGESTION_AUDIT"
            and str(r.get("pk_column_name", "")).upper() == "INGESTION_AUDIT_ID"
        ]
        if len(matching_fks) != 1:
            raise RuntimeError(
                f"{schema_name}.{table_name} must declare FOREIGN KEY (INGESTION_AUDIT_ID) "
                f"REFERENCES {db}.OPS.INGESTION_AUDIT(INGESTION_AUDIT_ID); found {len(matching_fks)}."
            )

    LOGGER.info("Verified PK, UNIQUE, and FK metadata constraints (reminder: informational only in Snowflake).")


def verify_owners(cur: SnowflakeCursor, settings: Settings) -> None:
    db = settings.database

    cur.execute(f"SHOW SCHEMAS IN DATABASE {db}")
    schema_owners = {
        str(r["name"]).upper(): str(r["owner"]).upper()
        for r in _fetch_dicts(cur)
        if str(r["name"]).upper() in {"RAW", "OPS"}
    }
    if set(schema_owners) != {"RAW", "OPS"}:
        raise RuntimeError(f"Expected RAW and OPS schemas; found {sorted(schema_owners)}.")
    loader_owned_schemas = [s for s, owner in schema_owners.items() if owner == settings.loader_role]
    if loader_owned_schemas:
        raise RuntimeError(
            f"Loader role '{settings.loader_role}' must not own schemas: {', '.join(loader_owned_schemas)}."
        )

    table_owners: dict[str, str] = {}
    for schema_name in ("RAW", "OPS"):
        cur.execute(f"SHOW TABLES IN SCHEMA {db}.{schema_name}")
        for row in _fetch_dicts(cur):
            tname = str(row["name"]).upper()
            if (schema_name, tname) in TABLES:
                table_owners[f"{schema_name}.{tname}"] = str(row["owner"]).upper()

    if len(table_owners) != len(TABLES):
        raise RuntimeError(
            f"Expected ownership metadata for {len(TABLES)} tables; found {len(table_owners)}."
        )
    loader_owned_tables = [t for t, owner in table_owners.items() if owner == settings.loader_role]
    if loader_owned_tables:
        raise RuntimeError(
            f"Loader role '{settings.loader_role}' must not own provisioned tables: {', '.join(loader_owned_tables)}."
        )

    LOGGER.info("Verified loader role '%s' owns no schemas or provisioned tables.", settings.loader_role)


def grant_loader_permissions(cur: SnowflakeCursor, settings: Settings) -> None:
    db = settings.database
    role = settings.loader_role
    wh = settings.warehouse

    # Reset and apply least-privilege warehouse access
    cur.execute(f"REVOKE ALL PRIVILEGES ON WAREHOUSE {wh} FROM ROLE {role}")
    cur.execute(f"GRANT USAGE, OPERATE ON WAREHOUSE {wh} TO ROLE {role}")

    # Reset and apply least-privilege database access (no CREATE SCHEMA / MODIFY)
    cur.execute(f"REVOKE ALL PRIVILEGES ON DATABASE {db} FROM ROLE {role}")
    cur.execute(f"GRANT USAGE ON DATABASE {db} TO ROLE {role}")

    # Reset and apply schema access (no CREATE privileges)
    for schema_name in ("RAW", "OPS"):
        cur.execute(f"REVOKE ALL PRIVILEGES ON SCHEMA {db}.{schema_name} FROM ROLE {role}")
        cur.execute(f"GRANT USAGE ON SCHEMA {db}.{schema_name} TO ROLE {role}")

    # Reset and apply exact table privileges
    for (schema_name, table_name), privileges in TABLES.items():
        fqn = f"{db}.{schema_name}.{table_name}"
        cur.execute(f"REVOKE ALL PRIVILEGES ON TABLE {fqn} FROM ROLE {role}")
        cur.execute(f"GRANT {', '.join(privileges)} ON TABLE {fqn} TO ROLE {role}")

    LOGGER.info("Applied least-privilege warehouse, database, schema, and table grants to '%s'.", role)


def verify_loader_permissions(cur: SnowflakeCursor, settings: Settings) -> None:
    db = settings.database
    role = settings.loader_role
    wh = settings.warehouse

    expected_grants: set[tuple[str, str, str]] = {
        ("WAREHOUSE", wh, "USAGE"),
        ("WAREHOUSE", wh, "OPERATE"),
        ("DATABASE", db, "USAGE"),
        ("SCHEMA", f"{db}.RAW", "USAGE"),
        ("SCHEMA", f"{db}.OPS", "USAGE"),
    }
    for (schema_name, table_name), privileges in TABLES.items():
        for priv in privileges:
            expected_grants.add(("TABLE", f"{db}.{schema_name}.{table_name}", priv))

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    actual_grants = {
        (
            str(r["granted_on"]).upper(),
            str(r["name"]).upper(),
            str(r["privilege"]).upper(),
        )
        for r in _fetch_dicts(cur)
    }

    missing = sorted(expected_grants - actual_grants)
    prohibited = sorted(actual_grants - expected_grants)

    if missing or prohibited:
        details: list[str] = []
        if missing:
            details.append("missing: " + "; ".join(f"{o} {n} {p}" for o, n, p in missing))
        if prohibited:
            details.append("prohibited: " + "; ".join(f"{o} {n} {p}" for o, n, p in prohibited))
        raise RuntimeError("Loader permission verification failed: " + " | ".join(details))

    LOGGER.info("Verified exact grant matrix for loader role '%s' (%d grants).", role, len(actual_grants))


def provision_target_database(settings: Settings) -> None:
    LOGGER.info("Connecting to target database '%s'.", settings.database)
    with snowflake.connector.connect(
        **settings.admin_connection_kwargs(include_database=True, include_warehouse=True)
    ) as conn:
        with conn.cursor() as cur:
            create_schemas(cur, settings)
            inspect_legacy_landing_table(cur, settings)
            create_tables(cur, settings)
            verify_required_columns_and_types(cur, settings)
            verify_metadata_constraints(cur, settings)
            verify_owners(cur, settings)
            grant_loader_permissions(cur, settings)
            verify_role_isolation(cur, settings)
            verify_loader_permissions(cur, settings)


def verify_loader_insert_capabilities(settings: Settings) -> None:
    """Exercise loader INSERT/SELECT/UPDATE paths in a rollback-only DML transaction."""
    probe_id = uuid.uuid4().hex
    source_bucket = "__infrastructure_permission_probe__"
    source_object_key = f"probe/{probe_id}.ndjson"
    batch_id = f"infra_probe_{probe_id}"
    source_sha256 = "0" * 64
    dag_id = "__infrastructure_permission_probe__"

    LOGGER.info("Testing loader INSERT/UPDATE behaviour in a rollback-only transaction.")
    conn: SnowflakeConnection | None = None
    try:
        conn = snowflake.connector.connect(**settings.loader_connection_kwargs())
        with conn.cursor() as cur:
            cur.execute("BEGIN")

            # Snowflake does not support INSERT ... RETURNING; insert then fetch generated ID
            cur.execute(
                """
                INSERT INTO OPS.INGESTION_AUDIT (
                    BATCH_ID, SOURCE_BUCKET, SOURCE_OBJECT_KEY, SOURCE_SHA256,
                    MANIFEST_SCHEMA_VERSION, EXPECTED_RECORD_COUNT, EXPECTED_SIZE_BYTES
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (batch_id, source_bucket, source_object_key, source_sha256, "probe", 2, 32),
            )
            cur.execute(
                """
                SELECT INGESTION_AUDIT_ID
                FROM OPS.INGESTION_AUDIT
                WHERE SOURCE_BUCKET = %s AND SOURCE_OBJECT_KEY = %s
                """,
                (source_bucket, source_object_key),
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("Could not read back generated INGESTION_AUDIT_ID in probe transaction.")
            audit_id = row[0]

            # Snowflake requires SELECT ... PARSE_JSON(%s) instead of PARSE_JSON inside VALUES()
            cur.execute(
                """
                INSERT INTO RAW.RAW_EVENTS (
                    INGESTION_AUDIT_ID, BATCH_ID, SOURCE_BUCKET, SOURCE_OBJECT_KEY,
                    SOURCE_SHA256, SOURCE_ROW_NUMBER, PAYLOAD
                )
                SELECT %s, %s, %s, %s, %s, %s, PARSE_JSON(%s)
                """,
                (audit_id, batch_id, source_bucket, source_object_key, source_sha256, 1, "{}"),
            )

            cur.execute(
                """
                INSERT INTO OPS.INGEST_REJECTS (
                    INGESTION_AUDIT_ID, BATCH_ID, SOURCE_BUCKET, SOURCE_OBJECT_KEY,
                    SOURCE_SHA256, SOURCE_ROW_NUMBER, RAW_RECORD, REJECTION_REASON
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    audit_id, batch_id, source_bucket, source_object_key,
                    source_sha256, 2, "{invalid-json", "infrastructure permission probe",
                ),
            )

            cur.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM RAW.RAW_EVENTS WHERE INGESTION_AUDIT_ID = %s),
                    (SELECT COUNT(*) FROM OPS.INGEST_REJECTS WHERE INGESTION_AUDIT_ID = %s)
                """,
                (audit_id, audit_id),
            )
            bronze_count, reject_count = cur.fetchone()
            if (bronze_count, reject_count) != (1, 1):
                raise RuntimeError(
                    f"Loader probe read-back counts unexpected: Bronze={bronze_count}, rejects={reject_count}."
                )

            cur.execute(
                """
                UPDATE OPS.INGESTION_AUDIT
                SET STATUS = 'LOADED',
                    ACTUAL_RECORD_COUNT = 2,
                    VALID_RECORD_COUNT = 1,
                    REJECTED_RECORD_COUNT = 1,
                    BRONZE_ROWS_INSERTED = 1,
                    COMPLETED_AT = CURRENT_TIMESTAMP(),
                    RECONCILIATION_PASSED = TRUE,
                    ERROR_MESSAGE = NULL
                WHERE INGESTION_AUDIT_ID = %s
                """,
                (audit_id,),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Loader probe could not update OPS.INGESTION_AUDIT.")

            cur.execute(
                """
                INSERT INTO OPS.RUN_LOG (DAG_ID, DAG_RUN_ID, BATCH_ID)
                VALUES (%s, %s, %s)
                """,
                (dag_id, probe_id, batch_id),
            )
            cur.execute(
                """
                UPDATE OPS.RUN_LOG
                SET STATUS = 'SUCCEEDED',
                    ENDED_AT = CURRENT_TIMESTAMP(),
                    RECORDS_LOADED = 1,
                    RECORDS_REJECTED = 1,
                    RECONCILIATION_PASSED = TRUE,
                    UPDATED_AT = CURRENT_TIMESTAMP()
                WHERE DAG_ID = %s AND DAG_RUN_ID = %s
                """,
                (dag_id, probe_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Loader probe could not update OPS.RUN_LOG.")

            conn.rollback()
    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        raise RuntimeError(
            "The loader user/role could not complete the rollback-only INSERT/UPDATE probe. "
            f"Underlying error: {exc}"
        ) from exc
    finally:
        if conn is not None:
            conn.close()

    LOGGER.info(
        "Verified loader can INSERT into audit, Bronze (VARIANT), and rejects; read back; "
        "and UPDATE audit/run-log rows. Probe data was rolled back."
    )


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    try:
        settings = load_settings()
        LOGGER.info("Starting Native Snowflake infrastructure provisioning.")
        LOGGER.info("Project root: %s", PROJECT_ROOT)
        verify_database_warehouse_and_loader(settings)
        provision_target_database(settings)
        verify_loader_insert_capabilities(settings)
        LOGGER.info("Snowflake infrastructure provisioning and loader probes succeeded.")
        LOGGER.info("Target database: %s | Warehouse: %s", settings.database, settings.warehouse)
        LOGGER.info("Schemas: RAW, OPS")
        LOGGER.info("Tables: RAW.RAW_EVENTS, OPS.INGESTION_AUDIT, OPS.INGEST_REJECTS, OPS.RUN_LOG")
        LOGGER.info("Runtime loader user/role: %s / %s", settings.loader_user, settings.loader_role)
        return 0
    except (ValueError, RuntimeError, snowflake.connector.Error) as exc:
        LOGGER.error("Infrastructure provisioning failed: %s", exc)
        return 1
    except Exception:
        LOGGER.exception("Unexpected infrastructure provisioning error.")
        return 1


if __name__ == "__main__":
    sys.exit(main())