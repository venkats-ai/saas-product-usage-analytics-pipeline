#!/usr/bin/env python3
"""Greenfield Native Snowflake infrastructure bootstrap and verifier.

Designed to run from scratch on a brand-new Snowflake account with zero manual SQL.

Role separation of duties (requires an admin user holding ACCOUNTADMIN, which inherits
SYSADMIN and SECURITYADMIN):
    ACCOUNTADMIN:   Account-level governance only:
                    - RESOURCE MONITOR (credit cap + triggers) & warehouse assignment
                    - Account STORAGE INTEGRATION (when SNOW_STAGE_AUTH_MODE=integration)
    SYSADMIN:       Owns all data & compute objects:
                    - Warehouse (auto-suspend + STATEMENT_TIMEOUT_IN_SECONDS)
                    - Database, RAW/OPS schemas, dbt schemas
                    - Core tables (RAW_EVENTS, INGESTION_AUDIT, INGEST_REJECTS, RUN_LOG)
                    - RAW NDJSON FILE FORMAT and RAW external S3 STAGE
    SECURITYADMIN:  Owns identity & access control:
                    - Service roles & users (supports TYPE=SERVICE + key-pair auth or password)
                    - Diff-based least-privilege grants (additive first, revoke extras only)
                    - Schema-level FUTURE grants (requires MANAGE GRANTS)

Stage authentication modes (SNOW_STAGE_AUTH_MODE):
- integration (default / production target): uses STORAGE INTEGRATION + AWS IAM Role.
- keys (dev fallback when cross-account sts:AssumeRole is blocked): skips STORAGE INTEGRATION
  and configures RAW.<SNOW_STAGE_NAME> with a dedicated read-only IAM user's credentials
  stored in .env.admin only (never .env), then verifies secret redaction in QUERY_HISTORY.

Contract notes:
- Split env files: loads .env.admin (host-only admin creds) and .env (runtime config).
  Refuses to run if admin or stage-key credentials are leaked into .env.
- Declared PK/UNIQUE/FK constraints on standard Snowflake tables are informational metadata
  only and are NOT enforced by Snowflake. Downstream A4 distinct-count and duplicate-detection
  checks remain mandatory.
- Grant reconciliation is diff-based (no REVOKE ALL window), though schema/DDL provisioning
  should still be executed between DAG runs.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import snowflake.connector
from dotenv import dotenv_values, load_dotenv
from snowflake.connector import SnowflakeConnection
from snowflake.connector.cursor import SnowflakeCursor


PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOGGER = logging.getLogger("setup_snowflake_infrastructure")

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,254}$")
S3_BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
AWS_ROLE_ARN_PATTERN = re.compile(r"^arn:aws(?:-[a-z-]+)?:iam::\d{12}:role/[\w+=,.@/-]+$")
S3_PREFIX_SAFE_PATTERN = re.compile(r"^[A-Za-z0-9!_.*()/-]*$")

VALID_STAGE_AUTH_MODES = frozenset({"integration", "keys"})

SYSTEM_ROLES = frozenset(
    {
        "ACCOUNTADMIN",
        "ORGADMIN",
        "SECURITYADMIN",
        "USERADMIN",
        "SYSADMIN",
        "PUBLIC",
    }
)

RESERVED_SCHEMAS = frozenset({"RAW", "OPS", "INFORMATION_SCHEMA", "PUBLIC"})

VALID_WAREHOUSE_SIZES = frozenset(
    {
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
)

DEFAULT_DBT_SCHEMAS = "STAGING,INTERMEDIATE,SILVER,GOLD,METRICS"

LOADER_TABLES: dict[tuple[str, str], tuple[str, ...]] = {
    ("RAW", "RAW_EVENTS"): ("SELECT", "INSERT"),
    ("OPS", "INGESTION_AUDIT"): ("SELECT", "INSERT", "UPDATE"),
    ("OPS", "INGEST_REJECTS"): ("SELECT", "INSERT"),
    ("OPS", "RUN_LOG"): ("SELECT", "INSERT", "UPDATE"),
}

ORCHESTRATOR_TABLES: dict[tuple[str, str], tuple[str, ...]] = {
    ("RAW", "RAW_EVENTS"): ("SELECT",),
    ("OPS", "INGESTION_AUDIT"): ("SELECT",),
    ("OPS", "INGEST_REJECTS"): ("SELECT",),
    ("OPS", "RUN_LOG"): ("SELECT", "INSERT", "UPDATE"),
}

ORCHESTRATOR_READ_SCHEMAS: tuple[str, ...] = ("INTERMEDIATE",)

DBT_SCHEMA_PRIVILEGES: tuple[str, ...] = (
    "USAGE",
    "CREATE TABLE",
    "CREATE TEMPORARY TABLE",
    "CREATE VIEW",
    "CREATE STAGE",
    "CREATE FILE FORMAT",
    "CREATE SEQUENCE",
    "CREATE FUNCTION",
    "CREATE PROCEDURE",
)

DBT_TABLE_WRITE_PRIVILEGES: tuple[str, ...] = (
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
)

IDENTITY_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("RAW", "RAW_EVENTS", "RAW_EVENT_ID"),
    ("OPS", "INGESTION_AUDIT", "INGESTION_AUDIT_ID"),
    ("OPS", "INGEST_REJECTS", "REJECTION_ID"),
)

# Exact JSON file format properties so fast-path COPY INTO matches Python validation.
EXPECTED_NDJSON_FORMAT_PROPS: dict[str, str] = {
    "COMPRESSION": "AUTO",
    "STRIP_OUTER_ARRAY": "FALSE",
    "STRIP_NULL_VALUES": "FALSE",
    "REPLACE_INVALID_CHARACTERS": "FALSE",
    "IGNORE_UTF8_ERRORS": "FALSE",
    "ALLOW_DUPLICATE": "TRUE",
    "ENABLE_OCTAL": "FALSE",
}

REVOKE_OBJECT_TYPE_SQL: dict[str, str] = {
    "WAREHOUSE": "WAREHOUSE",
    "DATABASE": "DATABASE",
    "SCHEMA": "SCHEMA",
    "TABLE": "TABLE",
    "VIEW": "VIEW",
    "STAGE": "STAGE",
    "FILE_FORMAT": "FILE FORMAT",
    "INTEGRATION": "INTEGRATION",
    "SEQUENCE": "SEQUENCE",
    "FUNCTION": "FUNCTION",
    "PROCEDURE": "PROCEDURE",
}

ADMIN_ONLY_ENV_KEYS: tuple[str, ...] = (
    "SNOW_USER",
    "SNOW_PASSWORD",
    "SNOW_ADMIN_PRIVATE_KEY_PATH",
    "SNOW_STAGE_AWS_KEY_ID",
    "SNOW_STAGE_AWS_SECRET_KEY",
)


@dataclass(frozen=True)
class ServicePrincipal:
    label: str
    role: str
    user: str
    default_schema: str
    password: str | None = None
    private_key_path: Path | None = None
    private_key_passphrase: str | None = None

    @property
    def uses_key_pair(self) -> bool:
        return self.private_key_path is not None

    def _load_pem_key(self):
        if self.private_key_path is None:
            raise RuntimeError(f"{self.label} principal has no private_key_path configured.")
        from cryptography.hazmat.backends import default_backend
        from cryptography.hazmat.primitives import serialization

        pem_bytes = self.private_key_path.read_bytes()
        passphrase_bytes = (
            self.private_key_passphrase.encode("utf-8")
            if self.private_key_passphrase
            else None
        )
        return serialization.load_pem_private_key(
            pem_bytes,
            password=passphrase_bytes,
            backend=default_backend(),
        )

    def load_private_key_der(self) -> bytes:
        from cryptography.hazmat.primitives import serialization

        key = self._load_pem_key()
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def derive_rsa_public_key_body(self) -> str:
        """Derive single-line base64 public key body expected by Snowflake RSA_PUBLIC_KEY."""
        from cryptography.hazmat.primitives import serialization

        key = self._load_pem_key()
        pub_der = key.public_key().public_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        return base64.b64encode(pub_der).decode("ascii")


@dataclass(frozen=True)
class Settings:
    account: str
    warehouse: str
    warehouse_size: str
    warehouse_auto_suspend: int
    statement_timeout_seconds: int
    resource_monitor_name: str
    resource_monitor_credit_quota: int
    database: str
    admin_user: str
    admin_password: str | None
    admin_private_key_path: Path | None
    admin_private_key_passphrase: str | None
    admin_role: str
    object_owner_role: str
    security_role: str
    loader: ServicePrincipal
    orchestrator: ServicePrincipal | None
    dbt: ServicePrincipal | None
    dbt_schemas: tuple[str, ...]
    provision_roles: bool
    connect_timeout: int
    port: int | None
    sslmode: str | None
    provision_s3_stage: bool
    stage_auth_mode: str
    s3_bucket: str | None
    s3_source_prefix: str
    storage_integration: str
    storage_aws_role_arn: str | None
    stage_aws_key_id: str | None
    stage_aws_secret_key: str | None
    stage_name: str
    file_format_name: str
    verify_stage_list: bool

    @property
    def s3_stage_url(self) -> str:
        if not self.s3_bucket:
            raise ValueError("S3_BUCKET is not configured.")
        return f"s3://{self.s3_bucket}/{self.s3_source_prefix}"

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
        *,
        role: str | None = None,
        include_database: bool = True,
        include_warehouse: bool = True,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            **self._base_kwargs(),
            "user": self.admin_user,
            "role": role or self.admin_role,
            "application": "s3_snowflake_infrastructure_setup",
        }
        if self.admin_private_key_path is not None:
            admin_principal = ServicePrincipal(
                label="admin",
                role=role or self.admin_role,
                user=self.admin_user,
                default_schema="RAW",
                private_key_path=self.admin_private_key_path,
                private_key_passphrase=self.admin_private_key_passphrase,
            )
            kwargs["private_key"] = admin_principal.load_private_key_der()
        else:
            kwargs["password"] = self.admin_password
        if include_warehouse:
            kwargs["warehouse"] = self.warehouse
        if include_database:
            kwargs["database"] = self.database
        return kwargs

    def principal_connection_kwargs(
        self,
        principal: ServicePrincipal,
        *,
        autocommit: bool = False,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            **self._base_kwargs(),
            "user": principal.user,
            "role": principal.role,
            "warehouse": self.warehouse,
            "database": self.database,
            "autocommit": autocommit,
            "application": f"s3_snowflake_{principal.label}_probe",
        }
        if principal.uses_key_pair:
            kwargs["private_key"] = principal.load_private_key_der()
        else:
            kwargs["password"] = principal.password
        return kwargs


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or not value.strip():
        raise ValueError(f"Required environment variable {name} is missing or empty.")
    return value


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean value (true/false).")


def _env_positive_int(name: str, default: int, *, allow_zero: bool = False) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        parsed = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer; received {raw!r}.") from exc
    min_val = 0 if allow_zero else 1
    if parsed < min_val:
        raise ValueError(f"{name} must be >= {min_val}; received {parsed}.")
    return parsed


def _sql_literal(value: str) -> str:
    if "\x00" in value:
        raise ValueError("SQL string literal cannot contain NUL byte (U+0000).")
    escaped = value.replace("\\", "\\\\").replace("'", "''")
    return f"'{escaped}'"


def _resolve_key_path(env_name: str) -> Path | None:
    raw = (os.getenv(env_name) or "").strip()
    if not raw:
        return None
    candidate = Path(raw).expanduser()
    if not candidate.is_absolute():
        candidate = (PROJECT_ROOT / candidate).resolve()
    if not candidate.is_file():
        raise ValueError(f"{env_name} points to a missing private key file: {candidate}")
    return candidate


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


def _validate_s3_bucket(value: str) -> str:
    cleaned = value.strip().lower()
    if not S3_BUCKET_PATTERN.match(cleaned) or ".." in cleaned:
        raise ValueError(f"S3_BUCKET={value!r} is not a valid S3 bucket name.")
    return cleaned


def _validate_s3_prefix(value: str) -> str:
    cleaned = value.strip().strip("/")
    if not cleaned:
        return ""
    if ".." in cleaned or not S3_PREFIX_SAFE_PATTERN.match(cleaned):
        raise ValueError(
            f"S3_SOURCE_PREFIX={value!r} contains unsupported characters for Snowflake stage URLs."
        )
    return f"{cleaned}/"


def _validate_aws_role_arn(value: str) -> str:
    cleaned = value.strip()
    if not AWS_ROLE_ARN_PATTERN.match(cleaned):
        raise ValueError(
            f"SNOW_STORAGE_AWS_ROLE_ARN={value!r} must be a valid AWS IAM role ARN "
            "(e.g. arn:aws:iam::123456789012:role/snowflake-s3-reader)."
        )
    return cleaned


def _parse_dbt_schemas(raw_value: str) -> tuple[str, ...]:
    if not raw_value.strip():
        return ()
    schemas: list[str] = []
    seen: set[str] = set()
    for part in raw_value.split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        ident = _validate_identifier("SNOW_DBT_SCHEMAS", cleaned)
        if ident in RESERVED_SCHEMAS:
            raise ValueError(
                f"SNOW_DBT_SCHEMAS cannot include reserved ingestion/system schema {ident!r}."
            )
        if ident not in seen:
            seen.add(ident)
            schemas.append(ident)
    return tuple(schemas)


def _load_split_env_files() -> None:
    """Load split .env.admin (host-only) and .env (runtime), guarding against secret bleed."""
    admin_env = Path(os.getenv("SNOW_ADMIN_ENV_FILE") or (PROJECT_ROOT / ".env.admin"))
    runtime_env = Path(os.getenv("SNOW_RUNTIME_ENV_FILE") or (PROJECT_ROOT / ".env"))
    legacy_env = PROJECT_ROOT / ".env"

    if runtime_env.is_file():
        runtime_vals = dotenv_values(runtime_env)
        leaked_keys = [
            key
            for key in ADMIN_ONLY_ENV_KEYS
            if (runtime_vals.get(key) or "").strip()
        ]
        if leaked_keys:
            raise ValueError(
                f"Security violation: admin/stage-key credential(s) {', '.join(leaked_keys)} were found in "
                f"{runtime_env}. Move them into {admin_env} so they never enter Airflow containers."
            )

    loaded_any_split = False
    if admin_env.is_file():
        load_dotenv(admin_env, override=False)
        LOGGER.info("Loaded host-only admin config: %s", admin_env)
        loaded_any_split = True
    if runtime_env.is_file():
        load_dotenv(runtime_env, override=False)
        LOGGER.info("Loaded runtime service config: %s", runtime_env)
        loaded_any_split = True

    if not loaded_any_split and legacy_env.is_file():
        load_dotenv(legacy_env, override=False)
        LOGGER.warning(
            "Loaded legacy monolithic %s. Split admin & stage-key credentials into %s and "
            "container runtime credentials into %s so admin/stage keys never reach Airflow containers.",
            legacy_env,
            admin_env,
            runtime_env,
        )


def _build_service_principal(
    *,
    label: str,
    role_env: str,
    user_env: str,
    password_env: str,
    key_path_env: str,
    key_passphrase_env: str,
    default_schema: str,
    admin_role: str,
    admin_user: str,
    required: bool,
) -> ServicePrincipal | None:
    raw_role = (os.getenv(role_env) or "").strip()
    if not raw_role:
        if required:
            raise ValueError(f"Required environment variable {role_env} is missing or empty.")
        LOGGER.info("%s not set; skipping dedicated %s role/user provisioning.", role_env, label)
        return None

    role = _validate_identifier(role_env, raw_role)
    if role in SYSTEM_ROLES or role == admin_role:
        if required:
            raise ValueError(
                f"{role_env} ({role}) must be a dedicated non-system role distinct from {admin_role}."
            )
        LOGGER.warning(
            "%s=%s is a system/admin role; skipping dedicated %s role provisioning.",
            role_env,
            role,
            label,
        )
        return None

    user = _validate_identifier(user_env, (os.getenv(user_env) or "").strip() or role)
    if user == admin_user:
        raise ValueError(
            f"{user_env} ({user}) must differ from SNOW_USER ({admin_user}) when using dedicated role {role}."
        )

    private_key_path = _resolve_key_path(key_path_env)
    private_key_passphrase = (os.getenv(key_passphrase_env) or "").strip() or None
    password = (os.getenv(password_env) or "").strip() or None

    if private_key_path is None and password is None:
        raise ValueError(
            f"{label} principal requires either {key_path_env} (recommended TYPE=SERVICE key-pair) "
            f"or {password_env}."
        )
    if private_key_path is None:
        LOGGER.warning(
            "%s user '%s' is configured with password auth. Set %s to provision a TYPE=SERVICE key-pair user.",
            label,
            user,
            key_path_env,
        )

    return ServicePrincipal(
        label=label,
        role=role,
        user=user,
        default_schema=default_schema,
        password=password,
        private_key_path=private_key_path,
        private_key_passphrase=private_key_passphrase,
    )


def _fetch_dicts(cur: SnowflakeCursor) -> list[dict[str, Any]]:
    columns = [col[0].lower() for col in (cur.description or [])]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def _normalize_grant_tuple(row: dict[str, Any]) -> tuple[str, str, str]:
    granted_on = str(row.get("granted_on", "")).strip().upper().replace(" ", "_")
    name = str(row.get("name", "")).strip().upper()
    privilege = str(row.get("privilege", "")).strip().upper()
    return (granted_on, name, privilege)


def load_settings() -> Settings:
    _load_split_env_files()

    account = _required_env("SNOW_ACCOUNT").strip()
    warehouse = _validate_identifier("SNOW_WAREHOUSE", _required_env("SNOW_WAREHOUSE"))
    warehouse_size = _validate_warehouse_size(os.getenv("SNOW_WAREHOUSE_SIZE", "XSMALL"))
    warehouse_auto_suspend = _env_positive_int("SNOW_WAREHOUSE_AUTO_SUSPEND", 60, allow_zero=True)
    statement_timeout_seconds = _env_positive_int("SNOW_STATEMENT_TIMEOUT_SECONDS", 1800)

    resource_monitor_name = _validate_identifier(
        "SNOW_RESOURCE_MONITOR_NAME",
        os.getenv("SNOW_RESOURCE_MONITOR_NAME") or "SAAS_RM",
    )
    resource_monitor_credit_quota = _env_positive_int("SNOW_RESOURCE_MONITOR_CREDIT_QUOTA", 10)

    database = _validate_identifier("SNOW_DATABASE", _required_env("SNOW_DATABASE"))
    admin_user = _validate_identifier("SNOW_USER", _required_env("SNOW_USER"))
    admin_private_key_path = _resolve_key_path("SNOW_ADMIN_PRIVATE_KEY_PATH")
    admin_private_key_passphrase = (os.getenv("SNOW_ADMIN_PRIVATE_KEY_PASSPHRASE") or "").strip() or None
    admin_password = (os.getenv("SNOW_PASSWORD") or "").strip() or None
    if admin_private_key_path is None and admin_password is None:
        raise ValueError("Admin authentication requires SNOW_ADMIN_PRIVATE_KEY_PATH or SNOW_PASSWORD.")

    admin_role = _validate_identifier(
        "SNOW_ADMIN_ROLE",
        os.getenv("SNOW_ADMIN_ROLE") or os.getenv("SNOW_ROLE") or "ACCOUNTADMIN",
    )
    object_owner_role = _validate_identifier(
        "SNOW_OBJECT_OWNER_ROLE",
        os.getenv("SNOW_OBJECT_OWNER_ROLE") or "SYSADMIN",
    )
    security_role = _validate_identifier(
        "SNOW_SECURITY_ROLE",
        os.getenv("SNOW_SECURITY_ROLE") or "SECURITYADMIN",
    )

    dbt_schemas = _parse_dbt_schemas(os.getenv("SNOW_DBT_SCHEMAS", DEFAULT_DBT_SCHEMAS))

    loader = _build_service_principal(
        label="loader",
        role_env="SNOW_LOADER_ROLE",
        user_env="SNOW_LOADER_USER",
        password_env="SNOW_LOADER_PASSWORD",
        key_path_env="SNOW_LOADER_PRIVATE_KEY_PATH",
        key_passphrase_env="SNOW_LOADER_PRIVATE_KEY_PASSPHRASE",
        default_schema="RAW",
        admin_role=admin_role,
        admin_user=admin_user,
        required=True,
    )
    assert loader is not None

    orchestrator = _build_service_principal(
        label="orchestrator",
        role_env="SNOW_ORCHESTRATOR_ROLE",
        user_env="SNOW_ORCHESTRATOR_USER",
        password_env="SNOW_ORCHESTRATOR_PASSWORD",
        key_path_env="SNOW_ORCHESTRATOR_PRIVATE_KEY_PATH",
        key_passphrase_env="SNOW_ORCHESTRATOR_PRIVATE_KEY_PASSPHRASE",
        default_schema="OPS",
        admin_role=admin_role,
        admin_user=admin_user,
        required=False,
    )
    dbt = _build_service_principal(
        label="dbt",
        role_env="SNOW_DBT_ROLE",
        user_env="SNOW_DBT_USER",
        password_env="SNOW_DBT_PASSWORD",
        key_path_env="SNOW_DBT_PRIVATE_KEY_PATH",
        key_passphrase_env="SNOW_DBT_PRIVATE_KEY_PASSPHRASE",
        default_schema=dbt_schemas[0] if dbt_schemas else "RAW",
        admin_role=admin_role,
        admin_user=admin_user,
        required=False,
    )

    principals = [p for p in (loader, orchestrator, dbt) if p is not None]
    seen_roles: dict[str, str] = {}
    seen_users: dict[str, str] = {}
    for principal in principals:
        if principal.role in seen_roles:
            raise ValueError(
                f"Dedicated roles must be distinct: {principal.label} and "
                f"{seen_roles[principal.role]} both use role {principal.role!r}."
            )
        seen_roles[principal.role] = principal.label
        if principal.user in seen_users:
            raise ValueError(
                f"Dedicated users must be distinct: {principal.label} and "
                f"{seen_users[principal.user]} both use user {principal.user!r}."
            )
        seen_users[principal.user] = principal.label

    provision_roles = _env_bool("SNOW_PROVISION_LOADER_ROLE", True)
    connect_timeout = _env_positive_int(
        "SNOW_CONNECT_TIMEOUT",
        _env_positive_int("SNOW_LOGIN_TIMEOUT", 30),
    )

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

    provision_s3_stage = _env_bool("SNOW_PROVISION_S3_STAGE", True)
    stage_auth_mode = (os.getenv("SNOW_STAGE_AUTH_MODE") or "integration").strip().lower()
    if stage_auth_mode not in VALID_STAGE_AUTH_MODES:
        raise ValueError(
            f"SNOW_STAGE_AUTH_MODE={stage_auth_mode!r} is invalid; "
            f"expected one of: {', '.join(sorted(VALID_STAGE_AUTH_MODES))}."
        )

    storage_integration = _validate_identifier(
        "SNOW_STORAGE_INTEGRATION",
        os.getenv("SNOW_STORAGE_INTEGRATION") or "SAAS_S3_SOURCE_INT",
    )
    stage_name = _validate_identifier(
        "SNOW_STAGE_NAME",
        os.getenv("SNOW_STAGE_NAME") or "S3_SOURCE_STAGE",
    )
    file_format_name = _validate_identifier(
        "SNOW_FILE_FORMAT_NAME",
        os.getenv("SNOW_FILE_FORMAT_NAME") or "NDJSON_SOURCE_FMT",
    )
    s3_source_prefix = _validate_s3_prefix(os.getenv("S3_SOURCE_PREFIX", "source"))
    verify_stage_list = _env_bool("SNOW_VERIFY_STAGE_LIST", True)

    s3_bucket: str | None = None
    storage_aws_role_arn: str | None = None
    stage_aws_key_id: str | None = None
    stage_aws_secret_key: str | None = None

    if provision_s3_stage:
        s3_bucket = _validate_s3_bucket(_required_env("S3_BUCKET"))
        if stage_auth_mode == "integration":
            storage_aws_role_arn = _validate_aws_role_arn(
                _required_env("SNOW_STORAGE_AWS_ROLE_ARN")
            )
        else:
            stage_aws_key_id = _required_env("SNOW_STAGE_AWS_KEY_ID").strip()
            stage_aws_secret_key = _required_env("SNOW_STAGE_AWS_SECRET_KEY").strip()
            runtime_aws_key = (os.getenv("AWS_ACCESS_KEY_ID") or "").strip()
            if runtime_aws_key and stage_aws_key_id == runtime_aws_key:
                raise ValueError(
                    "SNOW_STAGE_AWS_KEY_ID must belong to a dedicated read-only IAM user, "
                    "not the runtime AWS_ACCESS_KEY_ID (e.g. saaspg). Create a scoped read-only "
                    "IAM user for the Snowflake stage and store its keys in .env.admin only."
                )
            LOGGER.warning(
                "SNOW_STAGE_AUTH_MODE=keys active (dev fallback): skipping STORAGE INTEGRATION "
                "and using dedicated read-only IAM user credentials on RAW.%s. Delete this IAM "
                "user once STORAGE INTEGRATION is enabled.",
                stage_name,
            )

    return Settings(
        account=account,
        warehouse=warehouse,
        warehouse_size=warehouse_size,
        warehouse_auto_suspend=warehouse_auto_suspend,
        statement_timeout_seconds=statement_timeout_seconds,
        resource_monitor_name=resource_monitor_name,
        resource_monitor_credit_quota=resource_monitor_credit_quota,
        database=database,
        admin_user=admin_user,
        admin_password=admin_password,
        admin_private_key_path=admin_private_key_path,
        admin_private_key_passphrase=admin_private_key_passphrase,
        admin_role=admin_role,
        object_owner_role=object_owner_role,
        security_role=security_role,
        loader=loader,
        orchestrator=orchestrator,
        dbt=dbt,
        dbt_schemas=dbt_schemas,
        provision_roles=provision_roles,
        connect_timeout=connect_timeout,
        port=port,
        sslmode=sslmode,
        provision_s3_stage=provision_s3_stage,
        stage_auth_mode=stage_auth_mode,
        s3_bucket=s3_bucket,
        s3_source_prefix=s3_source_prefix,
        storage_integration=storage_integration,
        storage_aws_role_arn=storage_aws_role_arn,
        stage_aws_key_id=stage_aws_key_id,
        stage_aws_secret_key=stage_aws_secret_key,
        stage_name=stage_name,
        file_format_name=file_format_name,
        verify_stage_list=verify_stage_list,
    )


def _use_role(cur: SnowflakeCursor, role_name: str) -> None:
    cur.execute(f"USE ROLE {role_name}")


# ---------------------------------------------------------------------------
# Account-level provisioning: SYSADMIN objects, ACCOUNTADMIN governance, SECURITYADMIN RBAC
# ---------------------------------------------------------------------------


def ensure_warehouse_and_governance(cur: SnowflakeCursor, settings: Settings) -> None:
    """Create warehouse as SYSADMIN, attach credit-protection resource monitor as ACCOUNTADMIN."""
    wh = settings.warehouse
    rm = settings.resource_monitor_name
    owner_role = settings.object_owner_role

    _use_role(cur, owner_role)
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
                STATEMENT_TIMEOUT_IN_SECONDS = {settings.statement_timeout_seconds}
            """
        )
        LOGGER.info(
            "Created warehouse '%s' owned by %s (size=%s, auto_suspend=%ss, statement_timeout=%ss).",
            wh,
            owner_role,
            settings.warehouse_size,
            settings.warehouse_auto_suspend,
            settings.statement_timeout_seconds,
        )
    else:
        existing_owner = str(warehouses[0].get("owner", "")).upper()
        if existing_owner != owner_role:
            LOGGER.info(
                "Transferring existing warehouse '%s' ownership from %s to %s.",
                wh,
                existing_owner,
                owner_role,
            )
            _use_role(cur, settings.admin_role)
            cur.execute(f"GRANT OWNERSHIP ON WAREHOUSE {wh} TO ROLE {owner_role} COPY CURRENT GRANTS")
            _use_role(cur, owner_role)
        cur.execute(
            f"""
            ALTER WAREHOUSE {wh} SET
                AUTO_SUSPEND = {settings.warehouse_auto_suspend}
                AUTO_RESUME = TRUE
                STATEMENT_TIMEOUT_IN_SECONDS = {settings.statement_timeout_seconds}
            """
        )
        LOGGER.info(
            "Verified warehouse '%s' owned by %s (auto_suspend=%ss, statement_timeout=%ss).",
            wh,
            owner_role,
            settings.warehouse_auto_suspend,
            settings.statement_timeout_seconds,
        )

    _use_role(cur, settings.admin_role)
    cur.execute(
        f"""
        CREATE RESOURCE MONITOR IF NOT EXISTS {rm}
            WITH CREDIT_QUOTA = {settings.resource_monitor_credit_quota}
            FREQUENCY = MONTHLY
            START_TIMESTAMP = IMMEDIATELY
            TRIGGERS
                ON 80 PERCENT DO NOTIFY
                ON 100 PERCENT DO SUSPEND
                ON 110 PERCENT DO SUSPEND_IMMEDIATE
        """
    )
    cur.execute(
        f"""
        ALTER WAREHOUSE {wh} SET
            RESOURCE_MONITOR = {rm}
            STATEMENT_TIMEOUT_IN_SECONDS = {settings.statement_timeout_seconds}
        """
    )

    cur.execute(f"SHOW WAREHOUSES LIKE '{wh}'")
    wh_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == wh]
    if not wh_rows:
        raise RuntimeError(f"Warehouse '{wh}' could not be verified after provisioning.")
    attached_rm = str(wh_rows[0].get("resource_monitor", "")).upper()
    if attached_rm != rm:
        raise RuntimeError(
            f"Warehouse '{wh}' RESOURCE_MONITOR is {attached_rm!r}; expected {rm!r}."
        )

    cur.execute(f"SHOW PARAMETERS LIKE 'STATEMENT_TIMEOUT_IN_SECONDS' IN WAREHOUSE {wh}")
    param_rows = _fetch_dicts(cur)
    actual_timeout = int(param_rows[0]["value"]) if param_rows else -1
    if actual_timeout != settings.statement_timeout_seconds:
        raise RuntimeError(
            f"Warehouse '{wh}' STATEMENT_TIMEOUT_IN_SECONDS is {actual_timeout}; "
            f"expected {settings.statement_timeout_seconds}."
        )

    LOGGER.info(
        "Verified credit protection on '%s': RESOURCE_MONITOR=%s (quota=%s credits/month), "
        "STATEMENT_TIMEOUT_IN_SECONDS=%s.",
        wh,
        rm,
        settings.resource_monitor_credit_quota,
        actual_timeout,
    )

    _use_role(cur, owner_role)
    cur.execute(f"USE WAREHOUSE {wh}")


def ensure_database_exists(cur: SnowflakeCursor, settings: Settings) -> None:
    """Create or verify target database owned by SYSADMIN."""
    db = settings.database
    owner_role = settings.object_owner_role

    _use_role(cur, owner_role)
    cur.execute(f"SHOW DATABASES LIKE '{db}'")
    databases = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == db]

    if not databases:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        LOGGER.info("Created target database '%s' owned by %s.", db, owner_role)
        cur.execute(f"SHOW DATABASES LIKE '{db}'")
        databases = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == db]
        if not databases:
            raise RuntimeError(
                f"Database '{db}' could not be verified after creation by '{owner_role}'."
            )
    else:
        LOGGER.info("Verified target database '%s' exists.", db)

    db_owner = str(databases[0].get("owner", "")).upper()
    if db_owner != owner_role:
        raise RuntimeError(
            f"Database '{db}' is owned by '{db_owner}', expected '{owner_role}'. "
            "Drop/recreate or transfer ownership to SYSADMIN before rerunning."
        )
    LOGGER.info("Confirmed target database '%s' owner=%s.", db, db_owner)


def verify_role_isolation(cur: SnowflakeCursor, settings: Settings, principal: ServicePrincipal) -> None:
    """Ensure service role inherits no other roles and user holds only its own role."""
    _use_role(cur, settings.security_role)

    cur.execute(f"SHOW GRANTS TO ROLE {principal.role}")
    inherited_roles = [
        str(r["name"]).upper()
        for r in _fetch_dicts(cur)
        if str(r.get("granted_on", "")).upper() == "ROLE"
    ]
    if inherited_roles:
        raise RuntimeError(
            f"{principal.label} role '{principal.role}' must not inherit any roles; "
            f"found: {', '.join(sorted(inherited_roles))}."
        )

    cur.execute(f"SHOW GRANTS TO USER {principal.user}")
    user_roles = {str(r["role"]).upper() for r in _fetch_dicts(cur)}
    unexpected_roles = sorted(user_roles - {principal.role})
    if unexpected_roles:
        raise RuntimeError(
            f"{principal.label} user '{principal.user}' has unexpected role grants: "
            f"{', '.join(unexpected_roles)}. Only '{principal.role}' is permitted."
        )
    if principal.role not in user_roles:
        raise RuntimeError(
            f"{principal.label} user '{principal.user}' does not hold role '{principal.role}'."
        )

    LOGGER.info(
        "Verified role isolation [%s]: role '%s' inherits no roles; user '%s' holds only '%s'.",
        principal.label,
        principal.role,
        principal.user,
        principal.role,
    )

def _password_matches(settings: Settings, principal: ServicePrincipal) -> bool:
    """Return True if principal can log in with its configured password."""
    conn_kwargs: dict[str, Any] = {
        **settings._base_kwargs(),
        "user": principal.user,
        "password": principal.password,
        "role": "PUBLIC",
        "application": f"s3_snowflake_{principal.label}_auth_check",
    }
    try:
        with snowflake.connector.connect(**conn_kwargs):
            return True
    except snowflake.connector.errors.Error as exc:
        if getattr(exc, "errno", None) == 390100:
            return False
        raise


def ensure_service_principal(
    cur: SnowflakeCursor, settings: Settings, principal: ServicePrincipal
) -> None:
    """Create or verify a dedicated least-privilege role + user under SECURITYADMIN."""
    _use_role(cur, settings.security_role)

    cur.execute(f"SHOW ROLES LIKE '{principal.role}'")
    roles = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == principal.role]
    if not roles:
        if not settings.provision_roles:
            raise RuntimeError(
                f"{principal.label} role '{principal.role}' does not exist and "
                "SNOW_PROVISION_LOADER_ROLE is false."
            )
        cur.execute(f"CREATE ROLE {principal.role}")
        LOGGER.info("Created dedicated %s role '%s'.", principal.label, principal.role)
    else:
        LOGGER.info("Verified %s role '%s' exists.", principal.label, principal.role)

    cur.execute(f"GRANT ROLE {principal.role} TO ROLE {settings.object_owner_role}")

    cur.execute(f"SHOW USERS LIKE '{principal.user}'")
    users = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == principal.user]
    if not users:
        if not settings.provision_roles:
            raise RuntimeError(
                f"{principal.label} user '{principal.user}' does not exist and "
                "SNOW_PROVISION_LOADER_ROLE is false."
            )
        if principal.uses_key_pair:
            pub_key_body = principal.derive_rsa_public_key_body()
            cur.execute(
                f"""
                CREATE USER {principal.user}
                    TYPE = SERVICE
                    RSA_PUBLIC_KEY = %s
                    DEFAULT_ROLE = {principal.role}
                    DEFAULT_WAREHOUSE = {settings.warehouse}
                    DEFAULT_NAMESPACE = {settings.database}.{principal.default_schema}
                """,
                (pub_key_body,),
            )
            LOGGER.info(
                "Created dedicated %s SERVICE user '%s' with RSA key-pair auth.",
                principal.label,
                principal.user,
            )
        else:
            cur.execute(
                f"""
                CREATE USER {principal.user}
                    PASSWORD = %s
                    DEFAULT_ROLE = {principal.role}
                    DEFAULT_WAREHOUSE = {settings.warehouse}
                    DEFAULT_NAMESPACE = {settings.database}.{principal.default_schema}
                    MUST_CHANGE_PASSWORD = FALSE
                """,
                (principal.password,),
            )
            LOGGER.info(
                "Created dedicated %s user '%s' with password auth.",
                principal.label,
                principal.user,
            )
    else:
        if str(users[0].get("disabled", "")).lower() == "true":
            raise RuntimeError(
                f"Existing {principal.label} user '{principal.user}' is disabled. "
                "Enable it before provisioning."
            )
        existing_owner = str(users[0].get("owner", "")).upper()
        if existing_owner and existing_owner not in {settings.security_role, "USERADMIN"}:
            LOGGER.info(
                "Transferring existing %s user '%s' ownership from %s to %s.",
                principal.label,
                principal.user,
                existing_owner,
                settings.security_role,
            )
            _use_role(cur, settings.admin_role)
            cur.execute(
                f"GRANT OWNERSHIP ON USER {principal.user} TO ROLE {settings.security_role} COPY CURRENT GRANTS"
            )
            _use_role(cur, settings.security_role)

        cur.execute(
            f"""
            ALTER USER {principal.user} SET
                DEFAULT_ROLE = {principal.role}
                DEFAULT_WAREHOUSE = {settings.warehouse}
                DEFAULT_NAMESPACE = {settings.database}.{principal.default_schema}
                MUST_CHANGE_PASSWORD = FALSE
            """
        )

        if principal.uses_key_pair:
            pub_key_body = principal.derive_rsa_public_key_body()
            cur.execute(
                f"ALTER USER {principal.user} SET TYPE = SERVICE RSA_PUBLIC_KEY = %s",
                (pub_key_body,),
            )
            LOGGER.info(
                "Verified %s user '%s' (synced TYPE=SERVICE, RSA_PUBLIC_KEY, and defaults).",
                principal.label,
                principal.user,
            )
        elif _password_matches(settings, principal):
            LOGGER.info(
                "Verified %s user '%s' (password already matches .env; defaults synced).",
                principal.label,
                principal.user,
            )
        else:
            try:
                cur.execute(
                    f"ALTER USER {principal.user} SET PASSWORD = %s",
                    (principal.password,),
                )
            except snowflake.connector.errors.Error as exc:
                if getattr(exc, "errno", None) == 3002 or "PRIOR_USE" in str(exc):
                    raise RuntimeError(
                        f"Snowflake rejected the password for {principal.label} user '{principal.user}' "
                        f"because it was previously used (PRIOR_USE). Set a brand-new password for "
                        f"{principal.user} in .env and rerun."
                    ) from exc
                raise
            LOGGER.info(
                "Verified %s user '%s' (updated mismatched password and defaults).",
                principal.label,
                principal.user,
            )

    cur.execute(f"GRANT ROLE {principal.role} TO USER {principal.user}")
    verify_role_isolation(cur, settings, principal)


def provision_account_objects(settings: Settings) -> None:
    """Create/verify warehouse, credit protection, database, and dedicated roles & users."""
    LOGGER.info(
        "Connecting to Snowflake account '%s' as '%s' (admin=%s, owner=%s, security=%s).",
        settings.account,
        settings.admin_user,
        settings.admin_role,
        settings.object_owner_role,
        settings.security_role,
    )
    with snowflake.connector.connect(
        **settings.admin_connection_kwargs(include_database=False, include_warehouse=False)
    ) as conn:
        with conn.cursor() as cur:
            ensure_warehouse_and_governance(cur, settings)
            ensure_database_exists(cur, settings)
            for principal in (settings.loader, settings.orchestrator, settings.dbt):
                if principal is not None:
                    ensure_service_principal(cur, settings, principal)


# ---------------------------------------------------------------------------
# Database-level provisioning: schemas, tables, stage, file format
# ---------------------------------------------------------------------------


def create_schemas(cur: SnowflakeCursor, settings: Settings) -> None:
    _use_role(cur, settings.object_owner_role)
    db = settings.database
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {db}.RAW")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {db}.OPS")
    for schema_name in settings.dbt_schemas:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {db}.{schema_name}")
    LOGGER.info(
        "Created or verified schemas in %s (owner=%s): %s.",
        db,
        settings.object_owner_role,
        ", ".join(["RAW", "OPS", *settings.dbt_schemas]),
    )


def inspect_legacy_landing_table(cur: SnowflakeCursor, settings: Settings) -> None:
    """Fail safely if legacy RAW.LANDING_EVENTS exists; never drop it."""
    _use_role(cur, settings.object_owner_role)
    cur.execute(f"SHOW TABLES LIKE 'LANDING_EVENTS' IN SCHEMA {settings.database}.RAW")
    matches = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == "LANDING_EVENTS"]
    if not matches:
        LOGGER.info("Verified legacy table %s.RAW.LANDING_EVENTS is absent.", settings.database)
        return

    table_meta = matches[0]
    cur.execute(f"SELECT COUNT(*) FROM {settings.database}.RAW.LANDING_EVENTS")
    row_count = cur.fetchone()[0]
    cur.execute(f"SHOW GRANTS ON TABLE {settings.database}.RAW.LANDING_EVENTS")
    grant_summary = "; ".join(
        f"{g.get('grantee_name')}: {g.get('privilege')}"
        for g in _fetch_dicts(cur)
    ) or "no explicit grants returned"

    raise RuntimeError(
        f"Legacy {settings.database}.RAW.LANDING_EVENTS was found. Normal provisioning will not drop it or its data. "
        f"Kind={table_meta.get('kind')!r}; owner={table_meta.get('owner')!r}; "
        f"rows={row_count}; grants={grant_summary}. "
        "Remove it through a deliberate one-time migration, then rerun provisioning."
    )


def create_tables(cur: SnowflakeCursor, settings: Settings) -> None:
    _use_role(cur, settings.object_owner_role)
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
    LOGGER.info(
        "Created or verified INGESTION_AUDIT, RAW_EVENTS, INGEST_REJECTS, and RUN_LOG (owner=%s).",
        settings.object_owner_role,
    )


def ensure_storage_integration(cur: SnowflakeCursor, settings: Settings) -> dict[str, Any]:
    """Create/verify S3 STORAGE INTEGRATION as ACCOUNTADMIN and grant USAGE to SYSADMIN."""
    _use_role(cur, settings.admin_role)
    name = settings.storage_integration
    role_arn = settings.storage_aws_role_arn
    stage_url = settings.s3_stage_url
    if not role_arn:
        raise RuntimeError(
            "SNOW_STORAGE_AWS_ROLE_ARN is required when SNOW_STAGE_AUTH_MODE=integration."
        )

    cur.execute(f"SHOW STORAGE INTEGRATIONS LIKE '{name}'")
    matches = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == name]

    if not matches:
        try:
            cur.execute(
                f"""
                CREATE STORAGE INTEGRATION {name}
                    TYPE = EXTERNAL_STAGE
                    STORAGE_PROVIDER = 'S3'
                    ENABLED = TRUE
                    STORAGE_AWS_ROLE_ARN = '{role_arn}'
                    STORAGE_ALLOWED_LOCATIONS = ('{stage_url}')
                """
            )
        except snowflake.connector.Error as exc:
            raise RuntimeError(
                f"Failed to create storage integration '{name}'. Ensure SNOW_ADMIN_ROLE "
                f"({settings.admin_role}) is ACCOUNTADMIN. Underlying error: {exc}"
            ) from exc
        LOGGER.info("Created storage integration '%s' for URL '%s'.", name, stage_url)
    else:
        LOGGER.info("Verified storage integration '%s' exists.", name)

    cur.execute(f"GRANT USAGE ON INTEGRATION {name} TO ROLE {settings.object_owner_role}")

    cur.execute(f"DESC STORAGE INTEGRATION {name}")
    props = {
        str(r["property"]).upper(): str(r["property_value"]).strip()
        for r in _fetch_dicts(cur)
    }

    errors: list[str] = []
    if props.get("ENABLED", "").lower() != "true":
        errors.append(f"ENABLED={props.get('ENABLED')!r} (expected true)")
    if props.get("STORAGE_PROVIDER", "").upper() != "S3":
        errors.append(f"STORAGE_PROVIDER={props.get('STORAGE_PROVIDER')!r} (expected S3)")
    if props.get("STORAGE_AWS_ROLE_ARN") != role_arn:
        errors.append(
            f"STORAGE_AWS_ROLE_ARN={props.get('STORAGE_AWS_ROLE_ARN')!r} (expected {role_arn!r})"
        )
    allowed_raw = props.get("STORAGE_ALLOWED_LOCATIONS", "")
    allowed_locations = [loc.strip() for loc in allowed_raw.split(",") if loc.strip()]
    if stage_url not in allowed_locations:
        errors.append(
            f"STORAGE_ALLOWED_LOCATIONS={allowed_locations!r} does not include {stage_url!r}"
        )
    if errors:
        raise RuntimeError(
            f"Storage integration '{name}' does not match configuration: "
            + "; ".join(errors)
            + ". Update it explicitly with ALTER STORAGE INTEGRATION before rerunning."
        )

    trust_policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"AWS": props.get("STORAGE_AWS_IAM_USER_ARN", "")},
                "Action": "sts:AssumeRole",
                "Condition": {
                    "StringEquals": {"sts:ExternalId": props.get("STORAGE_AWS_EXTERNAL_ID", "")}
                },
            }
        ],
    }
    LOGGER.info(
        "Storage integration '%s' verified. AWS IAM Trust Policy for %s:\n%s",
        name,
        role_arn,
        json.dumps(trust_policy, indent=2),
    )
    return trust_policy


def verify_secret_redacted_in_query_history(cur: SnowflakeCursor, settings: Settings) -> None:
    """Confirm Snowflake redacted AWS_SECRET_KEY in recent session QUERY_HISTORY."""
    secret = settings.stage_aws_secret_key
    if not secret:
        return

    cur.execute(
        """
        SELECT QUERY_ID, QUERY_TEXT
        FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 20))
        """
    )
    for query_id, query_text in cur.fetchall():
        if query_text and secret in str(query_text):
            raise RuntimeError(
                f"Security failure: AWS secret key appeared unredacted in QUERY_HISTORY "
                f"(query_id={query_id}). Rotate and delete the IAM user immediately."
            )
    LOGGER.info(
        "Verified AWS_SECRET_KEY does not appear in session QUERY_HISTORY (redacted by Snowflake)."
    )


def ensure_file_format_and_stage(cur: SnowflakeCursor, settings: Settings) -> None:
    """Create and strictly verify the RAW NDJSON file format and S3 external stage as SYSADMIN."""
    _use_role(cur, settings.object_owner_role)
    db = settings.database
    fmt = settings.file_format_name
    stage = settings.stage_name
    int_name = settings.storage_integration
    stage_url = settings.s3_stage_url

    cur.execute(
        f"""
        CREATE FILE FORMAT IF NOT EXISTS {db}.RAW.{fmt}
            TYPE = JSON
            COMPRESSION = AUTO
            STRIP_OUTER_ARRAY = FALSE
            STRIP_NULL_VALUES = FALSE
            REPLACE_INVALID_CHARACTERS = FALSE
            IGNORE_UTF8_ERRORS = FALSE
            ALLOW_DUPLICATE = TRUE
            ENABLE_OCTAL = FALSE
        """
    )

    cur.execute(f"SHOW FILE FORMATS LIKE '{fmt}' IN SCHEMA {db}.RAW")
    fmt_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == fmt]
    if not fmt_rows or str(fmt_rows[0].get("type", "")).upper() != "JSON":
        raise RuntimeError(f"File format {db}.RAW.{fmt} could not be verified as TYPE=JSON.")

    cur.execute(f"DESC FILE FORMAT {db}.RAW.{fmt}")
    actual_fmt_props = {
        str(r["property"]).upper(): str(r["property_value"]).strip().upper()
        for r in _fetch_dicts(cur)
    }
    fmt_mismatches = [
        f"{k}={actual_fmt_props.get(k)!r} (expected {v!r})"
        for k, v in EXPECTED_NDJSON_FORMAT_PROPS.items()
        if actual_fmt_props.get(k) != v
    ]
    if fmt_mismatches:
        raise RuntimeError(
            f"File format {db}.RAW.{fmt} does not match fast-path JSON contract: "
            + "; ".join(fmt_mismatches)
        )
    LOGGER.info(
        "Created or verified NDJSON file format: %s.RAW.%s (owner=%s).",
        db,
        fmt,
        settings.object_owner_role,
    )

    cur.execute(f"SHOW STAGES LIKE '{stage}' IN SCHEMA {db}.RAW")
    existing_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == stage]
    existing_stage = existing_rows[0] if existing_rows else None

    if existing_stage is not None:
        existing_owner = str(existing_stage.get("owner", "")).upper()
        if existing_owner != settings.object_owner_role:
            LOGGER.info(
                "Transferring existing stage %s.RAW.%s ownership from %s to %s.",
                db,
                stage,
                existing_owner,
                settings.object_owner_role,
            )
            _use_role(cur, settings.admin_role)
            cur.execute(
                f"GRANT OWNERSHIP ON STAGE {db}.RAW.{stage} TO ROLE {settings.object_owner_role} COPY CURRENT GRANTS"
            )
            _use_role(cur, settings.object_owner_role)

    existing_int = (
        str(existing_stage.get("storage_integration") or "").strip().upper()
        if existing_stage is not None
        else ""
    )
    existing_url = (
        str(existing_stage.get("url") or "").strip()
        if existing_stage is not None
        else ""
    )

    if settings.stage_auth_mode == "integration":
        if existing_stage is not None and not existing_int:
            LOGGER.info(
                "Switching stage %s.RAW.%s from keys auth to STORAGE INTEGRATION '%s'.",
                db,
                stage,
                int_name,
            )
            cur.execute(
                f"""
                CREATE OR REPLACE STAGE {db}.RAW.{stage}
                    STORAGE_INTEGRATION = {int_name}
                    URL = '{stage_url}'
                    FILE_FORMAT = (FORMAT_NAME = '{db}.RAW.{fmt}')
                """
            )
        else:
            cur.execute(
                f"""
                CREATE STAGE IF NOT EXISTS {db}.RAW.{stage}
                    STORAGE_INTEGRATION = {int_name}
                    URL = '{stage_url}'
                    FILE_FORMAT = (FORMAT_NAME = '{db}.RAW.{fmt}')
                """
            )
    else:
        assert settings.stage_aws_key_id and settings.stage_aws_secret_key
        creds_sql = (
            f"CREDENTIALS = (AWS_KEY_ID = {_sql_literal(settings.stage_aws_key_id)} "
            f"AWS_SECRET_KEY = {_sql_literal(settings.stage_aws_secret_key)})"
        )
        if existing_stage is None or existing_int or existing_url != stage_url:
            if existing_int:
                LOGGER.info(
                    "Switching stage %s.RAW.%s from STORAGE INTEGRATION '%s' to scoped IAM user keys.",
                    db,
                    stage,
                    existing_int,
                )
            cur.execute(
                f"""
                CREATE OR REPLACE STAGE {db}.RAW.{stage}
                    URL = '{stage_url}'
                    {creds_sql}
                    FILE_FORMAT = (FORMAT_NAME = '{db}.RAW.{fmt}')
                """
            )
        else:
            cur.execute(
                f"""
                ALTER STAGE {db}.RAW.{stage} SET
                    {creds_sql}
                    FILE_FORMAT = (FORMAT_NAME = '{db}.RAW.{fmt}')
                """
            )
        verify_secret_redacted_in_query_history(cur, settings)

    cur.execute(f"SHOW STAGES LIKE '{stage}' IN SCHEMA {db}.RAW")
    stage_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == stage]
    if not stage_rows:
        raise RuntimeError(f"External stage {db}.RAW.{stage} could not be verified after creation.")

    stage_meta = stage_rows[0]
    stage_errors: list[str] = []
    if str(stage_meta.get("type", "")).upper() != "EXTERNAL":
        stage_errors.append(f"type={stage_meta.get('type')!r} (expected 'EXTERNAL')")
    if str(stage_meta.get("url", "")).strip() != stage_url:
        stage_errors.append(f"url={stage_meta.get('url')!r} (expected {stage_url!r})")

    actual_int = str(stage_meta.get("storage_integration") or "").strip().upper()
    if settings.stage_auth_mode == "integration":
        if actual_int != int_name:
            stage_errors.append(
                f"storage_integration={actual_int!r} (expected {int_name!r})"
            )
    else:
        if actual_int:
            stage_errors.append(
                f"storage_integration={actual_int!r} (expected empty in keys mode)"
            )

    cur.execute(f"DESC STAGE {db}.RAW.{stage}")
    desc_rows = _fetch_dicts(cur)
    format_name_prop = next(
        (
            str(r.get("property_value", "")).strip().strip('"').upper()
            for r in desc_rows
            if str(r.get("parent_property", "")).upper() == "STAGE_FILE_FORMAT"
            and str(r.get("property", "")).upper() == "FORMAT_NAME"
        ),
        "",
    )
    accepted_format_names = {fmt, f"RAW.{fmt}", f"{db}.RAW.{fmt}"}
    if format_name_prop not in accepted_format_names:
        stage_errors.append(
            f"STAGE_FILE_FORMAT.FORMAT_NAME={format_name_prop!r} "
            f"(expected one of {sorted(accepted_format_names)})"
        )
    if stage_errors:
        raise RuntimeError(
            f"External stage {db}.RAW.{stage} does not match configuration: " + "; ".join(stage_errors)
        )
    LOGGER.info(
        "Created or verified external stage: %s.RAW.%s -> %s (auth_mode=%s, owner=%s).",
        db,
        stage,
        stage_url,
        settings.stage_auth_mode,
        settings.object_owner_role,
    )


# ---------------------------------------------------------------------------
# Verification: columns, informational metadata constraints, SYSADMIN ownership
# ---------------------------------------------------------------------------


def verify_required_columns_and_types(cur: SnowflakeCursor, settings: Settings) -> None:
    _use_role(cur, settings.object_owner_role)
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
    """Verify declared PK/UNIQUE/FK metadata exists (not enforced by Snowflake; A4 enforces uniqueness)."""
    _use_role(cur, settings.object_owner_role)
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
        if sum(1 for cols in pks.values() if cols == expected_cols) != 1:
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
        if sum(1 for cols in uqs.values() if cols == expected_cols) != 1:
            raise RuntimeError(
                f"{schema_name}.{table_name} must declare UNIQUE {expected_cols}; found {list(uqs.values())}."
            )

    for schema_name, table_name in (("RAW", "RAW_EVENTS"), ("OPS", "INGEST_REJECTS")):
        cur.execute(f"SHOW IMPORTED KEYS IN TABLE {db}.{schema_name}.{table_name}")
        matching_fks = [
            r for r in _fetch_dicts(cur)
            if str(r.get("fk_column_name", "")).upper() == "INGESTION_AUDIT_ID"
            and str(r.get("pk_database_name", "")).upper() == db
            and str(r.get("pk_schema_name", "")).upper() == "OPS"
            and str(r.get("pk_table_name", "")).upper() == "INGESTION_AUDIT"
            and str(r.get("pk_column_name", "")).upper() == "INGESTION_AUDIT_ID"
        ]
        if len(matching_fks) != 1:
            raise RuntimeError(
                f"{schema_name}.{table_name} must declare FOREIGN KEY (INGESTION_AUDIT_ID) "
                f"REFERENCES {db}.OPS.INGESTION_AUDIT(INGESTION_AUDIT_ID)."
            )

    LOGGER.info(
        "Verified PK/UNIQUE/FK metadata constraints (informational only; A4 duplicate/distinct checks remain mandatory)."
    )


def verify_owners(cur: SnowflakeCursor, settings: Settings) -> None:
    """Confirm SYSADMIN owns warehouse/DB/schemas/tables/format/stage and ACCOUNTADMIN owns integration."""
    _use_role(cur, settings.object_owner_role)
    db = settings.database
    expected_owner = settings.object_owner_role
    mismatches: list[str] = []

    cur.execute(f"SHOW WAREHOUSES LIKE '{settings.warehouse}'")
    wh_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == settings.warehouse]
    if not wh_rows or str(wh_rows[0].get("owner", "")).upper() != expected_owner:
        mismatches.append(f"WAREHOUSE {settings.warehouse} owner={wh_rows[0].get('owner') if wh_rows else None}")

    cur.execute(f"SHOW DATABASES LIKE '{db}'")
    db_rows = [r for r in _fetch_dicts(cur) if str(r.get("name", "")).upper() == db]
    if not db_rows or str(db_rows[0].get("owner", "")).upper() != expected_owner:
        mismatches.append(f"DATABASE {db} owner={db_rows[0].get('owner') if db_rows else None}")

    expected_schemas = {"RAW", "OPS", *settings.dbt_schemas}
    cur.execute(f"SHOW SCHEMAS IN DATABASE {db}")
    schema_owners = {
        str(r["name"]).upper(): str(r["owner"]).upper()
        for r in _fetch_dicts(cur)
        if str(r["name"]).upper() in expected_schemas
    }
    for s in sorted(expected_schemas):
        if schema_owners.get(s) != expected_owner:
            mismatches.append(f"SCHEMA {db}.{s} owner={schema_owners.get(s)}")

    for schema_name in ("RAW", "OPS"):
        cur.execute(f"SHOW TABLES IN SCHEMA {db}.{schema_name}")
        table_owners = {str(r["name"]).upper(): str(r["owner"]).upper() for r in _fetch_dicts(cur)}
        for s, t in LOADER_TABLES:
            if s == schema_name and table_owners.get(t) != expected_owner:
                mismatches.append(f"TABLE {db}.{s}.{t} owner={table_owners.get(t)}")

    if settings.provision_s3_stage:
        cur.execute(f"SHOW FILE FORMATS LIKE '{settings.file_format_name}' IN SCHEMA {db}.RAW")
        fmt_rows = [
            r for r in _fetch_dicts(cur)
            if str(r.get("name", "")).upper() == settings.file_format_name
        ]
        if not fmt_rows or str(fmt_rows[0].get("owner", "")).upper() != expected_owner:
            mismatches.append(
                f"FILE FORMAT {db}.RAW.{settings.file_format_name} owner={fmt_rows[0].get('owner') if fmt_rows else None}"
            )

        cur.execute(f"SHOW STAGES LIKE '{settings.stage_name}' IN SCHEMA {db}.RAW")
        stage_rows = [
            r for r in _fetch_dicts(cur)
            if str(r.get("name", "")).upper() == settings.stage_name
        ]
        if not stage_rows or str(stage_rows[0].get("owner", "")).upper() != expected_owner:
            mismatches.append(
                f"STAGE {db}.RAW.{settings.stage_name} owner={stage_rows[0].get('owner') if stage_rows else None}"
            )

        if settings.stage_auth_mode == "integration":
            _use_role(cur, settings.admin_role)
            cur.execute(f"SHOW GRANTS ON INTEGRATION {settings.storage_integration}")
            int_owners = {
                str(r.get("grantee_name", "")).upper()
                for r in _fetch_dicts(cur)
                if str(r.get("privilege", "")).upper() == "OWNERSHIP"
            }
            if settings.admin_role not in int_owners:
                mismatches.append(
                    f"INTEGRATION {settings.storage_integration} owners={sorted(int_owners)} "
                    f"(expected {settings.admin_role})"
                )

    if mismatches:
        raise RuntimeError(
            f"Ownership verification failed (expected {expected_owner} for data/compute objects): "
            + "; ".join(mismatches)
        )
    LOGGER.info(
        "Verified object ownership: %s owns warehouse/DB/schemas/tables/format/stage%s.",
        expected_owner,
        f"; {settings.admin_role} owns integration"
        if settings.provision_s3_stage and settings.stage_auth_mode == "integration"
        else "",
    )


# ---------------------------------------------------------------------------
# Diff-based Grants & Verification (zero privilege-drop window)
# ---------------------------------------------------------------------------


def _revoke_grant_tuple(
    cur: SnowflakeCursor, role: str, obj_type: str, obj_name: str, privilege: str
) -> None:
    if obj_type == "ROLE":
        cur.execute(f"REVOKE ROLE {obj_name} FROM ROLE {role}")
        return
    sql_type = REVOKE_OBJECT_TYPE_SQL.get(obj_type)
    if sql_type is None:
        raise RuntimeError(
            f"Cannot automatically revoke unexpected grant ({obj_type}, {obj_name}, {privilege}) "
            f"from role '{role}'. Revoke it manually."
        )
    cur.execute(f"REVOKE {privilege} ON {sql_type} {obj_name} FROM ROLE {role}")


def _reconcile_exact_grants(
    cur: SnowflakeCursor,
    settings: Settings,
    role: str,
    expected_grants: set[tuple[str, str, str]],
    label: str,
) -> None:
    """Grant missing privileges FIRST, then revoke only unexpected extras (no privilege gap)."""
    _use_role(cur, settings.security_role)

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    current_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}

    to_add = sorted(expected_grants - current_grants)
    for obj_type, obj_name, priv in to_add:
        sql_type = REVOKE_OBJECT_TYPE_SQL[obj_type]
        cur.execute(f"GRANT {priv} ON {sql_type} {obj_name} TO ROLE {role}")

    to_remove = sorted(current_grants - expected_grants)
    for obj_type, obj_name, priv in to_remove:
        _revoke_grant_tuple(cur, role, obj_type, obj_name, priv)

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    final_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}

    missing = sorted(expected_grants - final_grants)
    prohibited = sorted(final_grants - expected_grants)
    if missing or prohibited:
        details: list[str] = []
        if missing:
            details.append("missing: " + "; ".join(f"{o} {n} {p}" for o, n, p in missing))
        if prohibited:
            details.append("prohibited: " + "; ".join(f"{o} {n} {p}" for o, n, p in prohibited))
        raise RuntimeError(f"{label} permission verification failed: " + " | ".join(details))

    LOGGER.info(
        "Reconciled & verified exact grants for %s role '%s' (added=%d, revoked=%d, total=%d).",
        label,
        role,
        len(to_add),
        len(to_remove),
        len(final_grants),
    )


def reconcile_loader_permissions(cur: SnowflakeCursor, settings: Settings) -> None:
    db = settings.database
    expected: set[tuple[str, str, str]] = {
        ("WAREHOUSE", settings.warehouse, "USAGE"),
        ("WAREHOUSE", settings.warehouse, "OPERATE"),
        ("DATABASE", db, "USAGE"),
        ("SCHEMA", f"{db}.RAW", "USAGE"),
        ("SCHEMA", f"{db}.OPS", "USAGE"),
    }
    for (schema_name, table_name), privileges in LOADER_TABLES.items():
        for priv in privileges:
            expected.add(("TABLE", f"{db}.{schema_name}.{table_name}", priv))
    if settings.provision_s3_stage:
        expected.add(("FILE_FORMAT", f"{db}.RAW.{settings.file_format_name}", "USAGE"))
        expected.add(("STAGE", f"{db}.RAW.{settings.stage_name}", "USAGE"))

    _reconcile_exact_grants(cur, settings, settings.loader.role, expected, "loader")


def reconcile_orchestrator_permissions(cur: SnowflakeCursor, settings: Settings) -> None:
    if settings.orchestrator is None:
        return
    _use_role(cur, settings.security_role)
    db = settings.database
    role = settings.orchestrator.role

    expected_exact: set[tuple[str, str, str]] = {
        ("WAREHOUSE", settings.warehouse, "USAGE"),
        ("WAREHOUSE", settings.warehouse, "OPERATE"),
        ("DATABASE", db, "USAGE"),
        ("SCHEMA", f"{db}.RAW", "USAGE"),
        ("SCHEMA", f"{db}.OPS", "USAGE"),
    }
    for (schema_name, table_name), privileges in ORCHESTRATOR_TABLES.items():
        for priv in privileges:
            expected_exact.add(("TABLE", f"{db}.{schema_name}.{table_name}", priv))

    read_schemas = tuple(s for s in ORCHESTRATOR_READ_SCHEMAS if s in settings.dbt_schemas)
    for schema_name in read_schemas:
        expected_exact.add(("SCHEMA", f"{db}.{schema_name}", "USAGE"))

    # 1. Grant required privileges FIRST (no privilege-drop window)
    for obj_type, obj_name, priv in sorted(expected_exact):
        sql_type = REVOKE_OBJECT_TYPE_SQL[obj_type]
        cur.execute(f"GRANT {priv} ON {sql_type} {obj_name} TO ROLE {role}")

    for schema_name in read_schemas:
        schema_fqn = f"{db}.{schema_name}"
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON ALL VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON FUTURE TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON FUTURE VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")

    # 2. Revoke anything outside expected_exact or read-only SELECT on read_schemas
    read_prefixes = tuple(f"{db}.{s}." for s in read_schemas)

    def _is_allowed(grant: tuple[str, str, str]) -> bool:
        if grant in expected_exact:
            return True
        obj_type, obj_name, priv = grant
        return (
            obj_type in {"TABLE", "VIEW"}
            and priv == "SELECT"
            and obj_name.startswith(read_prefixes)
        )

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    current_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}
    to_remove = sorted(g for g in current_grants if not _is_allowed(g))
    for obj_type, obj_name, priv in to_remove:
        _revoke_grant_tuple(cur, role, obj_type, obj_name, priv)

    # 3. Verify final state
    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    final_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}
    missing = sorted(expected_exact - final_grants)
    prohibited = sorted(g for g in final_grants if not _is_allowed(g))
    if missing or prohibited:
        details: list[str] = []
        if missing:
            details.append("missing: " + "; ".join(f"{o} {n} {p}" for o, n, p in missing))
        if prohibited:
            details.append("prohibited: " + "; ".join(f"{o} {n} {p}" for o, n, p in prohibited))
        raise RuntimeError("orchestrator permission verification failed: " + " | ".join(details))

    LOGGER.info(
        "Reconciled & verified grants for orchestrator role '%s' "
        "(read schemas: %s; revoked=%d, total=%d).",
        role,
        ", ".join(read_schemas) or "none",
        len(to_remove),
        len(final_grants),
    )


def reconcile_dbt_permissions(cur: SnowflakeCursor, settings: Settings) -> None:
    """Apply additive dbt grants (including FUTURE grants via SECURITYADMIN) and enforce RAW/OPS read-only."""
    if settings.dbt is None:
        return
    _use_role(cur, settings.security_role)
    db = settings.database
    role = settings.dbt.role
    wh = settings.warehouse

    cur.execute(f"GRANT USAGE, OPERATE ON WAREHOUSE {wh} TO ROLE {role}")
    cur.execute(f"GRANT USAGE, CREATE SCHEMA ON DATABASE {db} TO ROLE {role}")

    for schema_name in ("RAW", "OPS"):
        schema_fqn = f"{db}.{schema_name}"
        cur.execute(f"GRANT USAGE ON SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON ALL VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON FUTURE TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON FUTURE VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")

    schema_privs_sql = ", ".join(DBT_SCHEMA_PRIVILEGES)
    table_privs_sql = ", ".join(DBT_TABLE_WRITE_PRIVILEGES)
    for schema_name in settings.dbt_schemas:
        schema_fqn = f"{db}.{schema_name}"
        cur.execute(f"GRANT {schema_privs_sql} ON SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT {table_privs_sql} ON ALL TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON ALL VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT {table_privs_sql} ON FUTURE TABLES IN SCHEMA {schema_fqn} TO ROLE {role}")
        cur.execute(f"GRANT SELECT ON FUTURE VIEWS IN SCHEMA {schema_fqn} TO ROLE {role}")

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    actual_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}
    for obj_type, obj_name, priv in sorted(actual_grants):
        if obj_type == "INTEGRATION":
            _revoke_grant_tuple(cur, role, obj_type, obj_name, priv)
        elif obj_type == "SCHEMA" and obj_name in {f"{db}.RAW", f"{db}.OPS"} and priv != "USAGE":
            _revoke_grant_tuple(cur, role, obj_type, obj_name, priv)
        elif obj_type == "TABLE" and (
            obj_name.startswith(f"{db}.RAW.") or obj_name.startswith(f"{db}.OPS.")
        ) and priv != "SELECT":
            _revoke_grant_tuple(cur, role, obj_type, obj_name, priv)

    required_grants: set[tuple[str, str, str]] = {
        ("WAREHOUSE", wh, "USAGE"),
        ("WAREHOUSE", wh, "OPERATE"),
        ("DATABASE", db, "USAGE"),
        ("DATABASE", db, "CREATE SCHEMA"),
        ("SCHEMA", f"{db}.RAW", "USAGE"),
        ("SCHEMA", f"{db}.OPS", "USAGE"),
        ("TABLE", f"{db}.RAW.RAW_EVENTS", "SELECT"),
        ("TABLE", f"{db}.OPS.INGESTION_AUDIT", "SELECT"),
        ("TABLE", f"{db}.OPS.INGEST_REJECTS", "SELECT"),
        ("TABLE", f"{db}.OPS.RUN_LOG", "SELECT"),
    }
    for schema_name in settings.dbt_schemas:
        for priv in DBT_SCHEMA_PRIVILEGES:
            required_grants.add(("SCHEMA", f"{db}.{schema_name}", priv))

    cur.execute(f"SHOW GRANTS TO ROLE {role}")
    final_grants = {_normalize_grant_tuple(r) for r in _fetch_dicts(cur)}
    missing = sorted(required_grants - final_grants)
    if missing:
        raise RuntimeError(
            "dbt permission verification failed — missing: "
            + "; ".join(f"{o} {n} {p}" for o, n, p in missing)
        )

    LOGGER.info(
        "Reconciled & verified dbt grants for role '%s' (schemas: %s; RAW/OPS read-only).",
        role,
        ", ".join(settings.dbt_schemas),
    )


def provision_target_database(settings: Settings) -> None:
    LOGGER.info("Connecting to target database '%s'.", settings.database)
    with snowflake.connector.connect(
        **settings.admin_connection_kwargs(include_database=True, include_warehouse=True)
    ) as conn:
        with conn.cursor() as cur:
            create_schemas(cur, settings)
            inspect_legacy_landing_table(cur, settings)
            create_tables(cur, settings)
            if settings.provision_s3_stage:
                if settings.stage_auth_mode == "integration":
                    ensure_storage_integration(cur, settings)
                ensure_file_format_and_stage(cur, settings)
            verify_required_columns_and_types(cur, settings)
            verify_metadata_constraints(cur, settings)
            verify_owners(cur, settings)

            reconcile_loader_permissions(cur, settings)
            reconcile_orchestrator_permissions(cur, settings)
            reconcile_dbt_permissions(cur, settings)

            for principal in (settings.loader, settings.orchestrator, settings.dbt):
                if principal is not None:
                    verify_role_isolation(cur, settings, principal)


# ---------------------------------------------------------------------------
# Live rollback-only probes for every dedicated service persona
# ---------------------------------------------------------------------------


def verify_loader_capabilities(settings: Settings) -> None:
    """Exercise loader stage visibility, live S3 LIST, and DML paths in a rollback-only tx."""
    probe_id = uuid.uuid4().hex
    source_bucket = "__infrastructure_permission_probe__"
    source_object_key = f"probe/{probe_id}.ndjson"
    batch_id = f"infra_probe_{probe_id}"
    source_sha256 = "0" * 64
    dag_id = "__infrastructure_permission_probe__"

    LOGGER.info("Running live rollback-only probe as loader '%s'.", settings.loader.user)
    conn: SnowflakeConnection | None = None
    try:
        conn = snowflake.connector.connect(
            **settings.principal_connection_kwargs(settings.loader, autocommit=False)
        )
        with conn.cursor() as cur:
            if settings.provision_s3_stage:
                cur.execute(f"SHOW FILE FORMATS LIKE '{settings.file_format_name}' IN SCHEMA RAW")
                if not any(
                    str(r.get("name", "")).upper() == settings.file_format_name
                    for r in _fetch_dicts(cur)
                ):
                    raise RuntimeError(
                        f"Loader role cannot see file format RAW.{settings.file_format_name}."
                    )

                cur.execute(f"SHOW STAGES LIKE '{settings.stage_name}' IN SCHEMA RAW")
                if not any(
                    str(r.get("name", "")).upper() == settings.stage_name
                    for r in _fetch_dicts(cur)
                ):
                    raise RuntimeError(
                        f"Loader role cannot see external stage RAW.{settings.stage_name}."
                    )

                if settings.verify_stage_list:
                    try:
                        cur.execute(f"LIST @RAW.{settings.stage_name}")
                        listed_rows = cur.fetchall()
                    except snowflake.connector.Error as exc:
                        if settings.stage_auth_mode == "integration":
                            hint = (
                                f"Apply the AWS IAM Trust Policy JSON logged above to "
                                f"{settings.storage_aws_role_arn}, wait ~15s for IAM propagation, and rerun."
                            )
                        else:
                            hint = (
                                "Verify SNOW_STAGE_AWS_KEY_ID / SNOW_STAGE_AWS_SECRET_KEY in .env.admin "
                                "and the read-only IAM user's S3 ListBucket/GetObject policy."
                            )
                        raise RuntimeError(
                            f"Live LIST @RAW.{settings.stage_name} failed as '{settings.loader.role}' "
                            f"(auth_mode={settings.stage_auth_mode}): {exc}. {hint}"
                        ) from exc
                    LOGGER.info(
                        "LIVE STAGE LIST PASSED: LIST @RAW.%s as '%s' (auth_mode=%s) returned %d object(s).",
                        settings.stage_name,
                        settings.loader.role,
                        settings.stage_auth_mode,
                        len(listed_rows),
                    )
                else:
                    LOGGER.warning(
                        "SNOW_VERIFY_STAGE_LIST=false: skipped live LIST @RAW.%s.",
                        settings.stage_name,
                    )

            cur.execute("BEGIN")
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
            if cur.fetchone() != (1, 1):
                raise RuntimeError("Loader probe read-back counts did not equal (1, 1).")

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
                "INSERT INTO OPS.RUN_LOG (DAG_ID, DAG_RUN_ID, BATCH_ID) VALUES (%s, %s, %s)",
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
            f"Loader probe failed for user '{settings.loader.user}' / role '{settings.loader.role}': {exc}"
        ) from exc
    finally:
        if conn is not None:
            conn.close()

    LOGGER.info("Verified loader probe succeeded and rolled back cleanly.")


def verify_orchestrator_capabilities(settings: Settings) -> None:
    """Exercise Airflow orchestrator RUN_LOG writes and audit/Bronze/read-schema reads."""
    if settings.orchestrator is None:
        return

    probe_id = uuid.uuid4().hex
    dag_id = "__orchestrator_permission_probe__"
    batch_id = f"orch_probe_{probe_id}"

    LOGGER.info("Running live rollback-only probe as orchestrator '%s'.", settings.orchestrator.user)
    conn: SnowflakeConnection | None = None
    try:
        conn = snowflake.connector.connect(
            **settings.principal_connection_kwargs(settings.orchestrator, autocommit=False)
        )
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            cur.execute(
                "INSERT INTO OPS.RUN_LOG (DAG_ID, DAG_RUN_ID, BATCH_ID, STATUS) VALUES (%s, %s, %s, 'STARTED')",
                (dag_id, probe_id, batch_id),
            )
            cur.execute(
                """
                UPDATE OPS.RUN_LOG
                SET STATUS = 'SUCCEEDED',
                    ENDED_AT = CURRENT_TIMESTAMP(),
                    RECONCILIATION_PASSED = TRUE,
                    UPDATED_AT = CURRENT_TIMESTAMP()
                WHERE DAG_ID = %s AND DAG_RUN_ID = %s
                """,
                (dag_id, probe_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Orchestrator probe could not update OPS.RUN_LOG.")

            cur.execute("SELECT COUNT(*) FROM OPS.INGESTION_AUDIT")
            cur.execute("SELECT COUNT(*) FROM OPS.INGEST_REJECTS")
            cur.execute("SELECT COUNT(*) FROM RAW.RAW_EVENTS")
            conn.rollback()

            for read_schema in ORCHESTRATOR_READ_SCHEMAS:
                if read_schema in settings.dbt_schemas:
                    cur.execute(f"SHOW TABLES IN SCHEMA {settings.database}.{read_schema}")
                    cur.execute(f"SHOW VIEWS IN SCHEMA {settings.database}.{read_schema}")
    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        raise RuntimeError(
            f"Orchestrator probe failed for user '{settings.orchestrator.user}' / "
            f"role '{settings.orchestrator.role}': {exc}"
        ) from exc
    finally:
        if conn is not None:
            conn.close()

    LOGGER.info("Verified orchestrator probe succeeded and rolled back cleanly.")


def verify_dbt_capabilities(settings: Settings) -> None:
    """Exercise dbt read access on RAW/OPS and temporary table creation in target schemas."""
    if settings.dbt is None:
        return

    LOGGER.info("Running live read + temp-table probe as dbt '%s'.", settings.dbt.user)
    conn: SnowflakeConnection | None = None
    try:
        conn = snowflake.connector.connect(
            **settings.principal_connection_kwargs(settings.dbt, autocommit=True)
        )
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM RAW.RAW_EVENTS")
            cur.execute("SELECT COUNT(*) FROM OPS.INGESTION_AUDIT")
            for target_schema in settings.dbt_schemas:
                temp_name = f"__DBT_INFRA_PROBE_{uuid.uuid4().hex[:12].upper()}"
                cur.execute(
                    f"CREATE TEMPORARY TABLE {settings.database}.{target_schema}.{temp_name} (ID NUMBER)"
                )
                cur.execute(f"DROP TABLE {settings.database}.{target_schema}.{temp_name}")
    except Exception as exc:
        raise RuntimeError(
            f"dbt probe failed for user '{settings.dbt.user}' / role '{settings.dbt.role}': {exc}"
        ) from exc
    finally:
        if conn is not None:
            conn.close()

    LOGGER.info("Verified dbt probe succeeded cleanly across schemas: %s.", ", ".join(settings.dbt_schemas))


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    logging.getLogger("snowflake.connector").setLevel(logging.WARNING)
    try:
        settings = load_settings()
        LOGGER.info("Starting greenfield Native Snowflake infrastructure provisioning.")
        LOGGER.info("Project root: %s", PROJECT_ROOT)

        provision_account_objects(settings)
        provision_target_database(settings)

        verify_loader_capabilities(settings)
        verify_orchestrator_capabilities(settings)
        verify_dbt_capabilities(settings)

        LOGGER.info("Snowflake infrastructure provisioning and all probes succeeded.")
        LOGGER.info(
            "Database: %s | Warehouse: %s (owner=%s, RM=%s/%s credits, timeout=%ss)",
            settings.database,
            settings.warehouse,
            settings.object_owner_role,
            settings.resource_monitor_name,
            settings.resource_monitor_credit_quota,
            settings.statement_timeout_seconds,
        )
        LOGGER.info(
            "Schemas: RAW, OPS%s",
            f", {', '.join(settings.dbt_schemas)}" if settings.dbt_schemas else "",
        )
        if settings.provision_s3_stage:
            LOGGER.info(
                "External stage: RAW.%s -> %s | File format: RAW.%s | Auth mode: %s%s",
                settings.stage_name,
                settings.s3_stage_url,
                settings.file_format_name,
                settings.stage_auth_mode,
                f" ({settings.storage_integration})"
                if settings.stage_auth_mode == "integration"
                else " (dev read-only IAM user)",
            )
        return 0
    except (ValueError, RuntimeError, snowflake.connector.Error) as exc:
        LOGGER.error("Infrastructure provisioning failed: %s", exc)
        return 1
    except Exception:
        LOGGER.exception("Unexpected infrastructure provisioning error.")
        return 1


if __name__ == "__main__":
    sys.exit(main())