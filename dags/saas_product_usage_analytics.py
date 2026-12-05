"""Airflow orchestration for the SaaS Product Analytics ingestion pipeline.

Implemented stages in this version:
    A0 -> A1 -> A2 -> A2.1 -> A3 -> A4

A4 independently reconciles producer-to-storage completeness and global
Bronze-to-dbt batch integrity before marking the current RUN_LOG successful.

The DAG orchestrates the existing ingestion script. It does not reimplement
S3 manifest parsing, file validation, Snowflake ingestion or audit logic.
"""

from __future__ import annotations

import json
import logging
import os
import re
import signal
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import snowflake.connector
from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import Param
from snowflake.connector import errors as sf_errors


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# DAG-level configuration
# ---------------------------------------------------------------------------

DAG_ID = "saas_product_usage_analytics_ingestion"

# This value must be available to the DAG processor at parse time. It is the
# outer Airflow task timeout; INGESTION_TIMEOUT_SECONDS is read only by A2 at
# task execution time from the worker environment.
_A2_OUTER_TIMEOUT_TEXT = os.environ.get(
    "AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS", ""
).strip()
try:
    A2_EXECUTION_TIMEOUT_SECONDS = int(_A2_OUTER_TIMEOUT_TEXT)
except (TypeError, ValueError) as exc:
    raise ValueError(
        "AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS must be configured as a positive "
        "integer in the Airflow DAG-processor environment."
    ) from exc

if A2_EXECUTION_TIMEOUT_SECONDS <= 0:
    raise ValueError("AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS must be positive.")


def _positive_timeout_from_env(name: str) -> int:
    raw = os.environ.get(name, "").strip()
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be configured as a positive integer.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be positive.")
    return value


# DBT_TASK_TIMEOUT_SECONDS is the outer Airflow task deadline. The subprocess
# deadline is deliberately shorter so Python can log diagnostics and clean up.
DBT_TASK_TIMEOUT_SECONDS = _positive_timeout_from_env("DBT_TASK_TIMEOUT_SECONDS")
DBT_SUBPROCESS_TIMEOUT_SECONDS = _positive_timeout_from_env(
    "DBT_SUBPROCESS_TIMEOUT_SECONDS"
)
if DBT_SUBPROCESS_TIMEOUT_SECONDS >= DBT_TASK_TIMEOUT_SECONDS:
    raise ValueError(
        "DBT_SUBPROCESS_TIMEOUT_SECONDS must be shorter than DBT_TASK_TIMEOUT_SECONDS."
    )


# Batch/replay identifiers become part of the S3 object key and DAG run ID.
# Keep them single-segment identifiers; do not accept path separators or spaces.
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


# ---------------------------------------------------------------------------
# Snowflake connection used by A0, A2.1, A4, and the DAG failure callback
# ---------------------------------------------------------------------------


def _resolve_snowflake_auth() -> tuple[str, str, str]:
    """Resolve a consistent (user, password, role) credential tuple."""
    orch_user = os.environ.get("SNOW_ORCHESTRATOR_USER", "").strip()
    orch_password = os.environ.get("SNOW_ORCHESTRATOR_PASSWORD", "")
    orch_role = os.environ.get("SNOW_ORCHESTRATOR_ROLE", "").strip()
    if any((orch_user, orch_password, orch_role)):
        if not (orch_user and orch_password and orch_role):
            raise AirflowFailException(
                "When configuring SNOW_ORCHESTRATOR_*, set "
                "SNOW_ORCHESTRATOR_USER, SNOW_ORCHESTRATOR_PASSWORD, and SNOW_ORCHESTRATOR_ROLE together."
            )
        return orch_user, orch_password, orch_role

    loader_user = os.environ.get("SNOW_LOADER_USER", "").strip()
    loader_password = os.environ.get("SNOW_LOADER_PASSWORD", "")
    loader_role = os.environ.get("SNOW_LOADER_ROLE", "").strip()
    if loader_user and loader_password and loader_role:
        return loader_user, loader_password, loader_role

    admin_user = os.environ.get("SNOW_USER", "").strip()
    admin_password = os.environ.get("SNOW_PASSWORD", "")
    admin_role = os.environ.get("SNOW_ROLE", "").strip()
    return admin_user, admin_password, admin_role


def _snowflake_connection() -> snowflake.connector.SnowflakeConnection:
    """Connect using the dedicated RUN_LOG / orchestration Snowflake credentials."""
    account = os.environ.get("SNOW_ACCOUNT", "").strip()
    database = os.environ.get("SNOW_DATABASE", "").strip()
    warehouse = os.environ.get("SNOW_WAREHOUSE", "").strip()
    user, password, role = _resolve_snowflake_auth()

    missing = [
        name
        for name, value in (
            ("SNOW_ACCOUNT", account),
            ("SNOW_DATABASE", database),
            ("SNOW_WAREHOUSE", warehouse),
            ("Snowflake user", user),
            ("Snowflake password", password),
            ("Snowflake role", role),
        )
        if not value
    ]
    if missing:
        raise AirflowFailException(
            "Missing required Airflow Snowflake RUN_LOG setting(s): "
            + ", ".join(missing)
        )

    return snowflake.connector.connect(
        account=account,
        user=user,
        password=password,
        role=role,
        warehouse=warehouse,
        database=database,
        login_timeout=15,
        network_timeout=60,
        autocommit=False,
    )


@contextmanager
def _snowflake_transaction(
    conn: snowflake.connector.SnowflakeConnection,
) -> Iterator[snowflake.connector.cursor.SnowflakeCursor]:
    """Explicit Snowflake transaction block with automatic commit/rollback."""
    cur = conn.cursor()
    try:
        cur.execute("BEGIN")
        yield cur
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            logger.exception("Snowflake transaction rollback failed.")
        raise
    finally:
        cur.close()


def _in_placeholders(values: list[Any]) -> str:
    return ", ".join(["%s"] * len(values))


# ---------------------------------------------------------------------------
# Shared DAG-run identity validation (A0 and repeated at A2 task boundary)
# ---------------------------------------------------------------------------


def validate_dag_run_configuration(context: dict[str, Any]) -> dict[str, str]:
    """
    Resolve and validate batch identity.

    Normal manual UI runs use Airflow-generated manual__ run IDs.
    Controlled replays retain explicit replay identity validation.
    The manifest bucket is always resolved from trusted deployment config.
    """

    dag_run = context.get("dag_run")
    conf = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
    params = context.get("params") or {}
    run_id = getattr(dag_run, "run_id", None) if dag_run else None

    # Read the batch ID from the Airflow Trigger UI Params.
    # Retain dag_run.conf fallback for existing CLI/API integrations.
    batch_id = params.get("batch_id")

    if batch_id is None:
        batch_id = conf.get("batch_id")

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise AirflowFailException(
            "Missing or invalid 'batch_id'. Enter a batch ID when triggering the DAG."
        )

    batch_id = batch_id.strip()

    if not _IDENTIFIER_PATTERN.fullmatch(batch_id):
        raise AirflowFailException(
            "batch_id must be a single path-safe identifier containing only "
            "letters, digits, period, underscore or hyphen."
        )

    # Resolve the trusted deployment bucket.
    allowed_bucket = os.environ.get(
        "AIRFLOW_ALLOWED_MANIFEST_BUCKET", ""
    ).strip()

    if not allowed_bucket:
        raise AirflowFailException(
            "AIRFLOW_ALLOWED_MANIFEST_BUCKET is not configured."
        )

    # Derive manifest identity instead of requiring three UI inputs.
    manifest_bucket = allowed_bucket
    manifest_key = f"manifests/{batch_id}.json"

    # Preserve backward compatibility, but never trust user-supplied overrides.
    if (
        "manifest_bucket" in conf
        and conf["manifest_bucket"] != manifest_bucket
    ):
        raise AirflowFailException(
            f"manifest_bucket {conf['manifest_bucket']!r} does not match "
            f"trusted deployment bucket {manifest_bucket!r}."
        )

    if (
        "manifest_key" in conf
        and conf["manifest_key"] != manifest_key
    ):
        raise AirflowFailException(
            f"manifest_key {conf['manifest_key']!r} does not match "
            f"required manifest key {manifest_key!r}."
        )

    if not isinstance(run_id, str) or not run_id:
        raise AirflowFailException("Airflow DAG run ID is missing.")

    normal_run_id = f"batch__{batch_id}"

    has_replay_metadata = (
        "replay_id" in conf or "replay_reason" in conf
    )

    if run_id == normal_run_id:
        # Existing normal execution convention.
        if has_replay_metadata:
            raise AirflowFailException(
                "Normal DAG runs must not contain replay_id or replay_reason."
            )

    elif run_id.startswith("manual__"):
        # Normal manual trigger through Airflow UI.
        # Airflow generates this run ID automatically.
        if has_replay_metadata:
            raise AirflowFailException(
                "Normal manual runs must not contain replay_id or replay_reason."
            )

    else:
        # Preserve controlled replay requirements.
        replay_id = conf.get("replay_id")
        replay_reason = conf.get("replay_reason")

        if not isinstance(replay_id, str) or not replay_id.strip():
            raise AirflowFailException(
                "Non-normal DAG run IDs require a non-empty replay_id."
            )

        if not _IDENTIFIER_PATTERN.fullmatch(replay_id):
            raise AirflowFailException(
                "replay_id must be a single path-safe identifier."
            )

        if not isinstance(replay_reason, str) or not replay_reason.strip():
            raise AirflowFailException(
                "Controlled replay requires a non-empty replay_reason."
            )

        expected_replay_run_id = (
            f"batch__{batch_id}__replay__{replay_id}"
        )

        if run_id != expected_replay_run_id:
            raise AirflowFailException(
                f"DAG run ID {run_id!r} does not match the configured "
                f"replay identity {expected_replay_run_id!r}."
            )

    return {
        "batch_id": batch_id,
        "manifest_bucket": manifest_bucket,
        "manifest_key": manifest_key,
        "dag_run_id": run_id,
    }


# ---------------------------------------------------------------------------
# A0 — Idempotent RUN_LOG execution gate
# ---------------------------------------------------------------------------


def execution_gate(**context: Any) -> bool:
    """Create/read RUN_LOG and permit only STARTED executions to continue."""
    identity = validate_dag_run_configuration(context)
    dag_id = context["dag"].dag_id
    dag_run_id = identity["dag_run_id"]
    supplied_batch_id = identity["batch_id"]

    try:
        conn = _snowflake_connection()
    except AirflowFailException:
        raise
    except sf_errors.Error as exc:
        logger.exception("A0 could not connect to Snowflake RUN_LOG.")
        raise AirflowException("A0 Snowflake connection failed.") from exc

    try:
        with _snowflake_transaction(conn) as cur:
            cur.execute(
                """
                MERGE INTO ops.run_log AS target
                USING (
                    SELECT %s AS dag_id, %s AS dag_run_id, %s AS batch_id
                ) AS src
                ON target.dag_id = src.dag_id
                   AND target.dag_run_id = src.dag_run_id
                WHEN NOT MATCHED THEN
                    INSERT (
                        dag_id,
                        dag_run_id,
                        batch_id,
                        status,
                        started_at
                    )
                    VALUES (
                        src.dag_id,
                        src.dag_run_id,
                        src.batch_id,
                        'STARTED',
                        CURRENT_TIMESTAMP()
                    )
                """,
                (dag_id, dag_run_id, supplied_batch_id),
            )

            cur.execute(
                """
                SELECT dag_id, dag_run_id, status, batch_id
                FROM ops.run_log
                WHERE dag_id = %s
                  AND dag_run_id = %s
                """,
                (dag_id, dag_run_id),
            )
            rows = cur.fetchall()

        if not rows:
            raise AirflowFailException(
                "A0 could not find the RUN_LOG record after merge/read."
            )
        if len(rows) > 1:
            raise AirflowFailException(
                f"A0 found {len(rows)} duplicate RUN_LOG records for "
                f"({dag_id!r}, {dag_run_id!r})."
            )

        persisted_dag_id, persisted_run_id, status, persisted_batch_id = rows[0]
        if persisted_dag_id != dag_id or persisted_run_id != dag_run_id:
            raise AirflowFailException(
                "A0 retrieved a RUN_LOG record with a mismatched execution identity."
            )
        if persisted_batch_id is not None and persisted_batch_id != supplied_batch_id:
            raise AirflowFailException(
                f"Persisted RUN_LOG batch_id {persisted_batch_id!r} does not "
                f"match dag_run.conf batch_id {supplied_batch_id!r}."
            )

        if status == "STARTED":
            logger.info(
                "A0 execution gate passed: dag_id=%s dag_run_id=%s batch_id=%s",
                dag_id,
                dag_run_id,
                supplied_batch_id,
            )
            return True

        if status == "SUCCEEDED":
            logger.info(
                "A0 found an already SUCCEEDED execution; downstream tasks will be skipped: %s",
                dag_run_id,
            )
            return False

        if status == "FAILED":
            raise AirflowFailException(
                "This DAG execution is already FAILED. Recovery requires a new, "
                "separately authorized replay DAG run."
            )

        raise AirflowFailException(
            f"Unsupported RUN_LOG status {status!r} for {dag_run_id!r}."
        )
    except (AirflowException, AirflowFailException):
        raise
    except sf_errors.Error as exc:
        logger.exception("A0 Snowflake RUN_LOG database operation failed.")
        raise AirflowException("A0 Snowflake RUN_LOG database operation failed.") from exc
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# DAG-level terminal failure callback
# ---------------------------------------------------------------------------


def mark_run_log_failed(context: dict[str, Any]) -> None:
    """Best-effort FAILED update; never overwrite a terminal RUN_LOG status."""
    dag = context.get("dag")
    dag_run = context.get("dag_run")
    if dag_run is None:
        logger.error("Failure callback has no DAG-run identity; RUN_LOG unchanged.")
        return

    dag_id = getattr(dag, "dag_id", None) or getattr(dag_run, "dag_id", None) or DAG_ID
    dag_run_id = dag_run.run_id
    params = context.get("params") or {}
    conf = getattr(dag_run, "conf", None) or {}
    raw_batch_id = params.get("batch_id") or conf.get("batch_id")
    batch_id = (
        raw_batch_id.strip()
        if isinstance(raw_batch_id, str) and raw_batch_id.strip()
        else None
    )
    exception = context.get("exception")
    error_message = str(exception) if exception else "DAG execution failed."
    error_message = error_message.replace("\x00", r"\u0000")[:4000]

    conn: snowflake.connector.SnowflakeConnection | None = None
    try:
        conn = _snowflake_connection()
        with _snowflake_transaction(conn) as cur:
            cur.execute(
                """
                UPDATE ops.run_log
                SET batch_id = COALESCE(batch_id, %s),
                    status = 'FAILED',
                    ended_at = CURRENT_TIMESTAMP(),
                    reconciliation_passed = FALSE,
                    error_message = %s,
                    updated_at = CURRENT_TIMESTAMP()
                WHERE dag_id = %s
                  AND dag_run_id = %s
                  AND status = 'STARTED'
                """,
                (batch_id, error_message, dag_id, dag_run_id),
            )
            updated = cur.rowcount
        if updated == 1:
            logger.error(
                "Failure callback marked RUN_LOG FAILED: dag_id=%s dag_run_id=%s",
                dag_id,
                dag_run_id,
            )
        else:
            logger.info(
                "Failure callback left RUN_LOG unchanged because no STARTED row "
                "was updated: dag_id=%s dag_run_id=%s",
                dag_id,
                dag_run_id,
            )
    except Exception:
        # A callback is best-effort and must not hide the original task failure.
        logger.exception("Failure callback could not update ops.run_log.")
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------------------
# A2 — Invoke the existing ingestion script as a subprocess
# ---------------------------------------------------------------------------


def _log_child_stderr(stderr_text: str | bytes | None) -> None:
    """Forward child diagnostics to the Airflow task logger."""
    if not stderr_text:
        return
    if isinstance(stderr_text, bytes):
        text = stderr_text.decode("utf-8", errors="replace")
    else:
        text = stderr_text
    for line in text.rstrip().splitlines():
        logger.info("[ingestion] %s", line)


def run_ingestion(**context: Any) -> dict[str, Any]:
    """Run Airflow-mode ingestion for exactly the manifest in dag_run.conf."""
    identity = validate_dag_run_configuration(context)

    # The Airflow worker's S3_BUCKET must agree with the trusted allowlist and
    # with the bucket being passed to the child process.
    allowed_bucket = os.environ.get(
        "AIRFLOW_ALLOWED_MANIFEST_BUCKET", ""
    ).strip()
    configured_s3_bucket = os.environ.get("S3_BUCKET", "").strip()
    if not configured_s3_bucket or configured_s3_bucket != allowed_bucket:
        raise AirflowFailException(
            "Worker S3_BUCKET and AIRFLOW_ALLOWED_MANIFEST_BUCKET must both "
            "be configured to the same trusted bucket."
        )

    # Worker-only timeout: intentionally read inside A2, not at DAG parse time.
    timeout_text = os.environ.get("INGESTION_TIMEOUT_SECONDS", "").strip()
    try:
        ingestion_timeout_seconds = int(timeout_text)
    except (TypeError, ValueError) as exc:
        raise AirflowFailException(
            "INGESTION_TIMEOUT_SECONDS must be configured as a positive integer "
            "in the Airflow worker environment."
        ) from exc
    if ingestion_timeout_seconds <= 0:
        raise AirflowFailException("INGESTION_TIMEOUT_SECONDS must be positive.")
    if ingestion_timeout_seconds >= A2_EXECUTION_TIMEOUT_SECONDS:
        raise AirflowFailException(
            "INGESTION_TIMEOUT_SECONDS must be shorter than the A2 Airflow "
            "execution_timeout so the wrapper can handle timeout and cleanup."
        )

    script_path = Path(
        os.environ.get(
            "INGESTION_SCRIPT_PATH",
            "/opt/airflow/scripts/ingestion/ingestion_S3-SF.py",
        )
    )
    if not script_path.is_file():
        raise AirflowFailException(
            f"Ingestion script does not exist in the task-execution container: {script_path}"
        )

    command = [
        sys.executable,
        str(script_path),
        "--batch-id",
        identity["batch_id"],
        "--manifest-bucket",
        identity["manifest_bucket"],
        "--manifest-key",
        identity["manifest_key"],
        "--execution-mode",
        "airflow",
    ]

    logger.info(
        "A2 starting ingestion subprocess: batch_id=%s manifest_bucket=%s "
        "manifest_key=%s timeout_seconds=%s",
        identity["batch_id"],
        identity["manifest_bucket"],
        identity["manifest_key"],
        ingestion_timeout_seconds,
    )

    try:
        # subprocess.run uses communicate() internally, draining stdout and
        # stderr concurrently. This avoids a pipe deadlock. stdout remains
        # reserved exclusively for the JSON summary; stderr is forwarded below.
        result = subprocess.run(
            command,
            cwd="/opt/airflow",
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            timeout=ingestion_timeout_seconds,
            shell=False,
        )
    except subprocess.TimeoutExpired as exc:
        _log_child_stderr(exc.stderr)
        logger.error(
            "A2 ingestion subprocess exceeded INGESTION_TIMEOUT_SECONDS=%s.",
            ingestion_timeout_seconds,
        )
        raise AirflowException("Ingestion subprocess timed out.") from exc
    except OSError as exc:
        raise AirflowFailException(
            f"A2 could not start the ingestion subprocess: {exc}"
        ) from exc

    _log_child_stderr(result.stderr)

    if result.returncode == 0:
        try:
            summary = json.loads(result.stdout)
        except (TypeError, json.JSONDecodeError) as exc:
            raise AirflowFailException(
                "Ingestion script exited with code 0 but stdout did not contain "
                "exactly one valid JSON summary."
            ) from exc
        if not isinstance(summary, dict):
            raise AirflowFailException(
                "Ingestion JSON summary root must be an object."
            )

        logger.info(
            "A2 ingestion subprocess succeeded; JSON summary will be passed "
            "to the next task through XCom."
        )
        return summary

    if result.returncode == 1:
        raise AirflowException(
            "Ingestion returned exit code 1: recognized transient infrastructure "
            "failure; bounded Airflow retry is permitted."
        )

    if result.returncode in (2, 3):
        raise AirflowFailException(
            f"Ingestion returned non-retryable exit code {result.returncode}."
        )

    if result.returncode < 0:
        signal_number = -result.returncode
        try:
            signal_name = signal.Signals(signal_number).name
        except ValueError:
            signal_name = f"UNKNOWN_SIGNAL_{signal_number}"
        logger.error(
            "Ingestion subprocess terminated by signal %s (%s). "
            "Signal termination is non-retryable by default.",
            signal_name,
            signal_number,
        )
        raise AirflowFailException(
            f"Ingestion subprocess terminated by signal {signal_name} "
            f"({signal_number}); investigate the termination reason."
        )

    raise AirflowFailException(
        f"Ingestion script returned unexpected exit code {result.returncode}."
    )


_SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")
_BIGINT_MAX = (1 << 63) - 1


def _required_positive_env_int(name: str) -> int:
    raw = os.environ.get(name, "").strip()
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise AirflowFailException(
            f"{name} must be configured as a positive integer in the Airflow worker environment."
        ) from exc
    if value <= 0:
        raise AirflowFailException(f"{name} must be a positive integer.")
    return value


def _is_nonnegative_bigint(value: Any) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 0 <= value <= _BIGINT_MAX
    )


def validate_ingestion_summary(summary: Any, expected_batch_id: str) -> dict[str, Any]:
    """Validate A2's full summary before persisting any RUN_LOG counters."""
    if not isinstance(summary, dict):
        raise AirflowFailException("A2 XCom summary is missing or is not a JSON object.")
    if "batch_id" in summary:
        raise AirflowFailException("Summary must not contain a duplicate top-level batch_id.")

    manifest = summary.get("manifest_summary")
    invocation = summary.get("invocation_summary")
    if not isinstance(manifest, dict):
        raise AirflowFailException("Summary manifest_summary is missing or invalid.")
    if not isinstance(invocation, dict):
        raise AirflowFailException("Summary invocation_summary is missing or invalid.")

    batch_id = manifest.get("batch_id")
    if not isinstance(batch_id, str) or not batch_id.strip() or batch_id != expected_batch_id:
        raise AirflowFailException(
            "manifest_summary.batch_id is missing or does not match the validated dag_run.conf batch_id."
        )

    supported_versions = tuple(
        item.strip()
        for item in os.environ.get("SUPPORTED_MANIFEST_SCHEMA_VERSIONS", "1.0").split(",")
        if item.strip()
    )
    schema_version = manifest.get("schema_version")
    if not isinstance(schema_version, str) or schema_version not in supported_versions:
        raise AirflowFailException(
            f"manifest_summary.schema_version {schema_version!r} is not in configured supported versions."
        )

    created_at = manifest.get("created_at")
    if not isinstance(created_at, str) or not created_at.strip():
        raise AirflowFailException("manifest_summary.created_at must be a non-empty ISO-8601 string.")
    try:
        datetime.fromisoformat(created_at.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise AirflowFailException("manifest_summary.created_at is not valid ISO-8601.") from exc

    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise AirflowFailException("manifest_summary.files must be a non-empty complete list.")

    max_file_entries = _required_positive_env_int("INGESTION_MAX_MANIFEST_FILE_ENTRIES")
    max_summary_bytes = _required_positive_env_int("INGESTION_MAX_XCOM_SUMMARY_BYTES")
    if len(files) > max_file_entries:
        raise AirflowFailException(
            f"Summary contains {len(files)} files; configured maximum is {max_file_entries}."
        )

    seen_keys: set[str] = set()
    expected_total = 0
    configured_prefix = os.environ.get("S3_SOURCE_PREFIX", "source").strip().strip("/")
    source_prefix = f"{configured_prefix}/" if configured_prefix else ""
    for index, entry in enumerate(files):
        if not isinstance(entry, dict):
            raise AirflowFailException(f"manifest_summary.files[{index}] must be an object.")
        file_key = entry.get("file_key")
        if (
            not isinstance(file_key, str)
            or not file_key
            or file_key.startswith("/")
            or not file_key.startswith(source_prefix)
            or not file_key.lower().endswith(".ndjson")
        ):
            raise AirflowFailException(f"manifest_summary.files[{index}].file_key is invalid.")
        if file_key in seen_keys:
            raise AirflowFailException(f"Duplicate manifest file_key {file_key!r} in summary.")
        seen_keys.add(file_key)

        record_count = entry.get("record_count")
        size_bytes = entry.get("size_bytes")
        sha256 = entry.get("sha256")
        if not _is_nonnegative_bigint(record_count):
            raise AirflowFailException(f"files[{index}].record_count must be a non-negative BIGINT integer.")
        if not _is_nonnegative_bigint(size_bytes):
            raise AirflowFailException(f"files[{index}].size_bytes must be a non-negative BIGINT integer.")
        if not isinstance(sha256, str) or not _SHA256_PATTERN.fullmatch(sha256):
            raise AirflowFailException(f"files[{index}].sha256 must be a 64-character hexadecimal SHA-256.")
        version_id = entry.get("version_id")
        if version_id is not None and (not isinstance(version_id, str) or not version_id.strip()):
            raise AirflowFailException(f"files[{index}].version_id must be omitted or a non-empty string.")
        expected_total += record_count
        if expected_total > _BIGINT_MAX:
            raise AirflowFailException("Sum of file record_count values exceeds 64-bit integer capacity.")

    declared_total = manifest.get("expected_records_total")
    if not _is_nonnegative_bigint(declared_total) or declared_total != expected_total:
        raise AirflowFailException(
            "manifest_summary.expected_records_total does not equal the sum of files[].record_count."
        )

    counter_names = (
        "files_discovered", "files_loaded", "files_skipped", "files_failed",
        "records_loaded_this_run", "records_rejected_this_run",
    )
    counters: dict[str, int] = {}
    for name in counter_names:
        value = invocation.get(name)
        if not _is_nonnegative_bigint(value):
            raise AirflowFailException(f"invocation_summary.{name} must be a non-negative BIGINT integer.")
        counters[name] = value

    if counters["files_discovered"] != len(files):
        raise AirflowFailException("files_discovered does not equal the manifest file-entry count.")
    if counters["files_loaded"] + counters["files_skipped"] + counters["files_failed"] != counters["files_discovered"]:
        raise AirflowFailException("files_loaded + files_skipped + files_failed must equal files_discovered.")
    if counters["files_failed"] != 0:
        raise AirflowFailException("A successful A2 summary must report files_failed=0.")
    if summary.get("ingestion_reconciliation_passed") is not True:
        raise AirflowFailException("ingestion_reconciliation_passed must be true.")
    if counters["records_loaded_this_run"] + counters["records_rejected_this_run"] > expected_total:
        raise AirflowFailException(
            "Current-invocation loaded plus rejected records cannot exceed the manifest expected total."
        )

    # Mirror the ingestion script's summary-size representation (JSON, ensure_ascii,
    # UTF-8) so the complete file inventory remains bounded on the XCom path.
    try:
        serialized_size = len(json.dumps(summary, ensure_ascii=True).encode("utf-8"))
    except (TypeError, ValueError) as exc:
        raise AirflowFailException("Summary cannot be serialized using the XCom JSON contract.") from exc
    if serialized_size > max_summary_bytes:
        raise AirflowFailException(
            f"Serialized summary is {serialized_size} bytes; configured maximum is {max_summary_bytes}."
        )

    logger.info(
        "A2.1 validated summary: batch_id=%s files=%s expected_records=%s serialized_bytes=%s",
        batch_id, len(files), expected_total, serialized_size,
    )
    return {
        "batch_id": batch_id,
        "invocation": counters,
        "expected_records_total": expected_total,
    }


def validate_and_update_run_log(**context: Any) -> dict[str, Any]:
    """A2.1: validate A2 XCom and conditionally persist invocation statistics."""
    identity = validate_dag_run_configuration(context)
    ti = context["ti"]
    summary = ti.xcom_pull(task_ids="a2_execute_ingestion", key="return_value")
    validated = validate_ingestion_summary(summary, identity["batch_id"])
    counters = validated["invocation"]

    required_columns = {
        "dag_id", "dag_run_id", "batch_id", "status", "started_at", "ended_at",
        "files_discovered", "files_loaded", "files_skipped", "files_failed",
        "records_loaded", "records_rejected", "reconciliation_passed", "error_message", "updated_at",
    }
    conn: snowflake.connector.SnowflakeConnection | None = None
    try:
        conn = _snowflake_connection()
        with _snowflake_transaction(conn) as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'OPS'
                  AND table_name = 'RUN_LOG'
                """
            )
            actual_columns = {row[0].lower() for row in cur.fetchall()}
            missing = sorted(required_columns - actual_columns)
            if missing:
                raise AirflowFailException(
                    "ops.run_log is missing required columns: " + ", ".join(missing)
                )

            cur.execute(
                """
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
                  AND status = 'STARTED'
                """,
                (
                    validated["batch_id"],
                    counters["files_discovered"],
                    counters["files_loaded"],
                    counters["files_skipped"],
                    counters["files_failed"],
                    counters["records_loaded_this_run"],
                    counters["records_rejected_this_run"],
                    context["dag"].dag_id,
                    identity["dag_run_id"],
                ),
            )
            updated_rows = cur.rowcount
            if updated_rows != 1:
                cur.execute(
                    """
                    SELECT status
                    FROM ops.run_log
                    WHERE dag_id = %s AND dag_run_id = %s
                    """,
                    (context["dag"].dag_id, identity["dag_run_id"]),
                )
                row = cur.fetchone()
                current_status = row[0] if row else "MISSING"
                raise AirflowFailException(
                    "A2.1 expected to update exactly one STARTED RUN_LOG row; "
                    f"updated={updated_rows}, persisted_status={current_status!r}."
                )
        logger.info(
            "A2.1 updated RUN_LOG invocation counters for dag_run_id=%s",
            identity["dag_run_id"],
        )
        return {
            "batch_id": validated["batch_id"],
            "files_discovered": counters["files_discovered"],
            "files_loaded": counters["files_loaded"],
            "files_skipped": counters["files_skipped"],
            "files_failed": counters["files_failed"],
            "records_loaded_this_run": counters["records_loaded_this_run"],
            "records_rejected_this_run": counters["records_rejected_this_run"],
        }
    except (AirflowException, AirflowFailException):
        raise
    except sf_errors.Error as exc:
        logger.exception("A2.1 Snowflake RUN_LOG update failed.")
        raise AirflowException("A2.1 Snowflake RUN_LOG update failed.") from exc
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------------------
# A3 — Execute the existing dbt project
# ---------------------------------------------------------------------------

_TRANSIENT_DBT_FAILURE_MARKERS = (
    "could not connect to snowflake",
    "250001",
    "connection refused",
    "connection timed out",
    "read timed out",
    "timeout expired",
    "connection reset by peer",
    "connection aborted",
    "failed to establish a new connection",
    "temporary failure in name resolution",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "429 too many requests",
)


def run_dbt_build(**context: Any) -> dict[str, Any]:
    """Run dbt build once for the existing project; do not recreate dbt dependencies in Airflow."""
    project_dir = Path(
        os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
    ).expanduser()
    profiles_dir = Path(
        os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
    ).expanduser()

    project_file = project_dir / "dbt_project.yml"
    profiles_file = profiles_dir / "profiles.yml"
    if not project_dir.is_dir() or not project_file.is_file():
        raise AirflowFailException(
            "A3 dbt project is not mounted or dbt_project.yml is missing: "
            f"{project_file}"
        )
    if not profiles_dir.is_dir() or not profiles_file.is_file():
        raise AirflowFailException(
            "A3 dbt profiles directory is not mounted or profiles.yml is missing: "
            f"{profiles_file}"
        )

    # dbt is deliberately installed in its own virtual environment so its
    # dependencies do not collide with Airflow's dependency set. Therefore,
    # do not rely on `dbt` being discoverable through the worker's default PATH.
    dbt_executable = Path(
        os.environ.get("DBT_EXECUTABLE", "/home/airflow/dbt-venv/bin/dbt")
    ).expanduser()
    if not dbt_executable.is_file() or not os.access(dbt_executable, os.X_OK):
        raise AirflowFailException(
            "The dbt executable was not found or is not executable at "
            f"{dbt_executable}. Verify the Airflow image contains the dbt-venv "
            "created by the Dockerfile, or set DBT_EXECUTABLE to its actual path."
        )

    dag_run = context.get("dag_run")
    run_id = getattr(dag_run, "run_id", "manual") or "manual"
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)[:160]
    runtime_root = Path(tempfile.gettempdir()) / "saas_product_analytics_dbt" / safe_run_id
    target_dir = runtime_root / "target"
    log_dir = runtime_root / "logs"
    try:
        target_dir.mkdir(parents=True, exist_ok=True)
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise AirflowException("A3 could not prepare writable dbt runtime directories.") from exc

    command = [
        str(dbt_executable),
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
        "--target-path",
        str(target_dir),
        "--log-path",
        str(log_dir),
        "--no-use-colors",
    ]

    logger.info(
        "A3 starting dbt build: project_dir=%s profiles_dir=%s "
        "subprocess_timeout_seconds=%s airflow_timeout_seconds=%s",
        project_dir,
        profiles_dir,
        DBT_SUBPROCESS_TIMEOUT_SECONDS,
        DBT_TASK_TIMEOUT_SECONDS,
    )

    try:
        result = subprocess.run(
            command,
            cwd=str(project_dir),
            env=os.environ.copy(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            timeout=DBT_SUBPROCESS_TIMEOUT_SECONDS,
            shell=False,
        )
    except subprocess.TimeoutExpired as exc:
        output = exc.stdout or ""
        if isinstance(output, bytes):
            output = output.decode("utf-8", errors="replace")
        for line in str(output).rstrip().splitlines():
            logger.info("[dbt] %s", line)
        logger.error(
            "A3 dbt subprocess exceeded DBT_SUBPROCESS_TIMEOUT_SECONDS=%s.",
            DBT_SUBPROCESS_TIMEOUT_SECONDS,
        )
        raise AirflowFailException(
            "dbt build exceeded its subprocess timeout; this execution is not "
            "automatically retried. Inspect the dbt task log."
        ) from exc
    except OSError as exc:
        raise AirflowFailException(f"A3 could not start dbt: {exc}") from exc

    output_text = result.stdout or ""
    for line in output_text.rstrip().splitlines():
        logger.info("[dbt] %s", line)

    if result.returncode == 0:
        identity = validate_dag_run_configuration(context)
        logger.info(
            "A3 dbt build succeeded for batch_id=%s; dbt target artifacts: %s",
            identity["batch_id"],
            target_dir,
        )
        return {
            "batch_id": identity["batch_id"],
            "dbt_command": "dbt build",
            "return_code": 0,
            "target_dir": str(target_dir),
        }

    lowered_output = output_text.lower()
    if any(marker in lowered_output for marker in _TRANSIENT_DBT_FAILURE_MARKERS):
        raise AirflowException(
            "dbt build failed with a recognized transient Snowflake connectivity "
            "failure; one bounded retry is permitted. Inspect preceding dbt log lines."
        )

    raise AirflowFailException(
        f"dbt build failed with exit code {result.returncode}. "
        "Deterministic, configuration, SQL and unclassified failures are not retried."
    )


# ---------------------------------------------------------------------------
# A4 — Independent producer/storage and Bronze/dbt reconciliation
# ---------------------------------------------------------------------------


def reconcile_and_mark_success(**context: Any) -> dict[str, Any]:
    """Run both A4 reconciliation groups, then conditionally mark RUN_LOG SUCCEEDED.

    Check A is scoped to the current manifest and proves exact file/audit
    matching plus one terminal destination for each source-row identity.
    Check B is a global historical gate over every batch represented in Bronze.
    """
    identity = validate_dag_run_configuration(context)
    ti = context["ti"]
    summary = ti.xcom_pull(task_ids="a2_execute_ingestion", key="return_value")
    validated = validate_ingestion_summary(summary, identity["batch_id"])

    manifest = summary["manifest_summary"]
    batch_id = manifest["batch_id"]
    manifest_schema_version = manifest["schema_version"]
    manifest_files = manifest["files"]
    source_bucket = identity["manifest_bucket"]
    expected_records_total = validated["expected_records_total"]
    expected_by_key = {entry["file_key"]: entry for entry in manifest_files}
    file_keys = list(expected_by_key)

    if len(expected_by_key) != len(manifest_files):
        # A2.1 already enforces this, but A4 must remain safe when re-run alone.
        raise AirflowFailException("A4 received duplicate file keys in the validated manifest summary.")

    in_clause = _in_placeholders(file_keys)
    conn: snowflake.connector.SnowflakeConnection | None = None
    try:
        conn = _snowflake_connection()
        with _snowflake_transaction(conn) as cur:
            # ----------------------------------------------------------
            # Check A1 — Exact manifest-to-audit completeness
            # ----------------------------------------------------------
            cur.execute(
                f"""
                SELECT
                    source_object_key,
                    batch_id,
                    status,
                    manifest_schema_version,
                    expected_record_count,
                    expected_size_bytes,
                    source_sha256,
                    source_version_id
                FROM ops.ingestion_audit
                WHERE source_bucket = %s
                  AND (batch_id = %s OR source_object_key IN ({in_clause}))
                """,
                [source_bucket, batch_id, *file_keys],
            )
            audit_rows = cur.fetchall()

            audit_by_key: dict[str, list[tuple[Any, ...]]] = {}
            for row in audit_rows:
                audit_by_key.setdefault(row[0], []).append(row)

            # Any audit row assigned to this batch must be declared in the
            # manifest. File identity is bucket + object key, not status.
            unexpected_audit_keys = sorted(
                {
                    row[0]
                    for row in audit_rows
                    if row[1] == batch_id and row[0] not in expected_by_key
                }
            )
            if unexpected_audit_keys:
                raise AirflowFailException(
                    "A4 Check A failed: unexpected audit file(s) exist for batch "
                    f"{batch_id!r}: {unexpected_audit_keys!r}."
                )

            for file_key, expected in expected_by_key.items():
                matching_rows = audit_by_key.get(file_key, [])
                if len(matching_rows) != 1:
                    raise AirflowFailException(
                        "A4 Check A failed: expected exactly one audit row for "
                        f"({source_bucket!r}, {file_key!r}); found {len(matching_rows)}."
                    )

                row = matching_rows[0]
                (
                    _source_object_key,
                    audit_batch_id,
                    audit_status,
                    audit_schema_version,
                    audit_expected_count,
                    audit_expected_size,
                    audit_sha256,
                    audit_version_id,
                ) = row

                if audit_batch_id != batch_id:
                    raise AirflowFailException(
                        "A4 Check A failed: source file is already registered under "
                        f"batch {audit_batch_id!r}, not manifest batch {batch_id!r}: {file_key!r}."
                    )
                if audit_status != "LOADED":
                    raise AirflowFailException(
                        "A4 Check A failed: matching audit row is not LOADED for "
                        f"{file_key!r}; status={audit_status!r}."
                    )

                metadata_checks = (
                    ("manifest_schema_version", audit_schema_version, manifest_schema_version),
                    ("expected_record_count", audit_expected_count, expected["record_count"]),
                    ("expected_size_bytes", audit_expected_size, expected["size_bytes"]),
                    ("source_sha256", str(audit_sha256).lower(), expected["sha256"].lower()),
                    ("source_version_id", audit_version_id, expected.get("version_id")),
                )
                for column_name, actual_value, expected_value in metadata_checks:
                    if actual_value != expected_value:
                        raise AirflowFailException(
                            "A4 Check A failed: immutable audit metadata mismatch for "
                            f"{file_key!r}, column={column_name}, "
                            f"audit_value={actual_value!r}, manifest_value={expected_value!r}."
                        )

            # ----------------------------------------------------------
            # Check A2/A3 — One terminal destination per source-row ID
            # ----------------------------------------------------------
            cur.execute(
                f"""
                WITH terminal_rows AS (
                    SELECT
                        source_object_key,
                        source_row_number,
                        'BRONZE'::VARCHAR AS destination
                    FROM raw.raw_events
                    WHERE source_bucket = %s
                      AND source_object_key IN ({in_clause})

                    UNION ALL

                    SELECT
                        source_object_key,
                        source_row_number,
                        'REJECT'::VARCHAR AS destination
                    FROM ops.ingest_rejects
                    WHERE source_bucket = %s
                      AND source_object_key IN ({in_clause})
                ),
                per_identity AS (
                    SELECT
                        source_object_key,
                        source_row_number,
                        COUNT_IF(destination = 'BRONZE') AS bronze_occurrences,
                        COUNT_IF(destination = 'REJECT') AS reject_occurrences
                    FROM terminal_rows
                    GROUP BY source_object_key, source_row_number
                )
                SELECT
                    source_object_key,
                    COUNT_IF(bronze_occurrences > 0) AS bronze_distinct_records,
                    COUNT_IF(reject_occurrences > 0) AS reject_distinct_records,
                    COUNT_IF(bronze_occurrences > 1) AS duplicate_bronze_identities,
                    COUNT_IF(reject_occurrences > 1) AS duplicate_reject_identities,
                    COUNT_IF(bronze_occurrences > 0 AND reject_occurrences > 0) AS cross_table_overlaps
                FROM per_identity
                GROUP BY source_object_key
                """,
                [source_bucket, *file_keys, source_bucket, *file_keys],
            )
            terminal_stats = {
                row[0]: {
                    "bronze": row[1],
                    "rejects": row[2],
                    "duplicate_bronze": row[3],
                    "duplicate_rejects": row[4],
                    "overlaps": row[5],
                }
                for row in cur.fetchall()
            }

            current_batch_bronze_total = 0
            current_batch_reject_total = 0
            for file_key, expected in expected_by_key.items():
                stats = terminal_stats.get(
                    file_key,
                    {
                        "bronze": 0,
                        "rejects": 0,
                        "duplicate_bronze": 0,
                        "duplicate_rejects": 0,
                        "overlaps": 0,
                    },
                )
                bronze_count = stats["bronze"]
                reject_count = stats["rejects"]
                expected_count = expected["record_count"]

                if stats["duplicate_bronze"]:
                    raise AirflowFailException(
                        "A4 Check A failed: duplicate Bronze source-row identities "
                        f"for {file_key!r}: {stats['duplicate_bronze']}."
                    )
                if stats["duplicate_rejects"]:
                    raise AirflowFailException(
                        "A4 Check A failed: duplicate structural-reject source-row identities "
                        f"for {file_key!r}: {stats['duplicate_rejects']}."
                    )
                if stats["overlaps"]:
                    raise AirflowFailException(
                        "A4 Check A failed: source-row identities occur in both Bronze "
                        f"and rejects for {file_key!r}: {stats['overlaps']}."
                    )
                if bronze_count + reject_count != expected_count:
                    raise AirflowFailException(
                        "A4 Check A failed: per-file terminal accounting mismatch for "
                        f"{file_key!r}; expected={expected_count}, bronze={bronze_count}, "
                        f"rejects={reject_count}, accounted={bronze_count + reject_count}."
                    )

                current_batch_bronze_total += bronze_count
                current_batch_reject_total += reject_count

            if current_batch_bronze_total + current_batch_reject_total != expected_records_total:
                raise AirflowFailException(
                    "A4 Check A failed: aggregate terminal accounting mismatch; "
                    f"manifest_expected={expected_records_total}, "
                    f"bronze={current_batch_bronze_total}, rejects={current_batch_reject_total}."
                )

            # ----------------------------------------------------------
            # Check B — Global Bronze-to-dbt reconciliation
            # ----------------------------------------------------------
            cur.execute(
                """
                WITH raw_batch_counts AS (
                    SELECT
                        batch_id,
                        COUNT(*) AS actual_raw_record_count
                    FROM raw.raw_events
                    GROUP BY batch_id
                ),
                reconciliation_counts AS (
                    SELECT
                        batch_id,
                        COUNT(*) AS reconciliation_row_count,
                        MAX(raw_record_count) AS model_raw_record_count,
                        BOOLAND_AGG(is_reconciled) AS all_rows_reconciled,
                        MAX(valid_unique_count) AS valid_unique_count,
                        MAX(business_duplicate_count) AS business_duplicate_count,
                        MAX(invalid_count) AS invalid_count,
                        MAX(conflicting_count) AS conflicting_count,
                        MAX(unclassified_record_count) AS unclassified_record_count
                    FROM intermediate.int_batch_reconciliation
                    GROUP BY batch_id
                )
                SELECT
                    r.batch_id,
                    r.actual_raw_record_count,
                    COALESCE(c.reconciliation_row_count, 0) AS reconciliation_row_count,
                    c.model_raw_record_count,
                    c.all_rows_reconciled,
                    c.valid_unique_count,
                    c.business_duplicate_count,
                    c.invalid_count,
                    c.conflicting_count,
                    c.unclassified_record_count
                FROM raw_batch_counts AS r
                LEFT JOIN reconciliation_counts AS c
                  ON c.batch_id = r.batch_id
                ORDER BY r.batch_id
                """
            )
            batch_rows = cur.fetchall()
            if not batch_rows:
                logger.info(
                    "A4 Check B found no Bronze batches; zero-Bronze all-reject batches "
                    "are validated by Check A and do not require dbt reconciliation rows."
                )

            globally_reconciled_batches = 0
            for row in batch_rows:
                (
                    historical_batch_id,
                    actual_raw_count,
                    reconciliation_row_count,
                    model_raw_count,
                    all_rows_reconciled,
                    valid_unique_count,
                    business_duplicate_count,
                    invalid_count,
                    conflicting_count,
                    unclassified_count,
                ) = row

                if reconciliation_row_count != 1:
                    raise AirflowFailException(
                        "A4 Check B failed: every Bronze batch must have exactly one "
                        f"dbt reconciliation row; batch={historical_batch_id!r}, "
                        f"rows={reconciliation_row_count}."
                    )
                if model_raw_count is None or model_raw_count != actual_raw_count:
                    raise AirflowFailException(
                        "A4 Check B failed: Bronze/dbt raw count mismatch for "
                        f"batch={historical_batch_id!r}; actual={actual_raw_count}, "
                        f"dbt={model_raw_count!r}."
                    )
                if all_rows_reconciled is not True:
                    raise AirflowFailException(
                        "A4 Check B failed: is_reconciled is not TRUE for "
                        f"batch={historical_batch_id!r}."
                    )

                classification_counts = (
                    valid_unique_count,
                    business_duplicate_count,
                    invalid_count,
                    conflicting_count,
                )
                if any(
                    not isinstance(value, int) or isinstance(value, bool) or value < 0
                    for value in classification_counts
                ):
                    raise AirflowFailException(
                        "A4 Check B failed: one or more classification counts are NULL, "
                        f"non-integer or negative for batch={historical_batch_id!r}."
                    )
                if sum(classification_counts) != actual_raw_count:
                    raise AirflowFailException(
                        "A4 Check B failed: classification equation does not balance for "
                        f"batch={historical_batch_id!r}; raw={actual_raw_count}, "
                        f"classified={sum(classification_counts)}."
                    )
                if (
                    not isinstance(unclassified_count, int)
                    or isinstance(unclassified_count, bool)
                    or unclassified_count != 0
                ):
                    raise AirflowFailException(
                        "A4 Check B failed: unclassified_record_count must be zero for "
                        f"batch={historical_batch_id!r}; actual={unclassified_count!r}."
                    )
                globally_reconciled_batches += 1

            # ----------------------------------------------------------
            # Final transition — current execution only
            # ----------------------------------------------------------
            cur.execute(
                """
                UPDATE ops.run_log
                SET status = 'SUCCEEDED',
                    ended_at = CURRENT_TIMESTAMP(),
                    reconciliation_passed = TRUE,
                    updated_at = CURRENT_TIMESTAMP()
                WHERE dag_id = %s
                  AND dag_run_id = %s
                  AND status = 'STARTED'
                """,
                (context["dag"].dag_id, identity["dag_run_id"]),
            )
            updated_rows = cur.rowcount
            if updated_rows == 1:
                final_status = "SUCCEEDED"
            else:
                cur.execute(
                    """
                    SELECT status
                    FROM ops.run_log
                    WHERE dag_id = %s AND dag_run_id = %s
                    """,
                    (context["dag"].dag_id, identity["dag_run_id"]),
                )
                status_row = cur.fetchone()
                persisted_status = status_row[0] if status_row else "MISSING"
                if persisted_status == "SUCCEEDED":
                    # Worker may have died after the success commit but
                    # before Airflow acknowledged this task.
                    final_status = "SUCCEEDED_IDEMPOTENT"
                elif persisted_status == "FAILED":
                    raise AirflowFailException(
                        "A4 completed its checks but RUN_LOG is already FAILED; "
                        "recovery requires a new separately authorized replay DAG run."
                    )
                else:
                    raise AirflowFailException(
                        "A4 could not mark exactly one STARTED RUN_LOG row SUCCEEDED; "
                        f"updated={updated_rows}, persisted_status={persisted_status!r}."
                    )

        logger.info(
            "A4 passed: batch_id=%s files=%s producer_records=%s current_batch_bronze=%s "
            "current_batch_rejects=%s globally_reconciled_bronze_batches=%s run_log=%s",
            batch_id,
            len(manifest_files),
            expected_records_total,
            current_batch_bronze_total,
            current_batch_reject_total,
            globally_reconciled_batches,
            final_status,
        )
        return {
            "batch_id": batch_id,
            "files_reconciled": len(manifest_files),
            "expected_records_total": expected_records_total,
            "bronze_records_current_batch": current_batch_bronze_total,
            "structural_rejects_current_batch": current_batch_reject_total,
            "bronze_batches_reconciled_globally": globally_reconciled_batches,
            "run_log_status": final_status,
        }

    except (AirflowException, AirflowFailException):
        raise
    except (sf_errors.OperationalError, sf_errors.InterfaceError) as exc:
        logger.exception("A4 Snowflake connection/operational failure.")
        raise AirflowException("A4 encountered a transient Snowflake operational failure.") from exc
    except sf_errors.Error as exc:
        logger.exception("A4 Snowflake reconciliation query or permission failure.")
        raise AirflowFailException(
            "A4 Snowflake reconciliation failed. Check the deployed table/column contract "
            "and the A4 Snowflake role's SELECT/UPDATE permissions."
        ) from exc
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------------------
# DAG definition: A0 -> A1 -> A2 -> A2.1 -> A3 -> A4
# ---------------------------------------------------------------------------

with DAG(
    dag_id=DAG_ID,
    description="Manifest-driven SaaS product analytics ingestion orchestration",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "on_failure_callback": mark_run_log_failed,
    },
    tags=["saas", "product-analytics", "ingestion"],
    params={
        "batch_id": Param(
            type="string",
            title="Batch ID",
            minLength=1,
            pattern=_IDENTIFIER_PATTERN.pattern,
            description=(
                "Enter the batch_id from the S3 manifest. "
                "The manifest bucket and key are resolved automatically."
            ),
        ),
    },
) as dag:

    a0_execution_gate = ShortCircuitOperator(
        task_id="a0_execution_gate",
        python_callable=execution_gate,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )

    a1_wait_for_manifest = S3KeySensor(
        task_id="a1_wait_for_manifest",
        aws_conn_id="aws_default",
        bucket_name=os.environ.get(
            "AIRFLOW_ALLOWED_MANIFEST_BUCKET", ""
        ).strip(),
        bucket_key="{{ 'manifests/' ~ params['batch_id'] ~ '.json' }}",
        deferrable=True,
        poke_interval=15,
        timeout=300,
        retries=0,
    )

    a2_execute_ingestion = PythonOperator(
        task_id="a2_execute_ingestion",
        python_callable=run_ingestion,
        retries=2,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(
            seconds=A2_EXECUTION_TIMEOUT_SECONDS
        ),
        show_return_value_in_logs=False,
    )

    a2_1_validate_ingestion_summary = PythonOperator(
        task_id="a2_1_validate_ingestion_summary",
        python_callable=validate_and_update_run_log,
        retries=2,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=2),
        show_return_value_in_logs=False,
    )

    a3_run_dbt_build = PythonOperator(
        task_id="a3_run_dbt_build",
        python_callable=run_dbt_build,
        retries=1,
        retry_delay=timedelta(seconds=60),
        execution_timeout=timedelta(seconds=DBT_TASK_TIMEOUT_SECONDS),
        show_return_value_in_logs=False,
    )

    a4_reconcile_and_mark_success = PythonOperator(
        task_id="a4_reconcile_and_mark_success",
        python_callable=reconcile_and_mark_success,
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=15),
        show_return_value_in_logs=False,
    )

    (
        a0_execution_gate
        >> a1_wait_for_manifest
        >> a2_execute_ingestion
        >> a2_1_validate_ingestion_summary
        >> a3_run_dbt_build
        >> a4_reconcile_and_mark_success
    )