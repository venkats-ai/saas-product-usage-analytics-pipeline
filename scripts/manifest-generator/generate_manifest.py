"""Generate and optionally publish an S3 producer manifest.

Supported workflows:
1. Local-only: measure local NDJSON and write a local manifest (backward compatible).
2. Upload local source files to S3, verify the uploaded objects, then generate a manifest.
3. Read existing source objects directly from S3, then generate a manifest.
4. Upload the completed manifest to S3 after every referenced source object is verified.

The manifest JSON contract remains: batch_id, schema_version, created_at, files[].
Each file entry contains file_key, record_count, size_bytes, sha256, and version_id
only when S3 returns a non-null VersionId.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

DEFAULT_SOURCE_PREFIX = "source/"
DEFAULT_MANIFEST_PREFIX = "manifests/"
DEFAULT_SCHEMA_VERSION = "1.0"
CHUNK_SIZE = 1024 * 1024
MAX_SINGLE_PUT_BYTES = 5 * 1024 * 1024 * 1024  # S3 PutObject limit; multipart is intentionally not used here.
_BATCH_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _find_repo_root() -> Path:
    """Walk up from this script to locate the project root; fall back to cwd."""
    script_dir = Path(__file__).resolve().parent
    for candidate in (script_dir, *script_dir.parents):
        if (
            (candidate / ".env").is_file()
            or (candidate / "pyproject.toml").is_file()
            or (candidate / ".git").exists()
        ):
            return candidate
    return Path.cwd()


DEFAULT_LOCAL_MANIFEST_DIR = _find_repo_root() / "data" / "manifests"


def _normalise_prefix(prefix: str, option_name: str) -> str:
    cleaned = prefix.strip().strip("/")
    if not cleaned:
        raise ValueError(f"{option_name} cannot be empty.")
    return f"{cleaned}/"


def _validate_batch_id(batch_id: str) -> str:
    if (
        not batch_id
        or batch_id != batch_id.strip()
        or batch_id in {".", ".."}
        or not _BATCH_ID_PATTERN.fullmatch(batch_id)
    ):
        raise ValueError(
            "--batch-id must be 1-128 characters, start with a letter or digit, "
            "and contain only letters, digits, period, underscore, or hyphen."
        )
    return batch_id


def _validate_source_key(key: str, source_prefix: str) -> str:
    if not key or key != key.strip():
        raise ValueError(f"S3 object key must be non-empty and have no surrounding whitespace: {key!r}")
    if key.startswith("/") or "\\" in key:
        raise ValueError(f"S3 object keys must be relative and use forward slashes: {key!r}")
    if not key.startswith(source_prefix):
        raise ValueError(f"S3 object key {key!r} is outside configured source prefix {source_prefix!r}.")
    if not key.lower().endswith(".ndjson"):
        raise ValueError(f"S3 object key must end in .ndjson: {key!r}")
    return key


def _measure_local_ndjson(path: Path) -> tuple[int, int, str]:
    """Return exact byte size, non-blank UTF-8 line count, and SHA-256."""
    if not path.exists():
        raise FileNotFoundError(f"Local source file does not exist: {path}")
    if not path.is_file():
        raise ValueError(f"Source path is not a regular file: {path}")
    if path.suffix.lower() != ".ndjson":
        raise ValueError(f"Source file must have a .ndjson extension: {path}")

    before = path.stat()
    digest = hashlib.sha256()
    byte_count = 0
    try:
        with path.open("rb") as source:
            while chunk := source.read(CHUNK_SIZE):
                digest.update(chunk)
                byte_count += len(chunk)

        record_count = 0
        with path.open("r", encoding="utf-8", errors="strict", newline="") as source:
            for line in source:
                content = line.rstrip("\r\n")
                if content.strip():
                    record_count += 1
    except UnicodeDecodeError as exc:
        raise ValueError(f"Source file is not valid UTF-8: {path}: {exc}") from exc
    except OSError as exc:
        raise OSError(f"Could not read local source file {path}: {exc}") from exc

    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise RuntimeError(f"Source file changed while being measured; rerun after it is stable: {path}")
    if byte_count != after.st_size:
        raise RuntimeError(f"Read byte count ({byte_count}) differs from file size ({after.st_size}) for {path}.")
    return byte_count, record_count, digest.hexdigest()


def _measure_s3_object(
    s3: Any,
    *,
    bucket: str,
    key: str,
    version_id: str | None = None,
) -> tuple[int, int, str, str | None]:
    """Stream an S3 object to a temporary file and calculate producer metadata.

    A temporary file bounds memory usage for large inputs. The bytes are read from
    S3 directly by this utility; no user-managed download step is required.
    """
    request: dict[str, Any] = {"Bucket": bucket, "Key": key}
    if version_id:
        request["VersionId"] = version_id
    response = s3.get_object(**request)
    body = response["Body"]
    digest = hashlib.sha256()
    byte_count = 0

    try:
        with tempfile.TemporaryFile(mode="w+b") as temporary:
            for chunk in body.iter_chunks(chunk_size=CHUNK_SIZE):
                if not chunk:
                    continue
                temporary.write(chunk)
                digest.update(chunk)
                byte_count += len(chunk)

            expected_length = response.get("ContentLength")
            if expected_length is not None and byte_count != expected_length:
                raise RuntimeError(
                    f"S3 object size mismatch for s3://{bucket}/{key}: "
                    f"read {byte_count} bytes, ContentLength reported {expected_length}."
                )

            temporary.flush()
            temporary.seek(0)
            record_count = 0
            try:
                text_stream = io.TextIOWrapper(temporary, encoding="utf-8", errors="strict", newline="")
                for line in text_stream:
                    content = line.rstrip("\r\n")
                    if content.strip():
                        record_count += 1
                text_stream.detach()
            except UnicodeDecodeError as exc:
                raise ValueError(f"S3 source object is not valid UTF-8: s3://{bucket}/{key}: {exc}") from exc
    finally:
        body.close()

    resolved_version = response.get("VersionId")
    if not resolved_version or resolved_version == "null":
        resolved_version = None
    return byte_count, record_count, digest.hexdigest(), resolved_version


def _resolve_local_keys(
    files: Sequence[Path],
    supplied_keys: Sequence[str] | None,
    source_prefix: str,
    batch_id: str,
) -> list[str]:
    if supplied_keys:
        if len(supplied_keys) != len(files):
            raise ValueError("When using --s3-key, supply exactly one --s3-key for every --file, in the same order.")
        keys = list(supplied_keys)
    else:
        keys = [f"{source_prefix}{batch_id}/{path.name}" for path in files]

    validated = [_validate_source_key(key, source_prefix) for key in keys]
    if len(set(validated)) != len(validated):
        raise ValueError("Duplicate S3 object key in this batch.")
    return validated


def _validate_remote_keys(keys: Sequence[str], source_prefix: str) -> list[str]:
    validated = [_validate_source_key(key, source_prefix) for key in keys]
    if not validated:
        raise ValueError("Supply at least one --s3-source-key.")
    if len(set(validated)) != len(validated):
        raise ValueError("Duplicate S3 object key in this batch.")
    return validated


def _parse_created_at(value: str | None) -> str:
    if value is None:
        return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    candidate = value.strip()
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    parsed = datetime.fromisoformat(candidate)
    if parsed.tzinfo is None:
        raise ValueError("--created-at must include a timezone offset, for example 2026-11-18T15:00:00Z.")
    return value.strip()


def build_manifest(
    *,
    batch_id: str,
    files: Sequence[Path],
    source_prefix: str = DEFAULT_SOURCE_PREFIX,
    s3_keys: Sequence[str] | None = None,
    schema_version: str = DEFAULT_SCHEMA_VERSION,
    created_at: str | None = None,
) -> dict:
    """Build the original local-only manifest (kept for backward compatibility)."""
    batch_id = _validate_batch_id(batch_id)
    schema_version = schema_version.strip()
    if not schema_version:
        raise ValueError("--schema-version cannot be empty.")
    if not files:
        raise ValueError("Supply at least one --file or --s3-source-key.")

    prefix = _normalise_prefix(source_prefix, "--source-prefix")
    keys = _resolve_local_keys(files, s3_keys, prefix, batch_id)
    entries = []
    for local_path, file_key in zip(files, keys, strict=True):
        size_bytes, record_count, sha256 = _measure_local_ndjson(local_path)
        entries.append({
            "file_key": file_key,
            "record_count": record_count,
            "size_bytes": size_bytes,
            "sha256": sha256,
        })
    return {
        "batch_id": batch_id,
        "schema_version": schema_version,
        "created_at": _parse_created_at(created_at),
        "files": entries,
    }


def _make_s3_client(profile: str | None, region: str | None):
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover - dependency is declared in project requirements
        raise RuntimeError("S3 features require boto3. Install the project's ingestion requirements.") from exc

    # A blank AWS_PROFILE/AWS_DEFAULT_PROFILE must behave as unset. Passing
    # profile_name=None alone is not enough: botocore also reads these environment
    # variables and interprets an empty string as an explicitly named (empty) profile.
    normalized_profile = profile.strip() if profile and profile.strip() else None
    if normalized_profile is None:
        for variable in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
            if not os.environ.get(variable, "").strip():
                os.environ.pop(variable, None)

    normalized_region = region.strip() if region and region.strip() else None
    session = boto3.Session(
        profile_name=normalized_profile,
        region_name=normalized_region,
    )
    return session.client("s3")


def _require_conditional_put_support(s3: Any, operation: str) -> None:
    try:
        members = s3.meta.service_model.operation_model(operation).input_shape.members
    except Exception as exc:  # pragma: no cover - defensive for compatible S3 client implementations
        raise RuntimeError("Could not inspect the installed S3 client model for conditional-write support.") from exc
    if "IfNoneMatch" not in members:
        raise RuntimeError(
            "The installed boto3/botocore does not support conditional S3 writes (IfNoneMatch). "
            "Upgrade boto3/botocore before publishing immutable source files or manifests."
        )


def _put_local_source_immutably(s3: Any, *, bucket: str, key: str, path: Path) -> str | None:
    size_bytes = path.stat().st_size
    if size_bytes > MAX_SINGLE_PUT_BYTES:
        raise ValueError(
            f"{path} is larger than 5 GiB. This utility uses a single conditional PutObject; "
            "multipart publication is not implemented."
        )
    _require_conditional_put_support(s3, "PutObject")
    try:
        with path.open("rb") as source:
            response = s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=source,
                ContentLength=size_bytes,
                ContentType="application/x-ndjson",
                IfNoneMatch="*",
            )
    except Exception as exc:
        response = getattr(exc, "response", {}) or {}
        code = str(response.get("Error", {}).get("Code", ""))
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in {"PreconditionFailed", "ConditionalRequestConflict"} or status in {409, 412}:
            raise FileExistsError(
                f"Refusing to overwrite existing S3 object s3://{bucket}/{key}. "
                "Publish changed content under a new unique S3 key."
            ) from exc
        raise
    version_id = response.get("VersionId")
    return version_id if version_id and version_id != "null" else None


def _upload_manifest_immutably(s3: Any, *, bucket: str, key: str, manifest: dict) -> str | None:
    _require_conditional_put_support(s3, "PutObject")
    payload = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    try:
        response = s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload,
            ContentLength=len(payload),
            ContentType="application/json",
            IfNoneMatch="*",
        )
    except Exception as exc:
        response_data = getattr(exc, "response", {}) or {}
        code = str(response_data.get("Error", {}).get("Code", ""))
        status = response_data.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in {"PreconditionFailed", "ConditionalRequestConflict"} or status in {409, 412}:
            raise FileExistsError(
                f"Refusing to overwrite existing S3 manifest s3://{bucket}/{key}. "
                "Use a new batch ID/manifest key; published manifests are immutable."
            ) from exc
        raise
    version_id = response.get("VersionId")
    return version_id if version_id and version_id != "null" else None


def _verify_s3_metadata(
    s3: Any,
    *,
    bucket: str,
    key: str,
    expected: tuple[int, int, str],
    version_id: str | None = None,
) -> str | None:
    actual_size, actual_records, actual_sha, actual_version = _measure_s3_object(
        s3, bucket=bucket, key=key, version_id=version_id
    )
    actual = (actual_size, actual_records, actual_sha)
    if actual != expected:
        raise RuntimeError(
            f"S3 source verification failed for s3://{bucket}/{key}. "
            f"Expected (size_bytes, record_count, sha256)={expected}; got {actual}."
        )
    if version_id and actual_version and version_id != actual_version:
        raise RuntimeError(
            f"S3 VersionId changed while verifying s3://{bucket}/{key}: "
            f"uploaded {version_id}, retrieved {actual_version}."
        )
    return actual_version or version_id


def _build_manifest_entries_from_s3(
    s3: Any, *, bucket: str, keys: Sequence[str]
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for key in keys:
        size_bytes, record_count, sha256, version_id = _measure_s3_object(s3, bucket=bucket, key=key)
        entry: dict[str, Any] = {
            "file_key": key,
            "record_count": record_count,
            "size_bytes": size_bytes,
            "sha256": sha256,
        }
        if version_id:
            entry["version_id"] = version_id
        entries.append(entry)
    return entries


def _write_json_atomically(output_path: Path, manifest: dict, overwrite: bool) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if output_path.exists() and not overwrite:
        raise FileExistsError(
            f"Manifest already exists: {output_path}. Use --overwrite only if you intend to replace it."
        )

    payload = json.dumps(manifest, ensure_ascii=False, indent=2) + "\n"
    temp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="\n", dir=output_path.parent,
            prefix=f".{output_path.name}.", suffix=".tmp", delete=False,
        ) as temporary:
            temp_name = temporary.name
            temporary.write(payload)
            temporary.flush()
            os.fsync(temporary.fileno())
        if output_path.exists() and not overwrite:
            raise FileExistsError(f"Manifest already exists: {output_path}")
        os.replace(temp_name, output_path)
        temp_name = None
    finally:
        if temp_name and os.path.exists(temp_name):
            os.unlink(temp_name)


def _resolve_manifest_key(batch_id: str, manifest_prefix: str, supplied_key: str | None) -> str:
    prefix = _normalise_prefix(manifest_prefix, "--manifest-prefix")
    key = supplied_key or f"{prefix}{batch_id}.json"
    if not key or key != key.strip() or key.startswith("/") or "\\" in key:
        raise ValueError("--manifest-key must be a relative S3 key using forward slashes.")
    if not key.startswith(prefix):
        raise ValueError(f"Manifest key {key!r} is outside configured manifest prefix {prefix!r}.")
    if not key.lower().endswith(".json"):
        raise ValueError("Manifest S3 key must end in .json.")
    return key


def _load_dotenv_if_available() -> None:
    """Load the project .env without overriding variables already set in the shell."""
    candidates = (_find_repo_root() / ".env", Path.cwd() / ".env")
    env_path = next((p for p in candidates if p.is_file()), None)
    if env_path is None:
        return
    try:
        from dotenv import load_dotenv  # type: ignore
        load_dotenv(env_path, override=False)
        return
    except ImportError:
        pass
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        name = name.strip()
        value = value.strip().strip('"').strip("'")
        if name and name not in os.environ:
            os.environ[name] = value


def _discover_unmanifested_s3_objects(
    s3: Any, *, bucket: str, source_prefix: str, manifest_prefix: str
) -> list[dict[str, str]]:
    """Return source NDJSON objects not already referenced by published manifests."""
    referenced: set[str] = set()
    manifest_paginator = s3.get_paginator("list_objects_v2")
    for page in manifest_paginator.paginate(Bucket=bucket, Prefix=manifest_prefix):
        for item in page.get("Contents", []):
            key = item.get("Key", "")
            if not key.lower().endswith(".json"):
                continue
            response = s3.get_object(Bucket=bucket, Key=key)
            try:
                payload = json.loads(response["Body"].read().decode("utf-8"))
            finally:
                response["Body"].close()
            for entry in payload.get("files", []):
                file_key = entry.get("file_key")
                if isinstance(file_key, str):
                    referenced.add(file_key)

    discovered: list[dict[str, str]] = []
    source_paginator = s3.get_paginator("list_objects_v2")
    for page in source_paginator.paginate(Bucket=bucket, Prefix=source_prefix):
        for item in page.get("Contents", []):
            key = item.get("Key", "")
            if key.lower().endswith(".ndjson") and key not in referenced:
                discovered.append({
                    "key": key,
                    "etag": str(item.get("ETag", "")),
                    "last_modified": str(item.get("LastModified", "")),
                })
    discovered.sort(key=lambda item: item["key"])
    return discovered


def _automatic_batch_id(objects: Sequence[dict[str, str]]) -> str:
    """Stable batch ID for a discovered set of previously unpublished source objects."""
    material = "\n".join(f'{item["key"]}|{item["etag"]}|{item["last_modified"]}' for item in objects)
    return "auto_" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Generate a producer manifest from local NDJSON files or existing S3 objects. "
            "Optionally upload source files and/or the completed manifest to S3."
        )
    )
    parser.add_argument("--batch-id", help="Optional batch ID; auto-generated when omitted in automatic mode.")
    parser.add_argument(
        "--file", dest="files", action="append", type=Path,
        help="Original local NDJSON file. Repeat for each file in the batch.",
    )
    parser.add_argument(
        "--s3-key", dest="s3_keys", action="append",
        help="Exact destination S3 key for the matching --file. Repeat in the same order.",
    )
    parser.add_argument(
        "--s3-source-key", dest="s3_source_keys", action="append",
        help="Read an already-uploaded S3 NDJSON object directly. Repeat for each object; do not combine with --file.",
    )
    parser.add_argument("--source-prefix", default=os.getenv("S3_SOURCE_PREFIX", DEFAULT_SOURCE_PREFIX),
                        help="Allowed source key prefix (default: source/)")
    parser.add_argument("--schema-version", default=DEFAULT_SCHEMA_VERSION)
    parser.add_argument("--created-at", help="Timezone-aware ISO-8601 timestamp; defaults to current UTC time.")
    parser.add_argument(
        "--output", type=Path,
        help=f"Local manifest output path; defaults to {DEFAULT_LOCAL_MANIFEST_DIR / '<batch-id>.json'}",
    )
    parser.add_argument("--overwrite", action="store_true",
                        help="Allow replacing an existing local manifest file.")

    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET"),
                        help="S3 bucket (defaults to S3_BUCKET environment variable).")
    parser.add_argument("--region", default=(os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")),
                        help="AWS region (defaults to AWS_REGION / AWS_DEFAULT_REGION / boto3 config).")
    parser.add_argument("--profile", default=(os.getenv("AWS_PROFILE") or None),
                        help="AWS shared-credentials profile; blank means use boto3's default credential chain.")
    parser.add_argument("--upload-source", action="store_true",
                        help="Upload local --file objects to S3 before manifest generation (immutable create-only).")
    parser.add_argument("--upload-manifest", action="store_true",
                        help="Upload the completed manifest to S3 after verifying all referenced source objects.")
    parser.add_argument("--manifest-prefix", default=os.getenv("S3_MANIFEST_PREFIX", DEFAULT_MANIFEST_PREFIX),
                        help="S3 manifest prefix (default: manifests/).")
    parser.add_argument("--manifest-key", help="Explicit destination S3 key for the manifest; must be under --manifest-prefix.")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    _load_dotenv_if_available()
    args = parse_args(argv)
    try:
        source_prefix = _normalise_prefix(args.source_prefix, "--source-prefix")
        manifest_prefix = _normalise_prefix(args.manifest_prefix, "--manifest-prefix")
        schema_version = args.schema_version.strip()
        if not schema_version:
            raise ValueError("--schema-version cannot be empty.")
        automatic_mode = not args.files and not args.s3_source_keys and not args.batch_id
        if not automatic_mode and bool(args.files) == bool(args.s3_source_keys):
            raise ValueError("Choose one input mode: --file, --s3-source-key, or run with no arguments for automatic S3 discovery.")
        if not automatic_mode and not args.batch_id:
            raise ValueError("--batch-id is required when using explicit input arguments.")
        if automatic_mode and (args.upload_source or args.s3_keys):
            raise ValueError("Automatic mode discovers existing S3 source objects; do not combine it with --upload-source or --s3-key.")
        if automatic_mode:
            args.upload_manifest = True
        if args.s3_keys and not args.files:
            raise ValueError("--s3-key can only be used together with --file.")
        if args.upload_source and not args.files:
            raise ValueError("--upload-source requires one or more --file arguments.")
        needs_s3 = automatic_mode or bool(args.s3_source_keys or args.upload_source or args.upload_manifest)
        if needs_s3 and not args.bucket:
            raise ValueError("S3 operations require S3_BUCKET in the project .env or --bucket.")

        manifest_entries: list[dict[str, Any]] = []
        s3 = _make_s3_client(args.profile, args.region) if needs_s3 else None

        if automatic_mode:
            pending = _discover_unmanifested_s3_objects(
                s3, bucket=args.bucket, source_prefix=source_prefix, manifest_prefix=manifest_prefix
            )
            if not pending:
                print(f"No unpublished .ndjson objects found under s3://{args.bucket}/{source_prefix}")
                print("No manifest created; all discovered source objects are already referenced by published manifests.")
                return 0
            batch_id = _automatic_batch_id(pending)
            remote_keys = _validate_remote_keys([item["key"] for item in pending], source_prefix)
            manifest_entries = _build_manifest_entries_from_s3(s3, bucket=args.bucket, keys=remote_keys)
            print(f"Automatically discovered {len(remote_keys)} unpublished source object(s).")
        else:
            batch_id = _validate_batch_id(args.batch_id)

        if args.files:
            keys = _resolve_local_keys(args.files, args.s3_keys, source_prefix, batch_id)
            for local_path, key in zip(args.files, keys, strict=True):
                size_bytes, record_count, sha256 = _measure_local_ndjson(local_path)
                expected = (size_bytes, record_count, sha256)
                uploaded_version: str | None = None
                if args.upload_source:
                    uploaded_version = _put_local_source_immutably(
                        s3, bucket=args.bucket, key=key, path=local_path
                    )
                if args.upload_source or args.upload_manifest:
                    verified_version = _verify_s3_metadata(
                        s3, bucket=args.bucket, key=key, expected=expected, version_id=uploaded_version
                    )
                else:
                    verified_version = None
                entry: dict[str, Any] = {
                    "file_key": key,
                    "record_count": record_count,
                    "size_bytes": size_bytes,
                    "sha256": sha256,
                }
                if verified_version:
                    entry["version_id"] = verified_version
                manifest_entries.append(entry)
        elif args.s3_source_keys:
            remote_keys = _validate_remote_keys(args.s3_source_keys, source_prefix)
            manifest_entries = _build_manifest_entries_from_s3(s3, bucket=args.bucket, keys=remote_keys)

        manifest = {
            "batch_id": batch_id,
            "schema_version": schema_version,
            "created_at": _parse_created_at(args.created_at),
            "files": manifest_entries,
        }

        output_path = args.output or (DEFAULT_LOCAL_MANIFEST_DIR / f"{batch_id}.json")
        if output_path.exists() and not args.overwrite:
            raise FileExistsError(
                f"Manifest already exists: {output_path}. Use --overwrite only if you intend to replace it."
            )

        s3_manifest_key = None
        if args.upload_manifest:
            s3_manifest_key = _resolve_manifest_key(batch_id, manifest_prefix, args.manifest_key)
            manifest_version = _upload_manifest_immutably(
                s3, bucket=args.bucket, key=s3_manifest_key, manifest=manifest
            )
            print(f"Manifest uploaded: s3://{args.bucket}/{s3_manifest_key}")
            if manifest_version:
                print(f"Manifest VersionId: {manifest_version}")

        _write_json_atomically(output_path, manifest, args.overwrite)

        print(f"Manifest created locally: {output_path.resolve()}")
        print(f"Batch ID: {manifest['batch_id']}")
        if automatic_mode:
            print("Mode: automatic S3 discovery; only source objects not referenced by existing manifests were included.")
        for entry in manifest["files"]:
            print(f"S3 source: s3://{args.bucket}/{entry['file_key']}" if args.bucket else f"S3 key: {entry['file_key']}")
            print(f"  record_count: {entry['record_count']}")
            print(f"  size_bytes:   {entry['size_bytes']}")
            print(f"  sha256:       {entry['sha256']}")
            if entry.get("version_id"):
                print(f"  version_id:   {entry['version_id']}")
        if args.upload_source:
            print("Source upload: completed and verified; existing source objects were not overwritten.")
        if args.upload_manifest:
            print("Manifest publication: completed; manifest key was created only if it did not already exist.")
        else:
            print("Manifest publication: not requested; local JSON was not uploaded to S3.")
        return 0
    except Exception as exc:
        # CLI utility: surface boto3's AWS error code/message without a long traceback by default.
        print(f"Manifest generation failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())