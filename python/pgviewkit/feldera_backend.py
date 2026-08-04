"""Adapter for the optional, official Feldera Python SDK.

The module itself has no import-time dependency on ``feldera``.  SDK imports and
public-surface validation happen when :class:`FelderaBackend` is constructed.
The compatibility branch points below are deliberately small and explicit:

* The tested SDK 0.324 uses ``requests_verify``; ``verify`` is an explicit
  compatibility branch for SDKs that expose that spelling.
* type-faithful ``query_arrow_dicts`` is preferred, with the documented
  mapping-returning ``query`` API as the fallback.
* snapshot subscriptions are rejected when the installed SDK's documented
  ``listen_to_pipeline`` signature does not expose ``send_snapshot``.
"""

from __future__ import annotations

import importlib
import inspect
import math
import re
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import metadata
from threading import RLock
from types import ModuleType
from typing import Any, NoReturn
from uuid import UUID

from .backend import Backend, BackendPipelineIdentity
from .capabilities import (
    NATIVE_POSTGRES_CDC_PROBE_SQL,
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
)
from .errors import (
    BackendAuthenticationError,
    BackendError,
    BackendTimeoutError,
    BackendUnavailableError,
    CompilationError,
    InvalidPipelineStateError,
    PGViewKitError,
    PipelineConflictError,
    PipelineNotFoundError,
    QueryExecutionError,
    SubscriptionError,
    UnsupportedRuntimeCapabilityError,
    UnsupportedSDKVersionError,
)
from .models import (
    ChangeEvent,
    ChangeOperation,
    CompilationProfile,
    CompiledProgram,
    DeletionResult,
    DeploymentResult,
    LifecycleAction,
    LifecycleResult,
    PipelineState,
    PipelineStatus,
    ProgramState,
    QueryResult,
    SubscriptionBatch,
    SubscriptionMessageKind,
    thaw_json,
)
from .postgres import redact_connector_secrets
from .schema import OutputSchema, ViewKey, verify_output_contracts
from .sql import AdHocSql

_DEPLOYMENT_IDENTITY_TAG_PREFIXES = ("pgviewkit.di1.", "pgviewkit.di2.")
_DEPLOYMENT_IDENTITY_TAG_PART_LENGTH = 32
_NATIVE_CDC_PROBE_SCOPE = "feldera_validate_program_postgres_cdc_endpoint_generation"
_DEFAULT_HTTP_READ_TIMEOUT_S = 30.0
_DEFAULT_HTTP_CONNECTION_TIMEOUT_S = 10.0
_DEFAULT_HTTP_MAX_RETRIES = 0
_MAX_HTTP_RETRIES = 3
_DEFAULT_COMPILATION_TIMEOUT_S = 600.0
_SUBSCRIPTION_FRAME_KEYS = frozenset({"sequence_number", "snapshot", "json_data"})
_MAX_U64 = (1 << 64) - 1
_FELDERA_0_324_RUNTIME_DEFAULTS: dict[str, Any] = {
    "checkpoint_during_suspend": True,
    "clock_resolution_usecs": 1_000_000,
    "cpu_profiler": True,
    "datafusion_memory_mb": None,
    "dev_tweaks": {},
    "env": {},
    "fault_tolerance": {
        "checkpoint_interval_secs": 60,
        "model": "none",
    },
    "hosts": 1,
    "http_workers": None,
    "init_containers": None,
    "io_workers": None,
    "logging": None,
    "max_buffering_delay_usecs": 0,
    "max_parallel_connector_init": None,
    "max_rss_mb": None,
    "min_batch_size_records": 0,
    "pin_cpus": [],
    "pipeline_template_configmap": None,
    "provisioning_timeout_secs": None,
    "resources": {
        "cpu_cores_max": None,
        "cpu_cores_min": None,
        "memory_mb_max": None,
        "memory_mb_min": None,
        "namespace": None,
        "service_account_name": None,
        "storage_class": None,
        "storage_mb_max": None,
    },
    "storage": {
        "backend": {"name": "default"},
        "cache_mib": None,
        "compression": "default",
        "min_step_storage_bytes": None,
        "min_storage_bytes": None,
    },
    "tracing": False,
    "tracing_endpoint_jaeger": "127.0.0.1:6831",
    "workers": 8,
}


@dataclass(frozen=True, slots=True)
class _ParsedSubscriptionChunk:
    events: tuple[ChangeEvent, ...]
    upstream_sequence: int | None = None
    snapshot: bool | None = None


_FELDERA_0_324_RESOURCE_KEYS = frozenset(_FELDERA_0_324_RUNTIME_DEFAULTS["resources"])
_FELDERA_0_324_STORAGE_KEYS = frozenset(_FELDERA_0_324_RUNTIME_DEFAULTS["storage"])
_FELDERA_0_324_STORAGE_BACKEND_KEYS = frozenset({"name", "config"})
_FELDERA_0_324_PIPELINE_TEMPLATE_KEYS = frozenset({"name", "key"})
_FELDERA_0_324_FILE_BACKEND_DEFAULTS: dict[str, Any] = {
    "async_threads": None,
    "ioop_delay": None,
    "sync": None,
}
_FELDERA_0_324_SYNC_DEFAULTS: dict[str, Any] = {
    "access_key": None,
    "bucket": None,
    "checkers": None,
    "endpoint": None,
    "fail_if_no_checkpoint": False,
    "flags": None,
    "ignore_checksum": None,
    "multi_thread_cutoff": None,
    "multi_thread_streams": None,
    "optimize_download_resources": True,
    "provider": None,
    "pull_interval": 10,
    "push_interval": None,
    "read_bucket": None,
    "region": None,
    "retention_min_age": 30,
    "retention_min_count": 10,
    "secret_key": None,
    "standby": False,
    "start_from_checkpoint": None,
    "transfers": None,
    "upload_concurrency": None,
}
_FELDERA_0_324_DEV_TWEAK_KEYS = frozenset(
    {
        "adaptive_joins",
        "balancer_balance_tax",
        "balancer_key_distribution_refresh_threshold",
        "balancer_min_absolute_improvement_threshold",
        "balancer_min_relative_improvement_threshold",
        "bloom_false_positive_rate",
        "buffer_cache_allocation_strategy",
        "buffer_cache_strategy",
        "buffer_max_buckets",
        "disable_auto_transaction",
        "eager_evict",
        "enable_roaring",
        "fbuf_slab_bytes_per_class",
        "fetch_distinct",
        "fetch_join",
        "max_level0_batch_size_records",
        "merger",
        "merger_threads",
        "negative_weight_multiplier",
        "now_http_driven",
        "now_offset",
        "optimize_input_during_commit",
        "splitter_chunk_size_records",
        "stack_overflow_backtrace",
        "storage_mb_max",
        "streaming_exchange",
    }
)

__all__ = ["FelderaBackend"]


def _normalized_runtime_config_0_324(config: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve the complete pinned 0.324 server-stored runtime object.

    Feldera deserializes the submitted JSON into ``RuntimeConfig`` and stores
    its fully serialized form. Keeping the pinned default projection here lets
    PgViewKit authenticate the complete object without learning defaults from
    the mutable live pipeline.
    """

    authored = thaw_json(config)
    if not isinstance(authored, dict):
        raise ValueError("runtime_config must be an object")
    unknown = set(authored).difference(_FELDERA_0_324_RUNTIME_DEFAULTS)
    if unknown:
        raise ValueError("runtime_config contains fields outside the pinned Feldera schema")
    normalized = thaw_json(_FELDERA_0_324_RUNTIME_DEFAULTS)
    if not isinstance(normalized, dict):  # pragma: no cover - module invariant
        raise RuntimeError("invalid pinned Feldera runtime defaults")

    for key, value in authored.items():
        if key == "resources":
            if not isinstance(value, dict):
                raise ValueError("runtime_config.resources must be an object")
            if set(value).difference(_FELDERA_0_324_RESOURCE_KEYS):
                raise ValueError(
                    "runtime_config.resources contains fields outside the pinned schema"
                )
            resources = dict(normalized["resources"])
            resources.update(value)
            normalized[key] = resources
        elif key == "storage":
            if value is False or value is None:
                normalized[key] = None
            elif value is True:
                continue
            elif isinstance(value, dict):
                if set(value).difference(_FELDERA_0_324_STORAGE_KEYS):
                    raise ValueError(
                        "runtime_config.storage contains fields outside the pinned schema"
                    )
                storage = dict(normalized["storage"])
                if "backend" in value:
                    backend = value["backend"]
                    if (
                        not isinstance(backend, dict)
                        or set(backend).difference(_FELDERA_0_324_STORAGE_BACKEND_KEYS)
                        or not isinstance(backend.get("name"), str)
                    ):
                        raise ValueError(
                            "runtime_config.storage.backend does not match the pinned schema"
                        )
                    backend_name = backend["name"]
                    if backend_name == "default":
                        if set(backend) != {"name"}:
                            raise ValueError("the default storage backend does not accept config")
                        storage["backend"] = {"name": "default"}
                    elif backend_name == "file":
                        file_config = backend.get("config")
                        if not isinstance(file_config, dict) or set(file_config).difference(
                            _FELDERA_0_324_FILE_BACKEND_DEFAULTS
                        ):
                            raise ValueError(
                                "the file storage backend config does not match the pinned schema"
                            )
                        normalized_file = thaw_json(_FELDERA_0_324_FILE_BACKEND_DEFAULTS)
                        if not isinstance(normalized_file, dict):  # pragma: no cover
                            raise RuntimeError("invalid pinned file backend defaults")
                        normalized_file.update(file_config)
                        sync = file_config.get("sync")
                        if sync is not None:
                            if (
                                not isinstance(sync, dict)
                                or set(sync).difference(_FELDERA_0_324_SYNC_DEFAULTS)
                                or not isinstance(sync.get("bucket"), str)
                            ):
                                raise ValueError(
                                    "the file storage sync config does not match the pinned schema"
                                )
                            normalized_sync = thaw_json(_FELDERA_0_324_SYNC_DEFAULTS)
                            if not isinstance(normalized_sync, dict):  # pragma: no cover
                                raise RuntimeError("invalid pinned sync defaults")
                            normalized_sync.update(sync)
                            start_from_checkpoint = sync.get("start_from_checkpoint")
                            if start_from_checkpoint is not None:
                                if not isinstance(start_from_checkpoint, str):
                                    raise ValueError(
                                        "storage sync start_from_checkpoint must be a UUID "
                                        "or 'latest'"
                                    )
                                if start_from_checkpoint == "latest":
                                    normalized_start = "latest"
                                else:
                                    try:
                                        normalized_start = str(UUID(start_from_checkpoint))
                                    except (AttributeError, TypeError, ValueError):
                                        raise ValueError(
                                            "storage sync start_from_checkpoint must be a UUID "
                                            "or 'latest'"
                                        ) from None
                                normalized_sync["start_from_checkpoint"] = normalized_start
                            normalized_file["sync"] = normalized_sync
                        storage["backend"] = {
                            "name": "file",
                            "config": normalized_file,
                        }
                    elif backend_name == "object":
                        object_config = backend.get("config")
                        if (
                            not isinstance(object_config, dict)
                            or not isinstance(object_config.get("url"), str)
                            or not all(
                                isinstance(item_key, str) and isinstance(item_value, str)
                                for item_key, item_value in object_config.items()
                            )
                        ):
                            raise ValueError(
                                "the object storage backend config does not match the pinned schema"
                            )
                        storage["backend"] = {
                            "name": "object",
                            "config": object_config,
                        }
                    else:
                        raise ValueError("unknown pinned Feldera storage backend")
                storage.update(
                    {item_key: item for item_key, item in value.items() if item_key != "backend"}
                )
                normalized[key] = storage
            else:
                raise ValueError("runtime_config.storage must be an object, boolean, or null")
        elif key == "fault_tolerance":
            if value is None:
                normalized[key] = {
                    "checkpoint_interval_secs": 60,
                    "model": "none",
                }
                continue
            if isinstance(value, str):
                if value not in {"initial_state", "latest_checkpoint"}:
                    raise ValueError(
                        "runtime_config.fault_tolerance does not match the pinned schema"
                    )
                normalized[key] = {
                    "checkpoint_interval_secs": 60,
                    "model": "exactly_once",
                }
                continue
            if not isinstance(value, dict) or set(value).difference(
                {"model", "checkpoint_interval_secs"}
            ):
                raise ValueError("runtime_config.fault_tolerance does not match the pinned schema")
            # In Feldera, an omitted fault_tolerance object means disabled,
            # while an explicitly present object defaults to exactly-once.
            fault_tolerance: dict[str, Any] = {
                "checkpoint_interval_secs": 60,
                "model": "exactly_once",
            }
            fault_tolerance.update(value)
            model = value.get("model", "exactly_once")
            if model is None or (isinstance(model, str) and model.lower() == "none"):
                fault_tolerance["model"] = "none"
            elif model not in {"at_least_once", "exactly_once"}:
                raise ValueError(
                    "runtime_config.fault_tolerance.model does not match the pinned schema"
                )
            normalized[key] = fault_tolerance
        elif key in {"dev_tweaks", "env"}:
            if not isinstance(value, dict):
                raise ValueError(f"runtime_config.{key} must be an object")
            if key == "env" and not all(
                isinstance(env_key, str) and isinstance(env_value, str)
                for env_key, env_value in value.items()
            ):
                raise ValueError("runtime_config.env must map strings to strings")
            if key == "dev_tweaks":
                # Named fields are Rust ``Option`` values and disappear when
                # explicitly null. Unknown flattened fields are opaque JSON
                # and therefore retain null.
                value = {
                    tweak_key: tweak_value
                    for tweak_key, tweak_value in value.items()
                    if not (tweak_key in _FELDERA_0_324_DEV_TWEAK_KEYS and tweak_value is None)
                }
                now_offset = value.get("now_offset")
                if now_offset is not None:
                    if not isinstance(now_offset, str):
                        raise ValueError("runtime_config.dev_tweaks.now_offset must be RFC 3339")
                    fraction_match = re.search(
                        r"\.(?P<fraction>[0-9]+)(?:Z|[+-][0-9]{2}:[0-9]{2})$",
                        now_offset,
                    )
                    fraction_digits = (
                        "" if fraction_match is None else fraction_match.group("fraction")
                    )
                    if len(fraction_digits) > 9:
                        raise ValueError("runtime_config.dev_tweaks.now_offset must be RFC 3339")
                    try:
                        parsed_offset = datetime.fromisoformat(now_offset.replace("Z", "+00:00"))
                        if parsed_offset.tzinfo is None:
                            raise ValueError
                        parsed_offset = parsed_offset.astimezone(UTC)
                    except (TypeError, ValueError):
                        raise ValueError(
                            "runtime_config.dev_tweaks.now_offset must be RFC 3339"
                        ) from None
                    nanosecond = (
                        parsed_offset.microsecond * 1000
                        if not fraction_digits
                        else int(fraction_digits.ljust(9, "0"))
                    )
                    if nanosecond == 0:
                        fractional = ""
                    elif nanosecond % 1_000_000 == 0:
                        fractional = f".{nanosecond // 1_000_000:03d}"
                    elif nanosecond % 1000 == 0:
                        fractional = f".{nanosecond // 1000:06d}"
                    else:
                        fractional = f".{nanosecond:09d}"
                    value["now_offset"] = (
                        f"{parsed_offset.year:04d}-{parsed_offset.month:02d}-"
                        f"{parsed_offset.day:02d}T{parsed_offset.hour:02d}:"
                        f"{parsed_offset.minute:02d}:{parsed_offset.second:02d}"
                        f"{fractional}Z"
                    )
            normalized[key] = value
        elif key == "pipeline_template_configmap":
            if value is None:
                normalized[key] = None
            elif isinstance(value, dict):
                if set(value).difference(_FELDERA_0_324_PIPELINE_TEMPLATE_KEYS) or not isinstance(
                    value.get("name"), str
                ):
                    raise ValueError(
                        "runtime_config.pipeline_template_configmap does not match "
                        "the pinned schema"
                    )
                normalized[key] = {"key": "pipelineTemplate", **value}
            else:
                raise ValueError(
                    "runtime_config.pipeline_template_configmap must be an object or null"
                )
        else:
            normalized[key] = value
    return normalized


@dataclass(frozen=True, slots=True)
class _SDKBindings:
    client_type: Any
    retry_config_type: Any
    builder_type: Any
    pipeline_type: Any
    runtime_config_type: Any
    compilation_profile_type: Any
    api_error_type: Any
    communication_error_type: Any
    timeout_error_type: Any
    request_error_type: Any
    request_timeout_error_type: Any
    version: str


def _load_module(name: str) -> ModuleType:
    try:
        return importlib.import_module(name)
    except (ImportError, ModuleNotFoundError) as exc:
        public_error = UnsupportedSDKVersionError(
            "The Feldera backend requires the optional official SDK. "
            "Install pgviewkit[feldera] (tested with feldera==0.324.0)."
        )
        del exc
        _raise_detached(public_error)


def _require_attribute(owner: Any, name: str, *, location: str) -> Any:
    value = getattr(owner, name, None)
    if value is None:
        raise UnsupportedSDKVersionError(
            f"Unsupported Feldera SDK: {location} does not expose required {name!r}."
        )
    return value


def _load_sdk_bindings() -> _SDKBindings:
    root = _load_module("feldera")
    pipeline_module = _load_module("feldera.pipeline")
    runtime_module = _load_module("feldera.runtime_config")
    enums_module = _load_module("feldera.enums")
    errors_module = _load_module("feldera.rest.errors")
    requests_errors_module = _load_module("requests.exceptions")
    try:
        sdk_version = metadata.version("feldera")
    except metadata.PackageNotFoundError:
        sdk_version = str(getattr(root, "__version__", "unknown"))

    bindings = _SDKBindings(
        client_type=_require_attribute(root, "FelderaClient", location="feldera"),
        retry_config_type=_require_attribute(root, "RetryConfig", location="feldera"),
        builder_type=_require_attribute(root, "PipelineBuilder", location="feldera"),
        pipeline_type=_require_attribute(
            pipeline_module,
            "Pipeline",
            location="feldera.pipeline",
        ),
        runtime_config_type=_require_attribute(
            runtime_module,
            "RuntimeConfig",
            location="feldera.runtime_config",
        ),
        compilation_profile_type=_require_attribute(
            enums_module,
            "CompilationProfile",
            location="feldera.enums",
        ),
        api_error_type=_require_attribute(
            errors_module,
            "FelderaAPIError",
            location="feldera.rest.errors",
        ),
        communication_error_type=_require_attribute(
            errors_module,
            "FelderaCommunicationError",
            location="feldera.rest.errors",
        ),
        timeout_error_type=_require_attribute(
            errors_module,
            "FelderaTimeoutError",
            location="feldera.rest.errors",
        ),
        request_error_type=_require_attribute(
            requests_errors_module,
            "RequestException",
            location="requests.exceptions",
        ),
        request_timeout_error_type=_require_attribute(
            requests_errors_module,
            "Timeout",
            location="requests.exceptions",
        ),
        version=sdk_version,
    )

    required_pipeline_methods = (
        "get",
        "status",
        "start",
        "start_paused",
        "resume",
        "pause",
        "stop",
        "delete",
        "program_info",
    )
    missing = [
        name
        for name in required_pipeline_methods
        if not callable(getattr(bindings.pipeline_type, name, None))
    ]
    if missing:
        raise UnsupportedSDKVersionError(
            "Unsupported Feldera SDK "
            f"{sdk_version}: Pipeline is missing {', '.join(sorted(missing))}."
        )
    if not (
        callable(getattr(bindings.pipeline_type, "query_arrow_dicts", None))
        or callable(getattr(bindings.pipeline_type, "query", None))
    ):
        raise UnsupportedSDKVersionError(
            f"Unsupported Feldera SDK {sdk_version}: Pipeline has no supported query method."
        )
    return bindings


def _accepts_keyword(callable_object: Any, keyword: str) -> bool:
    try:
        parameters = inspect.signature(callable_object).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        parameter.name == keyword or parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters
    )


def _accepts_no_arguments(callable_object: Any) -> bool:
    try:
        signature = inspect.signature(callable_object)
        signature.bind()
    except (TypeError, ValueError):
        return False
    return True


def _close_subscription_resources(resources: Sequence[Any]) -> None:
    """Close each distinct public subscription resource, preserving the first error."""

    first_error: Exception | None = None
    closed_ids: set[int] = set()
    for resource in resources:
        resource_id = id(resource)
        if resource_id in closed_ids:
            continue
        closed_ids.add(resource_id)
        try:
            close = getattr(resource, "close", None)
            if callable(close):
                close()
        except Exception as exc:
            if first_error is None:
                first_error = exc
    if first_error is not None:
        error = first_error
        first_error = None
        raise error


_PIPELINE_STATES: dict[str, PipelineState] = {
    "notfound": PipelineState.NOT_FOUND,
    "stopped": PipelineState.STOPPED,
    "shutdown": PipelineState.STOPPED,
    "provisioning": PipelineState.PROVISIONING,
    "unavailable": PipelineState.UNAVAILABLE,
    "standby": PipelineState.STANDBY,
    "awaitingapproval": PipelineState.AWAITING_APPROVAL,
    "initializing": PipelineState.INITIALIZING,
    "bootstrapping": PipelineState.BOOTSTRAPPING,
    "concurrentbootstrapping": PipelineState.CONCURRENT_BOOTSTRAPPING,
    "synchronizing": PipelineState.SYNCHRONIZING,
    "replaying": PipelineState.REPLAYING,
    "paused": PipelineState.PAUSED,
    "running": PipelineState.RUNNING,
    "suspended": PipelineState.SUSPENDED,
    "stopping": PipelineState.STOPPING,
    "shuttingdown": PipelineState.STOPPING,
    "failed": PipelineState.FAILED,
}

_PROGRAM_STATES: dict[str, ProgramState] = {
    "pending": ProgramState.PENDING,
    "compilingsql": ProgramState.COMPILING_SQL,
    "sqlcompiled": ProgramState.SQL_COMPILED,
    "compilingrust": ProgramState.COMPILING_RUST,
    "success": ProgramState.SUCCESS,
    "sqlerror": ProgramState.SQL_ERROR,
    "rusterror": ProgramState.RUST_ERROR,
    "systemerror": ProgramState.SYSTEM_ERROR,
}


def _enum_text(value: Any) -> str:
    name = getattr(value, "name", None)
    return str(name if name is not None else value)


def _normalized_token(value: Any) -> str:
    return "".join(character for character in _enum_text(value).casefold() if character.isalnum())


def _pipeline_state(value: Any) -> PipelineState:
    return _PIPELINE_STATES.get(_normalized_token(value), PipelineState.UNKNOWN)


def _program_state(value: Any) -> ProgramState:
    return _PROGRAM_STATES.get(_normalized_token(value), ProgramState.UNKNOWN)


def _format_details(value: Any) -> str | None:
    if not value:
        return None
    return "backend reported pipeline errors (details redacted)"


def _diagnostics(details: Any) -> tuple[Mapping[str, Any], ...]:
    if isinstance(details, Mapping):
        return (dict(details),)
    if isinstance(details, Sequence) and not isinstance(details, (str, bytes, bytearray)):
        return tuple(dict(item) for item in details if isinstance(item, Mapping))
    return ()


def _optional_text(value: Any) -> str | None:
    return None if value is None else str(value)


def _response_field(value: Any, name: str) -> Any:
    if isinstance(value, Mapping):
        return value.get(name)
    return getattr(value, name, None)


def _program_validation_messages(result: Mapping[str, Any]) -> tuple[Mapping[str, Any], ...]:
    sql_error = result.get("SqlError")
    if not isinstance(sql_error, Mapping):
        return ()
    info = sql_error.get("info")
    if not isinstance(info, Mapping):
        return ()
    messages = info.get("messages")
    if not isinstance(messages, Sequence) or isinstance(
        messages,
        (str, bytes, bytearray),
    ):
        return ()
    return tuple(message for message in messages if isinstance(message, Mapping))


def _raise_detached(error: PGViewKitError) -> NoReturn:
    """Raise a public error without retaining the secret-bearing SDK exception.

    ``raise ... from None`` suppresses display of an active exception but still
    leaves that exception reachable through ``__context__``.  Catching the
    public error once, clearing both links, and using a bare re-raise preserves
    the sanitized exception while removing the underlying SDK object entirely.
    """

    error = error.with_traceback(None)
    try:
        raise error from None
    except PGViewKitError as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


_MAX_QUERY_ROWS = 10_001
_FORBIDDEN_QUERY_WORDS = frozenset(
    {
        "ALTER",
        "ANALYZE",
        "ATTACH",
        "BEGIN",
        "CALL",
        "COMMIT",
        "COPY",
        "CREATE",
        "DEALLOCATE",
        "DELETE",
        "DETACH",
        "DROP",
        "EXECUTE",
        "EXPLAIN",
        "GRANT",
        "INSERT",
        "INTERSECT",
        "INTO",
        "JOIN",
        "MERGE",
        "OFFSET",
        "PREPARE",
        "RELEASE",
        "RESET",
        "REVOKE",
        "ROLLBACK",
        "SAVEPOINT",
        "SET",
        "START",
        "TRUNCATE",
        "UNION",
        "UPDATE",
        "VACUUM",
    }
)


def _read_query_tokens(sql: str) -> tuple[tuple[str, str, int], ...]:
    """Tokenize the deliberately small, read-only query surface."""

    tokens: list[tuple[str, str, int]] = []
    depth = 0
    index = 0
    while index < len(sql):
        character = sql[index]
        if character.isspace():
            index += 1
            continue
        if character == "'":
            index += 1
            while index < len(sql):
                if sql[index] != "'":
                    index += 1
                    continue
                if index + 1 < len(sql) and sql[index + 1] == "'":
                    index += 2
                    continue
                index += 1
                break
            else:
                raise ValueError("query contains an unterminated string literal")
            tokens.append(("literal", "", depth))
            continue
        if character == '"':
            index += 1
            identifier: list[str] = []
            while index < len(sql):
                if sql[index] != '"':
                    identifier.append(sql[index])
                    index += 1
                    continue
                if index + 1 < len(sql) and sql[index + 1] == '"':
                    identifier.append('"')
                    index += 2
                    continue
                index += 1
                break
            else:
                raise ValueError("query contains an unterminated quoted identifier")
            tokens.append(("identifier", "".join(identifier), depth))
            continue
        if (
            character == ";"
            or (character == "-" and index + 1 < len(sql) and sql[index + 1] == "-")
            or (character == "/" and index + 1 < len(sql) and sql[index + 1] == "*")
        ):
            raise ValueError("query comments and statement separators are not supported")
        if character == "$":
            raise ValueError("query dollar quoting and parameters are not supported")
        if character == "*":
            tokens.append(("star", character, depth))
            index += 1
            continue
        if character == "(":
            if depth == 0:
                tokens.append(("left_parenthesis", character, depth))
            depth += 1
            index += 1
            continue
        if character == ")":
            depth -= 1
            if depth < 0:
                raise ValueError("query contains unbalanced parentheses")
            if depth == 0:
                tokens.append(("right_parenthesis", character, depth))
            index += 1
            continue
        if character.isalpha() or character == "_":
            end = index + 1
            while end < len(sql) and (sql[end].isalnum() or sql[end] in {"_", "$"}):
                end += 1
            tokens.append(("word", sql[index:end].upper(), depth))
            index = end
            continue
        if character.isdigit():
            end = index + 1
            while end < len(sql) and sql[end].isdigit():
                end += 1
            tokens.append(("number", sql[index:end], depth))
            index = end
            continue
        index += 1
    if depth != 0:
        raise ValueError("query contains unbalanced parentheses")
    return tuple(tokens)


def _validate_bounded_select(sql: str) -> AdHocSql:
    """Accept one bounded, ordered SELECT and reject every mutation surface."""

    try:
        normalized = str(AdHocSql(sql))
    except (TypeError, ValueError) as exc:
        raise ValueError(str(exc)) from None
    tokens = _read_query_tokens(normalized)
    words = [
        (index, value, depth) for index, (kind, value, depth) in enumerate(tokens) if kind == "word"
    ]
    if (
        not words
        or words[0][1] != "SELECT"
        or words[0][2] != 0
        or len(tokens) < 4
        or tokens[0] != ("word", "SELECT", 0)
        or tokens[1] != ("star", "*", 0)
    ):
        raise ValueError("query must be a SELECT * statement")
    forbidden = sorted({value for _, value, _ in words if value in _FORBIDDEN_QUERY_WORDS})
    if forbidden:
        raise ValueError(f"query contains unsupported SQL keyword {forbidden[0]!r}")
    if sum(value == "SELECT" for _, value, _ in words) != 1:
        raise ValueError("query must not contain nested or multiple SELECT statements")

    top_level_words = [(index, value) for index, value, depth in words if depth == 0]
    from_positions = [index for index, value in top_level_words if value == "FROM"]
    order_positions = [index for index, value in top_level_words if value == "ORDER"]
    by_positions = [index for index, value in top_level_words if value == "BY"]
    limit_positions = [index for index, value in top_level_words if value == "LIMIT"]
    where_positions = [index for index, value in top_level_words if value == "WHERE"]
    if (
        len(from_positions) != 1
        or from_positions[0] != 2
        or len(order_positions) != 1
        or len(by_positions) != 1
        or len(limit_positions) != 1
        or len(where_positions) > 1
        or not (
            words[0][0]
            < from_positions[0]
            < order_positions[0]
            < by_positions[0]
            < limit_positions[0]
        )
    ):
        raise ValueError("query must contain one FROM, ORDER BY, and trailing LIMIT")
    if any(value == "FROM" and depth != 0 for _, value, depth in words):
        raise ValueError("query must read one materialized relation without subqueries")
    relation_kind, _relation_name, relation_depth = tokens[3]
    if relation_kind not in {"identifier", "word"} or relation_depth != 0:
        raise ValueError("query FROM target must be one relation")
    if where_positions:
        if where_positions[0] != 4 or order_positions[0] <= where_positions[0] + 1:
            raise ValueError("query WHERE clause must follow the relation")
    elif order_positions[0] != 4:
        raise ValueError("query must not alias or combine the materialized relation")

    limit_index = limit_positions[0]
    if limit_index + 1 >= len(tokens):
        raise ValueError("query LIMIT must be a positive integer")
    limit_kind, limit_text, limit_depth = tokens[limit_index + 1]
    if limit_kind != "number" or limit_depth != 0 or limit_index + 2 != len(tokens):
        raise ValueError("query LIMIT must be a trailing positive integer")
    limit = int(limit_text)
    if not 1 <= limit <= _MAX_QUERY_ROWS:
        raise ValueError(f"query LIMIT must be between 1 and {_MAX_QUERY_ROWS}")
    return AdHocSql(normalized)


class FelderaBackend(Backend):
    """Backend implemented with Feldera's official synchronous Python SDK."""

    def __init__(
        self,
        url: str = "http://127.0.0.1:8080",
        *,
        api_key: str | None = None,
        timeout: float = _DEFAULT_HTTP_READ_TIMEOUT_S,
        connection_timeout: float = _DEFAULT_HTTP_CONNECTION_TIMEOUT_S,
        http_max_retries: int = _DEFAULT_HTTP_MAX_RETRIES,
        compilation_timeout: float = _DEFAULT_COMPILATION_TIMEOUT_S,
        verify: bool | str | None = None,
        image_digest: str | None = None,
        build_id: str,
        platform: str,
        client: Any | None = None,
    ) -> None:
        self._sdk = _load_sdk_bindings()
        timeout = self._positive_finite_timeout(timeout, label="timeout")
        connection_timeout = self._positive_finite_timeout(
            connection_timeout,
            label="connection_timeout",
        )
        http_max_retries = self._bounded_http_max_retries(http_max_retries)
        self._compilation_timeout = self._positive_finite_timeout(
            compilation_timeout,
            label="compilation_timeout",
        )
        # Feldera SDK 0.324 mutates one shared HTTP headers dictionary to set
        # Content-Type. Serialize SDK calls so worker threads cannot race that
        # dictionary (including its Authorization entry).
        self._sdk_call_lock = RLock()
        self._client = (
            client
            if client is not None
            else self._create_client(
                url=url,
                api_key=api_key,
                timeout=timeout,
                connection_timeout=connection_timeout,
                http_max_retries=http_max_retries,
                verify=verify,
            )
        )
        injected_config = getattr(self._client, "config", None) if client is not None else None
        if client is not None:
            if injected_config is None:
                raise UnsupportedSDKVersionError(
                    "Injected Feldera client must expose finite transport and retry configuration."
                )
            self._positive_finite_timeout(
                getattr(injected_config, "timeout", None),
                label="injected client read timeout",
            )
            self._positive_finite_timeout(
                getattr(injected_config, "connection_timeout", None),
                label="injected client connection timeout",
            )
            injected_retry_config = getattr(injected_config, "retry_config", None)
            injected_max_retries = getattr(injected_retry_config, "max_retries", None)
            try:
                normalized_injected_retries = self._bounded_http_max_retries(injected_max_retries)
            except (TypeError, ValueError):
                raise UnsupportedSDKVersionError(
                    "Injected Feldera client must expose a bounded retry_config.max_retries."
                ) from None
            if normalized_injected_retries != http_max_retries:
                raise ValueError(
                    "injected client retry_config.max_retries must match http_max_retries"
                )
        listener = getattr(self._client, "listen_to_pipeline", None)
        if not callable(listener):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "FelderaClient.listen_to_pipeline is required."
            )
        self._image_digest = image_digest
        self._build_id = build_id
        self._platform = platform

    @staticmethod
    def _positive_finite_timeout(value: Any, *, label: str) -> float:
        if isinstance(value, bool):
            raise ValueError(f"{label} must be a positive finite number")
        try:
            normalized = float(value)
        except (TypeError, ValueError, OverflowError):
            raise ValueError(f"{label} must be a positive finite number") from None
        if not math.isfinite(normalized) or normalized <= 0:
            raise ValueError(f"{label} must be a positive finite number")
        return normalized

    @staticmethod
    def _bounded_http_max_retries(value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError("http_max_retries must be an integer")
        if not 0 <= value <= _MAX_HTTP_RETRIES:
            raise ValueError(f"http_max_retries must be between 0 and {_MAX_HTTP_RETRIES}")
        return int(value)

    @property
    def sdk_version(self) -> str:
        """Installed official SDK version."""

        return self._sdk.version

    def capabilities(self) -> RuntimeCapabilityReport:
        """Probe endpoint generation and qualify the exact runtime artifact.

        A verified probe does not prove full Rust compilation, pipeline
        creation, startup, PostgreSQL connectivity, or runtime qualification.
        Managed deployment is eligible only when the exact observed identity is
        present in PgViewKit's source-controlled qualification registry.
        """

        validate_program = getattr(self._client, "validate_program", None)
        identity = self.runtime_identity()

        if not callable(validate_program):
            probe = NativePostgresCdcCapability.UNKNOWN
            return RuntimeCapabilityReport(
                identity=identity,
                native_postgres_cdc=probe,
                reason="FelderaClient.validate_program is unavailable",
            )

        try:
            with self._sdk_call_lock:
                result = validate_program(NATIVE_POSTGRES_CDC_PROBE_SQL)
        except Exception as exc:
            self._raise_translated(
                exc,
                operation="capabilities",
                pipeline_name=None,
            )
        if not isinstance(result, Mapping):
            return RuntimeCapabilityReport(
                identity=identity,
                native_postgres_cdc=NativePostgresCdcCapability.UNKNOWN,
                reason=f"{_NATIVE_CDC_PROBE_SCOPE} returned an unrecognized response",
            )
        if "Success" in result:
            probe = NativePostgresCdcCapability.VERIFIED
            return RuntimeCapabilityReport(
                identity=identity,
                native_postgres_cdc=probe,
                reason=(
                    "Feldera validate_program generated the postgres_cdc_input "
                    "endpoint; compile/start were not probed"
                ),
            )

        for diagnostic in _program_validation_messages(result):
            error_type = str(diagnostic.get("error_type", ""))
            message = str(diagnostic.get("message", ""))
            if error_type == "ConnectorGenerationError" and "expected an input variant" in message:
                probe = NativePostgresCdcCapability.UNSUPPORTED
                return RuntimeCapabilityReport(
                    identity=identity,
                    native_postgres_cdc=probe,
                    reason=("runtime cannot generate an input endpoint for postgres_cdc_input"),
                )
        probe = NativePostgresCdcCapability.UNKNOWN
        return RuntimeCapabilityReport(
            identity=identity,
            native_postgres_cdc=probe,
            reason=f"{_NATIVE_CDC_PROBE_SCOPE} failed for another reason",
        )

    def runtime_identity(self) -> RuntimeIdentity:
        """Combine runtime-reported identity with operator-asserted artifact metadata.

        PgViewKit reads ``version`` and ``revision`` from Feldera. The image
        digest, build identifier, and platform were supplied by the operator;
        PgViewKit binds them into manifests but does not remotely attest them.
        """

        get_config = getattr(self._client, "get_config", None)
        if not callable(get_config):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "FelderaClient.get_config is required for runtime identity.",
                operation="runtime_identity",
            )
        try:
            with self._sdk_call_lock:
                config = get_config()
            version = _optional_text(_response_field(config, "version"))
            revision = _optional_text(_response_field(config, "revision"))
            if version is None or not version.strip() or revision is None or not revision.strip():
                raise ValueError("runtime identity fields are unavailable")
            return RuntimeIdentity(
                version=version,
                revision=revision,
                build_id=self._build_id,
                platform=self._platform,
                image_digest=self._image_digest,
            )
        except Exception as exc:
            self._raise_translated(
                exc,
                operation="runtime_identity",
                pipeline_name=None,
            )

    def _create_client(
        self,
        *,
        url: str,
        api_key: str | None,
        timeout: float | None,
        connection_timeout: float | None,
        http_max_retries: int,
        verify: bool | str | None,
    ) -> Any:
        constructor = self._sdk.client_type
        kwargs: dict[str, Any] = {"url": url}
        optional = {
            "api_key": api_key,
            "timeout": timeout,
            "connection_timeout": connection_timeout,
        }
        for name, value in optional.items():
            if value is None:
                continue
            if not _accepts_keyword(constructor, name):
                raise UnsupportedSDKVersionError(
                    f"Unsupported Feldera SDK {self._sdk.version}: "
                    f"FelderaClient does not accept {name!r}."
                )
            kwargs[name] = value

        if not _accepts_keyword(constructor, "retry_config"):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "FelderaClient does not accept 'retry_config'."
            )
        try:
            kwargs["retry_config"] = self._sdk.retry_config_type(max_retries=http_max_retries)
        except (TypeError, ValueError) as exc:
            public_error = UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "cannot construct a bounded RetryConfig."
            )
            del exc
            _raise_detached(public_error)

        if verify is not None:
            if _accepts_keyword(constructor, "requests_verify"):
                kwargs["requests_verify"] = verify
            elif _accepts_keyword(constructor, "verify"):
                kwargs["verify"] = verify
            else:
                raise UnsupportedSDKVersionError(
                    f"Unsupported Feldera SDK {self._sdk.version}: "
                    "FelderaClient exposes neither 'requests_verify' nor 'verify'."
                )
        try:
            return constructor(**kwargs)
        except TypeError as exc:
            public_error = UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "cannot construct FelderaClient (details redacted)."
            )
            del exc
            _raise_detached(public_error)
        except Exception as exc:
            self._raise_translated(exc, operation="initialize", pipeline_name=None)

    def _translated_error(
        self,
        exc: Exception,
        *,
        operation: str,
        pipeline_name: str | None,
    ) -> PGViewKitError:
        if isinstance(exc, PGViewKitError):
            return exc

        status_code_value = getattr(exc, "status_code", None)
        status_code = status_code_value if isinstance(status_code_value, int) else None
        error_code_value = getattr(exc, "error_code", None)
        error_code = (
            redact_connector_secrets(str(error_code_value))
            if error_code_value is not None
            else None
        )
        details = redact_connector_secrets(getattr(exc, "details", None))
        raw_message = str(getattr(exc, "message", None) or exc)
        context = f"{operation} failed"
        if pipeline_name is not None:
            context += f" for pipeline {pipeline_name!r}"
        full_message = f"{context} (backend details redacted)"

        if isinstance(
            exc,
            (
                self._sdk.timeout_error_type,
                self._sdk.request_timeout_error_type,
                TimeoutError,
            ),
        ):
            return BackendTimeoutError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
                status_code=status_code,
                error_code=error_code,
                details=details,
                retryable=True,
            )
        if isinstance(
            exc,
            (
                self._sdk.communication_error_type,
                self._sdk.request_error_type,
            ),
        ):
            return BackendUnavailableError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
                status_code=status_code,
                error_code=error_code,
                details=details,
                retryable=True,
            )

        if isinstance(exc, self._sdk.api_error_type):
            common: dict[str, Any] = {
                "operation": operation,
                "pipeline_name": pipeline_name,
                "status_code": status_code,
                "error_code": error_code,
                "details": details,
            }
            if status_code in {401, 403}:
                return BackendAuthenticationError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if status_code == 404:
                return PipelineNotFoundError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if status_code == 409:
                return PipelineConflictError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if status_code in {429, 502, 503, 504}:
                return BackendUnavailableError(
                    full_message,
                    **common,
                    retryable=True,
                )
            if status_code == 501:
                return UnsupportedRuntimeCapabilityError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if operation == "deploy" and status_code in {400, 422}:
                return CompilationError(
                    full_message,
                    pipeline_name=pipeline_name,
                    diagnostics=_diagnostics(details),
                )
            if operation == "query":
                return QueryExecutionError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if operation == "subscribe":
                return SubscriptionError(
                    full_message,
                    **common,
                    retryable=False,
                )
            if status_code in {400, 412, 422}:
                return InvalidPipelineStateError(
                    full_message,
                    **common,
                    retryable=False,
                )

        if operation == "query":
            return QueryExecutionError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
            )
        if operation == "subscribe":
            return SubscriptionError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
            )
        if operation == "deploy" and isinstance(exc, RuntimeError):
            if "already exists" in raw_message.casefold():
                return PipelineConflictError(
                    full_message,
                    operation=operation,
                    pipeline_name=pipeline_name,
                    status_code=409,
                )
            return CompilationError(
                full_message,
                pipeline_name=pipeline_name,
            )
        if isinstance(exc, RuntimeError):
            return InvalidPipelineStateError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
            )
        return BackendError(
            full_message,
            operation=operation,
            pipeline_name=pipeline_name,
            status_code=status_code,
            error_code=error_code,
            details=details,
        )

    def _raise_translated(
        self,
        exc: Exception,
        *,
        operation: str,
        pipeline_name: str | None,
    ) -> NoReturn:
        public_error = self._translated_error(
            exc,
            operation=operation,
            pipeline_name=pipeline_name,
        )
        # Keep the raw SDK object out of the public traceback frame's locals.
        del exc
        _raise_detached(public_error)

    def _pipeline(self, pipeline_name: str) -> Any:
        try:
            with self._sdk_call_lock:
                return self._sdk.pipeline_type.get(pipeline_name, self._client)
        except Exception as exc:
            self._raise_translated(exc, operation="get", pipeline_name=pipeline_name)

    def _runtime_config(self, config: Mapping[str, Any]) -> Any:
        if self._sdk.version != "0.324.0":
            raise UnsupportedSDKVersionError(
                "Authenticated runtime normalization is pinned to Feldera SDK 0.324.0.",
                operation="deploy",
            )
        runtime_type = self._sdk.runtime_config_type
        try:
            from_dict = _require_attribute(
                runtime_type,
                "from_dict",
                location="feldera.runtime_config.RuntimeConfig",
            )
            return from_dict(_normalized_runtime_config_0_324(config))
        except UnsupportedSDKVersionError:
            raise
        except (TypeError, ValueError) as exc:
            public_error = CompilationError("invalid Feldera runtime_config (details redacted)")
            del exc
            _raise_detached(public_error)

    def _compilation_profile(self, profile: CompilationProfile) -> Any:
        sdk_name = (
            "SERVER_DEFAULT" if profile is CompilationProfile.SERVER_DEFAULT else profile.name
        )
        value = getattr(self._sdk.compilation_profile_type, sdk_name, None)
        if value is None and profile is not CompilationProfile.SERVER_DEFAULT:
            raise UnsupportedSDKVersionError(
                f"Feldera SDK {self._sdk.version} does not support "
                f"compilation profile {profile.value!r}.",
                operation="deploy",
            )
        if profile is CompilationProfile.SERVER_DEFAULT and not hasattr(
            self._sdk.compilation_profile_type,
            sdk_name,
        ):
            raise UnsupportedSDKVersionError(
                f"Feldera SDK {self._sdk.version} does not expose SERVER_DEFAULT.",
                operation="deploy",
            )
        return value

    @staticmethod
    def _validate_deployment_identity(deployment_identity: str) -> None:
        if len(deployment_identity) != 64 or any(
            character not in "0123456789abcdef" for character in deployment_identity
        ):
            raise ValueError("deployment_identity must be a lowercase 64-hex digest")

    def _builder(self, program: CompiledProgram, deployment_identity: str) -> Any:
        self._validate_deployment_identity(deployment_identity)
        program_hash_parts = (
            deployment_identity[:_DEPLOYMENT_IDENTITY_TAG_PART_LENGTH],
            deployment_identity[_DEPLOYMENT_IDENTITY_TAG_PART_LENGTH:],
        )
        program_hash_tags = [
            f"{prefix}{part}"
            for prefix, part in zip(
                _DEPLOYMENT_IDENTITY_TAG_PREFIXES,
                program_hash_parts,
                strict=True,
            )
        ]
        kwargs = {
            "client": self._client,
            "name": program.name,
            "sql": program.sql,
            "udf_rust": program.udf_rust,
            "udf_toml": program.udf_toml,
            "description": program.description,
            # Feldera 0.324 limits each tag (excluding an optional color suffix)
            # to 50 characters. Split the 64-hex behavior hash into two
            # versioned 32-hex segments; each resulting tag is 46 characters.
            "tags": program_hash_tags,
            "compilation_profile": self._compilation_profile(program.compilation_profile),
            "runtime_config": self._runtime_config(program.runtime_config),
        }
        missing = [key for key in kwargs if not _accepts_keyword(self._sdk.builder_type, key)]
        if missing:
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: PipelineBuilder "
                f"does not accept {', '.join(sorted(missing))}.",
                operation="deploy",
            )
        try:
            builder = self._sdk.builder_type(**kwargs)
            # Feldera 0.324's builder also consults process environment
            # variables that are not constructor arguments.  Those knobs can
            # change compiler inputs without changing ``CompiledProgram`` and
            # therefore cannot participate in an authenticated deployment.
            if getattr(builder, "runtime_version", None) is not None or bool(
                getattr(builder, "use_platform_compiler", False)
            ):
                raise UnsupportedSDKVersionError(
                    "Feldera runtime/compiler environment overrides are not "
                    "supported by authenticated PgViewKit deployments.",
                    operation="deploy",
                )
            return builder
        except UnsupportedSDKVersionError:
            raise
        except TypeError as exc:
            public_error = UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "cannot construct PipelineBuilder (details redacted).",
                operation="deploy",
            )
            del exc
            _raise_detached(public_error)

    def _causally_reassert_builder(
        self, builder: Any, program: CompiledProgram
    ) -> Mapping[str, Any]:
        """Reassert the exact request and retain its causal id/version response."""

        http = getattr(self._client, "http", None)
        put = getattr(http, "put", None)
        if not callable(put):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "the pinned causal pipeline PUT response is unavailable.",
                operation="deploy",
            )
        # The 0.324 Python SDK's ``RuntimeConfig.to_dict()`` drops every
        # top-level ``None``. That changes explicit Feldera semantics such as
        # storage=false/null and clock_resolution_usecs=null back to server
        # defaults. The exact raw PUT therefore uses PgViewKit's pinned,
        # server-normalized mapping directly instead of SDK serialization.
        runtime_payload = _normalized_runtime_config_0_324(program.runtime_config)
        profile = getattr(builder, "compilation_profile", None)
        profile_value = getattr(profile, "value", profile)
        body = {
            "name": program.name,
            "program_code": program.sql.strip(),
            "udf_rust": program.udf_rust,
            "udf_toml": program.udf_toml,
            "program_config": {
                "cache": True,
                "profile": profile_value,
                "runtime_version": None,
                "use_platform_compiler": False,
            },
            "runtime_config": runtime_payload,
            "description": program.description,
            "tags": list(getattr(builder, "tags", ())),
        }
        response = put(path=f"/pipelines/{program.name}", body=body)
        if not isinstance(response, Mapping):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "pipeline PUT did not return PipelineInfo.",
                operation="deploy",
            )
        return response

    @staticmethod
    def _declared_output_contracts(
        program: CompiledProgram,
    ) -> dict[str, tuple[OutputSchema, ViewKey]]:
        """Return compiler-verifiable contracts for explicitly managed outputs."""

        contracts: dict[str, tuple[OutputSchema, ViewKey]] = {}
        for view in program.views:
            if view.output_schema is None:
                continue
            if view.key is None:
                raise CompilationError(
                    f"view {view.name!r} declares output_schema without a stable key",
                    pipeline_name=program.name,
                )
            contracts[view.name] = (view.output_schema, view.key)
        return contracts

    def _verify_compiled_output_contracts(
        self,
        pipeline: Any,
        program: CompiledProgram,
        contracts: Mapping[str, tuple[OutputSchema, ViewKey]],
    ) -> None:
        """Authenticate served relation shape against causal compiler output."""

        if not contracts:
            return
        program_info_member = getattr(pipeline, "program_info", None)
        if callable(program_info_member):
            raw_program_info = program_info_member()
        else:
            # ``Client._wait_for_compilation`` in the pinned 0.324 SDK returns
            # ``feldera.rest.pipeline.Pipeline``. Its causal compiler metadata
            # is a mapping attribute, whereas the public high-level Pipeline
            # exposes a ``program_info()`` method. Both represent the exact
            # expected program version selected by the waiter.
            raw_program_info = program_info_member
        if not isinstance(raw_program_info, Mapping):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "causal Pipeline.program_info is required for output contracts.",
                operation="deploy",
            )
        try:
            verify_output_contracts(raw_program_info, contracts)
        except (TypeError, ValueError) as exc:
            public_error = CompilationError(
                "compiled output does not satisfy the declared schema/key contract "
                "(details redacted)",
                pipeline_name=program.name,
            )
            del exc
            _raise_detached(public_error)

    def deploy(
        self,
        program: CompiledProgram,
        *,
        deployment_identity: str,
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        self._validate_deployment_identity(deployment_identity)
        output_contracts = self._declared_output_contracts(program)
        if output_contracts and not wait:
            raise CompilationError(
                "declared output contracts require deploy(wait=True)",
                pipeline_name=program.name,
            )
        previous = self.status(program.name)
        existed = previous.state is not PipelineState.NOT_FOUND
        builder = self._builder(program, deployment_identity)
        method_name = "create_or_replace" if replace else "create"
        method = getattr(builder, method_name, None)
        if not callable(method):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                f"PipelineBuilder.{method_name} is required.",
                operation="deploy",
            )
        if not _accepts_keyword(method, "wait"):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                f"PipelineBuilder.{method_name} does not accept 'wait'.",
                operation="deploy",
            )
        try:
            with self._sdk_call_lock:
                # The high-level 0.324 builder discards the core-mutation PUT
                # response. Submit without waiting, then exactly reassert the
                # request. The latter may also restore explicit nulls erased by
                # SDK serialization, and its direct PipelineInfo response is
                # the causal id/version authority recorded by the controller.
                method(wait=False)
                causal = self._causally_reassert_builder(builder, program)
                pipeline_id = causal.get("id")
                pipeline_version = causal.get("version")
                program_version = causal.get("program_version")
                if (
                    not isinstance(pipeline_id, str)
                    or not isinstance(pipeline_version, int)
                    or isinstance(pipeline_version, bool)
                ):
                    raise ValueError("invalid causal backend id/version")
                causal_identity = BackendPipelineIdentity(
                    pipeline_id=pipeline_id,
                    pipeline_version=pipeline_version,
                )
                if (
                    not isinstance(program_version, int)
                    or isinstance(program_version, bool)
                    or program_version < 1
                ):
                    raise UnsupportedSDKVersionError(
                        f"Unsupported Feldera SDK {self._sdk.version}: "
                        "pipeline PUT returned an invalid program_version.",
                        operation="deploy",
                    )
                if wait:
                    wait_for_compilation = getattr(
                        self._client,
                        "_wait_for_compilation",
                        None,
                    )
                    if (
                        not callable(wait_for_compilation)
                        or not _accepts_keyword(
                            wait_for_compilation,
                            "expected_program_version",
                        )
                        or not _accepts_keyword(
                            wait_for_compilation,
                            "timeout_s",
                        )
                    ):
                        raise UnsupportedSDKVersionError(
                            f"Unsupported Feldera SDK {self._sdk.version}: "
                            "causal compilation waiting is unavailable.",
                            operation="deploy",
                        )
                    compiled_pipeline = wait_for_compilation(
                        program.name,
                        expected_program_version=program_version,
                        timeout_s=self._compilation_timeout,
                    )
                    self._verify_compiled_output_contracts(
                        compiled_pipeline,
                        program,
                        output_contracts,
                    )
                current = self.status(program.name)
        except UnsupportedSDKVersionError:
            raise
        except ValueError as exc:
            public_error = UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "pipeline PUT returned an invalid id/version.",
                operation="deploy",
            )
            del exc
            _raise_detached(public_error)
        except Exception as exc:
            self._raise_translated(exc, operation="deploy", pipeline_name=program.name)
        return DeploymentResult(
            pipeline_name=program.name,
            deployment_identity=deployment_identity,
            backend_pipeline_id=causal_identity.pipeline_id,
            backend_pipeline_version=causal_identity.pipeline_version,
            replaced=replace and existed,
            status=current,
        )

    def status(self, pipeline_name: str) -> PipelineStatus:
        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                raw_status = pipeline.status()
                state = _pipeline_state(raw_status)
                program_state: ProgramState | None = None
                program_status_method = getattr(pipeline, "program_status", None)
                if callable(program_status_method):
                    program_state = _program_state(program_status_method())

                error: str | None = None
                if state in {
                    PipelineState.FAILED,
                    PipelineState.UNAVAILABLE,
                    PipelineState.UNKNOWN,
                } or program_state in {
                    ProgramState.SQL_ERROR,
                    ProgramState.RUST_ERROR,
                    ProgramState.SYSTEM_ERROR,
                }:
                    errors_method = getattr(pipeline, "errors", None)
                    if callable(errors_method):
                        error = _format_details(errors_method())
                return PipelineStatus(
                    pipeline_name=pipeline_name,
                    state=state,
                    program_state=program_state,
                    error=error,
                    raw_state=_enum_text(raw_status),
                )
        except Exception as exc:
            try:
                self._raise_translated(exc, operation="status", pipeline_name=pipeline_name)
            except PipelineNotFoundError:
                return PipelineStatus(
                    pipeline_name=pipeline_name,
                    state=PipelineState.NOT_FOUND,
                    raw_state="NOT_FOUND",
                )

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        """Read the exact PgViewKit keyed-identity tag from a deployed pipeline."""

        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                tags_method = getattr(pipeline, "tags", None)
                if not callable(tags_method):
                    raise UnsupportedSDKVersionError(
                        f"Unsupported Feldera SDK {self._sdk.version}: Pipeline.tags is required.",
                        operation="deployed_program_identity",
                    )
                raw_tags = tags_method()
            return self._deployment_identity_from_tags(raw_tags)
        except Exception as exc:
            try:
                self._raise_translated(
                    exc,
                    operation="deployed_program_identity",
                    pipeline_name=pipeline_name,
                )
            except PipelineNotFoundError:
                return None

    def deployed_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        """Read Feldera's immutable pipeline UUID and core version atomically."""

        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                live = getattr(pipeline, "_inner", pipeline)
                live_pipeline_id = getattr(live, "id", None)
                live_pipeline_version = getattr(live, "version", None)
            if (
                not isinstance(live_pipeline_id, str)
                or not isinstance(live_pipeline_version, int)
                or isinstance(live_pipeline_version, bool)
            ):
                return None
            try:
                return BackendPipelineIdentity(
                    pipeline_id=live_pipeline_id,
                    pipeline_version=live_pipeline_version,
                )
            except ValueError:
                return None
        except Exception as exc:
            try:
                self._raise_translated(
                    exc,
                    operation="deployed_pipeline_identity",
                    pipeline_name=pipeline_name,
                )
            except PipelineNotFoundError:
                return None

    @staticmethod
    def _deployment_identity_from_tags(raw_tags: Any) -> str | None:
        if not isinstance(raw_tags, Sequence) or isinstance(
            raw_tags,
            (str, bytes, bytearray),
        ):
            return None
        parts: list[list[str]] = [[] for _prefix in _DEPLOYMENT_IDENTITY_TAG_PREFIXES]
        for raw_tag in raw_tags:
            if not isinstance(raw_tag, str):
                continue
            tag = raw_tag.split("|", 1)[0]
            for index, prefix in enumerate(_DEPLOYMENT_IDENTITY_TAG_PREFIXES):
                if not tag.startswith(prefix):
                    continue
                part = tag.removeprefix(prefix)
                if len(part) == _DEPLOYMENT_IDENTITY_TAG_PART_LENGTH and all(
                    character in "0123456789abcdef" for character in part
                ):
                    parts[index].append(part)
                break
        if any(len(part) != 1 for part in parts):
            return None
        return "".join(part[0] for part in parts)

    @staticmethod
    def _runtime_config_payload(value: Any) -> Mapping[str, Any] | None:
        if not isinstance(value, Mapping):
            to_dict = getattr(value, "to_dict", None)
            if not callable(to_dict):
                return None
            value = to_dict()
            if not isinstance(value, Mapping):
                return None
        payload = thaw_json(value)
        if not isinstance(payload, Mapping) or not all(isinstance(key, str) for key in payload):
            return None
        return {key: item for key, item in payload.items() if isinstance(key, str)}

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: CompiledProgram,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        """Return one exact full-content, physical-id, and core-version read.

        ``Pipeline.get`` performs one ``selector=all`` read. Reading the
        resulting inner object directly keeps SQL, UDFs, program configuration,
        complete normalized runtime configuration, physical pipeline id, and
        monotonically increasing core version in one atomic observation.
        """

        if pipeline_name != program.name:
            return None
        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                live = getattr(pipeline, "_inner", pipeline)
                live_pipeline_id = getattr(live, "id", None)
                live_pipeline_version = getattr(live, "version", None)
                live_tags = getattr(live, "tags", None)
                if callable(live_tags):
                    live_tags = live_tags()
                live_sql = getattr(live, "program_code", None)
                live_udf_rust = getattr(live, "udf_rust", None)
                live_udf_toml = getattr(live, "udf_toml", None)
                live_program_config = getattr(live, "program_config", None)
                live_runtime_config = getattr(live, "runtime_config", None)

            if not isinstance(live_sql, str):
                return None
            if not isinstance(live_udf_rust, str) or not isinstance(live_udf_toml, str):
                return None
            if not isinstance(live_program_config, Mapping):
                return None
            if not isinstance(live_runtime_config, Mapping):
                return None
            if (
                not isinstance(live_pipeline_id, str)
                or not isinstance(live_pipeline_version, int)
                or isinstance(live_pipeline_version, bool)
            ):
                return None
            live_deployment_identity = self._deployment_identity_from_tags(live_tags)
            if live_deployment_identity is None or (
                deployment_identity is not None and live_deployment_identity != deployment_identity
            ):
                return None
            try:
                live_identity = BackendPipelineIdentity(
                    pipeline_id=live_pipeline_id,
                    pipeline_version=live_pipeline_version,
                )
            except ValueError:
                return None

            profile = self._compilation_profile(program.compilation_profile)
            expected_profile = getattr(profile, "value", profile)
            expected_program_config_keys = {
                "cache",
                "profile",
                "runtime_version",
                "use_platform_compiler",
            }
            if set(live_program_config) != expected_program_config_keys:
                return None
            normalized_program_config = {
                "cache": live_program_config.get("cache"),
                "profile": live_program_config.get("profile"),
                "runtime_version": live_program_config.get("runtime_version"),
                "use_platform_compiler": live_program_config.get("use_platform_compiler"),
            }
            expected_program_config = {
                "cache": True,
                "profile": expected_profile,
                "runtime_version": None,
                "use_platform_compiler": False,
            }

            expected_runtime_config = _normalized_runtime_config_0_324(program.runtime_config)
            normalized_live_runtime = self._runtime_config_payload(live_runtime_config)
            if normalized_live_runtime is None:
                return None

            matches = (
                live_sql.strip() == program.sql.strip()
                and live_udf_rust == program.udf_rust
                and live_udf_toml == program.udf_toml
                and normalized_program_config == expected_program_config
                and normalized_live_runtime == expected_runtime_config
            )
            return live_identity if matches else None
        except ValueError:
            return None
        except Exception as exc:
            try:
                self._raise_translated(
                    exc,
                    operation="deployed_program_observation",
                    pipeline_name=pipeline_name,
                )
            except PipelineNotFoundError:
                return None

    def deployed_program_matches(
        self,
        pipeline_name: str,
        program: CompiledProgram,
    ) -> bool:
        """Compatibility boolean derived from the atomic exact observation."""

        return self.deployed_program_observation(pipeline_name, program) is not None

    def _lifecycle(
        self,
        pipeline_name: str,
        *,
        action: LifecycleAction,
        method_name: str,
        target_state: PipelineState,
        wait: bool,
        timeout_s: float | None,
        extra_kwargs: Mapping[str, Any] | None = None,
    ) -> LifecycleResult:
        previous = self.status(pipeline_name)
        if previous.state is PipelineState.NOT_FOUND:
            raise PipelineNotFoundError(
                f"pipeline {pipeline_name!r} does not exist",
                operation=action.value,
                pipeline_name=pipeline_name,
                status_code=404,
            )
        if (
            previous.state is target_state
            and previous.error is None
            and previous.program_state
            not in {
                ProgramState.SQL_ERROR,
                ProgramState.RUST_ERROR,
                ProgramState.SYSTEM_ERROR,
            }
        ):
            return LifecycleResult(
                pipeline_name=pipeline_name,
                action=action,
                state=previous.state,
                previous_state=previous.state,
                changed=False,
            )
        pipeline = self._pipeline(pipeline_name)
        method = getattr(pipeline, method_name, None)
        if not callable(method):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: Pipeline.{method_name} is required.",
                operation=action.value,
            )
        kwargs = dict(extra_kwargs or {})
        kwargs["wait"] = wait
        if timeout_s is not None:
            kwargs["timeout_s"] = timeout_s
        unsupported = [key for key in kwargs if not _accepts_keyword(method, key)]
        if unsupported:
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: Pipeline.{method_name} "
                f"does not accept {', '.join(sorted(unsupported))}.",
                operation=action.value,
            )
        try:
            with self._sdk_call_lock:
                method(**kwargs)
                current = self.status(pipeline_name)
        except Exception as exc:
            self._raise_translated(
                exc,
                operation=action.value,
                pipeline_name=pipeline_name,
            )
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=action,
            state=current.state,
            previous_state=previous.state,
            changed=current.state is not previous.state,
        )

    def start(
        self,
        pipeline_name: str,
        *,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        return self._lifecycle(
            pipeline_name,
            action=LifecycleAction.START_PAUSED if paused else LifecycleAction.START,
            method_name="start_paused" if paused else "start",
            target_state=PipelineState.PAUSED if paused else PipelineState.RUNNING,
            wait=wait,
            timeout_s=timeout_s,
        )

    def resume(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        return self._lifecycle(
            pipeline_name,
            action=LifecycleAction.RESUME,
            method_name="resume",
            target_state=PipelineState.RUNNING,
            wait=wait,
            timeout_s=timeout_s,
        )

    def pause(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        return self._lifecycle(
            pipeline_name,
            action=LifecycleAction.PAUSE,
            method_name="pause",
            target_state=PipelineState.PAUSED,
            wait=wait,
            timeout_s=timeout_s,
        )

    def shutdown(
        self,
        pipeline_name: str,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        return self._lifecycle(
            pipeline_name,
            action=LifecycleAction.STOP,
            method_name="stop",
            target_state=PipelineState.STOPPED,
            wait=wait,
            timeout_s=timeout_s,
            extra_kwargs={"force": force},
        )

    def delete(
        self,
        pipeline_name: str,
        *,
        clear_storage: bool = True,
        missing_ok: bool = False,
    ) -> DeletionResult:
        previous = self.status(pipeline_name)
        if previous.state is PipelineState.NOT_FOUND:
            if missing_ok:
                return DeletionResult(
                    pipeline_name=pipeline_name,
                    existed=False,
                    storage_cleared=False,
                )
            raise PipelineNotFoundError(
                f"pipeline {pipeline_name!r} does not exist",
                operation="delete",
                pipeline_name=pipeline_name,
                status_code=404,
            )
        pipeline = self._pipeline(pipeline_name)
        method = getattr(pipeline, "delete", None)
        if not callable(method) or not _accepts_keyword(method, "clear_storage"):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "Pipeline.delete(clear_storage=...) is required.",
                operation="delete",
            )
        try:
            with self._sdk_call_lock:
                method(clear_storage=clear_storage)
        except Exception as exc:
            self._raise_translated(exc, operation="delete", pipeline_name=pipeline_name)
        return DeletionResult(
            pipeline_name=pipeline_name,
            existed=True,
            storage_cleared=clear_storage,
        )

    def delete_exact(
        self,
        pipeline_name: str,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        clear_storage: bool = True,
    ) -> DeletionResult:
        """Fence observation and deletion against all local SDK callers.

        Feldera 0.324 has no conditional-delete endpoint.  PgViewKit therefore
        serializes the physical/version observation and the SDK delete call in
        one process-wide SDK critical section; the PostgreSQL controller lease
        supplies the cross-process half of the fence.
        """

        if not isinstance(expected_backend_identity, BackendPipelineIdentity):
            raise TypeError("expected_backend_identity must be BackendPipelineIdentity")
        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                live = getattr(pipeline, "_inner", pipeline)
                pipeline_id = getattr(live, "id", None)
                pipeline_version = getattr(live, "version", None)
                if (
                    isinstance(pipeline_id, str)
                    and isinstance(pipeline_version, int)
                    and not isinstance(pipeline_version, bool)
                ):
                    observed_identity = BackendPipelineIdentity(
                        pipeline_id=pipeline_id,
                        pipeline_version=pipeline_version,
                    )
                else:
                    observed_identity = None
                if observed_identity != expected_backend_identity:
                    raise BackendAuthenticationError(
                        "pipeline physical identity changed before exact deletion",
                        operation="delete_exact",
                        pipeline_name=pipeline_name,
                        error_code="PGVK_BACKEND_IDENTITY_DRIFT",
                    )
                previous = self.status(pipeline_name)
                if previous.state is not PipelineState.STOPPED:
                    raise InvalidPipelineStateError(
                        "exact deletion requires a stopped pipeline",
                        operation="delete_exact",
                        pipeline_name=pipeline_name,
                        details={"state": previous.state.value},
                    )
                method = getattr(pipeline, "delete", None)
                if not callable(method) or not _accepts_keyword(method, "clear_storage"):
                    raise UnsupportedSDKVersionError(
                        f"Unsupported Feldera SDK {self._sdk.version}: "
                        "Pipeline.delete(clear_storage=...) is required.",
                        operation="delete_exact",
                    )
                method(clear_storage=clear_storage)
        except PGViewKitError:
            raise
        except Exception as exc:
            self._raise_translated(exc, operation="delete_exact", pipeline_name=pipeline_name)
        return DeletionResult(
            pipeline_name=pipeline_name,
            existed=True,
            storage_cleared=clear_storage,
        )

    def query(self, pipeline_name: str, sql: AdHocSql) -> QueryResult:
        try:
            sql = _validate_bounded_select(sql)
        except ValueError as exc:
            raise QueryExecutionError(
                str(exc),
                operation="query",
                pipeline_name=pipeline_name,
            ) from None
        observed = self.status(pipeline_name)
        if observed.state is PipelineState.NOT_FOUND:
            raise PipelineNotFoundError(
                f"pipeline {pipeline_name!r} does not exist",
                operation="query",
                pipeline_name=pipeline_name,
                status_code=404,
            )
        if observed.state not in {PipelineState.RUNNING, PipelineState.PAUSED}:
            raise InvalidPipelineStateError(
                "pipeline must be running or paused to execute a query",
                operation="query",
                pipeline_name=pipeline_name,
                details={"state": observed.state.value},
            )
        pipeline = self._pipeline(pipeline_name)
        query_method = getattr(pipeline, "query_arrow_dicts", None)
        if not callable(query_method):
            query_method = getattr(pipeline, "query", None)
        if not callable(query_method):
            raise UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: no supported query method.",
                operation="query",
            )

        started = time.monotonic()
        try:
            rows: list[dict[str, Any]] = []
            columns: list[str] = []
            known_columns: set[str] = set()
            with self._sdk_call_lock:
                for result_row in query_method(sql):
                    if not isinstance(result_row, Mapping):
                        raise UnsupportedSDKVersionError(
                            f"Unsupported Feldera SDK {self._sdk.version}: "
                            "query rows are not mappings.",
                            operation="query",
                        )
                    row = dict(result_row)
                    rows.append(row)
                    for column in row:
                        if column not in known_columns:
                            known_columns.add(column)
                            columns.append(column)
            return QueryResult(
                pipeline_name=pipeline_name,
                sql=sql,
                columns=tuple(columns),
                rows=tuple(rows),
                observed_state=observed.state,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
        except Exception as exc:
            self._raise_translated(exc, operation="query", pipeline_name=pipeline_name)

    def _parse_subscription_chunk(
        self,
        chunk: Any,
        *,
        pipeline_name: str,
    ) -> _ParsedSubscriptionChunk:
        upstream_sequence: int | None = None
        snapshot: bool | None = None
        items: Any = chunk
        if isinstance(chunk, Mapping) and any(key in chunk for key in _SUBSCRIPTION_FRAME_KEYS):
            unexpected_key_count = sum(key not in _SUBSCRIPTION_FRAME_KEYS for key in chunk)
            if unexpected_key_count:
                raise SubscriptionError(
                    "Feldera subscription frame contains unexpected fields",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={
                        "value_type": type(chunk).__name__,
                        "key_count": len(chunk),
                        "unexpected_key_count": unexpected_key_count,
                    },
                )
            raw_sequence = chunk.get("sequence_number")
            if (
                not isinstance(raw_sequence, int)
                or isinstance(raw_sequence, bool)
                or not 0 <= raw_sequence <= _MAX_U64
            ):
                raise SubscriptionError(
                    "Feldera subscription frame has an invalid sequence number",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={
                        "key_count": len(chunk),
                        "sequence_number_present": "sequence_number" in chunk,
                        "sequence_number_type": type(raw_sequence).__name__,
                    },
                )
            upstream_sequence = raw_sequence
            if "snapshot" in chunk:
                raw_snapshot = chunk["snapshot"]
                if not isinstance(raw_snapshot, bool):
                    raise SubscriptionError(
                        "Feldera subscription frame has an invalid snapshot flag",
                        operation="subscribe",
                        pipeline_name=pipeline_name,
                        details={
                            "key_count": len(chunk),
                            "snapshot_type": type(raw_snapshot).__name__,
                        },
                    )
                snapshot = raw_snapshot
            if "json_data" not in chunk:
                return _ParsedSubscriptionChunk(
                    events=(),
                    upstream_sequence=upstream_sequence,
                    snapshot=snapshot,
                )
            items = chunk["json_data"]
            if not isinstance(items, list):
                raise SubscriptionError(
                    "Feldera subscription frame JSON payload is not an array",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={
                        "key_count": len(chunk),
                        "json_data_type": type(items).__name__,
                    },
                )
        elif not isinstance(items, list):
            items = [items]

        events: list[ChangeEvent] = []
        for item in items:
            if not isinstance(item, Mapping):
                raise SubscriptionError(
                    "Feldera emitted a non-object change event",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={"value_type": type(item).__name__},
                )
            operations = [operation for operation in ChangeOperation if operation.value in item]
            if len(operations) != 1:
                raise SubscriptionError(
                    "Feldera change event must contain exactly one "
                    "'insert', 'delete', or 'update' envelope",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={
                        "value_type": type(item).__name__,
                        "key_count": len(item),
                        "recognized_envelopes": tuple(operation.value for operation in operations),
                    },
                )
            operation = operations[0]
            row = item[operation.value]
            if not isinstance(row, Mapping):
                raise SubscriptionError(
                    f"Feldera {operation.value!r} payload is not an object",
                    operation="subscribe",
                    pipeline_name=pipeline_name,
                    details={
                        "value_type": type(item).__name__,
                        "key_count": len(item),
                        "envelope": operation.value,
                        "payload_type": type(row).__name__,
                    },
                )
            events.append(ChangeEvent(operation=operation, row=dict(row)))
        return _ParsedSubscriptionChunk(
            events=tuple(events),
            upstream_sequence=upstream_sequence,
            snapshot=snapshot,
        )

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        *,
        include_snapshot: bool = False,
        backpressure: bool = True,
        timeout_s: float | None = None,
        max_batches: int | None = None,
    ) -> Iterator[SubscriptionBatch]:
        if max_batches is not None and max_batches <= 0:
            raise ValueError("max_batches must be positive")
        if timeout_s is not None and timeout_s <= 0:
            raise ValueError("timeout_s must be positive")

        listener = self._client.listen_to_pipeline
        kwargs: dict[str, Any] = {
            "backpressure": backpressure,
            "array": True,
        }
        if not _accepts_keyword(listener, "case_sensitive"):
            raise UnsupportedSDKVersionError(
                f"Feldera SDK {self._sdk.version} does not support exact "
                "case-sensitive relation subscriptions.",
                operation="subscribe",
            )
        kwargs["case_sensitive"] = True
        if timeout_s is not None:
            if not _accepts_keyword(listener, "timeout"):
                raise UnsupportedSDKVersionError(
                    f"Feldera SDK {self._sdk.version} does not support subscription timeouts.",
                    operation="subscribe",
                )
            kwargs["timeout"] = timeout_s
        if include_snapshot:
            if not _accepts_keyword(listener, "send_snapshot"):
                raise UnsupportedSDKVersionError(
                    f"Feldera SDK {self._sdk.version} does not support "
                    "snapshot subscriptions; send_snapshot is missing.",
                    operation="subscribe",
                )
            kwargs["send_snapshot"] = True

        observed = self.status(pipeline_name)
        if observed.state is PipelineState.NOT_FOUND:
            raise PipelineNotFoundError(
                f"pipeline {pipeline_name!r} does not exist",
                operation="subscribe",
                pipeline_name=pipeline_name,
                status_code=404,
            )
        if observed.state is not PipelineState.RUNNING:
            raise InvalidPipelineStateError(
                "pipeline must be running to open a subscription",
                operation="subscribe",
                pipeline_name=pipeline_name,
                details={"state": observed.state.value},
            )

        try:
            with self._sdk_call_lock:
                listener_result = listener(
                    pipeline_name,
                    relation_name,
                    "json",
                    **kwargs,
                )
                stream_resources: tuple[Any, ...]
                if isinstance(listener_result, Iterator):
                    stream = listener_result
                    stream_resources = (stream,)
                elif callable(listener_result) and _accepts_no_arguments(listener_result):
                    stream = listener_result()
                    # Feldera 0.324 exposes only the factory and returned
                    # generator.  Close those public owners; inspecting the
                    # factory closure for its private requests.Response would
                    # couple cleanup to an undocumented SDK implementation.
                    stream_resources = (stream, listener_result)
                    if not isinstance(stream, Iterator):
                        with suppress(Exception):
                            _close_subscription_resources(stream_resources)
                        raise UnsupportedSDKVersionError(
                            f"Unsupported Feldera SDK {self._sdk.version}: "
                            "listen_to_pipeline's zero-argument factory did not "
                            "return an iterator.",
                            operation="subscribe",
                        )
                else:
                    with suppress(Exception):
                        _close_subscription_resources((listener_result,))
                    raise UnsupportedSDKVersionError(
                        f"Unsupported Feldera SDK {self._sdk.version}: "
                        "listen_to_pipeline must return a zero-argument "
                        "generator factory or an iterator.",
                        operation="subscribe",
                    )
        except Exception as exc:
            self._raise_translated(exc, operation="subscribe", pipeline_name=pipeline_name)

        def iterator() -> Iterator[SubscriptionBatch]:
            sequence = 0
            data_batches = 0
            last_upstream_sequence: int | None = None
            limit_reached = False
            body_failed = False
            try:
                if not backpressure:
                    # Feldera's best-effort mode may discard chunks without
                    # reporting how many were lost. Emit an explicit control
                    # record up front so consumers cannot mistake this stream
                    # for a gap-free delta log.
                    yield SubscriptionBatch(
                        pipeline_name=pipeline_name,
                        relation_name=relation_name,
                        sequence=sequence,
                        kind=SubscriptionMessageKind.RESYNC_REQUIRED,
                        snapshot=False,
                        lossless=False,
                    )
                    sequence += 1
                for chunk in stream:
                    parsed = self._parse_subscription_chunk(
                        chunk,
                        pipeline_name=pipeline_name,
                    )
                    if parsed.upstream_sequence is not None:
                        if (
                            last_upstream_sequence is not None
                            and parsed.upstream_sequence != last_upstream_sequence + 1
                        ):
                            if backpressure:
                                yield SubscriptionBatch(
                                    pipeline_name=pipeline_name,
                                    relation_name=relation_name,
                                    sequence=sequence,
                                    kind=SubscriptionMessageKind.RESYNC_REQUIRED,
                                    snapshot=False,
                                    lossless=False,
                                )
                                return
                            if parsed.upstream_sequence <= last_upstream_sequence:
                                raise SubscriptionError(
                                    "Feldera subscription sequence did not advance",
                                    operation="subscribe",
                                    pipeline_name=pipeline_name,
                                    details={
                                        "previous_sequence": last_upstream_sequence,
                                        "observed_sequence": parsed.upstream_sequence,
                                    },
                                )
                        last_upstream_sequence = parsed.upstream_sequence
                    batch_snapshot = (
                        parsed.snapshot
                        if parsed.snapshot is not None
                        else (None if include_snapshot else False)
                    )
                    if not parsed.events:
                        if parsed.upstream_sequence is not None:
                            yield SubscriptionBatch(
                                pipeline_name=pipeline_name,
                                relation_name=relation_name,
                                sequence=sequence,
                                kind=SubscriptionMessageKind.HEARTBEAT,
                                snapshot=batch_snapshot,
                                lossless=backpressure,
                            )
                            sequence += 1
                        continue
                    yield SubscriptionBatch(
                        pipeline_name=pipeline_name,
                        relation_name=relation_name,
                        sequence=sequence,
                        events=parsed.events,
                        snapshot=batch_snapshot,
                        lossless=backpressure,
                    )
                    sequence += 1
                    data_batches += 1
                    if max_batches is not None and data_batches >= max_batches:
                        limit_reached = True
                        break
                if not limit_reached:
                    # Feldera 0.324 has one HTTP output sender per endpoint:
                    # another listener replaces the prior sender and closes its
                    # stream.  Timeouts and transport EOF are likewise not a
                    # proof of continuity.  Never turn any of those endings
                    # into a silent, apparently complete delta log.
                    yield SubscriptionBatch(
                        pipeline_name=pipeline_name,
                        relation_name=relation_name,
                        sequence=sequence,
                        kind=SubscriptionMessageKind.RESYNC_REQUIRED,
                        snapshot=False,
                        lossless=False,
                    )
            except BaseException as exc:
                body_failed = True
                if isinstance(exc, Exception):
                    translated = self._translated_error(
                        exc,
                        operation="subscribe",
                        pipeline_name=pipeline_name,
                    )
                    del exc
                    if isinstance(
                        translated,
                        (BackendTimeoutError, BackendUnavailableError),
                    ):
                        # A socket timeout, truncated response, or transport
                        # reset proves neither continuity nor completeness.
                        # Convert it into the same terminal protocol record as
                        # clean unexpected EOF so callers cannot mistake a
                        # broken transport for a complete delta log.
                        yield SubscriptionBatch(
                            pipeline_name=pipeline_name,
                            relation_name=relation_name,
                            sequence=sequence,
                            kind=SubscriptionMessageKind.RESYNC_REQUIRED,
                            snapshot=False,
                            lossless=False,
                        )
                        return
                    _raise_detached(translated)
                raise
            finally:
                try:
                    _close_subscription_resources(stream_resources)
                except Exception as exc:
                    if not body_failed:
                        self._raise_translated(
                            exc,
                            operation="subscribe",
                            pipeline_name=pipeline_name,
                        )

        return iterator()
