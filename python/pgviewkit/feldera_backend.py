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
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from importlib import metadata
from threading import RLock
from types import ModuleType
from typing import Any, NoReturn

from .backend import Backend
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

_PROGRAM_HASH_TAG_PREFIXES = ("pgviewkit.ph1.", "pgviewkit.ph2.")
_PROGRAM_HASH_TAG_PART_LENGTH = 32
_NATIVE_CDC_PROBE_SCOPE = "feldera_validate_program_postgres_cdc_endpoint_generation"

__all__ = ["FelderaBackend"]


@dataclass(frozen=True, slots=True)
class _SDKBindings:
    client_type: Any
    builder_type: Any
    pipeline_type: Any
    runtime_config_type: Any
    compilation_profile_type: Any
    api_error_type: Any
    communication_error_type: Any
    timeout_error_type: Any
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
    try:
        sdk_version = metadata.version("feldera")
    except metadata.PackageNotFoundError:
        sdk_version = str(getattr(root, "__version__", "unknown"))

    bindings = _SDKBindings(
        client_type=_require_attribute(root, "FelderaClient", location="feldera"),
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


def _validate_bounded_select(sql: str) -> str:
    """Accept one bounded, ordered SELECT and reject every mutation surface."""

    normalized = sql.strip()
    if not normalized:
        raise ValueError("query SQL must not be empty")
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
    return normalized


class FelderaBackend(Backend):
    """Backend implemented with Feldera's official synchronous Python SDK."""

    def __init__(
        self,
        url: str = "http://127.0.0.1:8080",
        *,
        api_key: str | None = None,
        timeout: float | None = None,
        connection_timeout: float | None = None,
        verify: bool | str | None = None,
        image_digest: str | None = None,
        build_id: str,
        platform: str,
        client: Any | None = None,
    ) -> None:
        self._sdk = _load_sdk_bindings()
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
                verify=verify,
            )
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

    @property
    def sdk_version(self) -> str:
        """Installed official SDK version."""

        return self._sdk.version

    def capabilities(self) -> RuntimeCapabilityReport:
        """Probe only ``validate_program`` connector endpoint generation.

        A verified result does not prove full Rust compilation, pipeline
        creation, startup, or connectivity to PostgreSQL.
        """

        validate_program = getattr(self._client, "validate_program", None)
        identity = self.runtime_identity()

        if not callable(validate_program):
            return RuntimeCapabilityReport(
                identity=identity,
                native_postgres_cdc=NativePostgresCdcCapability.UNKNOWN,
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
            return RuntimeCapabilityReport(
                identity=identity,
                native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
                reason=(
                    "Feldera validate_program generated the postgres_cdc_input "
                    "endpoint; compile/start were not probed"
                ),
            )

        for diagnostic in _program_validation_messages(result):
            error_type = str(diagnostic.get("error_type", ""))
            message = str(diagnostic.get("message", ""))
            if error_type == "ConnectorGenerationError" and "expected an input variant" in message:
                return RuntimeCapabilityReport(
                    identity=identity,
                    native_postgres_cdc=NativePostgresCdcCapability.UNSUPPORTED,
                    reason=("runtime cannot generate an input endpoint for postgres_cdc_input"),
                )
        return RuntimeCapabilityReport(
            identity=identity,
            native_postgres_cdc=NativePostgresCdcCapability.UNKNOWN,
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

        if isinstance(exc, (self._sdk.timeout_error_type, TimeoutError)):
            return BackendTimeoutError(
                full_message,
                operation=operation,
                pipeline_name=pipeline_name,
                status_code=status_code,
                error_code=error_code,
                details=details,
                retryable=True,
            )
        if isinstance(exc, self._sdk.communication_error_type):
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
        runtime_type = self._sdk.runtime_config_type
        try:
            if config:
                from_dict = _require_attribute(
                    runtime_type,
                    "from_dict",
                    location="feldera.runtime_config.RuntimeConfig",
                )
                return from_dict(thaw_json(config))
            default = _require_attribute(
                runtime_type,
                "default",
                location="feldera.runtime_config.RuntimeConfig",
            )
            return default()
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

    def _builder(self, program: CompiledProgram) -> Any:
        program_hash_parts = (
            program.program_hash[:_PROGRAM_HASH_TAG_PART_LENGTH],
            program.program_hash[_PROGRAM_HASH_TAG_PART_LENGTH:],
        )
        program_hash_tags = [
            f"{prefix}{part}"
            for prefix, part in zip(
                _PROGRAM_HASH_TAG_PREFIXES,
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
            return self._sdk.builder_type(**kwargs)
        except TypeError as exc:
            public_error = UnsupportedSDKVersionError(
                f"Unsupported Feldera SDK {self._sdk.version}: "
                "cannot construct PipelineBuilder (details redacted).",
                operation="deploy",
            )
            del exc
            _raise_detached(public_error)

    def deploy(
        self,
        program: CompiledProgram,
        *,
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        previous = self.status(program.name)
        existed = previous.state is not PipelineState.NOT_FOUND
        builder = self._builder(program)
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
                method(wait=wait)
                current = self.status(program.name)
        except Exception as exc:
            self._raise_translated(exc, operation="deploy", pipeline_name=program.name)
        return DeploymentResult(
            pipeline_name=program.name,
            program_hash=program.program_hash,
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

    def deployed_program_hash(self, pipeline_name: str) -> str | None:
        """Read the exact PgViewKit behavior-hash tag from a deployed pipeline."""

        try:
            with self._sdk_call_lock:
                pipeline = self._sdk.pipeline_type.get(pipeline_name, self._client)
                tags_method = getattr(pipeline, "tags", None)
                if not callable(tags_method):
                    raise UnsupportedSDKVersionError(
                        f"Unsupported Feldera SDK {self._sdk.version}: Pipeline.tags is required.",
                        operation="deployed_program_hash",
                    )
                raw_tags = tags_method()
            if not isinstance(raw_tags, Sequence) or isinstance(raw_tags, (str, bytes, bytearray)):
                return None
            parts: list[list[str]] = [[] for _prefix in _PROGRAM_HASH_TAG_PREFIXES]
            for raw_tag in raw_tags:
                if not isinstance(raw_tag, str):
                    continue
                tag = raw_tag.split("|", 1)[0]
                for index, prefix in enumerate(_PROGRAM_HASH_TAG_PREFIXES):
                    if not tag.startswith(prefix):
                        continue
                    part = tag.removeprefix(prefix)
                    if len(part) == _PROGRAM_HASH_TAG_PART_LENGTH and all(
                        character in "0123456789abcdef" for character in part
                    ):
                        parts[index].append(part)
                    break
            if any(len(part) != 1 for part in parts):
                return None
            return "".join(part[0] for part in parts)
        except Exception as exc:
            try:
                self._raise_translated(
                    exc,
                    operation="deployed_program_hash",
                    pipeline_name=pipeline_name,
                )
            except PipelineNotFoundError:
                return None

    def _lifecycle(
        self,
        pipeline_name: str,
        *,
        action: LifecycleAction,
        method_name: str,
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

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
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
    ) -> tuple[ChangeEvent, ...]:
        items = chunk if isinstance(chunk, list) else [chunk]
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
        return tuple(events)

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

        try:
            with self._sdk_call_lock:
                stream = listener(
                    pipeline_name,
                    relation_name,
                    "json",
                    **kwargs,
                )
        except Exception as exc:
            self._raise_translated(exc, operation="subscribe", pipeline_name=pipeline_name)

        def iterator() -> Iterator[SubscriptionBatch]:
            sequence = 0
            data_batches = 0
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
                    events = self._parse_subscription_chunk(
                        chunk,
                        pipeline_name=pipeline_name,
                    )
                    if not events:
                        continue
                    yield SubscriptionBatch(
                        pipeline_name=pipeline_name,
                        relation_name=relation_name,
                        sequence=sequence,
                        events=events,
                        snapshot=None if include_snapshot else False,
                        lossless=backpressure,
                    )
                    sequence += 1
                    data_batches += 1
                    if max_batches is not None and data_batches >= max_batches:
                        break
            except BaseException as exc:
                body_failed = True
                if isinstance(exc, Exception):
                    self._raise_translated(
                        exc,
                        operation="subscribe",
                        pipeline_name=pipeline_name,
                    )
                raise
            finally:
                close = getattr(stream, "close", None)
                if callable(close):
                    try:
                        close()
                    except Exception as exc:
                        if not body_failed:
                            self._raise_translated(
                                exc,
                                operation="subscribe",
                                pipeline_name=pipeline_name,
                            )

        return iterator()
