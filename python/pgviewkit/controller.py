"""Single-owner deployment controller.

FastAPI workers are deliberately not deployment owners.  Operators run this
controller from a migration, release job, or dedicated singleton process.
"""

from __future__ import annotations

import hashlib
import hmac
import inspect
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from functools import partial
from types import TracebackType
from typing import Any, Literal, NoReturn, Protocol, cast, runtime_checkable
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .backend import Backend, BackendPipelineIdentity
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeIdentity,
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
    runtime_identity_matches,
)
from .compiler import canonical_json, sha256_json
from .errors import (
    BackendAuthenticationError,
    BackendError,
    InvalidPipelineStateError,
    PipelineNotFoundError,
    UnsupportedRuntimeCapabilityError,
)
from .models import (
    CompiledProgram,
    DeletionResult,
    DeploymentResult,
    LifecycleAction,
    LifecycleResult,
    PipelineState,
    PipelineStatus,
    ProgramState,
    RelationKind,
    thaw_json,
)
from .postgres import (
    PostgresCDCConfig,
    PostgresCDCObservedIdentity,
    PostgresCDCSourceIdentity,
    PostgresConfigurationError,
    ReplicationValidationReport,
    postgres_cdc_pipeline_id,
    postgres_cdc_source_identity,
    postgres_cdc_state_is_reset,
    quote_postgres_identifier,
    reset_postgres_cdc_state,
    validate_logical_replication,
)


class ControllerOwnershipError(RuntimeError):
    """Another process owns the pipeline's deployment lease."""


class ControllerCompatibilityError(RuntimeError):
    """The manifest and runtime compatibility tuple do not match."""


class ControllerDriftError(RuntimeError):
    """The durable ledger and observed backend deployment disagree."""


class DeploymentLedgerError(RuntimeError):
    """The durable generation ledger could not be read or updated."""


class StaleDeploymentGenerationError(DeploymentLedgerError):
    """A manifest generation is older than the last successfully applied one."""


class DeploymentGenerationConflictError(DeploymentLedgerError):
    """One generation was reused with a different immutable manifest hash."""


_RESNAPSHOT_TOKEN_AUTHORITY = object()
_DEPLOYMENT_IDENTITY_KEY_MIN_BYTES = 32
_PROGRAM_IDENTITY_DOMAIN = b"pgviewkit-program-identity-v1\0"
_MANIFEST_IDENTITY_DOMAIN = b"pgviewkit-manifest-identity-v1\0"
_RESNAPSHOT_TOKEN_DOMAIN = b"pgviewkit-resnapshot-token-v1\0"
CONTROL_SCHEMA_VERSION = 3
_DEPLOYMENT_OPERATION_SELECT_COLUMNS = (
    "schema_version, operation_id, operation_kind, phase, checkpoint, "
    "owner_epoch, state_epoch, source_generation, source_manifest_hash, "
    "source_postgres_pipeline_ids, source_backend_pipeline_id, "
    "source_backend_pipeline_version, target_generation, target_manifest_hash, "
    "target_postgres_pipeline_ids, target_backend_pipeline_id, "
    "target_backend_pipeline_version"
)
_DEPLOYMENT_RECEIPT_SELECT_COLUMNS = (
    "schema_version, operation_id, operation_kind, pipeline_name, "
    "source_generation, source_manifest_hash, source_postgres_pipeline_ids, "
    "source_backend_pipeline_id, source_backend_pipeline_version, "
    "target_generation, target_manifest_hash, target_postgres_pipeline_ids, "
    "target_backend_pipeline_id, target_backend_pipeline_version, "
    "terminal_owner_epoch, terminal_state_epoch, terminal_phase, completed_at, "
    "deployment_identity, result_replaced, result_applied, result_status_state, "
    "result_program_state, result_desired_state, result_error, result_raw_state, "
    "result_observed_at, result_existed, result_storage_cleared"
)


@dataclass(frozen=True, slots=True)
class _BorrowedSyncConnectable:
    """Expose one already-owned SQLAlchemy connection without closing it."""

    connection: Any

    @contextmanager
    def connect(self) -> Iterator[Any]:
        body_error: BaseException | None = None
        body_state: _ExceptionState | None = None
        try:
            yield self.connection
        except BaseException as exc:
            body_error = exc
            body_state = _exception_state(exc)
            raise
        finally:
            in_transaction = getattr(self.connection, "in_transaction", None)
            rollback = getattr(self.connection, "rollback", None)
            cleanup_error = False
            try:
                active = bool(in_transaction()) if callable(in_transaction) else False
                if active:
                    if not callable(rollback):
                        raise RuntimeError("borrowed connection cannot roll back")
                    rollback()
            except BaseException:
                cleanup_error = True
                invalidate = getattr(self.connection, "invalidate", None)
                if callable(invalidate):
                    with suppress(BaseException):
                        invalidate()
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            if cleanup_error:
                _raise_detached_controller_error(
                    DeploymentLedgerError(
                        "connection-bound ledger cleanup failed (details redacted)"
                    )
                )


class DeploymentPhase(StrEnum):
    """Durable control-ledger phase for one logical pipeline name."""

    SERVING = "serving"
    APPLYING = "applying"
    RESETTING = "resetting"
    DECOMMISSIONING = "decommissioning"
    POISONED = "poisoned"
    DECOMMISSIONED = "decommissioned"


class DeploymentOperationKind(StrEnum):
    """Immutable intent of one durable control operation.

    ``phase`` is deliberately not used as the operation discriminator: a
    resnapshot moves from ``RESETTING`` to ``APPLYING`` and any operation may
    move to ``POISONED`` without losing what external work it was authorized
    to perform.
    """

    APPLY = "apply"
    RESNAPSHOT = "resnapshot"
    DECOMMISSION = "decommission"


class DeploymentCheckpoint(StrEnum):
    """Monotonic externally committed work recorded by a transition."""

    INTENT_RECORDED = "intent_recorded"
    RESET_VERIFIED = "reset_verified"
    BACKEND_VERIFIED = "backend_verified"

    # Compatibility spellings for callers compiled against the alpha API.
    # They intentionally serialize to the stronger postcondition names.
    CONNECTOR_STATE_RESET = "reset_verified"
    BACKEND_DELETED = "backend_verified"


@dataclass(frozen=True, slots=True)
class DeploymentTransition:
    """One durable, exact, idempotently resumable control operation."""

    operation_kind: DeploymentOperationKind | None
    phase: DeploymentPhase
    checkpoint: DeploymentCheckpoint | None
    operation_id: str | None
    owner_epoch: int | None
    state_epoch: int | None
    source_generation: int | None
    source_manifest_hash: str | None
    source_postgres_pipeline_ids: tuple[int, ...]
    target_generation: int
    target_manifest_hash: str
    target_postgres_pipeline_ids: tuple[int, ...]
    source_backend_identity: BackendPipelineIdentity | None
    target_backend_identity: BackendPipelineIdentity | None = None

    @property
    def active(self) -> bool:
        return self.phase in {
            DeploymentPhase.APPLYING,
            DeploymentPhase.RESETTING,
            DeploymentPhase.DECOMMISSIONING,
            DeploymentPhase.POISONED,
        }


@dataclass(frozen=True, slots=True)
class DeploymentCompletionReceipt:
    """Immutable terminal outcome for one caller-selected operation UUID."""

    operation_id: str
    operation_kind: DeploymentOperationKind
    pipeline_name: str
    source_generation: int | None
    source_manifest_hash: str | None
    source_postgres_pipeline_ids: tuple[int, ...]
    source_backend_identity: BackendPipelineIdentity | None
    target_generation: int
    target_manifest_hash: str
    target_postgres_pipeline_ids: tuple[int, ...]
    target_backend_identity: BackendPipelineIdentity | None
    terminal_owner_epoch: int
    terminal_state_epoch: int
    terminal_phase: DeploymentPhase
    completed_at: datetime
    deployment_result: DeploymentResult | None = None
    deletion_result: DeletionResult | None = None

    def matches_intent(
        self,
        *,
        pipeline_name: str,
        operation_kind: DeploymentOperationKind,
        source_generation: int | None,
        source_manifest_hash: str | None,
        source_postgres_pipeline_ids: tuple[int, ...],
        target_generation: int,
        target_manifest_hash: str,
        target_postgres_pipeline_ids: tuple[int, ...],
    ) -> bool:
        return (
            self.pipeline_name == pipeline_name
            and self.operation_kind is operation_kind
            and self.source_generation == source_generation
            and self.source_manifest_hash == source_manifest_hash
            and self.source_postgres_pipeline_ids == source_postgres_pipeline_ids
            and self.target_generation == target_generation
            and self.target_manifest_hash == target_manifest_hash
            and self.target_postgres_pipeline_ids == target_postgres_pipeline_ids
        )


def _validated_operation_id(value: Any) -> str:
    """Return one canonical UUID operation identifier or fail closed."""

    try:
        operation_id = UUID(str(value))
    except (AttributeError, TypeError, ValueError):
        raise DeploymentLedgerError("deployment transition operation id is invalid") from None
    return str(operation_id)


def _new_operation_id() -> str:
    return str(uuid4())


def _quote_postgres_literal(value: str) -> str:
    """Quote one trusted migration literal without relying on driver binding."""

    if "\x00" in value:
        raise ValueError("PostgreSQL text literals cannot contain NUL")
    return "'" + value.replace("'", "''") + "'"


def _validated_deployment_identity_key(value: bytes) -> bytes:
    """Return a sufficiently strong application-owned deployment identity key."""

    if not isinstance(value, bytes) or len(value) < _DEPLOYMENT_IDENTITY_KEY_MIN_BYTES:
        raise ValueError("deployment_identity_key must be bytes containing at least 32 bytes")
    return value


def _keyed_identity(key: bytes, domain: bytes, payload: bytes) -> str:
    """Derive a domain-separated, non-reversible deployment identity."""

    return hmac.new(key, domain + payload, hashlib.sha256).hexdigest()


def _program_identity_payload(program: CompiledProgram) -> bytes:
    return program.name.encode("utf-8") + b"\0" + bytes.fromhex(program.program_hash)


class PostgresResnapshotToken:
    """Opaque, process-local proof that connector state was explicitly reset."""

    _authentication_tag: str
    _operation_id: str
    _owner_epoch: int
    _state_epoch: int
    _pipeline_name: str
    _prior_generation: int
    _prior_manifest_hash: str
    _prior_pipeline_ids: tuple[int, ...]
    _prior_program_identity: str
    _prior_program: CompiledProgram
    _target_generation: int
    _target_manifest_hash: str
    _target_pipeline_ids: tuple[int, ...]
    _target_program_identity: str

    __slots__ = (
        "_authentication_tag",
        "_operation_id",
        "_owner_epoch",
        "_pipeline_name",
        "_prior_generation",
        "_prior_manifest_hash",
        "_prior_pipeline_ids",
        "_prior_program",
        "_prior_program_identity",
        "_state_epoch",
        "_target_generation",
        "_target_manifest_hash",
        "_target_pipeline_ids",
        "_target_program_identity",
    )

    def __init__(
        self,
        *,
        operation_id: str,
        owner_epoch: int,
        state_epoch: int,
        pipeline_name: str,
        prior_generation: int,
        prior_manifest_hash: str,
        prior_pipeline_ids: tuple[int, ...],
        prior_program_identity: str,
        prior_program: CompiledProgram,
        target_generation: int,
        target_manifest_hash: str,
        target_pipeline_ids: tuple[int, ...],
        target_program_identity: str,
        _authentication_key: bytes,
        _authority: object,
    ) -> None:
        if _authority is not _RESNAPSHOT_TOKEN_AUTHORITY:
            raise TypeError("PostgresResnapshotToken is created only by DeploymentController")
        object.__setattr__(self, "_operation_id", _validated_operation_id(operation_id))
        if (
            isinstance(owner_epoch, bool)
            or not isinstance(owner_epoch, int)
            or owner_epoch < 1
            or isinstance(state_epoch, bool)
            or not isinstance(state_epoch, int)
            or state_epoch < 1
        ):
            raise TypeError("resnapshot token epochs must be positive integers")
        object.__setattr__(self, "_owner_epoch", owner_epoch)
        object.__setattr__(self, "_state_epoch", state_epoch)
        object.__setattr__(self, "_pipeline_name", pipeline_name)
        object.__setattr__(self, "_prior_generation", prior_generation)
        object.__setattr__(self, "_prior_manifest_hash", prior_manifest_hash)
        object.__setattr__(self, "_prior_pipeline_ids", prior_pipeline_ids)
        object.__setattr__(self, "_prior_program_identity", prior_program_identity)
        object.__setattr__(self, "_prior_program", prior_program)
        object.__setattr__(self, "_target_generation", target_generation)
        object.__setattr__(self, "_target_manifest_hash", target_manifest_hash)
        object.__setattr__(self, "_target_pipeline_ids", target_pipeline_ids)
        object.__setattr__(self, "_target_program_identity", target_program_identity)
        object.__setattr__(
            self,
            "_authentication_tag",
            _keyed_identity(
                _authentication_key,
                _RESNAPSHOT_TOKEN_DOMAIN,
                self._authentication_payload(),
            ),
        )

    def _authentication_payload(self) -> bytes:
        return canonical_json(
            {
                "operation_id": self._operation_id,
                "owner_epoch": self._owner_epoch,
                "state_epoch": self._state_epoch,
                "pipeline_name": self._pipeline_name,
                "prior_generation": self._prior_generation,
                "prior_manifest_hash": self._prior_manifest_hash,
                "prior_pipeline_ids": self._prior_pipeline_ids,
                "prior_program_hash": self._prior_program.program_hash,
                "prior_program_identity": self._prior_program_identity,
                "prior_program_name": self._prior_program.name,
                "prior_program_spec_hash": self._prior_program.spec_hash,
                "target_generation": self._target_generation,
                "target_manifest_hash": self._target_manifest_hash,
                "target_pipeline_ids": self._target_pipeline_ids,
                "target_program_identity": self._target_program_identity,
            }
        ).encode("utf-8")

    def _is_authenticated(self, key: bytes) -> bool:
        try:
            expected = _keyed_identity(
                key,
                _RESNAPSHOT_TOKEN_DOMAIN,
                self._authentication_payload(),
            )
        except Exception:
            return False
        return hmac.compare_digest(self._authentication_tag, expected)

    def __setattr__(self, _name: str, _value: object) -> NoReturn:
        raise AttributeError("PostgresResnapshotToken is immutable")

    def __repr__(self) -> str:
        return (
            f"<PostgresResnapshotToken pipeline={self._pipeline_name!r} "
            f"target_generation={self._target_generation} opaque>"
        )


@dataclass(frozen=True, slots=True)
class _ValidatedResnapshotToken:
    """Controller-owned snapshot of an authenticated public token."""

    _operation_id: str
    _owner_epoch: int
    _state_epoch: int
    _pipeline_name: str
    _prior_generation: int
    _prior_manifest_hash: str
    _prior_pipeline_ids: tuple[int, ...]
    _prior_program: CompiledProgram
    _prior_program_identity: str
    _target_generation: int
    _target_manifest_hash: str
    _target_pipeline_ids: tuple[int, ...]
    _target_program_identity: str


def _raise_detached_controller_error(error: Exception) -> NoReturn:
    """Raise a normalized error without retaining a secret-bearing cause."""

    error = error.with_traceback(None)
    try:
        raise error from None
    except Exception as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


_ExceptionState = tuple[
    TracebackType | None,
    BaseException | None,
    BaseException | None,
    bool,
]


def _exception_state(error: BaseException) -> _ExceptionState:
    return (
        error.__traceback__,
        error.__cause__,
        error.__context__,
        error.__suppress_context__,
    )


def _raise_preserving_exception_state(
    error: BaseException,
    state: _ExceptionState,
) -> NoReturn:
    """Re-raise a primary body error without attaching a later cleanup error."""

    traceback, cause, context, suppress_context = state
    try:
        raise error.with_traceback(traceback) from None
    except BaseException as primary:
        primary.__cause__ = cause
        primary.__context__ = context
        primary.__suppress_context__ = suppress_context
        raise


@contextmanager
def _redacted_ledger_connection(
    connectable: Any,
    *,
    body_errors: list[BaseException],
    failure_message: str,
) -> Iterator[Any]:
    """Normalize connection lifecycle failures without masking a caller body error."""

    try:
        with connectable.connect() as connection:
            yield connection
    except BaseException as exc:
        if body_errors:
            primary = body_errors[0]
            _raise_preserving_exception_state(
                primary,
                _exception_state(primary),
            )
        if isinstance(
            exc,
            (ControllerDriftError, ControllerOwnershipError, DeploymentLedgerError),
        ):
            raise
        if not isinstance(exc, Exception):
            raise
        del exc
        _raise_detached_controller_error(DeploymentLedgerError(failure_message))


def _deferred_read_callable(operation: Callable[[], Any]) -> bool:
    """Recognize callables whose body/result requires async or lazy execution."""

    candidates = (
        operation,
        *(base.__dict__.get("__call__") for base in type(operation).__mro__),
    )
    return any(
        callable(candidate)
        and (
            inspect.iscoroutinefunction(candidate)
            or inspect.isasyncgenfunction(candidate)
            or inspect.isgeneratorfunction(candidate)
        )
        for candidate in candidates
    )


def _deferred_read_result(value: Any) -> bool:
    return bool(
        inspect.isawaitable(value)
        or inspect.isgenerator(value)
        or inspect.isasyncgen(value)
        or isinstance(value, (Iterator, AsyncIterator))
    )


def _dispose_deferred_read_result(value: Any) -> None:
    """Best-effort synchronous disposal without executing deferred user code."""

    cancel = getattr(value, "cancel", None)
    if callable(cancel):
        with suppress(BaseException):
            cancel()
    close = getattr(value, "close", None)
    if callable(close):
        with suppress(BaseException):
            close()


_PREFLIGHT_CHECKS: tuple[tuple[str, Literal["error", "warning"]], ...] = (
    ("session_user_matches_uri", "error"),
    ("session_database_matches_uri", "error"),
    ("control_system_identity", "error"),
    ("control_checkpoint_identity", "error"),
    ("database_oid_identity", "error"),
    ("source_table_oid_identity", "error"),
    ("source_relfilenode_identity", "error"),
    ("source_reltablespace_identity", "error"),
    ("source_persistence_identity", "error"),
    ("publication_oid_identity", "error"),
    ("publication_membership_identity", "error"),
    ("postgres_version", "error"),
    ("wal_level_logical", "error"),
    ("replication_slots_available", "error"),
    ("wal_senders_available", "error"),
    ("replication_slot_capacity", "warning"),
    ("wal_sender_capacity", "warning"),
    ("role_has_replication", "error"),
    ("state_store_ddl", "error"),
    ("source_table_exists", "error"),
    ("source_is_table", "error"),
    ("schema_usage", "error"),
    ("table_select", "error"),
    ("row_security_safe", "error"),
    ("source_primary_key", "error"),
    ("replica_identity_full", "error"),
    ("publication_exists", "error"),
    ("publication_has_table", "error"),
    ("publication_no_row_filter", "error"),
    ("publication_all_columns", "error"),
    ("publication_is_dedicated", "error"),
    ("publication_insert", "error"),
    ("publication_update", "error"),
    ("publication_delete", "error"),
    ("publication_truncate_disabled", "error"),
    ("truncate_guard_exact", "error"),
)
_NATIVE_CDC_PROBE_SCOPE = "feldera_validate_program_postgres_cdc_endpoint_generation"


class PostgresPreflightFact(BaseModel):
    """One credential-free fact retained from a strict PostgreSQL preflight."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str
    passed: bool
    severity: Literal["error", "warning"]

    @field_validator("code")
    @classmethod
    def _code_not_empty(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("preflight fact code must not be empty")
        return normalized


def _preflight_config_identity_payload(
    identity: PostgresCDCSourceIdentity,
) -> dict[str, str | None]:
    return identity.as_dict()


def _preflight_identity_payload(
    identity: PostgresCDCSourceIdentity,
    observed_identity: PostgresCDCObservedIdentity,
) -> dict[str, Any]:
    return {
        "configured": _preflight_config_identity_payload(identity),
        "observed": observed_identity.as_dict(),
    }


def _preflight_report_payload(
    *,
    identity_fingerprint: str,
    server_version_num: int,
    wal_level: str,
    checks: tuple[PostgresPreflightFact, ...],
) -> dict[str, Any]:
    return {
        "identity_fingerprint": identity_fingerprint,
        "server_version_num": server_version_num,
        "wal_level": wal_level,
        "checks": [check.model_dump(mode="json") for check in checks],
    }


class PostgresPreflightEvidence(BaseModel):
    """Secret-free, hash-bound evidence from one successful package preflight."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str
    connector_name: str | None
    endpoint_fingerprint: str
    role: str
    database: str
    schema_name: str
    table_name: str
    publication: str
    observed_identity: PostgresCDCObservedIdentity
    server_version_num: int = Field(ge=100000)
    wal_level: str
    checks: tuple[PostgresPreflightFact, ...]
    config_identity_fingerprint: str
    identity_fingerprint: str
    report_fingerprint: str

    @field_validator(
        "source_name",
        "role",
        "database",
        "schema_name",
        "table_name",
        "publication",
        "wal_level",
    )
    @classmethod
    def _identity_value_not_empty(cls, value: str) -> str:
        if not value or "\x00" in value:
            raise ValueError("preflight identity values must be non-empty and contain no NUL")
        return value

    @field_validator("connector_name")
    @classmethod
    def _connector_name_valid(cls, value: str | None) -> str | None:
        if value is not None and (not value or "\x00" in value):
            raise ValueError("connector_name must be non-empty and contain no NUL")
        return value

    @field_validator(
        "config_identity_fingerprint",
        "identity_fingerprint",
        "report_fingerprint",
    )
    @classmethod
    def _sha256_digest(cls, value: str) -> str:
        if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
            raise ValueError("preflight fingerprints must be lowercase SHA-256 digests")
        return value

    @field_validator("endpoint_fingerprint")
    @classmethod
    def _endpoint_sha256_digest(cls, value: str) -> str:
        if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
            raise ValueError("endpoint fingerprint must be a lowercase SHA-256 digest")
        return value

    @property
    def source_identity(self) -> PostgresCDCSourceIdentity:
        return PostgresCDCSourceIdentity(
            source_name=self.source_name,
            connector_name=self.connector_name,
            endpoint_fingerprint=self.endpoint_fingerprint,
            role=self.role,
            database=self.database,
            schema=self.schema_name,
            table=self.table_name,
            publication=self.publication,
        )

    @property
    def strict_fingerprint(self) -> str:
        """Fingerprint stable mandatory facts, excluding capacity warnings."""

        strict_checks = tuple(check for check in self.checks if check.severity == "error")
        return sha256_json(
            _preflight_report_payload(
                identity_fingerprint=self.identity_fingerprint,
                server_version_num=self.server_version_num,
                wal_level=self.wal_level,
                checks=strict_checks,
            )
        )

    @model_validator(mode="after")
    def _is_complete_successful_evidence(self) -> PostgresPreflightEvidence:
        observed_checks = tuple((check.code, check.severity) for check in self.checks)
        if observed_checks != _PREFLIGHT_CHECKS:
            raise ValueError("preflight evidence does not contain the exact strict check set")
        if any(not check.passed for check in self.checks if check.severity == "error"):
            raise ValueError("preflight evidence contains a failed mandatory check")
        if self.wal_level.casefold() != "logical":
            raise ValueError("preflight evidence must bind wal_level=logical")

        expected_config_identity = sha256_json(
            _preflight_config_identity_payload(self.source_identity)
        )
        if self.config_identity_fingerprint != expected_config_identity:
            raise ValueError(
                "preflight configured source identity fingerprint does not match its facts"
            )
        expected_identity = sha256_json(
            _preflight_identity_payload(
                self.source_identity,
                self.observed_identity,
            )
        )
        if self.identity_fingerprint != expected_identity:
            raise ValueError(
                "preflight physical source identity fingerprint does not match its facts"
            )
        expected_report = sha256_json(
            _preflight_report_payload(
                identity_fingerprint=self.identity_fingerprint,
                server_version_num=self.server_version_num,
                wal_level=self.wal_level,
                checks=self.checks,
            )
        )
        if self.report_fingerprint != expected_report:
            raise ValueError("preflight report fingerprint does not match its facts")
        return self

    @classmethod
    def from_report(
        cls,
        *,
        source_name: str,
        connector_name: str | None,
        config: PostgresCDCConfig,
        report: ReplicationValidationReport,
    ) -> PostgresPreflightEvidence:
        """Bind a successful report to its exact secret-free connector identity."""

        report.raise_for_errors()
        if (
            report.source_table != config.normalized_source_table
            or report.publication != config.publication
        ):
            raise ValueError("preflight report does not match its PostgreSQL CDC configuration")
        identity = postgres_cdc_source_identity(
            config,
            source_name=source_name,
            connector_name=connector_name,
        )
        checks = tuple(
            PostgresPreflightFact(
                code=check.code,
                passed=check.passed,
                severity=check.severity,
            )
            for check in report.checks
        )
        if report.observed_identity is None:
            raise ValueError("preflight report does not contain a physical PostgreSQL identity")
        config_identity_fingerprint = sha256_json(_preflight_config_identity_payload(identity))
        identity_fingerprint = sha256_json(
            _preflight_identity_payload(identity, report.observed_identity)
        )
        report_fingerprint = sha256_json(
            _preflight_report_payload(
                identity_fingerprint=identity_fingerprint,
                server_version_num=report.server_version_num,
                wal_level=report.wal_level,
                checks=checks,
            )
        )
        return cls(
            source_name=identity.source_name,
            connector_name=identity.connector_name,
            endpoint_fingerprint=identity.endpoint_fingerprint,
            role=identity.role,
            database=identity.database,
            schema_name=identity.schema,
            table_name=identity.table,
            publication=identity.publication,
            observed_identity=report.observed_identity,
            server_version_num=report.server_version_num,
            wal_level=report.wal_level,
            checks=checks,
            config_identity_fingerprint=config_identity_fingerprint,
            identity_fingerprint=identity_fingerprint,
            report_fingerprint=report_fingerprint,
        )


@dataclass(frozen=True, slots=True)
class _NativePostgresBinding:
    config: PostgresCDCConfig
    identity: PostgresCDCSourceIdentity
    config_identity_fingerprint: str


def _native_postgres_bindings(program: CompiledProgram) -> tuple[_NativePostgresBinding, ...]:
    bindings: list[_NativePostgresBinding] = []
    for connector in program.connectors:
        payload = thaw_json(connector.config)
        if not isinstance(payload, dict):  # pragma: no cover - model invariant
            raise ValueError("compiled connector metadata is not an object")
        transport = payload.get("transport")
        if not isinstance(transport, dict) or transport.get("name") != "postgres_cdc_input":
            continue
        if connector.relation_kind is not RelationKind.SOURCE:
            raise ValueError("native PostgreSQL CDC may only be attached to source tables")
        config_payload = transport.get("config")
        if not isinstance(config_payload, dict):
            raise ValueError("native PostgreSQL CDC config is not an object")
        uri = config_payload.get("uri")
        publication = config_payload.get("publication")
        source_table = config_payload.get("source_table")
        connector_name = payload.get("name")
        if (
            not isinstance(uri, str)
            or not isinstance(publication, str)
            or not isinstance(source_table, str)
        ):
            raise ValueError("native PostgreSQL CDC identity is incomplete (details redacted)")
        if connector_name is not None and not isinstance(connector_name, str):
            raise ValueError("native PostgreSQL CDC connector name is invalid")
        ssl_ca_pem = config_payload.get("ssl_ca_pem")
        ssl_ca_location = config_payload.get("ssl_ca_location")
        if ssl_ca_pem is not None and not isinstance(ssl_ca_pem, str):
            raise ValueError("native PostgreSQL CDC TLS configuration is invalid")
        if ssl_ca_location is not None and not isinstance(ssl_ca_location, str):
            raise ValueError("native PostgreSQL CDC TLS configuration is invalid")
        try:
            config = PostgresCDCConfig(
                uri=uri,
                publication=publication,
                source_table=source_table,
                ssl_ca_pem=ssl_ca_pem,
                ssl_ca_location=ssl_ca_location,
            )
            identity = postgres_cdc_source_identity(
                config,
                source_name=connector.relation_name,
                connector_name=connector_name,
            )
        except (PostgresConfigurationError, TypeError):
            _raise_detached_controller_error(
                ValueError("native PostgreSQL CDC configuration is invalid (details redacted)")
            )
        bindings.append(
            _NativePostgresBinding(
                config=config,
                identity=identity,
                config_identity_fingerprint=sha256_json(
                    _preflight_config_identity_payload(identity)
                ),
            )
        )
    return tuple(bindings)


def _v1_native_postgres_bindings(
    program: CompiledProgram,
) -> tuple[_NativePostgresBinding, ...]:
    """Admit only the closed v1 relation/connector deployment surface."""

    if program.prelude_statement_count or program.epilogue_statement_count:
        raise ValueError("v1 deployment does not admit prelude_sql or epilogue_sql")
    opaque_sources = [source.name for source in program.sources if not source.structured]
    if opaque_sources:
        raise ValueError("v1 deployment requires structured source metadata")
    opaque_views = [view.name for view in program.views if not view.structured]
    if opaque_views:
        raise ValueError("v1 deployment requires structured materialized-view metadata")
    if not program.source_schema_inspectable:
        raise ValueError("v1 deployment requires inspectable source metadata")

    sources = {source.name: source for source in program.sources}
    connector_counts = dict.fromkeys(sources, 0)
    connector_names: set[str] = set()
    bindings_seen: set[tuple[RelationKind, str]] = set()
    for connector in program.connectors:
        if connector.relation_kind is not RelationKind.SOURCE:
            raise ValueError("v1 deployment does not admit view or output connectors")
        if connector.relation_name not in sources:
            raise ValueError("v1 source connector is not bound to a declared source")
        connector_binding = (connector.relation_kind, connector.relation_name.casefold())
        if connector_binding in bindings_seen:
            raise ValueError("v1 connector bindings must be unique")
        bindings_seen.add(connector_binding)

        payload = thaw_json(connector.config)
        if not isinstance(payload, dict):  # pragma: no cover - model invariant
            raise ValueError("compiled connector metadata is not an object")
        connector_name = payload.get("name")
        if not isinstance(connector_name, str) or not connector_name:
            raise ValueError("v1 source connectors require a non-empty name")
        folded_name = connector_name.casefold()
        if folded_name in connector_names:
            raise ValueError("v1 connector names must be unique ignoring case")
        connector_names.add(folded_name)

        transport = payload.get("transport")
        if not isinstance(transport, dict) or transport.get("name") != "postgres_cdc_input":
            raise ValueError("v1 source connector transport must be exactly postgres_cdc_input")
        connector_counts[connector.relation_name] += 1

    if any(count != 1 for count in connector_counts.values()):
        raise ValueError("every v1 structured source must have exactly one source connector")

    bindings = _native_postgres_bindings(program)
    if len(bindings) != len(program.sources):
        raise ValueError("every v1 structured source must bind one native PostgreSQL CDC connector")
    pipeline_ids = tuple(postgres_cdc_pipeline_id(binding.config) for binding in bindings)
    if len(set(pipeline_ids)) != len(pipeline_ids):
        raise ValueError(
            "native PostgreSQL CDC sources must have distinct Feldera ETL pipeline identities"
        )
    for native_binding in bindings:
        source = sources[native_binding.identity.source_name]
        if (
            source.postgres_source_schema != native_binding.identity.schema
            or source.postgres_source_table != native_binding.identity.table
        ):
            raise ValueError("v1 source provenance does not match its PostgreSQL CDC identity")
    return bindings


def _manifest_postgres_pipeline_ids(
    manifest: DeploymentManifest,
) -> tuple[int, ...]:
    """Return sorted physical ETL identities after manifest validation."""

    return tuple(
        sorted(
            postgres_cdc_pipeline_id(binding.config)
            for binding in _native_postgres_bindings(manifest.program)
        )
    )


class DeploymentManifest(BaseModel):
    """Immutable identity of one desired deployment generation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    generation: int = Field(ge=1)
    program: CompiledProgram = Field(repr=False)
    runtime_identity: RuntimeIdentity
    sdk_version: str
    alpha_accepted: Literal[True]
    postgres_preflight_evidence: tuple[PostgresPreflightEvidence, ...] = ()
    program_identity: str = Field(pattern=r"^[0-9a-f]{64}$", repr=False)
    manifest_identity: str = Field(pattern=r"^[0-9a-f]{64}$", repr=False)

    @field_validator("sdk_version")
    @classmethod
    def _version_not_empty(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("compatibility versions must not be empty")
        return normalized

    @model_validator(mode="after")
    def _preflight_evidence_covers_native_sources(self) -> DeploymentManifest:
        try:
            bindings = _v1_native_postgres_bindings(self.program)
        except ValueError as exc:
            message = str(exc)
            del exc
            _raise_detached_controller_error(ValueError(message))
        expected = tuple(binding.config_identity_fingerprint for binding in bindings)
        observed = tuple(
            evidence.config_identity_fingerprint for evidence in self.postgres_preflight_evidence
        )
        if observed != expected:
            raise ValueError(
                "postgres_preflight_evidence must cover every native PostgreSQL CDC "
                "connector exactly once and in compiled order"
            )
        return self

    @classmethod
    def create(
        cls,
        *,
        deployment_identity_key: bytes,
        generation: int,
        program: CompiledProgram,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: Literal[True],
        postgres_preflight_evidence: tuple[PostgresPreflightEvidence, ...] = (),
    ) -> DeploymentManifest:
        """Create a manifest with keyed identities safe for durable storage."""

        key = _validated_deployment_identity_key(deployment_identity_key)
        program_identity = _keyed_identity(
            key,
            _PROGRAM_IDENTITY_DOMAIN,
            _program_identity_payload(program),
        )
        provisional = cls(
            generation=generation,
            program=program,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            postgres_preflight_evidence=postgres_preflight_evidence,
            program_identity=program_identity,
            manifest_identity="0" * 64,
        )
        manifest_identity = provisional._expected_manifest_identity(key)
        return cls.model_validate(
            {
                **provisional.model_dump(mode="python", round_trip=True),
                "manifest_identity": manifest_identity,
            }
        )

    def _expected_program_identity(self, key: bytes) -> str:
        return _keyed_identity(
            key,
            _PROGRAM_IDENTITY_DOMAIN,
            _program_identity_payload(self.program),
        )

    def _expected_manifest_identity(self, key: bytes) -> str:
        payload = canonical_json(
            self.model_dump(
                mode="json",
                exclude={"manifest_identity"},
                exclude_none=False,
                by_alias=True,
                round_trip=True,
            )
        )
        return _keyed_identity(
            key,
            _MANIFEST_IDENTITY_DOMAIN,
            payload.encode("utf-8"),
        )

    def verify_deployment_identities(self, deployment_identity_key: bytes) -> None:
        """Authenticate both durable identities using the application key."""

        key = _validated_deployment_identity_key(deployment_identity_key)
        if not hmac.compare_digest(
            self.program_identity,
            self._expected_program_identity(key),
        ) or not hmac.compare_digest(
            self.manifest_identity,
            self._expected_manifest_identity(key),
        ):
            raise ValueError("manifest deployment identities do not authenticate")

    @property
    def manifest_hash(self) -> str:
        """Compatibility alias for the keyed durable manifest identity."""

        return self.manifest_identity

    @property
    def has_structured_native_postgres_cdc(self) -> bool:
        """Whether compiled connector metadata proves native PostgreSQL CDC."""

        return bool(self.program.sources)

    @property
    def requires_native_postgres_cdc(self) -> bool:
        """Whether the program contains a native PostgreSQL CDC connector."""

        return bool(self.program.sources)


@runtime_checkable
class ControllerLock(Protocol):
    """A cross-process exclusion mechanism for one pipeline."""

    def acquire(self, pipeline_name: str) -> AbstractContextManager[None]:
        """Return a context manager that owns ``pipeline_name`` exclusively."""

        ...

    def acquire_shared(self, pipeline_name: str) -> AbstractContextManager[None]:
        """Return a concurrent read lease that excludes controller mutations."""

        ...


@dataclass(slots=True)
class DeploymentAdmission:
    """Ledger decision held under a row lock until deployment completes."""

    apply_required: bool
    current_generation: int | None = None
    current_manifest_hash: str | None = None
    current_postgres_pipeline_ids: tuple[int, ...] = ()
    current_decommissioned: bool = False
    current_backend_identity: BackendPipelineIdentity | None = None
    operation_id: str | None = None
    operation_kind: DeploymentOperationKind | None = None
    owner_epoch: int | None = None
    state_epoch: int | None = None
    _target_backend_identity: BackendPipelineIdentity | None = None
    _terminal_result: DeploymentResult | None = None
    _idempotent_transition: DeploymentTransition | None = None
    _poison_on_abort: bool = False

    def record_backend_identity(self, identity: BackendPipelineIdentity) -> None:
        """Bind the causal target id/version before a new admission commits."""

        if not self.apply_required:
            raise DeploymentLedgerError(
                "an idempotent admission cannot replace its backend identity"
            )
        if not isinstance(identity, BackendPipelineIdentity):
            raise DeploymentLedgerError("backend identity has an unsupported type")
        if self._target_backend_identity not in {None, identity}:
            raise DeploymentLedgerError("backend identity was recorded more than once")
        self._target_backend_identity = identity

    @property
    def target_backend_identity(self) -> BackendPipelineIdentity | None:
        return self._target_backend_identity

    def poison_if_aborted(self) -> None:
        """Make every later exceptional exit durably revoke admission."""

        if not self.apply_required or self.operation_id is None:
            raise DeploymentLedgerError("only an active apply admission can arm abort poisoning")
        self._poison_on_abort = True

    def record_terminal_result(self, result: DeploymentResult) -> None:
        """Bind the typed serving result before the atomic ledger finalizer."""

        if not self.apply_required or self.operation_id is None:
            raise DeploymentLedgerError(
                "only an active apply admission can record a terminal result"
            )
        if not isinstance(result, DeploymentResult):
            raise DeploymentLedgerError("deployment terminal result has an unsupported type")
        if result.pipeline_name == "" or result.operation_id != self.operation_id:
            raise DeploymentLedgerError("deployment terminal result has the wrong operation")
        if self._terminal_result not in {None, result}:
            raise DeploymentLedgerError("deployment terminal result was recorded more than once")
        self._terminal_result = result

    def record_idempotent_terminal_result(
        self,
        transition: DeploymentTransition,
        result: DeploymentResult,
    ) -> None:
        """Bind a caller-keyed serving no-op to this admission transaction."""

        current_backend = self.current_backend_identity
        if (
            self.apply_required
            or self.operation_id is not None
            or not isinstance(transition, DeploymentTransition)
            or transition.phase is not DeploymentPhase.SERVING
            or transition.checkpoint is not None
            or transition.operation_kind is not DeploymentOperationKind.APPLY
            or transition.operation_id is None
            or transition.owner_epoch is None
            or transition.state_epoch is None
            or transition.source_generation != self.current_generation
            or transition.source_manifest_hash != self.current_manifest_hash
            or transition.source_postgres_pipeline_ids != self.current_postgres_pipeline_ids
            or transition.target_generation != self.current_generation
            or transition.target_manifest_hash != self.current_manifest_hash
            or transition.target_postgres_pipeline_ids != self.current_postgres_pipeline_ids
            or transition.source_backend_identity != current_backend
            or transition.target_backend_identity not in {None, current_backend}
            or current_backend is None
        ):
            raise DeploymentLedgerError("idempotent terminal transition is inconsistent")
        if (
            not isinstance(result, DeploymentResult)
            or result.pipeline_name == ""
            or result.operation_id != transition.operation_id
            or result.generation != self.current_generation
            or result.backend_pipeline_id != current_backend.pipeline_id
            or result.backend_pipeline_version != current_backend.pipeline_version
            or result.applied
            or result.replaced
        ):
            raise DeploymentLedgerError("idempotent terminal result is inconsistent")
        if self._terminal_result not in {None, result} or self._idempotent_transition not in {
            None,
            transition,
        }:
            raise DeploymentLedgerError("idempotent terminal result was recorded more than once")
        self._terminal_result = result
        self._idempotent_transition = transition

    @property
    def terminal_result(self) -> DeploymentResult | None:
        return self._terminal_result

    @property
    def idempotent_transition(self) -> DeploymentTransition | None:
        return self._idempotent_transition


@dataclass(frozen=True, slots=True)
class _ManifestBackendFence:
    status: PipelineStatus
    backend_identity: BackendPipelineIdentity


@runtime_checkable
class DeploymentLedger(Protocol):
    """Durable compare-and-set fence for deployment generations."""

    def inspect_transition(self, pipeline_name: str) -> DeploymentTransition | None:
        """Return current recovery authority without claiming or advancing it."""

        ...

    def inspect_completion(self, operation_id: str) -> DeploymentCompletionReceipt | None:
        """Return an immutable completed outcome without claiming authority."""

        ...

    def begin_transition(
        self,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        *,
        source_generation: int | None = None,
        source_manifest_hash: str | None = None,
        source_postgres_pipeline_ids: tuple[int, ...] = (),
        target_postgres_pipeline_ids: tuple[int, ...] = (),
        operation_kind: DeploymentOperationKind | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentTransition:
        """Durably record or resume one exact transition before external work."""

        ...

    def advance_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        target_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        """Persist a monotonic external-work checkpoint for an exact operation."""

        ...

    def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        """Permanently fail closed an operation that cannot be reconciled safely."""

        ...

    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AbstractContextManager[DeploymentAdmission]:
        """Lock, compare, claim physical CDC identities, and record on success."""

        ...

    def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify admission/ownership and return its durable backend id/version."""

        ...

    def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        """Return whether an exact admission is an ownership-free tombstone."""

        ...

    def release(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> AbstractContextManager[None]:
        """Hold an exact admission and remove it only after normal exit."""

        ...


@dataclass(frozen=True)
class PostgresAdvisoryLock:
    """Hold a session-level PostgreSQL advisory lock during deployment."""

    connectable: Any
    namespace: str = "pgviewkit-controller-v1"

    def _key(self, pipeline_name: str) -> int:
        digest = hashlib.blake2b(
            f"{self.namespace}:{pipeline_name}".encode(),
            digest_size=8,
        ).digest()
        # PostgreSQL advisory locks use a signed int8 key.
        return int.from_bytes(digest, "big", signed=True)

    @staticmethod
    def _invalidate_connection(connection: Any) -> None:
        """Best-effort discard of a session whose lock state is uncertain."""

        try:
            invalidate = getattr(connection, "invalidate", None)
            if callable(invalidate):
                invalidate()
        except BaseException:
            # A poisoned session must never mask the primary lock/body error.
            pass

    @contextmanager
    def _acquire(self, pipeline_name: str, *, shared: bool) -> Iterator[Any]:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresAdvisoryLock") from exc

        key = self._key(pipeline_name)
        acquire_function = "pg_try_advisory_lock_shared" if shared else "pg_try_advisory_lock"
        release_function = "pg_advisory_unlock_shared" if shared else "pg_advisory_unlock"
        body_error: BaseException | None = None
        body_state: _ExceptionState | None = None
        acquired = False
        try:
            with self.connectable.connect() as connection:
                try:
                    in_transaction = getattr(connection, "in_transaction", None)
                    if callable(in_transaction) and in_transaction():
                        raise ControllerOwnershipError(
                            "controller lock requires an idle database connection"
                        )
                except ControllerOwnershipError:
                    raise
                except BaseException as exc:
                    self._invalidate_connection(connection)
                    if not isinstance(exc, Exception):
                        raise
                    del exc
                    _raise_detached_controller_error(
                        ControllerOwnershipError(
                            "controller lock connection-state inspection failed (details redacted)"
                        )
                    )
                try:
                    acquired = bool(
                        connection.execute(
                            text(f"SELECT {acquire_function}(:key)"),
                            {"key": key},
                        ).scalar_one()
                    )
                    # SQLAlchemy autobegins around SELECT. Session advisory
                    # locks survive commit, so make this checkout idle for a
                    # fused ledger transaction before yielding it.
                    commit = getattr(connection, "commit", None)
                    if callable(commit):
                        commit()
                except BaseException as exc:
                    self._invalidate_connection(connection)
                    if not isinstance(exc, Exception):
                        raise
                    del exc
                    _raise_detached_controller_error(
                        ControllerOwnershipError(
                            "controller lock acquisition failed (details redacted)"
                        )
                    )
                if not acquired:
                    message = (
                        f"pipeline {pipeline_name!r} is being changed by a controller"
                        if shared
                        else f"another controller owns pipeline {pipeline_name!r}"
                    )
                    raise ControllerOwnershipError(message)
                try:
                    yield connection
                except BaseException as exc:
                    body_error = exc
                    body_state = _exception_state(exc)
                    raise
                finally:
                    try:
                        in_transaction = getattr(connection, "in_transaction", None)
                        rollback = getattr(connection, "rollback", None)
                        if callable(in_transaction) and in_transaction() and callable(rollback):
                            rollback()
                        released = bool(
                            connection.execute(
                                text(f"SELECT {release_function}(:key)"),
                                {"key": key},
                            ).scalar_one()
                        )
                        if not released:
                            raise RuntimeError("advisory unlock returned false")
                        commit = getattr(connection, "commit", None)
                        if callable(commit):
                            commit()
                    except BaseException as exc:
                        self._invalidate_connection(connection)
                        if body_error is None:
                            if not isinstance(exc, Exception):
                                raise
                            del exc
                            _raise_detached_controller_error(
                                ControllerOwnershipError(
                                    "controller lock release failed (details redacted)"
                                )
                            )
        except ControllerOwnershipError:
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            raise
        except BaseException as exc:
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            if not isinstance(exc, Exception):
                raise
            del exc
            phase = "release" if acquired else "acquisition"
            _raise_detached_controller_error(
                ControllerOwnershipError(f"controller lock {phase} failed (details redacted)")
            )

    @contextmanager
    def acquire(self, pipeline_name: str) -> Iterator[None]:
        with self._acquire(pipeline_name, shared=False):
            yield

    @contextmanager
    def acquire_connection(self, pipeline_name: str) -> Iterator[Any]:
        """Hold an exclusive lock and expose its idle owning connection."""

        with self._acquire(pipeline_name, shared=False) as connection:
            yield connection

    @contextmanager
    def acquire_shared(self, pipeline_name: str) -> Iterator[None]:
        """Hold a shared session lock so reads coexist but exclude mutations."""

        with self._acquire(pipeline_name, shared=True):
            yield

    @contextmanager
    def acquire_shared_connection(self, pipeline_name: str) -> Iterator[Any]:
        """Hold a shared lock and expose its session for ledger verification."""

        with self._acquire(pipeline_name, shared=True) as connection:
            yield connection


@dataclass(frozen=True)
class PostgresDeploymentLedger:
    """PostgreSQL compare-and-set ledger in the controller/source database.

    The table is never created implicitly. Operators review and execute
    :attr:`setup_sql` as a normal database migration.
    """

    connectable: Any
    schema: str = "pgviewkit_control"
    table: str = "deployment_ledger"
    ownership_table: str = "cdc_source_ownership"
    operations_table: str = "deployment_operations"
    receipts_table: str = "deployment_operation_receipts"
    metadata_table: str = "control_schema_metadata"

    @property
    def schema_version(self) -> int:
        return CONTROL_SCHEMA_VERSION

    def _bound_to_connection(self, connection: Any) -> PostgresDeploymentLedger:
        """Bind shared ledger logic to one controller-owned idle session."""

        in_transaction = getattr(connection, "in_transaction", None)
        if callable(in_transaction) and in_transaction():
            raise DeploymentLedgerError(
                "connection-bound ledger operation requires an idle connection"
            )
        return PostgresDeploymentLedger(
            _BorrowedSyncConnectable(connection),
            schema=self.schema,
            table=self.table,
            ownership_table=self.ownership_table,
            operations_table=self.operations_table,
            receipts_table=self.receipts_table,
            metadata_table=self.metadata_table,
        )

    @property
    def qualified_table(self) -> str:
        return f"{quote_postgres_identifier(self.schema)}.{quote_postgres_identifier(self.table)}"

    @property
    def qualified_ownership_table(self) -> str:
        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.ownership_table)}"
        )

    @property
    def qualified_operations_table(self) -> str:
        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.operations_table)}"
        )

    @property
    def qualified_receipts_table(self) -> str:
        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.receipts_table)}"
        )

    @property
    def qualified_metadata_table(self) -> str:
        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.metadata_table)}"
        )

    @property
    def qualified_revisions_table(self) -> str:
        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.table + '_revisions')}"
        )

    @property
    def _catalog_contract(self) -> dict[str, Any]:
        """Return the catalog facts that physically define control schema v3."""

        head = self.table
        ownership = self.ownership_table
        operations = self.operations_table
        receipts = self.receipts_table
        metadata = self.metadata_table
        revisions = self.table + "_revisions"
        column_definitions = (
            (metadata, 1, "singleton", "boolean", True, "true", 0),
            (metadata, 2, "schema_version", "smallint", True, "none", 0),
            (metadata, 3, "schema_checksum", "character(64)", False, "none", 0),
            (metadata, 4, "migration_in_progress", "boolean", True, "false", 0),
            (metadata, 5, "upgraded_at", "timestamp with time zone", True, "now", 0),
            (head, 1, "pipeline_name", "text", True, "none", 0),
            (head, 2, "schema_version", "smallint", True, "three", 0),
            (head, 3, "generation", "bigint", True, "none", 0),
            (head, 4, "manifest_hash", "character(64)", True, "none", 0),
            (head, 5, "backend_pipeline_id", "uuid", True, "none", 0),
            (head, 6, "backend_pipeline_version", "bigint", True, "none", 0),
            (head, 7, "admission_state", "text", True, "serving", 0),
            (head, 8, "state_epoch", "bigint", True, "one", 0),
            (head, 9, "decommissioned", "boolean", True, "false", 0),
            (head, 10, "applied_at", "timestamp with time zone", True, "now", 0),
            (ownership, 1, "pipeline_id", "numeric(20,0)", True, "none", 0),
            (ownership, 2, "schema_version", "smallint", True, "three", 0),
            (ownership, 3, "pipeline_name", "text", True, "none", 0),
            (ownership, 4, "generation", "bigint", True, "none", 0),
            (ownership, 5, "manifest_hash", "character(64)", True, "none", 0),
            (ownership, 6, "claimed_at", "timestamp with time zone", True, "now", 0),
            (operations, 1, "pipeline_name", "text", True, "none", 0),
            (operations, 2, "schema_version", "smallint", True, "three", 0),
            (operations, 3, "operation_id", "uuid", True, "none", 0),
            (operations, 4, "operation_kind", "text", True, "none", 0),
            (operations, 5, "phase", "text", True, "none", 0),
            (operations, 6, "checkpoint", "text", True, "none", 0),
            (operations, 7, "owner_epoch", "bigint", True, "none", 0),
            (operations, 8, "state_epoch", "bigint", True, "none", 0),
            (operations, 9, "source_generation", "bigint", False, "none", 0),
            (
                operations,
                10,
                "source_manifest_hash",
                "character(64)",
                False,
                "none",
                0,
            ),
            (
                operations,
                11,
                "source_postgres_pipeline_ids",
                "numeric(20,0)[]",
                True,
                "empty_numeric_array",
                1,
            ),
            (operations, 12, "source_backend_pipeline_id", "uuid", False, "none", 0),
            (
                operations,
                13,
                "source_backend_pipeline_version",
                "bigint",
                False,
                "none",
                0,
            ),
            (operations, 14, "target_generation", "bigint", True, "none", 0),
            (
                operations,
                15,
                "target_manifest_hash",
                "character(64)",
                True,
                "none",
                0,
            ),
            (
                operations,
                16,
                "target_postgres_pipeline_ids",
                "numeric(20,0)[]",
                True,
                "empty_numeric_array",
                1,
            ),
            (operations, 17, "target_backend_pipeline_id", "uuid", False, "none", 0),
            (
                operations,
                18,
                "target_backend_pipeline_version",
                "bigint",
                False,
                "none",
                0,
            ),
            (operations, 19, "started_at", "timestamp with time zone", True, "now", 0),
            (operations, 20, "updated_at", "timestamp with time zone", True, "now", 0),
            (revisions, 1, "pipeline_name", "text", True, "none", 0),
            (revisions, 2, "generation", "bigint", True, "none", 0),
            (revisions, 3, "manifest_hash", "character(64)", True, "none", 0),
            (
                revisions,
                4,
                "postgres_pipeline_ids",
                "numeric(20,0)[]",
                True,
                "empty_numeric_array",
                1,
            ),
            (revisions, 5, "backend_pipeline_id", "uuid", True, "none", 0),
            (revisions, 6, "backend_pipeline_version", "bigint", True, "none", 0),
            (revisions, 7, "admitted_at", "timestamp with time zone", True, "now", 0),
            (receipts, 1, "operation_id", "uuid", True, "none", 0),
            (receipts, 2, "schema_version", "smallint", True, "three", 0),
            (receipts, 3, "operation_kind", "text", True, "none", 0),
            (receipts, 4, "pipeline_name", "text", True, "none", 0),
            (receipts, 5, "source_generation", "bigint", False, "none", 0),
            (receipts, 6, "source_manifest_hash", "character(64)", False, "none", 0),
            (
                receipts,
                7,
                "source_postgres_pipeline_ids",
                "numeric(20,0)[]",
                True,
                "empty_numeric_array",
                1,
            ),
            (receipts, 8, "source_backend_pipeline_id", "uuid", False, "none", 0),
            (receipts, 9, "source_backend_pipeline_version", "bigint", False, "none", 0),
            (receipts, 10, "target_generation", "bigint", True, "none", 0),
            (receipts, 11, "target_manifest_hash", "character(64)", True, "none", 0),
            (
                receipts,
                12,
                "target_postgres_pipeline_ids",
                "numeric(20,0)[]",
                True,
                "empty_numeric_array",
                1,
            ),
            (receipts, 13, "target_backend_pipeline_id", "uuid", False, "none", 0),
            (receipts, 14, "target_backend_pipeline_version", "bigint", False, "none", 0),
            (receipts, 15, "terminal_owner_epoch", "bigint", True, "none", 0),
            (receipts, 16, "terminal_state_epoch", "bigint", True, "none", 0),
            (receipts, 17, "terminal_phase", "text", True, "none", 0),
            (receipts, 18, "completed_at", "timestamp with time zone", True, "now", 0),
            (receipts, 19, "deployment_identity", "character(64)", False, "none", 0),
            (receipts, 20, "result_replaced", "boolean", False, "none", 0),
            (receipts, 21, "result_applied", "boolean", False, "none", 0),
            (receipts, 22, "result_status_state", "text", False, "none", 0),
            (receipts, 23, "result_program_state", "text", False, "none", 0),
            (receipts, 24, "result_desired_state", "text", False, "none", 0),
            (receipts, 25, "result_error", "text", False, "none", 0),
            (receipts, 26, "result_raw_state", "text", False, "none", 0),
            (receipts, 27, "result_observed_at", "timestamp with time zone", False, "none", 0),
            (receipts, 28, "result_existed", "boolean", False, "none", 0),
            (receipts, 29, "result_storage_cleared", "boolean", False, "none", 0),
        )
        columns = tuple(
            (relation, name, formatted_type, not_null, default_kind, dimensions)
            for (
                relation,
                _legacy_ordinal,
                name,
                formatted_type,
                not_null,
                default_kind,
                dimensions,
            ) in column_definitions
        )
        constraints = (
            (metadata, "c", "CHECK (schema_version > 0)"),
            (metadata, "c", "CHECK (singleton)"),
            (metadata, "p", "PRIMARY KEY (singleton)"),
            (head, "c", "CHECK (backend_pipeline_version > 0)"),
            (head, "c", "CHECK (generation > 0)"),
            (head, "c", "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (head, "c", "CHECK (schema_version = 3)"),
            (head, "c", "CHECK (state_epoch > 0)"),
            (
                head,
                "c",
                "CHECK (admission_state = ANY (ARRAY['serving'::text, "
                "'applying'::text, 'resetting'::text, 'decommissioning'::text, "
                "'poisoned'::text, 'decommissioned'::text]))",
            ),
            (head, "p", "PRIMARY KEY (pipeline_name)"),
            (ownership, "c", "CHECK (generation > 0)"),
            (ownership, "c", "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (
                ownership,
                "c",
                "CHECK (pipeline_id >= 0::numeric AND pipeline_id <= "
                "'18446744073709551615'::numeric)",
            ),
            (ownership, "c", "CHECK (schema_version = 3)"),
            (ownership, "p", "PRIMARY KEY (pipeline_id)"),
            (
                operations,
                "c",
                "CHECK ((source_generation IS NULL) = (source_manifest_hash IS NULL))",
            ),
            (
                operations,
                "c",
                "CHECK ((source_backend_pipeline_id IS NULL) = "
                "(source_backend_pipeline_version IS NULL))",
            ),
            (
                operations,
                "c",
                "CHECK ((target_backend_pipeline_id IS NULL) = "
                "(target_backend_pipeline_version IS NULL))",
            ),
            (
                operations,
                "c",
                "CHECK ((source_generation IS NULL) = (source_backend_pipeline_id IS NULL))",
            ),
            (
                operations,
                "c",
                "CHECK (operation_kind <> 'apply'::text OR "
                "(phase = ANY (ARRAY['applying'::text, 'poisoned'::text])))",
            ),
            (
                operations,
                "c",
                "CHECK (operation_kind <> 'resnapshot'::text OR "
                "(phase = ANY (ARRAY['resetting'::text, 'applying'::text, "
                "'poisoned'::text])))",
            ),
            (
                operations,
                "c",
                "CHECK (operation_kind <> 'decommission'::text OR "
                "(phase = ANY (ARRAY['decommissioning'::text, 'poisoned'::text])))",
            ),
            (
                operations,
                "c",
                "CHECK (checkpoint = ANY (ARRAY['intent_recorded'::text, "
                "'reset_verified'::text, 'backend_verified'::text]))",
            ),
            (
                operations,
                "c",
                "CHECK (operation_kind = ANY (ARRAY['apply'::text, "
                "'resnapshot'::text, 'decommission'::text]))",
            ),
            (operations, "c", "CHECK (owner_epoch > 0)"),
            (
                operations,
                "c",
                "CHECK (phase = ANY (ARRAY['applying'::text, 'resetting'::text, "
                "'decommissioning'::text, 'poisoned'::text]))",
            ),
            (operations, "c", "CHECK (schema_version = 3)"),
            (operations, "c", "CHECK (source_backend_pipeline_version > 0)"),
            (operations, "c", "CHECK (source_generation > 0)"),
            (operations, "c", "CHECK (source_manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (operations, "c", "CHECK (state_epoch > 0)"),
            (operations, "c", "CHECK (target_backend_pipeline_version > 0)"),
            (operations, "c", "CHECK (target_generation > 0)"),
            (operations, "c", "CHECK (target_manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (operations, "p", "PRIMARY KEY (pipeline_name)"),
            (operations, "u", "UNIQUE (operation_id)"),
            (revisions, "c", "CHECK (backend_pipeline_version > 0)"),
            (revisions, "c", "CHECK (generation > 0)"),
            (revisions, "c", "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (
                revisions,
                "p",
                "PRIMARY KEY (pipeline_name, generation, backend_pipeline_id, "
                "backend_pipeline_version)",
            ),
            (receipts, "c", "CHECK ((source_generation IS NULL) = (source_manifest_hash IS NULL))"),
            (
                receipts,
                "c",
                "CHECK ((source_backend_pipeline_id IS NULL) = "
                "(source_backend_pipeline_version IS NULL))",
            ),
            (
                receipts,
                "c",
                "CHECK ((target_backend_pipeline_id IS NULL) = "
                "(target_backend_pipeline_version IS NULL))",
            ),
            (receipts, "c", "CHECK (deployment_identity ~ '^[0-9a-f]{64}$'::text)"),
            (
                receipts,
                "c",
                "CHECK (operation_kind = ANY (ARRAY['apply'::text, "
                "'resnapshot'::text, 'decommission'::text]))",
            ),
            (receipts, "c", "CHECK (schema_version = 3)"),
            (receipts, "c", "CHECK (source_backend_pipeline_version > 0)"),
            (receipts, "c", "CHECK (source_generation > 0)"),
            (receipts, "c", "CHECK (source_manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (receipts, "c", "CHECK (target_backend_pipeline_version > 0)"),
            (receipts, "c", "CHECK (target_generation > 0)"),
            (receipts, "c", "CHECK (target_manifest_hash ~ '^[0-9a-f]{64}$'::text)"),
            (receipts, "c", "CHECK (terminal_owner_epoch > 0)"),
            (
                receipts,
                "c",
                "CHECK (terminal_phase = ANY (ARRAY['serving'::text, 'decommissioned'::text]))",
            ),
            (receipts, "c", "CHECK (terminal_state_epoch > 0)"),
            (receipts, "p", "PRIMARY KEY (operation_id)"),
        )
        indexes = (
            (metadata, "", True, True, "singleton", "bool_ops"),
            (head, "", True, True, "pipeline_name", "text_ops"),
            (ownership, "", True, True, "pipeline_id", "numeric_ops"),
            (
                ownership,
                self.ownership_table + "_pipeline_name_idx",
                False,
                False,
                "pipeline_name",
                "text_ops",
            ),
            (operations, "", True, True, "pipeline_name", "text_ops"),
            (operations, "", True, False, "operation_id", "uuid_ops"),
            (
                revisions,
                "",
                True,
                True,
                "pipeline_name,generation,backend_pipeline_id,backend_pipeline_version",
                "text_ops,int8_ops,uuid_ops,int8_ops",
            ),
            (receipts, "", True, True, "operation_id", "uuid_ops"),
        )
        immutable_body = (
            "\nBEGIN\n"
            "    RAISE EXCEPTION 'pgviewkit deployment revisions are immutable'\n"
            "        USING ERRCODE = 'integrity_constraint_violation';\n"
            "END\n"
        )
        return {
            "columns": columns,
            "constraints": constraints,
            "immutable_body": immutable_body,
            "immutable_function": self.table + "_revisions_immutable",
            "immutable_trigger": self.table + "_revisions_immutable_trigger",
            "indexes": indexes,
            "relations": (metadata, head, ownership, operations, revisions, receipts),
        }

    @property
    def catalog_attestation_sql(self) -> str:
        """Return one secret-free query that attests the live v3 pg_catalog."""

        contract = self._catalog_contract

        def sql_value(value: object) -> str:
            if isinstance(value, bool):
                return "TRUE" if value else "FALSE"
            if isinstance(value, int):
                return str(value)
            return _quote_postgres_literal(str(value))

        def values(rows: tuple[tuple[object, ...], ...]) -> str:
            return ",\n        ".join(
                "(" + ", ".join(sql_value(value) for value in row) + ")" for row in rows
            )

        relation_rows = tuple(
            (name, "r", "p", False, False, False) for name in contract["relations"]
        )
        relation_names = ", ".join(_quote_postgres_literal(name) for name in contract["relations"])
        columns = contract["columns"]
        constraints = contract["constraints"]
        indexes = contract["indexes"]
        schema_literal = _quote_postgres_literal(self.schema)
        function_literal = _quote_postgres_literal(contract["immutable_function"])
        trigger_literal = _quote_postgres_literal(contract["immutable_trigger"])
        body_literal = _quote_postgres_literal(contract["immutable_body"])
        return (
            "WITH expected_relations(relname, relkind, relpersistence, relrowsecurity, "
            "relforcerowsecurity, relispartition) AS (\n"
            f"    VALUES {values(relation_rows)}\n"
            "), actual_relations AS (\n"
            "    SELECT c.relname::text, c.relkind::text, c.relpersistence::text, "
            "c.relrowsecurity, c.relforcerowsecurity, c.relispartition\n"
            "    FROM pg_catalog.pg_class AS c\n"
            "    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            f"    WHERE n.nspname = {schema_literal} AND c.relname IN ({relation_names})\n"
            "      AND NOT c.relhasrules AND NOT c.relhassubclass\n"
            "      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute AS dropped\n"
            "          WHERE dropped.attrelid = c.oid AND dropped.attnum > 0 "
            "AND dropped.attisdropped)\n"
            "), expected_columns(relname, attname, formatted_type, attnotnull, "
            "default_kind, attndims) AS (\n"
            f"    VALUES {values(columns)}\n"
            "), actual_columns AS (\n"
            "    SELECT c.relname::text, a.attname::text,\n"
            "           pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull,\n"
            "           CASE\n"
            "             WHEN d.oid IS NULL THEN 'none'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = 'true' THEN 'true'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = 'false' THEN 'false'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = '1' THEN 'one'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = '2' THEN 'two'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = '3' THEN 'three'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = "
            "'''serving''::text' THEN 'serving'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = "
            "'CURRENT_TIMESTAMP' THEN 'now'\n"
            "             WHEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) = "
            "'''{}''::numeric[]' THEN 'empty_numeric_array'\n"
            "             ELSE 'invalid'\n"
            "           END::text, a.attndims::integer\n"
            "    FROM pg_catalog.pg_class AS c\n"
            "    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            "    JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid\n"
            "    JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid\n"
            "    LEFT JOIN pg_catalog.pg_attrdef AS d "
            "ON d.adrelid = a.attrelid AND d.adnum = a.attnum\n"
            f"    WHERE n.nspname = {schema_literal} AND c.relname IN ({relation_names})\n"
            "      AND a.attnum > 0 AND NOT a.attisdropped\n"
            "      AND a.attidentity = '' AND a.attgenerated = ''\n"
            "      AND a.attinhcount = 0 AND a.attislocal\n"
            "      AND a.attcollation = t.typcollation\n"
            "      AND a.attstorage = t.typstorage "
            "AND pg_catalog.ascii(a.attcompression) = 0\n"
            "      AND (a.attstattarget IS NULL OR a.attstattarget = -1)\n"
            "      AND a.attacl IS NULL AND a.attoptions IS NULL\n"
            "), expected_constraints(relname, contype, definition) AS (\n"
            f"    VALUES {values(constraints)}\n"
            "), actual_constraints AS (\n"
            "    SELECT c.relname::text, con.contype::text, "
            "pg_catalog.pg_get_constraintdef(con.oid, TRUE)::text\n"
            "    FROM pg_catalog.pg_constraint AS con\n"
            "    JOIN pg_catalog.pg_class AS c ON c.oid = con.conrelid\n"
            "    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            f"    WHERE n.nspname = {schema_literal} AND c.relname IN ({relation_names})\n"
            "      AND con.contype <> 'n'\n"
            "      AND NOT con.condeferrable AND NOT con.condeferred\n"
            "      AND con.convalidated AND (con.contype <> 'c' OR NOT con.connoinherit)\n"
            "), expected_indexes(relname, index_name, indisunique, indisprimary, key_names, "
            "opclasses) AS (\n"
            f"    VALUES {values(indexes)}\n"
            "), actual_indexes AS (\n"
            "    SELECT tbl.relname::text,\n"
            "           CASE WHEN idx.indisprimary OR idx.indisunique THEN '' "
            "ELSE ind.relname END::text,\n"
            "           idx.indisunique, idx.indisprimary,\n"
            "           pg_catalog.array_to_string(ARRAY(\n"
            "               SELECT attr.attname FROM pg_catalog.unnest(idx.indkey::smallint[]) "
            "WITH ORDINALITY AS key(attnum, ord)\n"
            "               JOIN pg_catalog.pg_attribute AS attr "
            "ON attr.attrelid = idx.indrelid AND attr.attnum = key.attnum\n"
            "               WHERE key.ord <= idx.indnkeyatts ORDER BY key.ord\n"
            "           ), ',')::text,\n"
            "           pg_catalog.array_to_string(ARRAY(\n"
            "               SELECT opc.opcname FROM pg_catalog.unnest(idx.indclass::oid[]) "
            "WITH ORDINALITY AS cls(opcoid, ord)\n"
            "               JOIN pg_catalog.pg_opclass AS opc ON opc.oid = cls.opcoid\n"
            "               WHERE cls.ord <= idx.indnkeyatts ORDER BY cls.ord\n"
            "           ), ',')::text\n"
            "    FROM pg_catalog.pg_index AS idx\n"
            "    JOIN pg_catalog.pg_class AS ind ON ind.oid = idx.indexrelid\n"
            "    JOIN pg_catalog.pg_class AS tbl ON tbl.oid = idx.indrelid\n"
            "    JOIN pg_catalog.pg_namespace AS n ON n.oid = tbl.relnamespace\n"
            "    JOIN pg_catalog.pg_am AS am ON am.oid = ind.relam\n"
            f"    WHERE n.nspname = {schema_literal} AND tbl.relname IN ({relation_names})\n"
            "      AND am.amname = 'btree' AND idx.indisvalid AND idx.indisready "
            "AND idx.indislive\n"
            "      AND NOT idx.indisexclusion AND idx.indimmediate "
            "AND NOT idx.indisclustered\n"
            "      AND NOT idx.indisreplident AND NOT idx.indcheckxmin "
            "AND NOT idx.indnullsnotdistinct\n"
            "      AND idx.indnatts = idx.indnkeyatts AND idx.indexprs IS NULL "
            "AND idx.indpred IS NULL\n"
            "      AND NOT EXISTS (SELECT 1 FROM pg_catalog.unnest(idx.indoption::smallint[]) "
            "AS option(value) WHERE option.value <> 0)\n"
            "      AND NOT EXISTS (\n"
            "          SELECT 1 FROM pg_catalog.unnest(idx.indcollation::oid[]) "
            "WITH ORDINALITY AS coll(collation_oid, ord)\n"
            "          JOIN pg_catalog.unnest(idx.indkey::smallint[]) "
            "WITH ORDINALITY AS key(attnum, ord) USING (ord)\n"
            "          JOIN pg_catalog.pg_attribute AS attr "
            "ON attr.attrelid = idx.indrelid AND attr.attnum = key.attnum\n"
            "          WHERE coll.ord <= idx.indnkeyatts "
            "AND coll.collation_oid <> attr.attcollation\n"
            "      )\n"
            "), relation_diff AS (\n"
            "    (TABLE expected_relations EXCEPT ALL TABLE actual_relations)\n"
            "    UNION ALL\n"
            "    (TABLE actual_relations EXCEPT ALL TABLE expected_relations)\n"
            "), column_diff AS (\n"
            "    (TABLE expected_columns EXCEPT ALL TABLE actual_columns)\n"
            "    UNION ALL\n"
            "    (TABLE actual_columns EXCEPT ALL TABLE expected_columns)\n"
            "), constraint_diff AS (\n"
            "    (TABLE expected_constraints EXCEPT ALL TABLE actual_constraints)\n"
            "    UNION ALL\n"
            "    (TABLE actual_constraints EXCEPT ALL TABLE expected_constraints)\n"
            "), index_diff AS (\n"
            "    (TABLE expected_indexes EXCEPT ALL TABLE actual_indexes)\n"
            "    UNION ALL\n"
            "    (TABLE actual_indexes EXCEPT ALL TABLE expected_indexes)\n"
            ")\n"
            "SELECT NOT EXISTS (TABLE relation_diff)\n"
            "   AND NOT EXISTS (TABLE column_diff)\n"
            "   AND NOT EXISTS (TABLE constraint_diff)\n"
            "   AND NOT EXISTS (TABLE index_diff)\n"
            "   AND NOT EXISTS (\n"
            "       SELECT 1 FROM pg_catalog.pg_policy AS policy\n"
            "       JOIN pg_catalog.pg_class AS c ON c.oid = policy.polrelid\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND c.relname IN ({relation_names})\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_proc AS p\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND p.proname = {function_literal}\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_proc AS p\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace\n"
            "       JOIN pg_catalog.pg_language AS lang ON lang.oid = p.prolang\n"
            f"       WHERE n.nspname = {schema_literal} AND p.proname = {function_literal}\n"
            "         AND p.pronargs = 0 AND p.prokind = 'f' AND lang.lanname = 'plpgsql'\n"
            "         AND p.prorettype = 'pg_catalog.trigger'::pg_catalog.regtype\n"
            "         AND p.provolatile = 'v' AND NOT p.prosecdef AND NOT p.proleakproof\n"
            "         AND p.proparallel = 'u' AND p.proconfig IS NULL\n"
            f"         AND p.prosrc = {body_literal}\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_trigger AS trg\n"
            "       JOIN pg_catalog.pg_class AS c ON c.oid = trg.tgrelid\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            "       JOIN pg_catalog.pg_proc AS p ON p.oid = trg.tgfoid\n"
            "       JOIN pg_catalog.pg_namespace AS pn ON pn.oid = p.pronamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND c.relname = "
            f"{_quote_postgres_literal(self.table + '_revisions')}\n"
            "         AND NOT trg.tgisinternal "
            f"AND trg.tgname = {trigger_literal}\n"
            "         AND trg.tgenabled = 'O' AND trg.tgtype = 27 AND trg.tgnargs = 0\n"
            f"         AND pn.nspname = {schema_literal} AND p.proname = {function_literal}\n"
            "         AND p.pronargs = 0 AND trg.tgconstraint = 0\n"
            "         AND NOT trg.tgdeferrable AND NOT trg.tginitdeferred\n"
            "         AND trg.tgattr = ''::pg_catalog.int2vector "
            "AND trg.tgqual IS NULL AND trg.tgargs = ''::bytea\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_trigger AS trg\n"
            "       JOIN pg_catalog.pg_class AS c ON c.oid = trg.tgrelid\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND c.relname = "
            f"{_quote_postgres_literal(self.table + '_revisions')} "
            "AND NOT trg.tgisinternal\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_trigger AS trg\n"
            "       JOIN pg_catalog.pg_class AS c ON c.oid = trg.tgrelid\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            "       JOIN pg_catalog.pg_proc AS p ON p.oid = trg.tgfoid\n"
            "       JOIN pg_catalog.pg_namespace AS pn ON pn.oid = p.pronamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND c.relname = "
            f"{_quote_postgres_literal(self.receipts_table)}\n"
            "         AND NOT trg.tgisinternal AND trg.tgname = "
            f"{_quote_postgres_literal(self.receipts_table + '_immutable_trigger')}\n"
            "         AND trg.tgenabled = 'O' AND trg.tgtype = 27 AND trg.tgnargs = 0\n"
            f"         AND pn.nspname = {schema_literal} AND p.proname = {function_literal}\n"
            "         AND p.pronargs = 0 AND trg.tgconstraint = 0\n"
            "         AND NOT trg.tgdeferrable AND NOT trg.tginitdeferred\n"
            "         AND trg.tgattr = ''::pg_catalog.int2vector "
            "AND trg.tgqual IS NULL AND trg.tgargs = ''::bytea\n"
            "   )\n"
            "   AND 1 = (\n"
            "       SELECT count(*) FROM pg_catalog.pg_trigger AS trg\n"
            "       JOIN pg_catalog.pg_class AS c ON c.oid = trg.tgrelid\n"
            "       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace\n"
            f"       WHERE n.nspname = {schema_literal} AND c.relname = "
            f"{_quote_postgres_literal(self.receipts_table)} "
            "AND NOT trg.tgisinternal\n"
            ") AS catalog_attested;"
        )

    @property
    def schema_checksum(self) -> str:
        """Return the exact logical/physical v3 schema contract checksum."""

        return hashlib.sha256(
            canonical_json(
                {
                    "catalog": self._catalog_contract,
                    "contract": "pgviewkit-control-ledger-v3",
                    "schema": self.schema,
                    "tables": {
                        "head": {
                            "name": self.table,
                            "columns": (
                                "pipeline_name:text:pk:not-null",
                                "schema_version:int2:not-null:eq-3",
                                "generation:int8:not-null:positive",
                                "manifest_hash:bpchar-64:not-null:sha256",
                                "backend_pipeline_id:uuid:not-null",
                                "backend_pipeline_version:int8:not-null:positive",
                                "admission_state:text:not-null:phase-enum",
                                "state_epoch:int8:not-null:positive",
                                "decommissioned:bool:not-null",
                                "applied_at:timestamptz:not-null",
                            ),
                        },
                        "metadata": {
                            "name": self.metadata_table,
                            "columns": (
                                "singleton:bool:pk:not-null:true",
                                "schema_version:int2:not-null:positive",
                                "schema_checksum:bpchar-64:nullable",
                                "migration_in_progress:bool:not-null",
                                "upgraded_at:timestamptz:not-null",
                            ),
                        },
                        "operations": {
                            "name": self.operations_table,
                            "contract": "epoch-cas-kind-phase-checkpoint-v3",
                        },
                        "ownership": {
                            "name": self.ownership_table,
                            "contract": "uint64-source-owner-generation-v3",
                        },
                        "revisions": {
                            "name": self.table + "_revisions",
                            "contract": "immutable-generation-backend-identity-v3",
                        },
                        "receipts": {
                            "name": self.receipts_table,
                            "contract": "immutable-caller-keyed-terminal-outcome-v3",
                        },
                    },
                    "version": CONTROL_SCHEMA_VERSION,
                }
            ).encode("utf-8")
        ).hexdigest()

    @property
    def migration_lock_key(self) -> int:
        digest = hashlib.blake2b(
            f"pgviewkit-control-migration-v3:{self.schema}".encode(),
            digest_size=8,
        ).digest()
        return int.from_bytes(digest, "big", signed=True)

    @property
    def setup_sql(self) -> str:
        # This is the supported operator entry point.  Individual statements
        # remain exposed for migration frameworks that already own an explicit
        # transaction, but the rendered script is independently atomic.
        return "BEGIN;\n\n" + "\n\n".join(self.setup_statements) + "\n\nCOMMIT;\n"

    @property
    def setup_statements(self) -> tuple[str, ...]:
        """Return explicit, idempotent bootstrap plus v1/v2-to-v3 migration SQL."""

        schema = quote_postgres_identifier(self.schema)
        table = self.qualified_table
        ownership_table = self.qualified_ownership_table
        operations_table = self.qualified_operations_table
        receipts_table = self.qualified_receipts_table
        metadata_table = self.qualified_metadata_table
        revisions_table = self.qualified_revisions_table
        checksum = self.schema_checksum
        immutable_function = (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.table + '_revisions_immutable')}"
        )
        immutable_trigger = quote_postgres_identifier(self.table + "_revisions_immutable_trigger")
        receipt_immutable_trigger = quote_postgres_identifier(
            self.receipts_table + "_immutable_trigger"
        )
        bootstrap = (
            f"CREATE SCHEMA IF NOT EXISTS {schema};",
            f"SELECT pg_catalog.pg_advisory_xact_lock({self.migration_lock_key});",
            (
                f"CREATE TABLE IF NOT EXISTS {metadata_table} (\n"
                "    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),\n"
                "    schema_version SMALLINT NOT NULL CHECK (schema_version > 0),\n"
                "    schema_checksum CHAR(64),\n"
                "    migration_in_progress BOOLEAN NOT NULL DEFAULT FALSE,\n"
                "    upgraded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
                ");"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {table} (\n"
                "    pipeline_name TEXT PRIMARY KEY,\n"
                f"    schema_version SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION} "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION}),\n"
                "    generation BIGINT NOT NULL CHECK (generation > 0),\n"
                "    manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    backend_pipeline_id UUID NOT NULL,\n"
                "    backend_pipeline_version BIGINT NOT NULL "
                "CHECK (backend_pipeline_version > 0),\n"
                "    admission_state TEXT NOT NULL DEFAULT 'serving' "
                "CONSTRAINT pgviewkit_v3_head_admission_state CHECK "
                "(admission_state IN "
                "('serving', 'applying', 'resetting', 'decommissioning', "
                "'poisoned', 'decommissioned')),\n"
                "    state_epoch BIGINT NOT NULL DEFAULT 1 CHECK (state_epoch > 0),\n"
                "    decommissioned BOOLEAN NOT NULL DEFAULT FALSE,\n"
                "    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
                ");"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {ownership_table} (\n"
                "    pipeline_id NUMERIC(20, 0) PRIMARY KEY "
                "CHECK (pipeline_id >= 0 AND pipeline_id <= 18446744073709551615),\n"
                f"    schema_version SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION} "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION}),\n"
                "    pipeline_name TEXT NOT NULL,\n"
                "    generation BIGINT NOT NULL CHECK (generation > 0),\n"
                "    manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    claimed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
                ");"
            ),
            (
                f"CREATE INDEX IF NOT EXISTS "
                f"{quote_postgres_identifier(self.ownership_table + '_pipeline_name_idx')} "
                f"ON {ownership_table} (pipeline_name);"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {operations_table} (\n"
                "    pipeline_name TEXT PRIMARY KEY,\n"
                f"    schema_version SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION} "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION}),\n"
                "    operation_id UUID NOT NULL UNIQUE,\n"
                "    operation_kind TEXT NOT NULL CHECK (operation_kind IN "
                "('apply', 'resnapshot', 'decommission')),\n"
                "    phase TEXT NOT NULL CHECK (phase IN "
                "('applying', 'resetting', 'decommissioning', 'poisoned')),\n"
                "    checkpoint TEXT NOT NULL CHECK (checkpoint IN "
                "('intent_recorded', 'reset_verified', 'backend_verified')),\n"
                "    owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0),\n"
                "    state_epoch BIGINT NOT NULL CHECK (state_epoch > 0),\n"
                "    source_generation BIGINT CHECK (source_generation > 0),\n"
                "    source_manifest_hash CHAR(64) "
                "CHECK (source_manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    source_postgres_pipeline_ids NUMERIC(20, 0)[] NOT NULL DEFAULT '{}',\n"
                "    source_backend_pipeline_id UUID,\n"
                "    source_backend_pipeline_version BIGINT "
                "CHECK (source_backend_pipeline_version > 0),\n"
                "    target_generation BIGINT NOT NULL CHECK (target_generation > 0),\n"
                "    target_manifest_hash CHAR(64) NOT NULL "
                "CHECK (target_manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    target_postgres_pipeline_ids NUMERIC(20, 0)[] NOT NULL DEFAULT '{}',\n"
                "    target_backend_pipeline_id UUID,\n"
                "    target_backend_pipeline_version BIGINT "
                "CHECK (target_backend_pipeline_version > 0),\n"
                "    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
                "    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
                "    CHECK ((source_generation IS NULL) = "
                "(source_manifest_hash IS NULL)),\n"
                "    CHECK ((source_backend_pipeline_id IS NULL) = "
                "(source_backend_pipeline_version IS NULL)),\n"
                "    CHECK ((target_backend_pipeline_id IS NULL) = "
                "(target_backend_pipeline_version IS NULL)),\n"
                "    CHECK ((source_generation IS NULL) = "
                "(source_backend_pipeline_id IS NULL)),\n"
                "    CHECK (operation_kind <> 'apply' OR phase IN ('applying', 'poisoned')),\n"
                "    CHECK (operation_kind <> 'resnapshot' OR "
                "phase IN ('resetting', 'applying', 'poisoned')),\n"
                "    CHECK (operation_kind <> 'decommission' OR "
                "phase IN ('decommissioning', 'poisoned'))\n"
                ");"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {revisions_table} (\n"
                "    pipeline_name TEXT NOT NULL,\n"
                "    generation BIGINT NOT NULL CHECK (generation > 0),\n"
                "    manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    postgres_pipeline_ids NUMERIC(20, 0)[] NOT NULL DEFAULT '{}',\n"
                "    backend_pipeline_id UUID NOT NULL,\n"
                "    backend_pipeline_version BIGINT NOT NULL "
                "CHECK (backend_pipeline_version > 0),\n"
                "    admitted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
                "    PRIMARY KEY (pipeline_name, generation, backend_pipeline_id, "
                "backend_pipeline_version)\n"
                ");"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {receipts_table} (\n"
                "    operation_id UUID PRIMARY KEY,\n"
                f"    schema_version SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION} "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION}),\n"
                "    operation_kind TEXT NOT NULL CHECK (operation_kind IN "
                "('apply', 'resnapshot', 'decommission')),\n"
                "    pipeline_name TEXT NOT NULL,\n"
                "    source_generation BIGINT CHECK (source_generation > 0),\n"
                "    source_manifest_hash CHAR(64) "
                "CHECK (source_manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    source_postgres_pipeline_ids NUMERIC(20, 0)[] NOT NULL DEFAULT '{}',\n"
                "    source_backend_pipeline_id UUID,\n"
                "    source_backend_pipeline_version BIGINT "
                "CHECK (source_backend_pipeline_version > 0),\n"
                "    target_generation BIGINT NOT NULL CHECK (target_generation > 0),\n"
                "    target_manifest_hash CHAR(64) NOT NULL "
                "CHECK (target_manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    target_postgres_pipeline_ids NUMERIC(20, 0)[] NOT NULL DEFAULT '{}',\n"
                "    target_backend_pipeline_id UUID,\n"
                "    target_backend_pipeline_version BIGINT "
                "CHECK (target_backend_pipeline_version > 0),\n"
                "    terminal_owner_epoch BIGINT NOT NULL CHECK (terminal_owner_epoch > 0),\n"
                "    terminal_state_epoch BIGINT NOT NULL CHECK (terminal_state_epoch > 0),\n"
                "    terminal_phase TEXT NOT NULL CHECK "
                "(terminal_phase IN ('serving', 'decommissioned')),\n"
                "    completed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
                "    deployment_identity CHAR(64) "
                "CHECK (deployment_identity ~ '^[0-9a-f]{64}$'),\n"
                "    result_replaced BOOLEAN,\n"
                "    result_applied BOOLEAN,\n"
                "    result_status_state TEXT,\n"
                "    result_program_state TEXT,\n"
                "    result_desired_state TEXT,\n"
                "    result_error TEXT,\n"
                "    result_raw_state TEXT,\n"
                "    result_observed_at TIMESTAMPTZ,\n"
                "    result_existed BOOLEAN,\n"
                "    result_storage_cleared BOOLEAN,\n"
                "    CHECK ((source_generation IS NULL) = "
                "(source_manifest_hash IS NULL)),\n"
                "    CHECK ((source_backend_pipeline_id IS NULL) = "
                "(source_backend_pipeline_version IS NULL)),\n"
                "    CHECK ((target_backend_pipeline_id IS NULL) = "
                "(target_backend_pipeline_version IS NULL))\n"
                ");"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                "    IF EXISTS (\n"
                "        SELECT 1 FROM pg_catalog.pg_proc AS p\n"
                "        JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace\n"
                f"        WHERE n.nspname = {_quote_postgres_literal(self.schema)}\n"
                "          AND p.proname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable')}\n"
                "    ) AND NOT (\n"
                "        SELECT count(*) = 1 AND bool_and(\n"
                "            p.pronargs = 0 AND p.prokind = 'f'\n"
                "            AND lang.lanname = 'plpgsql'\n"
                "            AND p.prorettype = 'pg_catalog.trigger'::pg_catalog.regtype\n"
                "            AND p.provolatile = 'v' AND NOT p.prosecdef\n"
                "            AND NOT p.proleakproof AND p.proparallel = 'u'\n"
                "            AND p.proconfig IS NULL\n"
                "            AND p.prosrc = "
                f"{_quote_postgres_literal(self._catalog_contract['immutable_body'])}\n"
                "        )\n"
                "        FROM pg_catalog.pg_proc AS p\n"
                "        JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace\n"
                "        JOIN pg_catalog.pg_language AS lang ON lang.oid = p.prolang\n"
                f"        WHERE n.nspname = {_quote_postgres_literal(self.schema)}\n"
                "          AND p.proname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable')}\n"
                "    ) THEN\n"
                "        RAISE EXCEPTION 'pgviewkit immutable revision function mismatch'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                "    IF EXISTS (\n"
                "        SELECT 1 FROM pg_catalog.pg_trigger AS trg\n"
                "        WHERE trg.tgrelid = "
                f"{_quote_postgres_literal(revisions_table)}::regclass\n"
                "          AND NOT trg.tgisinternal AND trg.tgname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable_trigger')}\n"
                "    ) AND NOT EXISTS (\n"
                "        SELECT 1 FROM pg_catalog.pg_trigger AS trg\n"
                "        JOIN pg_catalog.pg_proc AS p ON p.oid = trg.tgfoid\n"
                "        JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace\n"
                "        WHERE trg.tgrelid = "
                f"{_quote_postgres_literal(revisions_table)}::regclass\n"
                "          AND NOT trg.tgisinternal AND trg.tgname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable_trigger')}\n"
                "          AND trg.tgenabled = 'O' AND trg.tgtype = 27 AND trg.tgnargs = 0\n"
                f"          AND n.nspname = {_quote_postgres_literal(self.schema)}\n"
                "          AND p.proname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable')}\n"
                "          AND p.pronargs = 0 AND trg.tgconstraint = 0\n"
                "          AND NOT trg.tgdeferrable AND NOT trg.tginitdeferred\n"
                "          AND trg.tgattr = ''::pg_catalog.int2vector\n"
                "          AND trg.tgqual IS NULL AND trg.tgargs = ''::bytea\n"
                "    ) THEN\n"
                "        RAISE EXCEPTION 'pgviewkit immutable revision trigger mismatch'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                f"CREATE OR REPLACE FUNCTION {immutable_function}() "
                "RETURNS trigger LANGUAGE plpgsql AS $pgviewkit$\n"
                "BEGIN\n"
                "    RAISE EXCEPTION 'pgviewkit deployment revisions are immutable'\n"
                "        USING ERRCODE = 'integrity_constraint_violation';\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                "    IF NOT EXISTS (\n"
                "        SELECT 1 FROM pg_catalog.pg_trigger\n"
                "        WHERE tgname = "
                f"{_quote_postgres_literal(self.table + '_revisions_immutable_trigger')}\n"
                f"          AND tgrelid = {_quote_postgres_literal(revisions_table)}::regclass\n"
                "    ) THEN\n"
                f"        CREATE TRIGGER {immutable_trigger} BEFORE UPDATE OR DELETE "
                f"ON {revisions_table} FOR EACH ROW EXECUTE FUNCTION {immutable_function}();\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                "    IF NOT EXISTS (\n"
                "        SELECT 1 FROM pg_catalog.pg_trigger\n"
                "        WHERE tgname = "
                f"{_quote_postgres_literal(self.receipts_table + '_immutable_trigger')}\n"
                f"          AND tgrelid = {_quote_postgres_literal(receipts_table)}::regclass\n"
                "    ) THEN\n"
                f"        CREATE TRIGGER {receipt_immutable_trigger} BEFORE UPDATE OR DELETE "
                f"ON {receipts_table} FOR EACH ROW EXECUTE FUNCTION {immutable_function}();\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
        )

        migration = (
            (f"ALTER TABLE {metadata_table} ADD COLUMN IF NOT EXISTS schema_checksum CHAR(64);"),
            (
                f"ALTER TABLE {metadata_table} ADD COLUMN IF NOT EXISTS "
                "migration_in_progress BOOLEAN NOT NULL DEFAULT FALSE;"
            ),
            (
                f"INSERT INTO {metadata_table} "
                "(singleton, schema_version, schema_checksum, migration_in_progress) "
                "VALUES (TRUE, 1, NULL, FALSE) ON CONFLICT (singleton) DO NOTHING;"
            ),
            (
                "DO $pgviewkit$\n"
                "DECLARE\n"
                "    observed_version SMALLINT;\n"
                "    observed_checksum TEXT;\n"
                "BEGIN\n"
                f"    SELECT schema_version, schema_checksum INTO observed_version, "
                f"observed_checksum FROM {metadata_table} WHERE singleton = TRUE FOR UPDATE;\n"
                f"    IF observed_version > {CONTROL_SCHEMA_VERSION} THEN\n"
                "        RAISE EXCEPTION 'pgviewkit control schema is newer than this package'\n"
                "            USING ERRCODE = 'feature_not_supported';\n"
                "    END IF;\n"
                f"    IF observed_version = {CONTROL_SCHEMA_VERSION} "
                f"AND observed_checksum IS DISTINCT FROM {_quote_postgres_literal(checksum)} THEN\n"
                "        RAISE EXCEPTION 'pgviewkit control schema checksum mismatch'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                f"    IF EXISTS (SELECT 1 FROM {operations_table}) THEN\n"
                "        RAISE EXCEPTION 'control migration cannot run with active operations'\n"
                "            USING ERRCODE = 'object_in_use';\n"
                "    END IF;\n"
                f"    UPDATE {metadata_table} SET migration_in_progress = TRUE "
                "WHERE singleton = TRUE;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                f"LOCK TABLE {table}, {ownership_table}, {operations_table}, "
                f"{revisions_table}, {receipts_table} IN ACCESS EXCLUSIVE MODE;"
            ),
            (
                f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS "
                f"{quote_postgres_identifier(self.table + '_schema_version_check')};"
            ),
            (
                f"ALTER TABLE {ownership_table} DROP CONSTRAINT IF EXISTS "
                f"{quote_postgres_identifier(self.ownership_table + '_schema_version_check')};"
            ),
            (
                f"ALTER TABLE {operations_table} DROP CONSTRAINT IF EXISTS "
                f"{quote_postgres_identifier(self.operations_table + '_schema_version_check')};"
            ),
            (f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS pgviewkit_v3_head_schema_version;"),
            (
                f"ALTER TABLE {ownership_table} DROP CONSTRAINT IF EXISTS "
                "pgviewkit_v3_ownership_schema_version;"
            ),
            (
                f"ALTER TABLE {operations_table} DROP CONSTRAINT IF EXISTS "
                "pgviewkit_v3_operations_schema_version;"
            ),
            (
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS schema_version "
                f"SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (
                f"ALTER TABLE {ownership_table} ADD COLUMN IF NOT EXISTS schema_version "
                f"SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (
                f"ALTER TABLE {operations_table} ADD COLUMN IF NOT EXISTS schema_version "
                f"SMALLINT NOT NULL DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (f"UPDATE {table} SET schema_version = {CONTROL_SCHEMA_VERSION};"),
            (f"UPDATE {ownership_table} SET schema_version = {CONTROL_SCHEMA_VERSION};"),
            (f"UPDATE {operations_table} SET schema_version = {CONTROL_SCHEMA_VERSION};"),
            (
                f"ALTER TABLE {table} ALTER COLUMN schema_version "
                f"SET DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (
                f"ALTER TABLE {ownership_table} ALTER COLUMN schema_version "
                f"SET DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (
                f"ALTER TABLE {operations_table} ALTER COLUMN schema_version "
                f"SET DEFAULT {CONTROL_SCHEMA_VERSION};"
            ),
            (
                f"ALTER TABLE {table} ADD CONSTRAINT pgviewkit_v3_head_schema_version "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION});"
            ),
            (
                f"ALTER TABLE {ownership_table} ADD CONSTRAINT "
                "pgviewkit_v3_ownership_schema_version "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION});"
            ),
            (
                f"ALTER TABLE {operations_table} ADD CONSTRAINT "
                "pgviewkit_v3_operations_schema_version "
                f"CHECK (schema_version = {CONTROL_SCHEMA_VERSION});"
            ),
            (f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS backend_pipeline_id UUID;"),
            (
                f"ALTER TABLE {table} ALTER COLUMN backend_pipeline_id "
                "TYPE UUID USING backend_pipeline_id::uuid;"
            ),
            (
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                "backend_pipeline_version BIGINT "
                "CHECK (backend_pipeline_version > 0);"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                f"    IF EXISTS (SELECT 1 FROM {table} "
                "WHERE backend_pipeline_id IS NULL "
                "OR backend_pipeline_version IS NULL) THEN\n"
                "        RAISE EXCEPTION "
                "'legacy deployment ledger row has no trusted backend id/version'\n"
                "            USING ERRCODE = 'object_not_in_prerequisite_state';\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (f"ALTER TABLE {table} ALTER COLUMN backend_pipeline_id SET NOT NULL;"),
            (f"ALTER TABLE {table} ALTER COLUMN backend_pipeline_version SET NOT NULL;"),
            (
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                "decommissioned BOOLEAN NOT NULL DEFAULT FALSE;"
            ),
            (
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS admission_state "
                "TEXT NOT NULL DEFAULT 'serving';"
            ),
            (f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS pgviewkit_v2_head_admission_state;"),
            (f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS pgviewkit_v3_head_admission_state;"),
            (
                f"ALTER TABLE {table} ADD CONSTRAINT "
                "pgviewkit_v3_head_admission_state CHECK (admission_state IN "
                "('serving', 'applying', 'resetting', 'decommissioning', "
                "'poisoned', 'decommissioned'));"
            ),
            (
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS state_epoch "
                "BIGINT NOT NULL DEFAULT 1 CHECK (state_epoch > 0);"
            ),
            (
                f"INSERT INTO {revisions_table} "
                "(pipeline_name, generation, manifest_hash, postgres_pipeline_ids, "
                "backend_pipeline_id, "
                "backend_pipeline_version) "
                f"SELECT head.pipeline_name, head.generation, head.manifest_hash, "
                f"COALESCE((SELECT pg_catalog.array_agg(owner.pipeline_id "
                f"ORDER BY owner.pipeline_id) FROM {ownership_table} AS owner "
                "WHERE owner.pipeline_name = head.pipeline_name), "
                "'{}'::NUMERIC(20, 0)[]), head.backend_pipeline_id, "
                f"head.backend_pipeline_version FROM {table} AS head "
                "WHERE backend_pipeline_id IS NOT NULL AND backend_pipeline_version IS NOT NULL "
                "ON CONFLICT DO NOTHING;"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                "    IF NOT COALESCE((\n"
                "        SELECT catalog_attested FROM (\n"
                f"{self.catalog_attestation_sql.rstrip(';')}\n"
                "        ) AS pgviewkit_catalog\n"
                "    ), FALSE) THEN\n"
                "        RAISE EXCEPTION 'pgviewkit control schema catalog mismatch'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                f"    IF EXISTS (SELECT 1 FROM {ownership_table} AS owner\n"
                f"        LEFT JOIN {table} AS head ON head.pipeline_name = owner.pipeline_name\n"
                "        WHERE head.pipeline_name IS NULL\n"
                "           OR owner.schema_version <> "
                f"{CONTROL_SCHEMA_VERSION}\n"
                "           OR owner.generation <> head.generation\n"
                "           OR owner.manifest_hash <> head.manifest_hash\n"
                "           OR head.decommissioned) THEN\n"
                "        RAISE EXCEPTION "
                "'pgviewkit control schema has orphan or mismatched ownership'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                f"    IF EXISTS (SELECT 1 FROM {revisions_table} AS revision\n"
                f"        LEFT JOIN {table} AS head "
                "ON head.pipeline_name = revision.pipeline_name\n"
                "        WHERE head.pipeline_name IS NULL "
                "OR revision.generation > head.generation\n"
                "           OR revision.postgres_pipeline_ids IS DISTINCT FROM ARRAY(\n"
                "               SELECT DISTINCT pipeline_id\n"
                "               FROM pg_catalog.unnest(revision.postgres_pipeline_ids) "
                "AS source_id(pipeline_id)\n"
                "               ORDER BY pipeline_id\n"
                "           )) THEN\n"
                "        RAISE EXCEPTION "
                "'pgviewkit control schema has an orphan or invalid revision'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                f"    IF EXISTS (SELECT 1 FROM {revisions_table}\n"
                "        GROUP BY pipeline_name, generation\n"
                "        HAVING count(DISTINCT manifest_hash) <> 1\n"
                "            OR count(DISTINCT postgres_pipeline_ids) <> 1) THEN\n"
                "        RAISE EXCEPTION 'pgviewkit control schema has conflicting revisions'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                f"    IF EXISTS (SELECT 1 FROM {table} AS head\n"
                f"        LEFT JOIN {revisions_table} AS revision\n"
                "          ON revision.pipeline_name = head.pipeline_name\n"
                "         AND revision.generation = head.generation\n"
                "         AND revision.backend_pipeline_id = head.backend_pipeline_id\n"
                "         AND revision.backend_pipeline_version = head.backend_pipeline_version\n"
                "        WHERE revision.pipeline_name IS NULL\n"
                "           OR revision.manifest_hash <> head.manifest_hash\n"
                "           OR (NOT head.decommissioned\n"
                "               AND revision.postgres_pipeline_ids IS DISTINCT FROM COALESCE((\n"
                "                   SELECT pg_catalog.array_agg(owner.pipeline_id "
                "ORDER BY owner.pipeline_id)\n"
                f"                   FROM {ownership_table} AS owner\n"
                "                   WHERE owner.pipeline_name = head.pipeline_name\n"
                "               ), '{}'::NUMERIC(20, 0)[]))) THEN\n"
                "        RAISE EXCEPTION "
                "'pgviewkit deployment head, revision, and ownership mismatch'\n"
                "            USING ERRCODE = 'integrity_constraint_violation';\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
            (
                f"UPDATE {metadata_table} SET schema_version = {CONTROL_SCHEMA_VERSION}, "
                f"schema_checksum = {_quote_postgres_literal(checksum)}, "
                "migration_in_progress = FALSE, "
                "upgraded_at = CURRENT_TIMESTAMP "
                f"WHERE singleton = TRUE AND schema_version <= {CONTROL_SCHEMA_VERSION};"
            ),
            (
                "DO $pgviewkit$\n"
                "BEGIN\n"
                f"    IF NOT EXISTS (SELECT 1 FROM {metadata_table} "
                f"WHERE singleton = TRUE AND schema_version = {CONTROL_SCHEMA_VERSION} "
                f"AND schema_checksum = {_quote_postgres_literal(checksum)} "
                "AND migration_in_progress = FALSE) THEN\n"
                "        RAISE EXCEPTION 'unsupported pgviewkit control schema version'\n"
                "            USING ERRCODE = 'object_not_in_prerequisite_state';\n"
                "    END IF;\n"
                "END\n"
                "$pgviewkit$;"
            ),
        )
        return bootstrap + migration

    @property
    def migration_statements(self) -> tuple[str, ...]:
        """Return the standalone idempotent v1/v2-to-v3 migration sequence.

        The bootstrap DDL is intentionally included: a v1 installation does
        not yet have metadata, operations, revisions, or the immutable trigger.
        Every statement is idempotent and the transaction-scoped migration lock
        serializes concurrent executions.
        """

        return self.setup_statements

    @staticmethod
    def _validate_transition_target(
        generation: int,
        manifest_hash: str,
    ) -> tuple[int, str]:
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise DeploymentLedgerError("deployment transition target generation is invalid")
        if (
            not isinstance(manifest_hash, str)
            or len(manifest_hash) != 64
            or any(character not in "0123456789abcdef" for character in manifest_hash)
        ):
            raise DeploymentLedgerError("deployment transition target manifest is invalid")
        return generation, manifest_hash

    def _require_schema_version(self, connection: Any) -> None:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        row = (
            connection.execute(
                text(
                    "SELECT schema_version, schema_checksum, migration_in_progress "
                    f"FROM {self.qualified_metadata_table} "
                    "WHERE singleton = TRUE"
                )
            )
            .mappings()
            .one_or_none()
        )
        if row is not None and int(row["schema_version"]) > CONTROL_SCHEMA_VERSION:
            raise DeploymentLedgerError("pgviewkit control schema is newer than this package")
        if (
            row is None
            or row["schema_version"] != CONTROL_SCHEMA_VERSION
            or str(row["schema_checksum"]) != self.schema_checksum
            or bool(row["migration_in_progress"])
        ):
            raise DeploymentLedgerError(
                "unsupported or incomplete pgviewkit control schema; "
                "apply the explicit ledger migration"
            )
        try:
            catalog_attested = connection.execute(text(self.catalog_attestation_sql)).scalar_one()
        except Exception:
            raise DeploymentLedgerError(
                "pgviewkit control schema physical catalog attestation failed"
            ) from None
        if catalog_attested is not True:
            raise DeploymentLedgerError(
                "pgviewkit control schema physical catalog does not match v3"
            )

    @staticmethod
    def _backend_identity_from_row(
        row: Any | None,
        *,
        error_type: type[DeploymentLedgerError] = DeploymentLedgerError,
    ) -> BackendPipelineIdentity | None:
        if row is None:
            return None
        backend_id = row["backend_pipeline_id"]
        backend_version = row["backend_pipeline_version"]
        if (backend_id is None) != (backend_version is None):
            raise error_type("deployment ledger has an incomplete backend id/version")
        if backend_id is None:
            return None
        try:
            if not isinstance(backend_version, int) or isinstance(backend_version, bool):
                raise ValueError
            return BackendPipelineIdentity(
                pipeline_id=str(backend_id),
                pipeline_version=backend_version,
            )
        except (TypeError, ValueError):
            raise error_type("deployment ledger has an invalid backend id/version") from None

    @staticmethod
    def _transition_from_row(
        row: Any,
        *,
        source_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        if row["schema_version"] != CONTROL_SCHEMA_VERSION:
            raise DeploymentLedgerError("deployment transition schema version is unsupported")
        try:
            operation_kind = DeploymentOperationKind(str(row["operation_kind"]))
            phase = DeploymentPhase(str(row["phase"]))
            checkpoint = DeploymentCheckpoint(str(row["checkpoint"]))
            owner_epoch = int(row["owner_epoch"])
            state_epoch = int(row["state_epoch"])
            source_generation = (
                None if row["source_generation"] is None else int(row["source_generation"])
            )
            source_manifest_hash = (
                None if row["source_manifest_hash"] is None else str(row["source_manifest_hash"])
            )
            target_generation = int(row["target_generation"])
            target_manifest_hash = str(row["target_manifest_hash"])
            source_ids = tuple(
                sorted(int(item) for item in (row["source_postgres_pipeline_ids"] or ()))
            )
            target_ids = tuple(
                sorted(int(item) for item in (row["target_postgres_pipeline_ids"] or ()))
            )
            operation_id = _validated_operation_id(row["operation_id"])
        except (KeyError, TypeError, ValueError, OverflowError):
            raise DeploymentLedgerError("deployment transition row is invalid") from None
        if phase not in {
            DeploymentPhase.APPLYING,
            DeploymentPhase.RESETTING,
            DeploymentPhase.DECOMMISSIONING,
            DeploymentPhase.POISONED,
        }:
            raise DeploymentLedgerError("deployment transition phase is invalid")
        if owner_epoch < 1 or state_epoch < 1:
            raise DeploymentLedgerError("deployment transition epoch is invalid")
        if len(set(source_ids)) != len(source_ids) or len(set(target_ids)) != len(target_ids):
            raise DeploymentLedgerError("deployment transition connector identity is invalid")
        if any(item < 0 or item >= 1 << 64 for item in source_ids + target_ids):
            raise DeploymentLedgerError("deployment transition connector identity is invalid")
        if (source_generation is None) != (source_manifest_hash is None):
            raise DeploymentLedgerError("deployment transition source identity is incomplete")
        PostgresDeploymentLedger._validate_transition_target(
            target_generation,
            target_manifest_hash,
        )
        persisted_source_backend = PostgresDeploymentLedger._backend_identity_from_row(
            {
                "backend_pipeline_id": row["source_backend_pipeline_id"],
                "backend_pipeline_version": row["source_backend_pipeline_version"],
            }
        )
        persisted_target_backend = PostgresDeploymentLedger._backend_identity_from_row(
            {
                "backend_pipeline_id": row["target_backend_pipeline_id"],
                "backend_pipeline_version": row["target_backend_pipeline_version"],
            }
        )
        if source_generation is not None:
            PostgresDeploymentLedger._validate_transition_target(
                source_generation,
                source_manifest_hash or "",
            )
            if persisted_source_backend is None:
                raise DeploymentLedgerError(
                    "deployment transition source has no trusted backend id/version"
                )
        elif persisted_source_backend is not None:
            raise DeploymentLedgerError(
                "first-deployment transition unexpectedly has a source backend identity"
            )
        if (
            source_backend_identity is not None
            and persisted_source_backend != source_backend_identity
        ):
            raise DeploymentLedgerError("deployment transition source backend identity changed")
        allowed_phases = {
            DeploymentOperationKind.APPLY: {
                DeploymentPhase.APPLYING,
                DeploymentPhase.POISONED,
            },
            DeploymentOperationKind.RESNAPSHOT: {
                DeploymentPhase.RESETTING,
                DeploymentPhase.APPLYING,
                DeploymentPhase.POISONED,
            },
            DeploymentOperationKind.DECOMMISSION: {
                DeploymentPhase.DECOMMISSIONING,
                DeploymentPhase.POISONED,
            },
        }
        if phase not in allowed_phases[operation_kind]:
            raise DeploymentLedgerError("deployment transition kind/phase is inconsistent")
        allowed_checkpoints = {
            DeploymentOperationKind.APPLY: (
                DeploymentCheckpoint.INTENT_RECORDED,
                DeploymentCheckpoint.BACKEND_VERIFIED,
            ),
            DeploymentOperationKind.RESNAPSHOT: (
                DeploymentCheckpoint.INTENT_RECORDED,
                DeploymentCheckpoint.RESET_VERIFIED,
                DeploymentCheckpoint.BACKEND_VERIFIED,
            ),
            DeploymentOperationKind.DECOMMISSION: (
                DeploymentCheckpoint.INTENT_RECORDED,
                DeploymentCheckpoint.RESET_VERIFIED,
                DeploymentCheckpoint.BACKEND_VERIFIED,
            ),
        }
        if checkpoint not in allowed_checkpoints[operation_kind]:
            raise DeploymentLedgerError("deployment transition checkpoint is invalid for kind")
        if checkpoint is DeploymentCheckpoint.BACKEND_VERIFIED:
            if operation_kind is DeploymentOperationKind.DECOMMISSION:
                if persisted_target_backend is not None:
                    raise DeploymentLedgerError(
                        "decommission verification unexpectedly records a target backend"
                    )
            elif persisted_target_backend is None:
                raise DeploymentLedgerError(
                    "backend verification checkpoint has no exact target identity"
                )
        return DeploymentTransition(
            operation_kind=operation_kind,
            phase=phase,
            checkpoint=checkpoint,
            operation_id=operation_id,
            owner_epoch=owner_epoch,
            state_epoch=state_epoch,
            source_generation=source_generation,
            source_manifest_hash=source_manifest_hash,
            source_postgres_pipeline_ids=source_ids,
            target_generation=target_generation,
            target_manifest_hash=target_manifest_hash,
            target_postgres_pipeline_ids=target_ids,
            source_backend_identity=persisted_source_backend,
            target_backend_identity=persisted_target_backend,
        )

    @staticmethod
    def _completion_from_row(row: Any) -> DeploymentCompletionReceipt:
        """Decode one physically attested immutable receipt row."""

        if row["schema_version"] != CONTROL_SCHEMA_VERSION:
            raise DeploymentLedgerError("deployment receipt schema version is unsupported")
        try:
            operation_id = _validated_operation_id(row["operation_id"])
            operation_kind = DeploymentOperationKind(str(row["operation_kind"]))
            terminal_phase = DeploymentPhase(str(row["terminal_phase"]))
            source_generation = (
                None if row["source_generation"] is None else int(row["source_generation"])
            )
            source_hash = (
                None if row["source_manifest_hash"] is None else str(row["source_manifest_hash"])
            )
            target_generation = int(row["target_generation"])
            target_hash = str(row["target_manifest_hash"])
            source_ids = PostgresDeploymentLedger._validate_expected_pipeline_ids(
                tuple(int(item) for item in (row["source_postgres_pipeline_ids"] or ()))
            )
            target_ids = PostgresDeploymentLedger._validate_expected_pipeline_ids(
                tuple(int(item) for item in (row["target_postgres_pipeline_ids"] or ()))
            )
            source_backend = PostgresDeploymentLedger._backend_identity_from_row(
                {
                    "backend_pipeline_id": row["source_backend_pipeline_id"],
                    "backend_pipeline_version": row["source_backend_pipeline_version"],
                }
            )
            target_backend = PostgresDeploymentLedger._backend_identity_from_row(
                {
                    "backend_pipeline_id": row["target_backend_pipeline_id"],
                    "backend_pipeline_version": row["target_backend_pipeline_version"],
                }
            )
            terminal_owner_epoch = int(row["terminal_owner_epoch"])
            terminal_state_epoch = int(row["terminal_state_epoch"])
            completed_at = row["completed_at"]
            if not isinstance(completed_at, datetime):
                raise ValueError
        except (KeyError, TypeError, ValueError, OverflowError):
            raise DeploymentLedgerError("deployment receipt row is invalid") from None
        if (source_generation is None) != (source_hash is None):
            raise DeploymentLedgerError("deployment receipt source identity is incomplete")
        if source_generation is None:
            if source_backend is not None:
                raise DeploymentLedgerError("deployment receipt has an unexpected source backend")
        else:
            PostgresDeploymentLedger._validate_transition_target(
                source_generation,
                source_hash or "",
            )
            if source_backend is None:
                raise DeploymentLedgerError("deployment receipt source backend is absent")
        PostgresDeploymentLedger._validate_transition_target(target_generation, target_hash)
        if terminal_owner_epoch < 1 or terminal_state_epoch < 1:
            raise DeploymentLedgerError("deployment receipt epoch is invalid")

        deployment_result: DeploymentResult | None = None
        deletion_result: DeletionResult | None = None
        if terminal_phase is DeploymentPhase.SERVING:
            if (
                operation_kind
                not in {
                    DeploymentOperationKind.APPLY,
                    DeploymentOperationKind.RESNAPSHOT,
                }
                or target_backend is None
            ):
                raise DeploymentLedgerError("serving receipt intent is inconsistent")
            try:
                deployment_result = DeploymentResult(
                    pipeline_name=str(row["pipeline_name"]),
                    operation_id=operation_id,
                    deployment_identity=str(row["deployment_identity"]),
                    backend_pipeline_id=target_backend.pipeline_id,
                    backend_pipeline_version=target_backend.pipeline_version,
                    replaced=bool(row["result_replaced"]),
                    applied=bool(row["result_applied"]),
                    generation=target_generation,
                    status=PipelineStatus(
                        pipeline_name=str(row["pipeline_name"]),
                        state=PipelineState(str(row["result_status_state"])),
                        program_state=(
                            None
                            if row["result_program_state"] is None
                            else ProgramState(str(row["result_program_state"]))
                        ),
                        desired_state=(
                            None
                            if row["result_desired_state"] is None
                            else PipelineState(str(row["result_desired_state"]))
                        ),
                        error=row["result_error"],
                        raw_state=row["result_raw_state"],
                        observed_at=row["result_observed_at"],
                    ),
                )
            except (TypeError, ValueError):
                raise DeploymentLedgerError("serving receipt result is invalid") from None
            if row["result_existed"] is not None or row["result_storage_cleared"] is not None:
                raise DeploymentLedgerError("serving receipt contains deletion fields")
        elif terminal_phase is DeploymentPhase.DECOMMISSIONED:
            if operation_kind is not DeploymentOperationKind.DECOMMISSION:
                raise DeploymentLedgerError("decommission receipt intent is inconsistent")
            if any(
                row[name] is not None
                for name in (
                    "deployment_identity",
                    "result_replaced",
                    "result_applied",
                    "result_status_state",
                    "result_program_state",
                    "result_desired_state",
                    "result_error",
                    "result_raw_state",
                    "result_observed_at",
                )
            ):
                raise DeploymentLedgerError("decommission receipt contains serving fields")
            if row["result_existed"] is None or row["result_storage_cleared"] is None:
                raise DeploymentLedgerError("decommission receipt result is incomplete")
            deletion_result = DeletionResult(
                pipeline_name=str(row["pipeline_name"]),
                operation_id=operation_id,
                existed=bool(row["result_existed"]),
                storage_cleared=bool(row["result_storage_cleared"]),
            )
        else:
            raise DeploymentLedgerError("deployment receipt terminal phase is invalid")
        return DeploymentCompletionReceipt(
            operation_id=operation_id,
            operation_kind=operation_kind,
            pipeline_name=str(row["pipeline_name"]),
            source_generation=source_generation,
            source_manifest_hash=source_hash,
            source_postgres_pipeline_ids=source_ids,
            source_backend_identity=source_backend,
            target_generation=target_generation,
            target_manifest_hash=target_hash,
            target_postgres_pipeline_ids=target_ids,
            target_backend_identity=target_backend,
            terminal_owner_epoch=terminal_owner_epoch,
            terminal_state_epoch=terminal_state_epoch,
            terminal_phase=terminal_phase,
            completed_at=completed_at,
            deployment_result=deployment_result,
            deletion_result=deletion_result,
        )

    def _inspect_completion_on_connection(
        self,
        connection: Any,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc
        operation_id = _validated_operation_id(operation_id)
        self._require_schema_version(connection)
        row = (
            connection.execute(
                text(
                    f"SELECT {_DEPLOYMENT_RECEIPT_SELECT_COLUMNS} "
                    f"FROM {self.qualified_receipts_table} "
                    "WHERE operation_id = :operation_id"
                ),
                {"operation_id": operation_id},
            )
            .mappings()
            .one_or_none()
        )
        return None if row is None else self._completion_from_row(row)

    def inspect_completion(self, operation_id: str) -> DeploymentCompletionReceipt | None:
        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment receipt inspection failed (details redacted)",
        ) as connection:
            return self._inspect_completion_on_connection(connection, operation_id)

    def inspect_completion_on_connection(
        self,
        connection: Any,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        return self._bound_to_connection(connection)._inspect_completion_on_connection(
            connection,
            operation_id,
        )

    def _insert_completion(
        self,
        connection: Any,
        transition: DeploymentTransition,
        *,
        terminal_state_epoch: int,
        deployment_result: DeploymentResult | None = None,
        deletion_result: DeletionResult | None = None,
    ) -> None:
        """Insert exactly one immutable typed outcome inside its finalizer."""

        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc
        if (
            transition.operation_id is None
            or transition.operation_kind is None
            or transition.owner_epoch is None
            or (
                transition.source_generation is not None
                and transition.source_backend_identity is None
            )
        ):
            raise DeploymentLedgerError("terminal deployment transition is incomplete")
        if (deployment_result is None) == (deletion_result is None):
            raise DeploymentLedgerError("terminal deployment result shape is invalid")
        target_backend = transition.target_backend_identity
        if deployment_result is not None and target_backend is None:
            if (
                deployment_result.backend_pipeline_id is None
                or deployment_result.backend_pipeline_version is None
            ):
                raise DeploymentLedgerError("serving completion backend identity is absent")
            target_backend = BackendPipelineIdentity(
                pipeline_id=deployment_result.backend_pipeline_id,
                pipeline_version=deployment_result.backend_pipeline_version,
            )
        if deployment_result is not None:
            if deployment_result.operation_id != transition.operation_id or target_backend is None:
                raise DeploymentLedgerError("serving completion result is inconsistent")
            terminal_phase = DeploymentPhase.SERVING
        else:
            assert deletion_result is not None
            if deletion_result.operation_id != transition.operation_id:
                raise DeploymentLedgerError("decommission completion result is inconsistent")
            target_backend = None
            terminal_phase = DeploymentPhase.DECOMMISSIONED
        status = None if deployment_result is None else deployment_result.status
        result_pipeline_name = (
            deployment_result.pipeline_name
            if deployment_result is not None
            else cast(DeletionResult, deletion_result).pipeline_name
        )
        connection.execute(
            text(
                f"INSERT INTO {self.qualified_receipts_table} ("
                "operation_id, schema_version, operation_kind, pipeline_name, "
                "source_generation, source_manifest_hash, source_postgres_pipeline_ids, "
                "source_backend_pipeline_id, source_backend_pipeline_version, "
                "target_generation, target_manifest_hash, target_postgres_pipeline_ids, "
                "target_backend_pipeline_id, target_backend_pipeline_version, "
                "terminal_owner_epoch, terminal_state_epoch, terminal_phase, "
                "deployment_identity, result_replaced, result_applied, result_status_state, "
                "result_program_state, result_desired_state, result_error, result_raw_state, "
                "result_observed_at, result_existed, result_storage_cleared) VALUES ("
                ":operation_id, :schema_version, :operation_kind, :pipeline_name, "
                ":source_generation, :source_manifest_hash, :source_ids, "
                ":source_backend_id, :source_backend_version, :target_generation, "
                ":target_manifest_hash, :target_ids, :target_backend_id, "
                ":target_backend_version, :owner_epoch, :state_epoch, :terminal_phase, "
                ":deployment_identity, :result_replaced, :result_applied, :status_state, "
                ":program_state, :desired_state, :result_error, :raw_state, "
                ":observed_at, :result_existed, :result_storage_cleared)"
            ),
            {
                "operation_id": transition.operation_id,
                "schema_version": CONTROL_SCHEMA_VERSION,
                "operation_kind": transition.operation_kind.value,
                "pipeline_name": result_pipeline_name,
                "source_generation": transition.source_generation,
                "source_manifest_hash": transition.source_manifest_hash,
                "source_ids": list(transition.source_postgres_pipeline_ids),
                "source_backend_id": (
                    None
                    if transition.source_backend_identity is None
                    else transition.source_backend_identity.pipeline_id
                ),
                "source_backend_version": (
                    None
                    if transition.source_backend_identity is None
                    else transition.source_backend_identity.pipeline_version
                ),
                "target_generation": transition.target_generation,
                "target_manifest_hash": transition.target_manifest_hash,
                "target_ids": list(transition.target_postgres_pipeline_ids),
                "target_backend_id": (
                    None if target_backend is None else target_backend.pipeline_id
                ),
                "target_backend_version": (
                    None if target_backend is None else target_backend.pipeline_version
                ),
                "owner_epoch": transition.owner_epoch,
                "state_epoch": terminal_state_epoch,
                "terminal_phase": terminal_phase.value,
                "deployment_identity": (
                    None if deployment_result is None else deployment_result.deployment_identity
                ),
                "result_replaced": (
                    None if deployment_result is None else deployment_result.replaced
                ),
                "result_applied": (
                    None if deployment_result is None else deployment_result.applied
                ),
                "status_state": None if status is None else status.state.value,
                "program_state": (
                    None
                    if status is None or status.program_state is None
                    else status.program_state.value
                ),
                "desired_state": (
                    None
                    if status is None or status.desired_state is None
                    else status.desired_state.value
                ),
                "result_error": None if status is None else status.error,
                "raw_state": None if status is None else status.raw_state,
                "observed_at": None if status is None else status.observed_at,
                "result_existed": None if deletion_result is None else deletion_result.existed,
                "result_storage_cleared": (
                    None if deletion_result is None else deletion_result.storage_cleared
                ),
            },
        )

    def _inspect_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Validate and return an active operation from one open transaction."""

        row, ownership_rows, operation_row, revision_row = self._read_deployment_state(
            connection,
            pipeline_name,
        )
        if operation_row is None:
            if row is not None and str(row["admission_state"]) not in {
                DeploymentPhase.SERVING.value,
                DeploymentPhase.DECOMMISSIONED.value,
            }:
                raise ControllerDriftError(
                    "deployment head is non-serving without recovery authority"
                )
            return None

        source_backend_identity = self._backend_identity_from_row(row)
        transition = self._transition_from_row(
            operation_row,
            source_backend_identity=source_backend_identity,
        )
        if not transition.active:
            raise DeploymentLedgerError("deployment transition is not active")

        if transition.source_generation is None:
            if row is not None or ownership_rows or revision_row is not None:
                raise ControllerDriftError(
                    "first-deployment recovery authority has an unexpected source admission"
                )
            return transition

        if (
            row is None
            or row["schema_version"] != CONTROL_SCHEMA_VERSION
            or int(row["generation"]) != transition.source_generation
            or str(row["manifest_hash"]) != transition.source_manifest_hash
            or bool(row["decommissioned"])
            or str(row["admission_state"])
            not in {transition.phase.value, DeploymentPhase.POISONED.value}
            or source_backend_identity != transition.source_backend_identity
            or revision_row is None
            or str(revision_row["manifest_hash"]) != transition.source_manifest_hash
            or self._backend_identity_from_row(revision_row) != source_backend_identity
        ):
            raise ControllerDriftError(
                "deployment recovery authority disagrees with its source admission"
            )
        observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
        revision_ids = tuple(
            sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
        )
        if (
            observed_ids != transition.source_postgres_pipeline_ids
            or revision_ids != transition.source_postgres_pipeline_ids
            or any(
                item["schema_version"] != CONTROL_SCHEMA_VERSION
                or int(item["generation"]) != transition.source_generation
                or str(item["manifest_hash"]) != transition.source_manifest_hash
                for item in ownership_rows
            )
        ):
            raise ControllerDriftError(
                "deployment recovery authority disagrees with PostgreSQL CDC ownership"
            )
        return transition

    def inspect_transition(self, pipeline_name: str) -> DeploymentTransition | None:
        """Return active recovery authority without changing either epoch."""

        with _redacted_ledger_connection(
            self.connectable,
            body_errors=[],
            failure_message="deployment transition inspection failed (details redacted)",
        ) as connection:
            return self._inspect_transition_on_connection(connection, pipeline_name)

    def inspect_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Inspect recovery authority and return the caller's session idle."""

        bound = self._bound_to_connection(connection)
        with bound.connectable.connect() as borrowed:
            return self._inspect_transition_on_connection(borrowed, pipeline_name)

    def begin_transition(
        self,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        *,
        source_generation: int | None = None,
        source_manifest_hash: str | None = None,
        source_postgres_pipeline_ids: tuple[int, ...] = (),
        target_postgres_pipeline_ids: tuple[int, ...] = (),
        operation_kind: DeploymentOperationKind | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentTransition:
        """Create or explicitly take ownership of one exact v3 operation.

        Merely finding an operation is never authority to resume it.  A caller
        taking over a prior operation must present its UUID and both epochs;
        the transaction increments ``owner_epoch`` before returning so a stale
        SDK thread cannot checkpoint or finalize later.
        """

        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        if phase not in {
            DeploymentPhase.APPLYING,
            DeploymentPhase.RESETTING,
            DeploymentPhase.DECOMMISSIONING,
        }:
            raise DeploymentLedgerError("a new deployment transition phase is invalid")
        derived_kind = {
            DeploymentPhase.APPLYING: DeploymentOperationKind.APPLY,
            DeploymentPhase.RESETTING: DeploymentOperationKind.RESNAPSHOT,
            DeploymentPhase.DECOMMISSIONING: DeploymentOperationKind.DECOMMISSION,
        }[phase]
        operation_kind = derived_kind if operation_kind is None else operation_kind
        if (
            (
                phase is DeploymentPhase.RESETTING
                and operation_kind is not DeploymentOperationKind.RESNAPSHOT
            )
            or (
                phase is DeploymentPhase.DECOMMISSIONING
                and operation_kind is not DeploymentOperationKind.DECOMMISSION
            )
            or (
                phase is DeploymentPhase.APPLYING
                and operation_kind
                not in {DeploymentOperationKind.APPLY, DeploymentOperationKind.RESNAPSHOT}
            )
        ):
            raise DeploymentLedgerError("deployment transition kind/phase is invalid")

        takeover_values = (
            resume_operation_id,
            expected_owner_epoch,
            expected_state_epoch,
        )
        if operation_id is not None and resume_operation_id is not None:
            raise DeploymentLedgerError(
                "a first-dispatch operation UUID cannot also be takeover authority"
            )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if any(value is not None for value in takeover_values) and not all(
            value is not None for value in takeover_values
        ):
            raise DeploymentLedgerError(
                "operation takeover requires UUID, owner epoch, and state epoch"
            )
        if resume_operation_id is not None:
            resume_operation_id = _validated_operation_id(resume_operation_id)
            if (
                isinstance(expected_owner_epoch, bool)
                or not isinstance(expected_owner_epoch, int)
                or expected_owner_epoch < 1
                or isinstance(expected_state_epoch, bool)
                or not isinstance(expected_state_epoch, int)
                or expected_state_epoch < 1
            ):
                raise DeploymentLedgerError("operation takeover epoch is invalid")

        target_generation, target_manifest_hash = self._validate_transition_target(
            target_generation,
            target_manifest_hash,
        )
        if (source_generation is None) != (source_manifest_hash is None):
            raise DeploymentLedgerError("deployment transition source identity is incomplete")
        if source_generation is not None:
            source_generation, source_manifest_hash = self._validate_transition_target(
                source_generation,
                source_manifest_hash or "",
            )
        source_ids = self._validate_expected_pipeline_ids(source_postgres_pipeline_ids)
        target_ids = self._validate_expected_pipeline_ids(target_postgres_pipeline_ids)
        locked_source_ids = tuple(sorted(set(source_ids).union(target_ids)))

        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment transition admission failed (details redacted)",
        ) as connection:
            transaction = connection.begin()
            try:
                self._require_schema_version(connection)
                # Source-identity locks are the outermost transactional locks.
                # Acquiring a pipeline's ownership rows first permits two
                # pipelines swapping sources to form a row/advisory-lock cycle.
                for pipeline_id in locked_source_ids:
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
                    )
                row = (
                    connection.execute(
                        text(
                            "SELECT schema_version, generation, manifest_hash, "
                            "backend_pipeline_id, backend_pipeline_version, admission_state, "
                            "state_epoch, decommissioned "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                owned_rows = tuple(
                    connection.execute(
                        text(
                            "SELECT schema_version, pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
                operation_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                completed_operation = None
                if operation_id is not None:
                    completed_operation = (
                        connection.execute(
                            text(
                                "SELECT operation_id "
                                f"FROM {self.qualified_receipts_table} "
                                "WHERE operation_id = :operation_id"
                            ),
                            {"operation_id": operation_id},
                        )
                        .mappings()
                        .one_or_none()
                    )
                revision_row = None
                if row is not None:
                    revision_row = (
                        connection.execute(
                            text(
                                "SELECT manifest_hash, postgres_pipeline_ids, "
                                "backend_pipeline_id, backend_pipeline_version "
                                f"FROM {self.qualified_revisions_table} "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND generation = :generation "
                                "AND backend_pipeline_id = :backend_pipeline_id "
                                "AND backend_pipeline_version = :backend_pipeline_version"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "generation": int(row["generation"]),
                                "backend_pipeline_id": row["backend_pipeline_id"],
                                "backend_pipeline_version": row["backend_pipeline_version"],
                            },
                        )
                        .mappings()
                        .one_or_none()
                    )
            except (ControllerOwnershipError, DeploymentLedgerError):
                transaction.rollback()
                raise
            except Exception:
                transaction.rollback()
                _raise_detached_controller_error(
                    DeploymentLedgerError(
                        "deployment transition state could not be read (details redacted)"
                    )
                )

            if row is not None and row["schema_version"] != CONTROL_SCHEMA_VERSION:
                transaction.rollback()
                raise DeploymentLedgerError("deployment ledger row schema version is unsupported")
            if any(item["schema_version"] != CONTROL_SCHEMA_VERSION for item in owned_rows):
                transaction.rollback()
                raise DeploymentLedgerError("deployment ownership schema version is unsupported")
            if completed_operation is not None:
                transaction.rollback()
                raise DeploymentGenerationConflictError(
                    "deployment operation UUID already has an immutable completion receipt"
                )
            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
            current_ids = tuple(sorted(int(item["pipeline_id"]) for item in owned_rows))
            current_backend_identity = self._backend_identity_from_row(row)
            current_head_epoch = None if row is None else int(row["state_epoch"])
            current_state = None if row is None else DeploymentPhase(str(row["admission_state"]))
            if not set(current_ids).issubset(locked_source_ids):
                transaction.rollback()
                raise ControllerDriftError(
                    "deployment transition omitted the exact current source ownership"
                )
            if row is not None and (
                bool(row["decommissioned"]) or current_state is DeploymentPhase.DECOMMISSIONED
            ):
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"pipeline {pipeline_name!r} was permanently decommissioned"
                )
            if current_generation is None and current_ids:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership exists without a deployment ledger row"
                )
            if current_generation is not None and (
                current_backend_identity is None
                or revision_row is None
                or str(revision_row["manifest_hash"]) != current_hash
                or tuple(
                    sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
                )
                != current_ids
                or self._backend_identity_from_row(revision_row) != current_backend_identity
                or any(
                    int(item["generation"]) != current_generation
                    or str(item["manifest_hash"]) != current_hash
                    for item in owned_rows
                )
            ):
                transaction.rollback()
                raise DeploymentLedgerError(
                    "deployment head, immutable revision, and ownership disagree"
                )
            if source_generation is not None and (
                current_generation != source_generation
                or current_hash != source_manifest_hash
                or current_ids != source_ids
            ):
                transaction.rollback()
                raise ControllerDriftError(
                    "deployment transition does not match its exact source admission"
                )
            if source_generation is None and phase is not DeploymentPhase.APPLYING:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "reset and decommission transitions require an exact source admission"
                )
            if current_generation is not None and target_generation < current_generation:
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"deployment generation {target_generation} is older than applied "
                    f"generation {current_generation} for pipeline {pipeline_name!r}"
                )
            if current_generation == target_generation and current_hash != target_manifest_hash:
                transaction.rollback()
                raise DeploymentGenerationConflictError(
                    f"deployment generation {target_generation} was reused with a different "
                    f"manifest for pipeline {pipeline_name!r}"
                )

            try:
                for pipeline_id in target_ids:
                    owner = (
                        connection.execute(
                            text(
                                "SELECT pipeline_name "
                                f"FROM {self.qualified_ownership_table} "
                                "WHERE pipeline_id = :pipeline_id FOR UPDATE"
                            ),
                            {"pipeline_id": pipeline_id},
                        )
                        .mappings()
                        .one_or_none()
                    )
                    if owner is not None and str(owner["pipeline_name"]) != pipeline_name:
                        raise ControllerOwnershipError(
                            "a PostgreSQL CDC source identity is owned by another pipeline"
                        )
            except ControllerOwnershipError:
                transaction.rollback()
                raise
            except Exception:
                transaction.rollback()
                _raise_detached_controller_error(
                    DeploymentLedgerError(
                        "deployment transition ownership admission failed (details redacted)"
                    )
                )

            if operation_row is None:
                if resume_operation_id is not None:
                    transaction.rollback()
                    raise ControllerDriftError("operation takeover target is absent")
                if current_state not in {None, DeploymentPhase.SERVING}:
                    transaction.rollback()
                    raise ControllerDriftError(
                        "deployment head is not serving and has no recoverable operation"
                    )
                if (
                    phase is DeploymentPhase.APPLYING
                    and current_generation == target_generation
                    and current_hash == target_manifest_hash
                    and current_ids == target_ids
                ):
                    transaction.commit()
                    return DeploymentTransition(
                        operation_kind=(None if operation_id is None else operation_kind),
                        phase=DeploymentPhase.SERVING,
                        checkpoint=None,
                        operation_id=operation_id,
                        owner_epoch=(None if operation_id is None else 1),
                        state_epoch=current_head_epoch,
                        source_generation=current_generation,
                        source_manifest_hash=current_hash,
                        source_postgres_pipeline_ids=current_ids,
                        target_generation=target_generation,
                        target_manifest_hash=target_manifest_hash,
                        target_postgres_pipeline_ids=target_ids,
                        source_backend_identity=current_backend_identity,
                    )
                operation_id = operation_id or _new_operation_id()
                connection.execute(
                    text(
                        f"INSERT INTO {self.qualified_operations_table} "
                        "(pipeline_name, schema_version, operation_id, operation_kind, "
                        "phase, checkpoint, owner_epoch, state_epoch, source_generation, "
                        "source_manifest_hash, source_postgres_pipeline_ids, "
                        "source_backend_pipeline_id, source_backend_pipeline_version, "
                        "target_generation, target_manifest_hash, "
                        "target_postgres_pipeline_ids) VALUES "
                        "(:pipeline_name, :schema_version, :operation_id, :operation_kind, "
                        ":phase, :checkpoint, 1, 1, :source_generation, "
                        ":source_manifest_hash, :source_ids, :source_backend_id, "
                        ":source_backend_version, :target_generation, :target_manifest_hash, "
                        ":target_ids)"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "schema_version": CONTROL_SCHEMA_VERSION,
                        "operation_id": operation_id,
                        "operation_kind": operation_kind.value,
                        "phase": phase.value,
                        "checkpoint": DeploymentCheckpoint.INTENT_RECORDED.value,
                        "source_generation": current_generation,
                        "source_manifest_hash": current_hash,
                        "source_ids": list(current_ids),
                        "source_backend_id": (
                            None
                            if current_backend_identity is None
                            else current_backend_identity.pipeline_id
                        ),
                        "source_backend_version": (
                            None
                            if current_backend_identity is None
                            else current_backend_identity.pipeline_version
                        ),
                        "target_generation": target_generation,
                        "target_manifest_hash": target_manifest_hash,
                        "target_ids": list(target_ids),
                    },
                )
                if row is not None:
                    updated_head = connection.execute(
                        text(
                            f"UPDATE {self.qualified_table} "
                            "SET admission_state = :phase, state_epoch = state_epoch + 1 "
                            "WHERE pipeline_name = :pipeline_name "
                            "AND admission_state = 'serving' AND state_epoch = :state_epoch"
                        ),
                        {
                            "phase": phase.value,
                            "pipeline_name": pipeline_name,
                            "state_epoch": current_head_epoch,
                        },
                    )
                    if updated_head.rowcount != 1:
                        transaction.rollback()
                        raise ControllerDriftError("deployment head admission CAS was lost")
                transition = DeploymentTransition(
                    operation_kind=operation_kind,
                    phase=phase,
                    checkpoint=DeploymentCheckpoint.INTENT_RECORDED,
                    operation_id=operation_id,
                    owner_epoch=1,
                    state_epoch=1,
                    source_generation=current_generation,
                    source_manifest_hash=current_hash,
                    source_postgres_pipeline_ids=current_ids,
                    target_generation=target_generation,
                    target_manifest_hash=target_manifest_hash,
                    target_postgres_pipeline_ids=target_ids,
                    source_backend_identity=current_backend_identity,
                )
            else:
                transition = self._transition_from_row(
                    operation_row,
                    source_backend_identity=current_backend_identity,
                )
                if resume_operation_id is None:
                    transaction.rollback()
                    raise ControllerDriftError(
                        "an existing deployment operation requires explicit takeover authority"
                    )
                if (
                    transition.operation_id != resume_operation_id
                    or transition.owner_epoch != expected_owner_epoch
                    or transition.state_epoch != expected_state_epoch
                    or transition.operation_kind is not operation_kind
                    or transition.source_generation != current_generation
                    or transition.source_manifest_hash != current_hash
                    or transition.source_postgres_pipeline_ids != current_ids
                    or transition.target_generation != target_generation
                    or transition.target_manifest_hash != target_manifest_hash
                    or transition.target_postgres_pipeline_ids != target_ids
                ):
                    transaction.rollback()
                    raise ControllerDriftError(
                        "operation takeover authority or immutable target does not match"
                    )
                if transition.phase is DeploymentPhase.POISONED:
                    transaction.rollback()
                    raise ControllerDriftError(
                        "deployment transition is poisoned and requires operator reconciliation"
                    )
                phase_change = transition.phase is not phase
                if phase_change and not (
                    transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                    and transition.phase is DeploymentPhase.RESETTING
                    and transition.checkpoint is DeploymentCheckpoint.RESET_VERIFIED
                    and phase is DeploymentPhase.APPLYING
                ):
                    transaction.rollback()
                    raise ControllerDriftError("deployment transition phase change is invalid")
                if current_state not in {
                    transition.phase,
                    DeploymentPhase.POISONED,
                }:
                    transaction.rollback()
                    raise ControllerDriftError("deployment head does not match its operation")
                updated_operation = connection.execute(
                    text(
                        f"UPDATE {self.qualified_operations_table} "
                        "SET phase = :phase, owner_epoch = owner_epoch + 1, "
                        "state_epoch = state_epoch + 1, updated_at = CURRENT_TIMESTAMP "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND operation_id = :operation_id "
                        "AND owner_epoch = :owner_epoch AND state_epoch = :state_epoch"
                    ),
                    {
                        "phase": phase.value,
                        "pipeline_name": pipeline_name,
                        "operation_id": resume_operation_id,
                        "owner_epoch": expected_owner_epoch,
                        "state_epoch": expected_state_epoch,
                    },
                )
                if updated_operation.rowcount != 1:
                    transaction.rollback()
                    raise ControllerDriftError("operation takeover CAS was lost")
                if phase_change:
                    assert current_head_epoch is not None
                    updated_head = connection.execute(
                        text(
                            f"UPDATE {self.qualified_table} "
                            "SET admission_state = :phase, state_epoch = state_epoch + 1 "
                            "WHERE pipeline_name = :pipeline_name "
                            "AND admission_state = 'poisoned' AND state_epoch = :state_epoch"
                        ),
                        {
                            "phase": phase.value,
                            "pipeline_name": pipeline_name,
                            "state_epoch": current_head_epoch,
                        },
                    )
                    if updated_head.rowcount != 1:
                        transaction.rollback()
                        raise ControllerDriftError("deployment head takeover CAS was lost")
                updated_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one()
                )
                transition = self._transition_from_row(
                    updated_row,
                    source_backend_identity=current_backend_identity,
                )
            transaction.commit()
            return transition

    def _mutate_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        checkpoint: DeploymentCheckpoint | None = None,
        target_backend_identity: BackendPipelineIdentity | None = None,
        poison: bool = False,
    ) -> DeploymentTransition:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        operation_id = _validated_operation_id(operation_id)
        if (
            isinstance(expected_owner_epoch, bool)
            or not isinstance(expected_owner_epoch, int)
            or expected_owner_epoch < 1
            or isinstance(expected_state_epoch, bool)
            or not isinstance(expected_state_epoch, int)
            or expected_state_epoch < 1
        ):
            raise DeploymentLedgerError("deployment transition CAS epoch is invalid")
        if poison and (checkpoint is not None or target_backend_identity is not None):
            raise DeploymentLedgerError("poison transition cannot also record a checkpoint")

        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment transition update failed (details redacted)",
        ) as connection:
            transaction = connection.begin()
            try:
                self._require_schema_version(connection)
                operation_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                ledger_row = (
                    connection.execute(
                        text(
                            "SELECT backend_pipeline_id, backend_pipeline_version, "
                            "admission_state, state_epoch "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                if operation_row is None:
                    raise ControllerDriftError("durable deployment transition is absent")
                transition = self._transition_from_row(
                    operation_row,
                    source_backend_identity=self._backend_identity_from_row(ledger_row),
                )
                if (
                    transition.operation_id != operation_id
                    or transition.owner_epoch != expected_owner_epoch
                    or transition.state_epoch != expected_state_epoch
                ):
                    raise ControllerDriftError("deployment transition authority was superseded")
                if transition.phase is DeploymentPhase.POISONED and not poison:
                    raise ControllerDriftError(
                        "deployment transition is poisoned and cannot advance"
                    )

                if poison:
                    if transition.phase is not DeploymentPhase.POISONED:
                        updated = connection.execute(
                            text(
                                f"UPDATE {self.qualified_operations_table} "
                                "SET phase = 'poisoned', state_epoch = state_epoch + 1, "
                                "updated_at = CURRENT_TIMESTAMP "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "operation_id": operation_id,
                                "owner_epoch": expected_owner_epoch,
                                "state_epoch": expected_state_epoch,
                            },
                        )
                        if updated.rowcount != 1:
                            raise ControllerDriftError("deployment transition poison CAS was lost")
                        if (
                            ledger_row is not None
                            and str(ledger_row["admission_state"]) != DeploymentPhase.POISONED.value
                        ):
                            head_updated = connection.execute(
                                text(
                                    f"UPDATE {self.qualified_table} "
                                    "SET admission_state = 'poisoned', "
                                    "state_epoch = state_epoch + 1 "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND state_epoch = :state_epoch"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "state_epoch": int(ledger_row["state_epoch"]),
                                },
                            )
                            if head_updated.rowcount != 1:
                                raise ControllerDriftError("deployment head poison CAS was lost")
                else:
                    if checkpoint is None:
                        raise DeploymentLedgerError("deployment transition checkpoint is absent")
                    sequences = {
                        DeploymentOperationKind.APPLY: (
                            DeploymentCheckpoint.INTENT_RECORDED,
                            DeploymentCheckpoint.BACKEND_VERIFIED,
                        ),
                        DeploymentOperationKind.RESNAPSHOT: (
                            DeploymentCheckpoint.INTENT_RECORDED,
                            DeploymentCheckpoint.RESET_VERIFIED,
                            DeploymentCheckpoint.BACKEND_VERIFIED,
                        ),
                        DeploymentOperationKind.DECOMMISSION: (
                            DeploymentCheckpoint.INTENT_RECORDED,
                            DeploymentCheckpoint.RESET_VERIFIED,
                            DeploymentCheckpoint.BACKEND_VERIFIED,
                        ),
                    }
                    assert transition.operation_kind is not None
                    sequence = sequences[transition.operation_kind]
                    assert transition.checkpoint is not None
                    try:
                        current_index = sequence.index(transition.checkpoint)
                        target_index = sequence.index(checkpoint)
                    except ValueError:
                        raise ControllerDriftError(
                            "deployment transition checkpoint is invalid for operation kind"
                        ) from None
                    if target_index < current_index or target_index > current_index + 1:
                        raise ControllerDriftError(
                            "deployment transition checkpoint is not monotonic"
                        )
                    if checkpoint is DeploymentCheckpoint.RESET_VERIFIED and (
                        transition.operation_kind
                        not in {
                            DeploymentOperationKind.RESNAPSHOT,
                            DeploymentOperationKind.DECOMMISSION,
                        }
                        or transition.phase
                        not in {
                            DeploymentPhase.RESETTING,
                            DeploymentPhase.DECOMMISSIONING,
                        }
                        or target_backend_identity is not None
                    ):
                        raise ControllerDriftError(
                            "reset verification is invalid for this transition"
                        )
                    if checkpoint is DeploymentCheckpoint.BACKEND_VERIFIED:
                        if transition.operation_kind in {
                            DeploymentOperationKind.APPLY,
                            DeploymentOperationKind.RESNAPSHOT,
                        }:
                            if (
                                transition.phase is not DeploymentPhase.APPLYING
                                or target_backend_identity is None
                            ):
                                raise ControllerDriftError(
                                    "apply backend verification lacks an exact target"
                                )
                        elif (
                            transition.phase is not DeploymentPhase.DECOMMISSIONING
                            or target_backend_identity is not None
                        ):
                            raise ControllerDriftError(
                                "decommission backend verification is invalid"
                            )
                    elif target_backend_identity is not None:
                        raise ControllerDriftError(
                            "target backend identity is only valid at backend verification"
                        )

                    if target_index == current_index:
                        if transition.target_backend_identity != target_backend_identity:
                            raise ControllerDriftError(
                                "idempotent checkpoint target identity changed"
                            )
                    else:
                        updated = connection.execute(
                            text(
                                f"UPDATE {self.qualified_operations_table} "
                                "SET checkpoint = :checkpoint, "
                                "target_backend_pipeline_id = :target_backend_id, "
                                "target_backend_pipeline_version = :target_backend_version, "
                                "state_epoch = state_epoch + 1, "
                                "updated_at = CURRENT_TIMESTAMP "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch "
                                "AND checkpoint = :prior_checkpoint"
                            ),
                            {
                                "checkpoint": checkpoint.value,
                                "target_backend_id": (
                                    None
                                    if target_backend_identity is None
                                    else target_backend_identity.pipeline_id
                                ),
                                "target_backend_version": (
                                    None
                                    if target_backend_identity is None
                                    else target_backend_identity.pipeline_version
                                ),
                                "pipeline_name": pipeline_name,
                                "operation_id": operation_id,
                                "owner_epoch": expected_owner_epoch,
                                "state_epoch": expected_state_epoch,
                                "prior_checkpoint": transition.checkpoint.value,
                            },
                        )
                        if updated.rowcount != 1:
                            raise ControllerDriftError(
                                "deployment transition checkpoint CAS was lost"
                            )
                        # Reset completion permanently revokes the old serving
                        # admission.  Only an explicit, epoch-fenced resnapshot
                        # apply may later return the head to SERVING.
                        if (
                            transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                            and checkpoint is DeploymentCheckpoint.RESET_VERIFIED
                        ):
                            if ledger_row is None:
                                raise DeploymentLedgerError(
                                    "resnapshot operation has no deployment head"
                                )
                            head_updated = connection.execute(
                                text(
                                    f"UPDATE {self.qualified_table} "
                                    "SET admission_state = 'poisoned', "
                                    "state_epoch = state_epoch + 1 "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND admission_state = 'resetting' "
                                    "AND state_epoch = :state_epoch"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "state_epoch": int(ledger_row["state_epoch"]),
                                },
                            )
                            if head_updated.rowcount != 1:
                                raise ControllerDriftError(
                                    "reset completion could not poison deployment head"
                                )

                updated_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one()
                )
                result = self._transition_from_row(updated_row)
                transaction.commit()
                return result
            except BaseException:
                transaction.rollback()
                raise

    def advance_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        target_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        return self._mutate_transition(
            pipeline_name,
            operation_id,
            expected_owner_epoch=expected_owner_epoch,
            expected_state_epoch=expected_state_epoch,
            checkpoint=checkpoint,
            target_backend_identity=target_backend_identity,
        )

    def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        return self._mutate_transition(
            pipeline_name,
            operation_id,
            expected_owner_epoch=expected_owner_epoch,
            expected_state_epoch=expected_state_epoch,
            poison=True,
        )

    @contextmanager
    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> Iterator[DeploymentAdmission]:
        """Fence one exact apply and atomically publish its immutable revision."""

        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        generation, manifest_hash = self._validate_transition_target(
            generation,
            manifest_hash,
        )
        target_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment ledger admission failed (details redacted)",
        ) as connection:
            transaction = connection.begin()
            try:
                self._require_schema_version(connection)
                # Observe without row locks, then acquire every source lock in
                # one global order before touching any control-plane row lock.
                # A changed second observation fails closed below; acquiring a
                # newly discovered lock after FOR UPDATE would recreate the
                # cross-pipeline swap deadlock this protocol prevents.
                prelock_rows = tuple(
                    connection.execute(
                        text(
                            "SELECT pipeline_id "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
                prelock_ids = self._validate_expected_pipeline_ids(
                    tuple(int(item["pipeline_id"]) for item in prelock_rows)
                )
                locked_source_ids = tuple(sorted(set(prelock_ids).union(target_ids)))
                for pipeline_id in locked_source_ids:
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
                    )
                row = (
                    connection.execute(
                        text(
                            "SELECT schema_version, generation, manifest_hash, "
                            "backend_pipeline_id, backend_pipeline_version, "
                            "admission_state, state_epoch, decommissioned "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                owned_rows = tuple(
                    connection.execute(
                        text(
                            "SELECT schema_version, pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
                operation_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
            except Exception:
                transaction.rollback()
                _raise_detached_controller_error(
                    DeploymentLedgerError("deployment ledger read failed (details redacted)")
                )

            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
            current_ids = tuple(sorted(int(item["pipeline_id"]) for item in owned_rows))
            current_backend_identity = self._backend_identity_from_row(row)
            current_head_epoch = None if row is None else int(row["state_epoch"])
            current_state = None if row is None else DeploymentPhase(str(row["admission_state"]))
            current_decommissioned = False if row is None else bool(row["decommissioned"])
            if current_ids != prelock_ids:
                transaction.rollback()
                raise ControllerDriftError(
                    "PostgreSQL CDC ownership changed while source locks were acquired"
                )
            if row is not None and row["schema_version"] != CONTROL_SCHEMA_VERSION:
                transaction.rollback()
                raise DeploymentLedgerError("deployment ledger row schema version is unsupported")
            if any(item["schema_version"] != CONTROL_SCHEMA_VERSION for item in owned_rows):
                transaction.rollback()
                raise DeploymentLedgerError("deployment ownership schema version is unsupported")
            if current_generation is None and current_ids:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership exists without a deployment ledger row"
                )
            if current_generation is not None and (
                current_backend_identity is None
                or any(
                    int(item["generation"]) != current_generation
                    or str(item["manifest_hash"]) != current_hash
                    for item in owned_rows
                )
            ):
                transaction.rollback()
                raise DeploymentLedgerError("deployment head and ownership disagree")
            if current_decommissioned or current_state is DeploymentPhase.DECOMMISSIONED:
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"pipeline {pipeline_name!r} was permanently decommissioned"
                )
            if current_generation is not None and generation < current_generation:
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"deployment generation {generation} is older than applied "
                    f"generation {current_generation} for pipeline {pipeline_name!r}"
                )
            if current_generation == generation and current_hash != manifest_hash:
                transaction.rollback()
                raise DeploymentGenerationConflictError(
                    f"deployment generation {generation} was reused with a different "
                    f"manifest for pipeline {pipeline_name!r}"
                )

            try:
                for pipeline_id in target_ids:
                    owner = (
                        connection.execute(
                            text(
                                "SELECT pipeline_name "
                                f"FROM {self.qualified_ownership_table} "
                                "WHERE pipeline_id = :pipeline_id FOR UPDATE"
                            ),
                            {"pipeline_id": pipeline_id},
                        )
                        .mappings()
                        .one_or_none()
                    )
                    if owner is not None and str(owner["pipeline_name"]) != pipeline_name:
                        raise ControllerOwnershipError(
                            "a PostgreSQL CDC source identity is owned by another pipeline"
                        )
            except ControllerOwnershipError:
                transaction.rollback()
                raise
            except Exception:
                transaction.rollback()
                _raise_detached_controller_error(
                    DeploymentLedgerError(
                        "PostgreSQL CDC ownership admission failed (details redacted)"
                    )
                )

            transition = (
                None
                if operation_row is None
                else self._transition_from_row(
                    operation_row,
                    source_backend_identity=current_backend_identity,
                )
            )
            idempotent = (
                current_generation == generation
                and current_hash == manifest_hash
                and current_ids == target_ids
                and current_state is DeploymentPhase.SERVING
                and transition is None
            )
            if idempotent:
                admission = DeploymentAdmission(
                    apply_required=False,
                    current_generation=current_generation,
                    current_manifest_hash=current_hash,
                    current_postgres_pipeline_ids=current_ids,
                    current_decommissioned=False,
                    current_backend_identity=current_backend_identity,
                )
            else:
                if (
                    transition is None
                    or transition.phase is not DeploymentPhase.APPLYING
                    or transition.operation_kind
                    not in {
                        DeploymentOperationKind.APPLY,
                        DeploymentOperationKind.RESNAPSHOT,
                    }
                    or transition.target_generation != generation
                    or transition.target_manifest_hash != manifest_hash
                    or transition.target_postgres_pipeline_ids != target_ids
                    or transition.source_generation != current_generation
                    or transition.source_manifest_hash != current_hash
                    or transition.source_postgres_pipeline_ids != current_ids
                    or transition.owner_epoch is None
                    or transition.state_epoch is None
                    or current_state not in {None, DeploymentPhase.APPLYING}
                ):
                    transaction.rollback()
                    raise ControllerDriftError(
                        "deployment apply has no exact epoch-fenced transition intent"
                    )
                expected_checkpoint = (
                    DeploymentCheckpoint.RESET_VERIFIED
                    if transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                    else DeploymentCheckpoint.INTENT_RECORDED
                )
                if transition.checkpoint is not expected_checkpoint:
                    transaction.rollback()
                    raise ControllerDriftError(
                        "deployment apply transition is not at its required checkpoint"
                    )
                admission = DeploymentAdmission(
                    apply_required=True,
                    current_generation=current_generation,
                    current_manifest_hash=current_hash,
                    current_postgres_pipeline_ids=current_ids,
                    current_decommissioned=False,
                    current_backend_identity=current_backend_identity,
                    operation_id=transition.operation_id,
                    operation_kind=transition.operation_kind,
                    owner_epoch=transition.owner_epoch,
                    state_epoch=transition.state_epoch,
                )

            try:
                yield admission
            except BaseException as exc:
                body_errors.append(exc)
                if (
                    admission._poison_on_abort
                    and admission.operation_id is not None
                    and admission.owner_epoch is not None
                    and admission.state_epoch is not None
                ):
                    poisoned = connection.execute(
                        text(
                            f"UPDATE {self.qualified_operations_table} "
                            "SET phase = 'poisoned', state_epoch = state_epoch + 1, "
                            "updated_at = CURRENT_TIMESTAMP "
                            "WHERE pipeline_name = :pipeline_name "
                            "AND operation_id = :operation_id "
                            "AND owner_epoch = :owner_epoch "
                            "AND state_epoch = :state_epoch"
                        ),
                        {
                            "pipeline_name": pipeline_name,
                            "operation_id": admission.operation_id,
                            "owner_epoch": admission.owner_epoch,
                            "state_epoch": admission.state_epoch,
                        },
                    )
                    if poisoned.rowcount != 1:
                        transaction.rollback()
                        raise ControllerDriftError("deployment abort poison CAS was lost") from exc
                    if row is not None:
                        assert current_head_epoch is not None
                        head_poisoned = connection.execute(
                            text(
                                f"UPDATE {self.qualified_table} "
                                "SET admission_state = 'poisoned', "
                                "state_epoch = state_epoch + 1 "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND state_epoch = :state_epoch"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "state_epoch": current_head_epoch,
                            },
                        )
                        if head_poisoned.rowcount != 1:
                            transaction.rollback()
                            raise ControllerDriftError(
                                "deployment abort head poison CAS was lost"
                            ) from exc
                    transaction.commit()
                else:
                    transaction.rollback()
                raise
            else:
                try:
                    if admission.apply_required:
                        target_backend_identity = admission.target_backend_identity
                        if target_backend_identity is None:
                            raise DeploymentLedgerError(
                                "backend id/version was not recorded before ledger commit"
                            )
                        assert admission.operation_id is not None
                        assert admission.owner_epoch is not None
                        assert admission.state_epoch is not None
                        verified = connection.execute(
                            text(
                                f"UPDATE {self.qualified_operations_table} "
                                "SET checkpoint = 'backend_verified', "
                                "target_backend_pipeline_id = :backend_pipeline_id, "
                                "target_backend_pipeline_version = :backend_pipeline_version, "
                                "state_epoch = state_epoch + 1, "
                                "updated_at = CURRENT_TIMESTAMP "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch "
                                "AND phase = 'applying' AND checkpoint = :checkpoint"
                            ),
                            {
                                "backend_pipeline_id": target_backend_identity.pipeline_id,
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                                "pipeline_name": pipeline_name,
                                "operation_id": admission.operation_id,
                                "owner_epoch": admission.owner_epoch,
                                "state_epoch": admission.state_epoch,
                                "checkpoint": (
                                    DeploymentCheckpoint.RESET_VERIFIED.value
                                    if admission.operation_kind
                                    is DeploymentOperationKind.RESNAPSHOT
                                    else DeploymentCheckpoint.INTENT_RECORDED.value
                                ),
                            },
                        )
                        if verified.rowcount != 1:
                            raise ControllerDriftError(
                                "backend verification checkpoint CAS was lost"
                            )
                        connection.execute(
                            text(
                                f"INSERT INTO {self.qualified_revisions_table} "
                                "(pipeline_name, generation, manifest_hash, "
                                "postgres_pipeline_ids, backend_pipeline_id, "
                                "backend_pipeline_version) VALUES "
                                "(:pipeline_name, :generation, :manifest_hash, :pipeline_ids, "
                                ":backend_pipeline_id, :backend_pipeline_version) "
                                "ON CONFLICT DO NOTHING"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "manifest_hash": manifest_hash,
                                "pipeline_ids": list(target_ids),
                                "backend_pipeline_id": target_backend_identity.pipeline_id,
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                            },
                        )
                        revision = (
                            connection.execute(
                                text(
                                    "SELECT manifest_hash, postgres_pipeline_ids "
                                    f"FROM {self.qualified_revisions_table} "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND generation = :generation "
                                    "AND backend_pipeline_id = :backend_pipeline_id "
                                    "AND backend_pipeline_version = :backend_pipeline_version"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "generation": generation,
                                    "backend_pipeline_id": target_backend_identity.pipeline_id,
                                    "backend_pipeline_version": (
                                        target_backend_identity.pipeline_version
                                    ),
                                },
                            )
                            .mappings()
                            .one_or_none()
                        )
                        if (
                            revision is None
                            or str(revision["manifest_hash"]) != manifest_hash
                            or tuple(
                                sorted(
                                    int(item) for item in (revision["postgres_pipeline_ids"] or ())
                                )
                            )
                            != target_ids
                        ):
                            raise ControllerDriftError(
                                "immutable deployment revision conflicts with target"
                            )
                        if row is None:
                            connection.execute(
                                text(
                                    f"INSERT INTO {self.qualified_table} "
                                    "(pipeline_name, schema_version, generation, manifest_hash, "
                                    "backend_pipeline_id, backend_pipeline_version, "
                                    "admission_state, state_epoch, decommissioned) VALUES "
                                    "(:pipeline_name, :schema_version, :generation, "
                                    ":manifest_hash, :backend_pipeline_id, "
                                    ":backend_pipeline_version, 'serving', 1, FALSE)"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "schema_version": CONTROL_SCHEMA_VERSION,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                    "backend_pipeline_id": target_backend_identity.pipeline_id,
                                    "backend_pipeline_version": (
                                        target_backend_identity.pipeline_version
                                    ),
                                },
                            )
                        else:
                            assert current_head_epoch is not None
                            updated_head = connection.execute(
                                text(
                                    f"UPDATE {self.qualified_table} SET "
                                    "generation = :generation, manifest_hash = :manifest_hash, "
                                    "backend_pipeline_id = :backend_pipeline_id, "
                                    "backend_pipeline_version = :backend_pipeline_version, "
                                    "admission_state = 'serving', "
                                    "state_epoch = state_epoch + 1, decommissioned = FALSE, "
                                    "applied_at = CURRENT_TIMESTAMP "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND admission_state = 'applying' "
                                    "AND state_epoch = :state_epoch"
                                ),
                                {
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                    "backend_pipeline_id": target_backend_identity.pipeline_id,
                                    "backend_pipeline_version": (
                                        target_backend_identity.pipeline_version
                                    ),
                                    "pipeline_name": pipeline_name,
                                    "state_epoch": current_head_epoch,
                                },
                            )
                            if updated_head.rowcount != 1:
                                raise ControllerDriftError(
                                    "deployment head finalization CAS was lost"
                                )
                        for pipeline_id in target_ids:
                            connection.execute(
                                text(
                                    f"INSERT INTO {self.qualified_ownership_table} "
                                    "(pipeline_id, schema_version, pipeline_name, generation, "
                                    "manifest_hash, claimed_at) VALUES "
                                    "(:pipeline_id, :schema_version, :pipeline_name, "
                                    ":generation, :manifest_hash, CURRENT_TIMESTAMP) "
                                    "ON CONFLICT (pipeline_id) DO UPDATE SET "
                                    "pipeline_name = EXCLUDED.pipeline_name, "
                                    "generation = EXCLUDED.generation, "
                                    "manifest_hash = EXCLUDED.manifest_hash, "
                                    "claimed_at = EXCLUDED.claimed_at"
                                ),
                                {
                                    "pipeline_id": pipeline_id,
                                    "schema_version": CONTROL_SCHEMA_VERSION,
                                    "pipeline_name": pipeline_name,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                },
                            )
                        for pipeline_id in set(current_ids).difference(target_ids):
                            connection.execute(
                                text(
                                    f"DELETE FROM {self.qualified_ownership_table} "
                                    "WHERE pipeline_id = :pipeline_id "
                                    "AND pipeline_name = :pipeline_name"
                                ),
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                },
                            )
                        terminal_result = admission.terminal_result
                        if terminal_result is None:
                            raise DeploymentLedgerError(
                                "deployment result was not recorded before ledger commit"
                            )
                        assert transition is not None
                        self._insert_completion(
                            connection,
                            transition,
                            terminal_state_epoch=admission.state_epoch + 1,
                            deployment_result=terminal_result,
                        )
                        deleted_operation = connection.execute(
                            text(
                                f"DELETE FROM {self.qualified_operations_table} "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch "
                                "AND checkpoint = 'backend_verified'"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "operation_id": admission.operation_id,
                                "owner_epoch": admission.owner_epoch,
                                "state_epoch": admission.state_epoch + 1,
                            },
                        )
                        if deleted_operation.rowcount != 1:
                            raise ControllerDriftError(
                                "deployment operation finalization CAS was lost"
                            )
                    else:
                        terminal_result = admission.terminal_result
                        idempotent_transition = admission.idempotent_transition
                        if (terminal_result is None) != (idempotent_transition is None):
                            raise DeploymentLedgerError(
                                "idempotent deployment completion is incomplete"
                            )
                        if terminal_result is not None:
                            assert idempotent_transition is not None
                            assert current_head_epoch is not None
                            self._insert_completion(
                                connection,
                                idempotent_transition,
                                terminal_state_epoch=current_head_epoch,
                                deployment_result=terminal_result,
                            )
                    transaction.commit()
                except BaseException:
                    transaction.rollback()
                    raise

    @staticmethod
    def _validate_expected_pipeline_ids(
        postgres_pipeline_ids: tuple[int, ...],
    ) -> tuple[int, ...]:
        expected_ids = tuple(sorted(postgres_pipeline_ids))
        if len(set(expected_ids)) != len(expected_ids) or any(
            item < 0 or item >= 1 << 64 for item in expected_ids
        ):
            raise DeploymentLedgerError("PostgreSQL CDC ownership identities are invalid")
        return expected_ids

    def _read_deployment_state(
        self,
        connection: Any,
        pipeline_name: str,
    ) -> tuple[Any | None, tuple[Any, ...], Any | None, Any | None]:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        try:
            self._require_schema_version(connection)
            row = (
                connection.execute(
                    text(
                        "SELECT schema_version, generation, manifest_hash, backend_pipeline_id, "
                        "backend_pipeline_version, admission_state, state_epoch, decommissioned "
                        f"FROM {self.qualified_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                .mappings()
                .one_or_none()
            )
            ownership_rows = tuple(
                connection.execute(
                    text(
                        "SELECT schema_version, pipeline_id, generation, manifest_hash "
                        f"FROM {self.qualified_ownership_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                .mappings()
                .all()
            )
            operation_row = (
                connection.execute(
                    text(
                        f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                        f"FROM {self.qualified_operations_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                .mappings()
                .one_or_none()
            )
            revision_row = None
            if row is not None and row["backend_pipeline_id"] is not None:
                revision_row = (
                    connection.execute(
                        text(
                            "SELECT manifest_hash, postgres_pipeline_ids, "
                            "backend_pipeline_id, backend_pipeline_version "
                            f"FROM {self.qualified_revisions_table} "
                            "WHERE pipeline_name = :pipeline_name "
                            "AND generation = :generation "
                            "AND backend_pipeline_id = :backend_pipeline_id "
                            "AND backend_pipeline_version = :backend_pipeline_version"
                        ),
                        {
                            "pipeline_name": pipeline_name,
                            "generation": int(row["generation"]),
                            "backend_pipeline_id": row["backend_pipeline_id"],
                            "backend_pipeline_version": row["backend_pipeline_version"],
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
        except Exception:
            _raise_detached_controller_error(
                DeploymentLedgerError("deployment ledger verification failed (details redacted)")
            )
        return row, ownership_rows, operation_row, revision_row

    def _verify_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify an exact admission inside one already-open read transaction."""

        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        row, ownership_rows, operation_row, revision_row = self._read_deployment_state(
            connection,
            pipeline_name,
        )
        if row is not None and (
            bool(row["decommissioned"])
            or str(row["admission_state"]) == DeploymentPhase.DECOMMISSIONED.value
        ):
            if int(row["generation"]) == generation and str(row["manifest_hash"]) == manifest_hash:
                raise ControllerDriftError("deployment ledger entry is decommissioned")
            raise StaleDeploymentGenerationError(
                f"pipeline {pipeline_name!r} was permanently decommissioned"
            )
        if (
            row is None
            or row["schema_version"] != CONTROL_SCHEMA_VERSION
            or int(row["generation"]) != generation
            or str(row["manifest_hash"]) != manifest_hash
            or row["backend_pipeline_id"] is None
            or row["backend_pipeline_version"] is None
            or str(row["admission_state"]) != DeploymentPhase.SERVING.value
            or operation_row is not None
            or revision_row is None
            or str(revision_row["manifest_hash"]) != manifest_hash
            or str(revision_row["backend_pipeline_id"]) != str(row["backend_pipeline_id"])
            or int(revision_row["backend_pipeline_version"]) != int(row["backend_pipeline_version"])
        ):
            raise ControllerDriftError("deployment ledger does not admit the exact manifest")
        if any(item["schema_version"] != CONTROL_SCHEMA_VERSION for item in ownership_rows):
            raise ControllerDriftError("deployment ownership schema version is unsupported")
        observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
        revision_ids = tuple(
            sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
        )
        if (
            observed_ids != expected_ids
            or revision_ids != expected_ids
            or any(
                int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
                for item in ownership_rows
            )
        ):
            raise ControllerDriftError("PostgreSQL CDC ownership does not admit the exact manifest")
        try:
            return BackendPipelineIdentity(
                pipeline_id=str(row["backend_pipeline_id"]),
                pipeline_version=int(row["backend_pipeline_version"]),
            )
        except (TypeError, ValueError, OverflowError):
            raise ControllerDriftError("deployment ledger backend id/version is invalid") from None

    def verify_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify an exact admission and return the caller's session idle."""

        bound = self._bound_to_connection(connection)
        with bound.connectable.connect() as borrowed:
            return self._verify_on_connection(
                borrowed,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            )

    def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Read an exact ledger/ownership tuple under a caller-held shared lease."""

        try:
            with self.connectable.connect() as connection:
                return self.verify_on_connection(
                    connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                )
        except (ControllerDriftError, DeploymentLedgerError):
            raise
        except Exception:
            _raise_detached_controller_error(
                DeploymentLedgerError("deployment ledger verification failed (details redacted)")
            )

    def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        """Recognize either an exact active admission or its exact tombstone."""

        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        try:
            with self.connectable.connect() as connection:
                row, ownership_rows, operation_row, revision_row = self._read_deployment_state(
                    connection,
                    pipeline_name,
                )
        except (ControllerDriftError, DeploymentLedgerError):
            raise
        except Exception:
            _raise_detached_controller_error(
                DeploymentLedgerError("deployment ledger verification failed (details redacted)")
            )
        if (
            row is None
            or row["schema_version"] != CONTROL_SCHEMA_VERSION
            or int(row["generation"]) != generation
            or str(row["manifest_hash"]) != manifest_hash
            or row["backend_pipeline_id"] is None
            or row["backend_pipeline_version"] is None
            or revision_row is None
            or str(revision_row["manifest_hash"]) != manifest_hash
        ):
            raise ControllerDriftError("deployment ledger does not admit the exact manifest")
        if operation_row is not None:
            if not allow_in_progress:
                raise ControllerDriftError(
                    "in-progress deployment operation excludes tombstone verification"
                )
            transition = self._transition_from_row(
                operation_row,
                source_backend_identity=self._backend_identity_from_row(row),
            )
            if transition.phase is not DeploymentPhase.DECOMMISSIONING:
                raise ControllerDriftError("deployment transition excludes tombstone verification")
        if any(item["schema_version"] != CONTROL_SCHEMA_VERSION for item in ownership_rows):
            raise ControllerDriftError("deployment ownership schema version is unsupported")
        observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
        revision_ids = tuple(
            sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
        )
        ownership_matches = (
            observed_ids == expected_ids
            and revision_ids == expected_ids
            and not any(
                int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
                for item in ownership_rows
            )
        )
        if bool(row["decommissioned"]):
            if ownership_rows:
                raise ControllerDriftError(
                    "decommissioned deployment retains PostgreSQL CDC ownership"
                )
            return True
        if str(row["admission_state"]) not in {
            DeploymentPhase.SERVING.value,
            DeploymentPhase.DECOMMISSIONING.value,
        }:
            raise ControllerDriftError("deployment head excludes tombstone verification")
        if not ownership_matches:
            raise ControllerDriftError("PostgreSQL CDC ownership does not admit the exact manifest")
        return False

    @contextmanager
    def release(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> Iterator[None]:
        """Delete an exact ledger/ownership admission after backend cleanup."""

        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        operation_id = _validated_operation_id(operation_id)
        if not isinstance(result, DeletionResult) or result.operation_id != operation_id:
            raise DeploymentLedgerError("decommission terminal result has the wrong operation")
        if result.pipeline_name != pipeline_name:
            raise DeploymentLedgerError("decommission terminal result has the wrong pipeline")
        if (
            isinstance(expected_owner_epoch, bool)
            or not isinstance(expected_owner_epoch, int)
            or expected_owner_epoch < 1
            or isinstance(expected_state_epoch, bool)
            or not isinstance(expected_state_epoch, int)
            or expected_state_epoch < 1
        ):
            raise DeploymentLedgerError("decommission finalization epoch is invalid")
        expected_ids = tuple(sorted(postgres_pipeline_ids))
        if len(set(expected_ids)) != len(expected_ids) or any(
            item < 0 or item >= 1 << 64 for item in expected_ids
        ):
            raise DeploymentLedgerError("PostgreSQL CDC ownership identities are invalid")
        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment ledger release failed (details redacted)",
        ) as connection:
            transaction = connection.begin()
            try:
                self._require_schema_version(connection)
                # Decommission follows the same source-before-row order as
                # transition admission and apply finalization.
                for pipeline_id in expected_ids:
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
                    )
                row = (
                    connection.execute(
                        text(
                            "SELECT schema_version, generation, manifest_hash, "
                            "backend_pipeline_id, backend_pipeline_version, "
                            "admission_state, state_epoch, decommissioned "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                ownership_rows = tuple(
                    connection.execute(
                        text(
                            "SELECT schema_version, pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
                operation_row = (
                    connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                revision_row = None
                if row is not None:
                    revision_row = (
                        connection.execute(
                            text(
                                "SELECT manifest_hash, postgres_pipeline_ids "
                                f"FROM {self.qualified_revisions_table} "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND generation = :generation "
                                "AND backend_pipeline_id = :backend_pipeline_id "
                                "AND backend_pipeline_version = :backend_pipeline_version"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "backend_pipeline_id": row["backend_pipeline_id"],
                                "backend_pipeline_version": row["backend_pipeline_version"],
                            },
                        )
                        .mappings()
                        .one_or_none()
                    )
                observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
                if (
                    row is None
                    or row["schema_version"] != CONTROL_SCHEMA_VERSION
                    or int(row["generation"]) != generation
                    or str(row["manifest_hash"]) != manifest_hash
                    or row["backend_pipeline_id"] is None
                    or row["backend_pipeline_version"] is None
                    or bool(row["decommissioned"])
                    or str(row["admission_state"]) != DeploymentPhase.DECOMMISSIONING.value
                    or observed_ids != expected_ids
                    or revision_row is None
                    or str(revision_row["manifest_hash"]) != manifest_hash
                    or tuple(
                        sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
                    )
                    != expected_ids
                    or any(
                        item["schema_version"] != CONTROL_SCHEMA_VERSION
                        or int(item["generation"]) != generation
                        or str(item["manifest_hash"]) != manifest_hash
                        for item in ownership_rows
                    )
                ):
                    raise ControllerDriftError(
                        "decommission requires the exact ledger and ownership admission"
                    )
                transition = (
                    None
                    if operation_row is None
                    else self._transition_from_row(
                        operation_row,
                        source_backend_identity=self._backend_identity_from_row(row),
                    )
                )
                if (
                    transition is None
                    or transition.operation_kind is not DeploymentOperationKind.DECOMMISSION
                    or transition.phase is not DeploymentPhase.DECOMMISSIONING
                    or transition.checkpoint is not DeploymentCheckpoint.BACKEND_VERIFIED
                    or transition.operation_id != operation_id
                    or transition.owner_epoch != expected_owner_epoch
                    or transition.state_epoch != expected_state_epoch
                    or transition.source_generation != generation
                    or transition.source_manifest_hash != manifest_hash
                    or transition.source_postgres_pipeline_ids != expected_ids
                    or transition.target_generation != generation
                    or transition.target_manifest_hash != manifest_hash
                    or transition.target_postgres_pipeline_ids
                    or transition.target_backend_identity is not None
                ):
                    raise ControllerDriftError(
                        "decommission has no exact completed durable transition"
                    )
                try:
                    yield
                except BaseException as exc:
                    body_errors.append(exc)
                    raise
                connection.execute(
                    text(
                        f"DELETE FROM {self.qualified_ownership_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                updated = connection.execute(
                    text(
                        f"UPDATE {self.qualified_table} "
                        "SET decommissioned = TRUE, admission_state = 'decommissioned', "
                        "state_epoch = state_epoch + 1, applied_at = CURRENT_TIMESTAMP "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND generation = :generation "
                        "AND manifest_hash = :manifest_hash "
                        "AND admission_state = 'decommissioning' "
                        "AND state_epoch = :state_epoch "
                        "AND decommissioned = FALSE"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "generation": generation,
                        "manifest_hash": manifest_hash,
                        "state_epoch": int(row["state_epoch"]),
                    },
                )
                if updated.rowcount != 1:
                    raise ControllerDriftError(
                        "decommission ledger release lost its exact admission"
                    )
                self._insert_completion(
                    connection,
                    transition,
                    terminal_state_epoch=expected_state_epoch,
                    deletion_result=result,
                )
                deleted_operation = connection.execute(
                    text(
                        f"DELETE FROM {self.qualified_operations_table} "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND operation_id = :operation_id "
                        "AND owner_epoch = :owner_epoch "
                        "AND state_epoch = :state_epoch "
                        "AND checkpoint = 'backend_verified'"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "operation_id": transition.operation_id,
                        "owner_epoch": expected_owner_epoch,
                        "state_epoch": expected_state_epoch,
                    },
                )
                if deleted_operation.rowcount != 1:
                    raise ControllerDriftError(
                        "decommission transition was lost before tombstone commit"
                    )
                transaction.commit()
            except BaseException:
                transaction.rollback()
                raise

    def begin_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        **options: Any,
    ) -> DeploymentTransition:
        """Run transition admission on an already-owned controller session."""

        return self._bound_to_connection(connection).begin_transition(
            pipeline_name,
            phase,
            target_generation,
            target_manifest_hash,
            **options,
        )

    def advance_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        **options: Any,
    ) -> DeploymentTransition:
        """Advance one transition on an already-owned controller session."""

        return self._bound_to_connection(connection).advance_transition(
            pipeline_name,
            operation_id,
            checkpoint,
            **options,
        )

    def poison_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        operation_id: str,
        **options: Any,
    ) -> DeploymentTransition:
        """Poison one transition on an already-owned controller session."""

        return self._bound_to_connection(connection).poison_transition(
            pipeline_name,
            operation_id,
            **options,
        )

    @contextmanager
    def admit_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        **options: Any,
    ) -> Iterator[DeploymentAdmission]:
        """Admit one APPLY on an already-owned controller session."""

        with self._bound_to_connection(connection).admit(
            pipeline_name,
            generation,
            manifest_hash,
            **options,
        ) as admission:
            yield admission

    def is_decommissioned_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        **options: Any,
    ) -> bool:
        """Inspect a tombstone on an already-owned controller session."""

        return self._bound_to_connection(connection).is_decommissioned(
            pipeline_name,
            generation,
            manifest_hash,
            **options,
        )

    @contextmanager
    def release_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        **options: Any,
    ) -> Iterator[None]:
        """Release one admission on an already-owned controller session."""

        with self._bound_to_connection(connection).release(
            pipeline_name,
            generation,
            manifest_hash,
            **options,
        ):
            yield


class DeploymentController:
    """Apply immutable manifests while holding a cross-process lock."""

    def __init__(
        self,
        backend: Backend,
        lock: ControllerLock,
        ledger: DeploymentLedger,
        *,
        expected_sdk_version: str,
        deployment_identity_key: bytes,
        source_schema_inspector: Callable[[DeploymentManifest], str],
        postgres_preflight_connection_resolver: (Callable[[PostgresCDCConfig], Any] | None) = None,
    ) -> None:
        self._backend = backend
        self._lock = lock
        self._ledger = ledger
        self._expected_sdk_version = expected_sdk_version
        self._deployment_identity_key = _validated_deployment_identity_key(deployment_identity_key)
        self._source_schema_inspector = source_schema_inspector
        self._postgres_preflight_connection_resolver = postgres_preflight_connection_resolver

    @contextmanager
    def _exclusive_lock(self, pipeline_name: str) -> Iterator[Any | None]:
        """Fuse lock and ledger onto one checkout when they share a source."""

        lock_connectable = getattr(self._lock, "connectable", None)
        ledger_connectable = getattr(self._ledger, "connectable", None)
        if lock_connectable is not None and lock_connectable is ledger_connectable:
            acquire_connection = getattr(self._lock, "acquire_connection", None)
            if not callable(acquire_connection):
                raise ControllerCompatibilityError(
                    "same-connectable sync control plane requires a connection-bound lock"
                )
            with acquire_connection(pipeline_name) as connection:
                yield connection
            return
        with self._lock.acquire(pipeline_name):
            yield None

    def _ledger_method(self, name: str, connection: Any | None) -> Callable[..., Any]:
        selected_name = f"{name}_on_connection" if connection is not None else name
        method = getattr(self._ledger, selected_name, None)
        if not callable(method):
            raise ControllerCompatibilityError(
                f"deployment ledger does not expose {selected_name}()"
            )
        if connection is None:
            return cast(Callable[..., Any], method)
        return cast(Callable[..., Any], partial(method, connection))

    def _validate_manifest_structure(self, manifest: DeploymentManifest) -> None:
        # ``model_copy(update=...)`` is intentionally not validating in
        # Pydantic. Recheck security gates at the mutation boundary rather than
        # relying only on construction-time validation.
        if manifest.alpha_accepted is not True:
            raise ControllerCompatibilityError(
                "deployment manifest must explicitly accept the alpha contract"
            )
        try:
            validated = DeploymentManifest.model_validate(
                manifest.model_dump(mode="python", round_trip=True)
            )
            validated.verify_deployment_identities(self._deployment_identity_key)
        except Exception:
            _raise_detached_controller_error(
                ControllerCompatibilityError(
                    "deployment manifest failed structural or preflight-evidence validation"
                )
            )
        if manifest.sdk_version != self._expected_sdk_version:
            raise ControllerCompatibilityError(
                "manifest SDK version "
                f"{manifest.sdk_version!r} does not match controller "
                f"{self._expected_sdk_version!r}"
            )

        installed_sdk = getattr(self._backend, "sdk_version", None)
        if installed_sdk != manifest.sdk_version:
            raise ControllerCompatibilityError(
                f"installed SDK {installed_sdk!r} does not match manifest {manifest.sdk_version!r}"
            )

    def _validate_live_source_requirements(self, manifest: DeploymentManifest) -> None:
        if manifest.requires_native_postgres_cdc:
            if (
                not manifest.has_structured_native_postgres_cdc
                or not manifest.program.source_schema_inspectable
            ):
                raise ControllerCompatibilityError(
                    "native PostgreSQL CDC source DDL is not independently inspectable; "
                    "use structured SourceTable metadata"
                )
            if self._postgres_preflight_connection_resolver is None:
                raise ControllerCompatibilityError(
                    "native PostgreSQL CDC requires a trusted preflight connection resolver"
                )

    def _validate_live_runtime_identity(self, manifest: DeploymentManifest) -> None:
        identity_provider = getattr(self._backend, "runtime_identity", None)
        if not callable(identity_provider):
            raise ControllerCompatibilityError(
                "backend cannot report the runtime identity required by the manifest"
            )
        observed_identity = identity_provider()
        if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
            raise ControllerCompatibilityError(
                "observed Feldera runtime identity does not match the immutable manifest"
            )

    def _validate_live_runtime(self, manifest: DeploymentManifest) -> None:
        if not manifest.requires_native_postgres_cdc:
            self._validate_live_runtime_identity(manifest)
            return

        observed_identity: RuntimeIdentity
        if manifest.requires_native_postgres_cdc:
            provider = getattr(self._backend, "capabilities", None)
            if not callable(provider):
                raise UnsupportedRuntimeCapabilityError(
                    "backend cannot verify required native PostgreSQL CDC support",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={
                        "capability": _NATIVE_CDC_PROBE_SCOPE,
                        "state": "unknown",
                        "reason": RuntimeQualificationReason.UNKNOWN_RUNTIME.value,
                    },
                )
            try:
                report = provider()
            except BackendAuthenticationError:
                _raise_detached_controller_error(
                    BackendAuthenticationError(
                        "Feldera runtime capability authentication failed",
                        operation="deploy",
                        pipeline_name=manifest.program.name,
                        error_code="PGVK_RUNTIME_AUTH_FAILED",
                        details={
                            "capability": _NATIVE_CDC_PROBE_SCOPE,
                            "state": NativePostgresCdcCapability.AUTH_FAILED.value,
                        },
                        retryable=False,
                    )
                )
            except BackendError as exc:
                _raise_detached_controller_error(
                    UnsupportedRuntimeCapabilityError(
                        "Feldera native PostgreSQL CDC capability could not be verified",
                        operation="deploy",
                        pipeline_name=manifest.program.name,
                        error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                        details={
                            "capability": _NATIVE_CDC_PROBE_SCOPE,
                            "state": NativePostgresCdcCapability.UNKNOWN.value,
                            "reason": RuntimeQualificationReason.PROBE_FAILED.value,
                        },
                        retryable=exc.retryable,
                    )
                )
            admission = evaluate_native_postgres_cdc_admission(
                report,
                expected_identity=manifest.runtime_identity,
            )
            if not admission.deployment_eligible:
                assert admission.reason is not None
                raise UnsupportedRuntimeCapabilityError(
                    "Feldera native PostgreSQL CDC runtime is not qualified for managed "
                    f"deployment: {report.reason}",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={
                        "capability": _NATIVE_CDC_PROBE_SCOPE,
                        "state": report.native_postgres_cdc.value,
                        "reason": admission.reason.value,
                        "runtime": report.identity.model_dump(mode="json"),
                    },
                )
            observed_identity = report.identity

        if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
            raise ControllerCompatibilityError(
                "observed Feldera runtime identity does not match the immutable manifest"
            )

    def validate_manifest(self, manifest: DeploymentManifest) -> None:
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        self._validate_live_runtime(manifest)

    def _revalidate_postgres_preflight(self, manifest: DeploymentManifest) -> None:
        bindings = _native_postgres_bindings(manifest.program)
        if not bindings:
            return
        resolver = self._postgres_preflight_connection_resolver
        if resolver is None:  # pragma: no cover - checked before lock acquisition
            raise ControllerCompatibilityError(
                "native PostgreSQL CDC requires a trusted preflight connection resolver"
            )

        for binding, expected in zip(
            bindings,
            manifest.postgres_preflight_evidence,
            strict=True,
        ):
            try:
                connectable = resolver(binding.config)
                report = validate_logical_replication(
                    connectable,
                    binding.config,
                    raise_on_error=True,
                )
                observed = PostgresPreflightEvidence.from_report(
                    source_name=binding.identity.source_name,
                    connector_name=binding.identity.connector_name,
                    config=binding.config,
                    report=report,
                )
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "strict PostgreSQL preflight revalidation failed (details redacted)"
                    )
                )
            # Capacity warnings are deliberately not deployment identity. Every
            # mandatory fact, the exact URI role/database/table/publication
            # identity, server version, and wal_level remain bound.
            if observed.strict_fingerprint != expected.strict_fingerprint:
                raise ControllerCompatibilityError(
                    "revalidated PostgreSQL preflight identity does not match "
                    "the immutable manifest"
                )

    def status(self, pipeline_name: str) -> PipelineStatus:
        return self._backend.status(pipeline_name)

    @contextmanager
    def _admit_applied_manifest(
        self,
        manifest: DeploymentManifest,
        *,
        revalidate_live_sources: bool,
        require_usable_backend: bool,
        pre_ledger: Callable[[], None] | None = None,
    ) -> Iterator[_ManifestBackendFence]:
        """Fence an exact already-applied manifest for a controller-owned action."""

        self._validate_manifest_structure(manifest)
        if revalidate_live_sources:
            self._validate_live_source_requirements(manifest)
        with self._exclusive_lock(manifest.program.name) as control_connection:
            if revalidate_live_sources:
                self._validate_live_runtime(manifest)
                try:
                    observed_source_schema = self._source_schema_inspector(manifest)
                except Exception:
                    _raise_detached_controller_error(
                        ControllerCompatibilityError(
                            "source schema could not be re-observed before lifecycle operation"
                        )
                    )
                if observed_source_schema != manifest.program.source_schema_fingerprint:
                    raise ControllerCompatibilityError(
                        "observed source schema does not match the immutable manifest"
                    )
                self._revalidate_postgres_preflight(manifest)
            if pre_ledger is not None:
                pre_ledger()
            ledger_admit = self._ledger_method("admit", control_connection)
            with ledger_admit(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            ) as admission:
                if admission.apply_required:
                    raise ControllerDriftError(
                        "lifecycle operation requires the exact manifest to be applied first"
                    )
                expected_backend_identity = admission.current_backend_identity
                if expected_backend_identity is None:
                    raise ControllerDriftError(
                        "deployment ledger has no trusted backend id/version"
                    )
                status = self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=expected_backend_identity,
                    require_usable=require_usable_backend,
                )
                yield _ManifestBackendFence(
                    status=status,
                    backend_identity=expected_backend_identity,
                )
                self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=expected_backend_identity,
                    require_usable=require_usable_backend,
                )

    def status_for_manifest(self, manifest: DeploymentManifest) -> PipelineStatus:
        """Return one authenticated status without locking across network I/O."""

        self._validate_manifest_structure(manifest)
        identity = self._verify_read_ledger(manifest)
        status = self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=False,
        )
        if self._verify_read_ledger(manifest) != identity:
            raise ControllerDriftError(
                "deployment ledger changed during backend observation (details redacted)"
            )
        return status

    def _verify_read_ledger(self, manifest: DeploymentManifest) -> BackendPipelineIdentity:
        """Verify an exact read identity under one short shared lease."""

        expected_backend_identity = self._call_read_ledger(
            "verify",
            manifest.program.name,
            manifest.generation,
            manifest.manifest_hash,
            postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
        )
        if not isinstance(expected_backend_identity, BackendPipelineIdentity):
            raise ControllerDriftError("deployment ledger has no trusted backend id/version")
        return expected_backend_identity

    def _call_read_ledger(
        self,
        method_name: str,
        pipeline_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run one short read under a shared lease without a second checkout."""

        shared_lock = getattr(self._lock, "acquire_shared", None)
        ledger_method = getattr(self._ledger, method_name, None)
        if not callable(shared_lock) or not callable(ledger_method):
            raise ControllerCompatibilityError(
                "prepared reads require shared controller locks and read-only ledger verification"
            )
        shared_connection_lock = getattr(
            self._lock,
            "acquire_shared_connection",
            None,
        )
        bound_ledger_method = getattr(
            self._ledger,
            f"{method_name}_on_connection",
            None,
        )
        lock_connectable = getattr(self._lock, "connectable", None)
        ledger_connectable = getattr(self._ledger, "connectable", None)
        if lock_connectable is not None and lock_connectable is ledger_connectable:
            if not callable(shared_connection_lock) or not callable(bound_ledger_method):
                raise ControllerCompatibilityError(
                    "same-connectable prepared reads require connection-bound shared locks "
                    "and ledger reads"
                )
            with shared_connection_lock(pipeline_name) as connection:
                return bound_ledger_method(
                    connection,
                    pipeline_name,
                    *args,
                    **kwargs,
                )
        with shared_lock(pipeline_name):
            return ledger_method(pipeline_name, *args, **kwargs)

    def inspect_transition(self, pipeline_name: str) -> DeploymentTransition | None:
        """Return read-only recovery authority for one active durable operation."""

        if (
            not isinstance(pipeline_name, str)
            or not pipeline_name.strip()
            or len(pipeline_name) > 255
            or any(ord(character) < 32 for character in pipeline_name)
        ):
            raise ControllerCompatibilityError(
                "pipeline_name must be 1..255 characters without control characters"
            )
        transition = self._call_read_ledger("inspect_transition", pipeline_name)
        if transition is None:
            return None
        if not isinstance(transition, DeploymentTransition) or not transition.active:
            raise ControllerDriftError("deployment ledger returned invalid recovery authority")
        return transition

    def execute_for_manifest(
        self,
        manifest: DeploymentManifest,
        operation: Callable[[], Any],
    ) -> Any:
        """Execute one read between short ledger and backend pre/post fences."""

        if not callable(operation) or _deferred_read_callable(operation):
            raise ControllerCompatibilityError(
                "prepared read operation must be synchronous and return an eager buffered result"
            )
        self._validate_manifest_structure(manifest)
        identity = self._verify_read_ledger(manifest)
        status = self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=True,
        )
        if status.state not in {PipelineState.RUNNING, PipelineState.PAUSED}:
            raise InvalidPipelineStateError(
                "pipeline must be running or paused to execute a prepared read",
                operation="query",
                pipeline_name=manifest.program.name,
                details={"state": status.state.value},
            )
        result = operation()
        if _deferred_read_result(result):
            _dispose_deferred_read_result(result)
            raise ControllerCompatibilityError(
                "prepared read operation must return an eager buffered result"
            )
        # No advisory lock spans the user/backend callback. Re-observe both
        # backend and durable identity before publishing its buffered result.
        post_status = self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=True,
        )
        if post_status.state not in {
            PipelineState.RUNNING,
            PipelineState.PAUSED,
        }:
            raise ControllerDriftError(
                "backend serving state changed during a prepared read (details redacted)"
            )
        if self._verify_read_ledger(manifest) != identity:
            raise ControllerDriftError(
                "deployment ledger changed during a prepared read (details redacted)"
            )
        return result

    def _postgres_state_groups(
        self,
        manifest: DeploymentManifest,
    ) -> tuple[tuple[Any, tuple[PostgresCDCConfig, ...]], ...]:
        return self._postgres_state_groups_for_configs(
            tuple(binding.config for binding in _native_postgres_bindings(manifest.program))
        )

    def _postgres_state_groups_for_configs(
        self,
        configs: tuple[PostgresCDCConfig, ...],
    ) -> tuple[tuple[Any, tuple[PostgresCDCConfig, ...]], ...]:
        if not configs:
            return ()
        resolver = self._postgres_preflight_connection_resolver
        if resolver is None:
            raise ControllerCompatibilityError(
                "native PostgreSQL CDC requires a trusted connection resolver"
            )
        grouped: dict[tuple[str, str, str], list[PostgresCDCConfig]] = {}
        for config in configs:
            key = (
                config.endpoint_fingerprint,
                config.expected_database,
                config.expected_user,
            )
            grouped.setdefault(key, []).append(config)
        resolved: list[tuple[Any, tuple[PostgresCDCConfig, ...]]] = []
        try:
            for key in sorted(grouped):
                configs = tuple(grouped[key])
                resolved.append((resolver(configs[0]), configs))
        except Exception:
            _raise_detached_controller_error(
                ControllerCompatibilityError(
                    "PostgreSQL connector-state connection resolution failed (details redacted)"
                )
            )
        return tuple(resolved)

    @staticmethod
    def _transition_reset_configs(
        prior_manifest: DeploymentManifest,
        target_manifest: DeploymentManifest,
    ) -> tuple[PostgresCDCConfig, ...]:
        """Prefer validated target credentials for unchanged physical IDs."""

        target_by_id = {
            postgres_cdc_pipeline_id(binding.config): binding.config
            for binding in _native_postgres_bindings(target_manifest.program)
        }
        return tuple(
            target_by_id.get(
                postgres_cdc_pipeline_id(binding.config),
                binding.config,
            )
            for binding in _native_postgres_bindings(prior_manifest.program)
        )

    def _verify_postgres_state_reset(self, manifest: DeploymentManifest) -> tuple[int, ...]:
        return self._verify_postgres_configs_reset(
            tuple(binding.config for binding in _native_postgres_bindings(manifest.program))
        )

    def _verify_postgres_configs_reset(
        self,
        configs: tuple[PostgresCDCConfig, ...],
    ) -> tuple[int, ...]:
        pipeline_ids: list[int] = []
        try:
            for connectable, grouped_configs in self._postgres_state_groups_for_configs(configs):
                if not postgres_cdc_state_is_reset(connectable, grouped_configs):
                    raise RuntimeError("connector state remains")
                pipeline_ids.extend(postgres_cdc_pipeline_id(config) for config in grouped_configs)
        except ControllerCompatibilityError:
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerCompatibilityError(
                    "a verified full PostgreSQL CDC resnapshot is required"
                )
            )
        return tuple(sorted(set(pipeline_ids)))

    def _validate_resnapshot_token(
        self,
        token: PostgresResnapshotToken | None,
        *,
        pipeline_name: str,
        target_generation: int,
        target_manifest_hash: str,
        target_program_identity: str,
        prior_generation: int | None = None,
        prior_manifest_hash: str | None = None,
    ) -> _ValidatedResnapshotToken:
        valid_prior_program = False
        authenticated = False
        validated_prior_program: CompiledProgram | None = None
        if (
            isinstance(token, PostgresResnapshotToken)
            and type(token._prior_program) is CompiledProgram
        ):
            try:
                validated_prior_program = CompiledProgram.model_validate(
                    token._prior_program.model_dump(mode="python", round_trip=True)
                )
                valid_prior_program = (
                    validated_prior_program.name == pipeline_name
                    and token._prior_program_identity
                    == _keyed_identity(
                        self._deployment_identity_key,
                        _PROGRAM_IDENTITY_DOMAIN,
                        _program_identity_payload(validated_prior_program),
                    )
                )
                authenticated = token._is_authenticated(self._deployment_identity_key)
            except Exception:
                pass
        if (
            not isinstance(token, PostgresResnapshotToken)
            or not authenticated
            or not valid_prior_program
            or token._pipeline_name != pipeline_name
            or token._target_generation != target_generation
            or token._target_manifest_hash != target_manifest_hash
            or token._target_program_identity != target_program_identity
            or (prior_generation is not None and token._prior_generation != prior_generation)
            or (
                prior_manifest_hash is not None
                and token._prior_manifest_hash != prior_manifest_hash
            )
        ):
            raise ControllerCompatibilityError(
                "a matching opaque PostgreSQL CDC resnapshot token is required"
            )
        assert validated_prior_program is not None
        return _ValidatedResnapshotToken(
            _operation_id=token._operation_id,
            _owner_epoch=token._owner_epoch,
            _state_epoch=token._state_epoch,
            _pipeline_name=token._pipeline_name,
            _prior_generation=token._prior_generation,
            _prior_manifest_hash=token._prior_manifest_hash,
            _prior_pipeline_ids=tuple(token._prior_pipeline_ids),
            _prior_program=validated_prior_program,
            _prior_program_identity=token._prior_program_identity,
            _target_generation=token._target_generation,
            _target_manifest_hash=token._target_manifest_hash,
            _target_pipeline_ids=tuple(token._target_pipeline_ids),
            _target_program_identity=token._target_program_identity,
        )

    def reset_for_resnapshot(
        self,
        prior_manifest: DeploymentManifest,
        *,
        target_manifest: DeploymentManifest,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> PostgresResnapshotToken:
        """Reset an exact stopped source generation for one verified transition."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "connector reset requires destructive_acknowledged=True"
            )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "resnapshot first-dispatch UUID cannot also be recovery authority"
            )
        if prior_manifest.program.name != target_manifest.program.name:
            raise ControllerCompatibilityError(
                "resnapshot transition manifests must name the same pipeline"
            )
        if target_manifest.generation not in {
            prior_manifest.generation,
            prior_manifest.generation + 1,
        }:
            raise ControllerCompatibilityError(
                "resnapshot target must be the current or immediately next generation"
            )
        if (
            target_manifest.generation == prior_manifest.generation
            and target_manifest.manifest_hash != prior_manifest.manifest_hash
        ):
            raise ControllerCompatibilityError(
                "same-generation resnapshot requires the identical immutable manifest"
            )
        if not (
            prior_manifest.requires_native_postgres_cdc
            or target_manifest.requires_native_postgres_cdc
        ):
            raise ControllerCompatibilityError(
                "PostgreSQL resnapshot reset requires a native PostgreSQL CDC transition"
            )
        self._validate_manifest_structure(target_manifest)
        self._validate_live_source_requirements(target_manifest)
        self._validate_manifest_structure(prior_manifest)
        self._validate_live_source_requirements(prior_manifest)
        with self._exclusive_lock(prior_manifest.program.name) as control_connection:
            begin_transition = self._ledger_method("begin_transition", control_connection)
            advance_transition = self._ledger_method("advance_transition", control_connection)
            poison_transition = self._ledger_method("poison_transition", control_connection)
            expected_prior_ids = _manifest_postgres_pipeline_ids(prior_manifest)
            expected_target_ids = _manifest_postgres_pipeline_ids(target_manifest)
            if operation_id is not None:
                receipt = self._ledger_method(
                    "inspect_completion",
                    control_connection,
                )(operation_id)
                if receipt is not None:
                    if not isinstance(receipt, DeploymentCompletionReceipt):
                        raise DeploymentLedgerError("deployment receipt has an unsupported type")
                    if (
                        not receipt.matches_intent(
                            pipeline_name=prior_manifest.program.name,
                            operation_kind=DeploymentOperationKind.RESNAPSHOT,
                            source_generation=prior_manifest.generation,
                            source_manifest_hash=prior_manifest.manifest_hash,
                            source_postgres_pipeline_ids=expected_prior_ids,
                            target_generation=target_manifest.generation,
                            target_manifest_hash=target_manifest.manifest_hash,
                            target_postgres_pipeline_ids=expected_target_ids,
                        )
                        or receipt.deployment_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "resnapshot operation UUID was reused with a conflicting intent"
                        )
                    return PostgresResnapshotToken(
                        operation_id=operation_id,
                        owner_epoch=receipt.terminal_owner_epoch,
                        state_epoch=receipt.terminal_state_epoch,
                        pipeline_name=prior_manifest.program.name,
                        prior_generation=prior_manifest.generation,
                        prior_manifest_hash=prior_manifest.manifest_hash,
                        prior_pipeline_ids=expected_prior_ids,
                        prior_program_identity=prior_manifest.program_identity,
                        prior_program=prior_manifest.program,
                        target_generation=target_manifest.generation,
                        target_manifest_hash=target_manifest.manifest_hash,
                        target_pipeline_ids=expected_target_ids,
                        target_program_identity=target_manifest.program_identity,
                        _authentication_key=self._deployment_identity_key,
                        _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
                    )
                existing = self._ledger_method(
                    "inspect_transition",
                    control_connection,
                )(prior_manifest.program.name)
                if existing is not None and existing.operation_id == operation_id:
                    if (
                        existing.operation_kind is not DeploymentOperationKind.RESNAPSHOT
                        or existing.phase is not DeploymentPhase.APPLYING
                        or existing.checkpoint is not DeploymentCheckpoint.RESET_VERIFIED
                        or existing.owner_epoch is None
                        or existing.state_epoch is None
                        or existing.source_backend_identity is None
                        or existing.source_generation != prior_manifest.generation
                        or existing.source_manifest_hash != prior_manifest.manifest_hash
                        or existing.source_postgres_pipeline_ids != expected_prior_ids
                        or existing.target_generation != target_manifest.generation
                        or existing.target_manifest_hash != target_manifest.manifest_hash
                        or existing.target_postgres_pipeline_ids != expected_target_ids
                    ):
                        raise DeploymentGenerationConflictError(
                            "resnapshot operation UUID was reused with a conflicting intent"
                        )
                    return PostgresResnapshotToken(
                        operation_id=operation_id,
                        owner_epoch=existing.owner_epoch,
                        state_epoch=existing.state_epoch,
                        pipeline_name=prior_manifest.program.name,
                        prior_generation=prior_manifest.generation,
                        prior_manifest_hash=prior_manifest.manifest_hash,
                        prior_pipeline_ids=expected_prior_ids,
                        prior_program_identity=prior_manifest.program_identity,
                        prior_program=prior_manifest.program,
                        target_generation=target_manifest.generation,
                        target_manifest_hash=target_manifest.manifest_hash,
                        target_pipeline_ids=expected_target_ids,
                        target_program_identity=target_manifest.program_identity,
                        _authentication_key=self._deployment_identity_key,
                        _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
                    )
            self._validate_live_runtime(target_manifest)
            try:
                observed_prior_schema = self._source_schema_inspector(prior_manifest)
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "prior source schema could not be re-observed before connector reset"
                    )
                )
            if observed_prior_schema != prior_manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "prior source schema does not match the immutable manifest"
                )
            try:
                observed_target_schema = self._source_schema_inspector(target_manifest)
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "target source schema could not be re-observed before connector reset"
                    )
                )
            if observed_target_schema != target_manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "target source schema does not match the immutable manifest"
                )
            self._revalidate_postgres_preflight(prior_manifest)
            self._revalidate_postgres_preflight(target_manifest)
            transition = begin_transition(
                prior_manifest.program.name,
                DeploymentPhase.RESETTING,
                target_manifest.generation,
                target_manifest.manifest_hash,
                source_generation=prior_manifest.generation,
                source_manifest_hash=prior_manifest.manifest_hash,
                source_postgres_pipeline_ids=_manifest_postgres_pipeline_ids(prior_manifest),
                target_postgres_pipeline_ids=_manifest_postgres_pipeline_ids(target_manifest),
                operation_kind=DeploymentOperationKind.RESNAPSHOT,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            if (
                not isinstance(transition, DeploymentTransition)
                or transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
                or transition.source_backend_identity is None
            ):
                raise ControllerDriftError(
                    "connector reset did not acquire exact durable transition authority"
                )
            durable_backend_identity = transition.source_backend_identity
            status, deployed_hash, observed_backend_identity = self._observe_backend_deployment(
                prior_manifest.program.name,
                expected_deployments={
                    prior_manifest.program_identity: prior_manifest.program,
                    target_manifest.program_identity: target_manifest.program,
                },
            )
            if status is None:
                poison_transition(
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError("connector reset observed a missing backend deployment")
            allowed_hashes = {
                prior_manifest.program_identity,
                target_manifest.program_identity,
            }
            if status.state is not PipelineState.STOPPED or deployed_hash not in allowed_hashes:
                poison_transition(
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerCompatibilityError(
                    "connector reset requires a stopped prior or pending target deployment"
                )
            if (
                deployed_hash == prior_manifest.program_identity
                and observed_backend_identity != durable_backend_identity
            ):
                poison_transition(
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError("connector reset observed backend id/version drift")
            if deployed_hash == target_manifest.program_identity and (
                observed_backend_identity is None
                or observed_backend_identity.pipeline_id != durable_backend_identity.pipeline_id
            ):
                poison_transition(
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError(
                    "connector reset observed a different pending target object"
                )
            transition_configs = self._transition_reset_configs(
                prior_manifest,
                target_manifest,
            )
            pipeline_ids: list[int] = []
            try:
                for connectable, configs in self._postgres_state_groups_for_configs(
                    transition_configs
                ):
                    if postgres_cdc_state_is_reset(connectable, configs):
                        pipeline_ids.extend(postgres_cdc_pipeline_id(config) for config in configs)
                    else:
                        pipeline_ids.extend(
                            reset_postgres_cdc_state(
                                connectable,
                                configs,
                                destructive_acknowledged=True,
                            )
                        )
            except ControllerCompatibilityError:
                raise
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "PostgreSQL CDC state reset failed (details redacted)"
                    )
                )
            prior_ids = self._verify_postgres_configs_reset(transition_configs)
            if prior_ids != tuple(sorted(set(pipeline_ids))):
                poison_transition(
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerCompatibilityError(
                    "PostgreSQL CDC state reset identity verification failed"
                )
            # A changed target identity is never deleted implicitly: it must
            # already be clean. Ownership admission during apply prevents a
            # different PgViewKit pipeline from claiming it concurrently.
            target_ids = self._verify_postgres_state_reset(target_manifest)
            transition = advance_transition(
                prior_manifest.program.name,
                transition.operation_id,
                DeploymentCheckpoint.RESET_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
            return PostgresResnapshotToken(
                operation_id=transition.operation_id,
                owner_epoch=transition.owner_epoch,
                state_epoch=transition.state_epoch,
                pipeline_name=prior_manifest.program.name,
                prior_generation=prior_manifest.generation,
                prior_manifest_hash=prior_manifest.manifest_hash,
                prior_pipeline_ids=prior_ids,
                prior_program_identity=prior_manifest.program_identity,
                prior_program=prior_manifest.program,
                target_generation=target_manifest.generation,
                target_manifest_hash=target_manifest.manifest_hash,
                target_pipeline_ids=target_ids,
                target_program_identity=target_manifest.program_identity,
                _authentication_key=self._deployment_identity_key,
                _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
            )

    def start(
        self,
        manifest: DeploymentManifest,
        *,
        resnapshot_acknowledged: Literal[True],
        resnapshot_token: PostgresResnapshotToken | None = None,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Start an exact deployment after explicit snapshot-loss acknowledgement."""

        if resnapshot_acknowledged is not True:
            raise ControllerCompatibilityError("start requires resnapshot_acknowledged=True")

        validated_token: _ValidatedResnapshotToken | None = None

        def verify_resnapshot_token() -> None:
            nonlocal validated_token
            if manifest.requires_native_postgres_cdc and manifest.generation > 1:
                validated_token = self._validate_resnapshot_token(
                    resnapshot_token,
                    pipeline_name=manifest.program.name,
                    target_generation=manifest.generation,
                    target_manifest_hash=manifest.manifest_hash,
                    target_program_identity=manifest.program_identity,
                )

        with self._admit_applied_manifest(
            manifest,
            revalidate_live_sources=True,
            require_usable_backend=True,
            pre_ledger=verify_resnapshot_token,
        ) as fence:
            status = fence.status
            target_state = PipelineState.PAUSED if paused else PipelineState.RUNNING
            action = LifecycleAction.START_PAUSED if paused else LifecycleAction.START
            if status.state is target_state:
                return LifecycleResult(
                    pipeline_name=manifest.program.name,
                    action=action,
                    state=target_state,
                    previous_state=target_state,
                    changed=False,
                    observed_at=status.observed_at,
                )
            if manifest.requires_native_postgres_cdc:
                observed_ids = self._verify_postgres_state_reset(manifest)
                if (
                    validated_token is not None
                    and validated_token._target_pipeline_ids != observed_ids
                ):
                    raise ControllerCompatibilityError(
                        "resnapshot token does not match connector state identity"
                    )
            return self._backend.start(
                manifest.program.name,
                paused=paused,
                wait=wait,
                timeout_s=timeout_s,
            )

    def pause(
        self,
        manifest: DeploymentManifest,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Pause an exact applied deployment while holding its ownership fence."""

        with self._admit_applied_manifest(
            manifest,
            revalidate_live_sources=False,
            require_usable_backend=False,
        ):
            return self._backend.pause(
                manifest.program.name,
                wait=wait,
                timeout_s=timeout_s,
            )

    def resume(
        self,
        manifest: DeploymentManifest,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Resume an exact applied deployment while holding its ownership fence."""

        with self._admit_applied_manifest(
            manifest,
            revalidate_live_sources=True,
            require_usable_backend=True,
        ):
            return self._backend.resume(
                manifest.program.name,
                wait=wait,
                timeout_s=timeout_s,
            )

    def shutdown(
        self,
        manifest: DeploymentManifest,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Stop an exact applied deployment while holding its ownership fence."""

        with self._admit_applied_manifest(
            manifest,
            revalidate_live_sources=False,
            require_usable_backend=False,
        ):
            return self._backend.shutdown(
                manifest.program.name,
                force=force,
                wait=wait,
                timeout_s=timeout_s,
            )

    def decommission(
        self,
        manifest: DeploymentManifest,
        *,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeletionResult:
        """Delete an exact stopped backend and release physical CDC ownership."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "decommission requires destructive_acknowledged=True"
            )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "decommission first-dispatch UUID cannot also be recovery authority"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        pipeline_ids = _manifest_postgres_pipeline_ids(manifest)
        with self._exclusive_lock(manifest.program.name) as control_connection:
            release = self._ledger_method("release", control_connection)
            begin_transition = self._ledger_method("begin_transition", control_connection)
            advance_transition = self._ledger_method("advance_transition", control_connection)
            poison_transition = self._ledger_method("poison_transition", control_connection)
            ledger_is_decommissioned = self._ledger_method(
                "is_decommissioned",
                control_connection,
            )
            if operation_id is not None:
                receipt = self._ledger_method(
                    "inspect_completion",
                    control_connection,
                )(operation_id)
                if receipt is not None:
                    if not isinstance(receipt, DeploymentCompletionReceipt):
                        raise DeploymentLedgerError("deployment receipt has an unsupported type")
                    if (
                        not receipt.matches_intent(
                            pipeline_name=manifest.program.name,
                            operation_kind=DeploymentOperationKind.DECOMMISSION,
                            source_generation=manifest.generation,
                            source_manifest_hash=manifest.manifest_hash,
                            source_postgres_pipeline_ids=pipeline_ids,
                            target_generation=manifest.generation,
                            target_manifest_hash=manifest.manifest_hash,
                            target_postgres_pipeline_ids=(),
                        )
                        or receipt.deletion_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "deployment operation UUID was reused with a conflicting intent"
                        )
                    return receipt.deletion_result
            already_decommissioned = ledger_is_decommissioned(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
                allow_in_progress=True,
            )
            if already_decommissioned:
                if operation_id is not None:
                    raise StaleDeploymentGenerationError(
                        "decommission caller UUID has no immutable completion receipt"
                    )
                status, deployed_hash, _backend_identity = self._observe_backend_deployment(
                    manifest.program.name,
                    expected_deployments={manifest.program_identity: manifest.program},
                )
                if status is not None or deployed_hash is not None:
                    raise ControllerDriftError(
                        "decommissioned ledger tombstone has a backend deployment "
                        "(details redacted)"
                    )
                return DeletionResult(
                    pipeline_name=manifest.program.name,
                    operation_id=operation_id,
                    existed=False,
                    storage_cleared=False,
                )
            self._validate_live_runtime_identity(manifest)
            try:
                observed_source_schema = self._source_schema_inspector(manifest)
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "source schema could not be re-observed before decommission"
                    )
                )
            if observed_source_schema != manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "observed source schema does not match the immutable manifest"
                )
            self._revalidate_postgres_preflight(manifest)
            transition = begin_transition(
                manifest.program.name,
                DeploymentPhase.DECOMMISSIONING,
                manifest.generation,
                manifest.manifest_hash,
                source_generation=manifest.generation,
                source_manifest_hash=manifest.manifest_hash,
                source_postgres_pipeline_ids=pipeline_ids,
                operation_kind=DeploymentOperationKind.DECOMMISSION,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            if (
                not isinstance(transition, DeploymentTransition)
                or transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
                or transition.source_backend_identity is None
            ):
                raise ControllerDriftError(
                    "decommission did not acquire exact durable transition authority"
                )
            durable_backend_identity = transition.source_backend_identity
            status, deployed_hash, observed_backend_identity = self._observe_backend_deployment(
                manifest.program.name,
                expected_deployments={manifest.program_identity: manifest.program},
            )
            if status is not None and (
                status.state is not PipelineState.STOPPED
                or deployed_hash != manifest.program_identity
                or observed_backend_identity != durable_backend_identity
            ):
                poison_transition(
                    manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError(
                    "decommission requires the exact stopped backend deployment (details redacted)"
                )
            if (
                transition.checkpoint is DeploymentCheckpoint.BACKEND_VERIFIED
                and status is not None
            ):
                poison_transition(
                    manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError(
                    "a backend reappeared after durable decommission verification"
                )
            if manifest.requires_native_postgres_cdc:
                configs = tuple(
                    binding.config for binding in _native_postgres_bindings(manifest.program)
                )
                reset_ids: list[int] = []
                try:
                    for connectable, grouped_configs in self._postgres_state_groups_for_configs(
                        configs
                    ):
                        if postgres_cdc_state_is_reset(
                            connectable,
                            grouped_configs,
                        ):
                            reset_ids.extend(
                                postgres_cdc_pipeline_id(config) for config in grouped_configs
                            )
                        else:
                            reset_ids.extend(
                                reset_postgres_cdc_state(
                                    connectable,
                                    grouped_configs,
                                    destructive_acknowledged=True,
                                )
                            )
                except Exception:
                    poison_transition(
                        manifest.program.name,
                        transition.operation_id,
                        expected_owner_epoch=transition.owner_epoch,
                        expected_state_epoch=transition.state_epoch,
                    )
                    _raise_detached_controller_error(
                        ControllerCompatibilityError(
                            "decommission could not reset PostgreSQL CDC state (details redacted)"
                        )
                    )
                observed_ids = self._verify_postgres_configs_reset(configs)
                if observed_ids != tuple(sorted(reset_ids)):
                    poison_transition(
                        manifest.program.name,
                        transition.operation_id,
                        expected_owner_epoch=transition.owner_epoch,
                        expected_state_epoch=transition.state_epoch,
                    )
                    raise ControllerCompatibilityError(
                        "decommission connector-state identity verification failed"
                    )
            if transition.checkpoint is not DeploymentCheckpoint.BACKEND_VERIFIED:
                transition = advance_transition(
                    manifest.program.name,
                    transition.operation_id,
                    DeploymentCheckpoint.RESET_VERIFIED,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
            try:
                if status is None:
                    result = DeletionResult(
                        pipeline_name=manifest.program.name,
                        operation_id=transition.operation_id,
                        existed=False,
                        storage_cleared=False,
                    )
                else:
                    exact_delete = getattr(self._backend, "delete_exact", None)
                    if not callable(exact_delete):
                        raise ControllerCompatibilityError(
                            "backend cannot delete an exact immutable pipeline identity"
                        )
                    result = exact_delete(
                        manifest.program.name,
                        expected_backend_identity=durable_backend_identity,
                        clear_storage=True,
                    )
                    result = result.model_copy(update={"operation_id": transition.operation_id})
                remaining_status, remaining_hash, remaining_identity = (
                    self._observe_backend_deployment(
                        manifest.program.name,
                        expected_deployments={manifest.program_identity: manifest.program},
                    )
                )
                if (
                    remaining_status is not None
                    or remaining_hash is not None
                    or remaining_identity is not None
                ):
                    raise ControllerDriftError("decommission backend deletion postcondition failed")
            except BaseException:
                poison_transition(
                    manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise
            transition = advance_transition(
                manifest.program.name,
                transition.operation_id,
                DeploymentCheckpoint.BACKEND_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
            with release(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
                operation_id=transition.operation_id,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
                result=result,
            ):
                pass
            return result

    def _verify_backend_identity(
        self,
        manifest: DeploymentManifest,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        require_usable: bool,
    ) -> PipelineStatus:
        """Fail closed unless one atomic observation matches durable authority."""

        try:
            status = self._backend.status(manifest.program.name)
            observation_provider = getattr(
                self._backend,
                "deployed_program_observation",
                None,
            )
            if not callable(observation_provider):
                raise RuntimeError("backend atomic content observation is unavailable")
            observed_backend_identity = observation_provider(
                manifest.program.name,
                manifest.program,
                deployment_identity=manifest.program_identity,
            )
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError("deployment ledger/backend drift detected (details redacted)")
            )

        usable_states = {
            PipelineState.STOPPED,
            PipelineState.STANDBY,
            PipelineState.INITIALIZING,
            PipelineState.BOOTSTRAPPING,
            PipelineState.CONCURRENT_BOOTSTRAPPING,
            PipelineState.SYNCHRONIZING,
            PipelineState.REPLAYING,
            PipelineState.PAUSED,
            PipelineState.RUNNING,
            PipelineState.SUSPENDED,
        }
        usable_program_states = {
            None,
            ProgramState.SQL_COMPILED,
            ProgramState.SUCCESS,
        }
        if observed_backend_identity != expected_backend_identity:
            raise ControllerDriftError(
                "deployment ledger/backend drift detected (details redacted)"
            )
        if require_usable and (
            status.state not in usable_states
            or status.program_state not in usable_program_states
            or status.error is not None
        ):
            raise ControllerDriftError(
                "deployment ledger/backend drift detected (details redacted)"
            )
        return status

    def _verify_idempotent_backend(
        self,
        manifest: DeploymentManifest,
        expected_backend_identity: BackendPipelineIdentity,
    ) -> PipelineStatus:
        return self._verify_backend_identity(
            manifest,
            expected_backend_identity=expected_backend_identity,
            require_usable=True,
        )

    def _observe_backend_deployment(
        self,
        pipeline_name: str,
        *,
        expected_deployments: dict[str, CompiledProgram],
    ) -> tuple[
        PipelineStatus | None,
        str | None,
        BackendPipelineIdentity | None,
    ]:
        """Return status/tag and one atomic exact-content id/version read."""

        try:
            status = self._backend.status(pipeline_name)
        except PipelineNotFoundError:
            return None, None, None
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError("backend deployment observation failed (details redacted)")
            )
        try:
            hash_provider = getattr(self._backend, "deployed_program_identity", None)
            if not callable(hash_provider):
                raise RuntimeError("backend hash observation is unavailable")
            deployed_hash = hash_provider(pipeline_name)
            expected_program = (
                None if deployed_hash is None else expected_deployments.get(deployed_hash)
            )
            observed_backend_identity: BackendPipelineIdentity | None = None
            if expected_program is not None:
                observation_provider = getattr(
                    self._backend,
                    "deployed_program_observation",
                    None,
                )
                if not callable(observation_provider):
                    raise RuntimeError("backend atomic content observation is unavailable")
                observed_backend_identity = observation_provider(
                    pipeline_name,
                    expected_program,
                    deployment_identity=deployed_hash,
                )
                if not isinstance(
                    observed_backend_identity,
                    BackendPipelineIdentity,
                ):
                    raise ControllerDriftError(
                        "backend deployment content drift detected (details redacted)"
                    )
        except ControllerDriftError:
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError(
                    "backend deployment hash observation failed (details redacted)"
                )
            )
        if status.state is PipelineState.NOT_FOUND and deployed_hash is None:
            return None, None, None
        return status, deployed_hash, observed_backend_identity

    def _observe_backend_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        """Return one raw physical/version observation or fail closed."""

        try:
            identity_provider = getattr(
                self._backend,
                "deployed_pipeline_identity",
                None,
            )
            if not callable(identity_provider):
                raise RuntimeError("backend physical identity observation is unavailable")
            observed = identity_provider(pipeline_name)
            if observed is not None and not isinstance(observed, BackendPipelineIdentity):
                raise RuntimeError("backend returned an invalid physical identity")
            return observed
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError(
                    "backend physical identity observation failed (details redacted)"
                )
            )

    def _verify_first_create_or_pending(
        self,
        manifest: DeploymentManifest,
    ) -> PipelineStatus | None:
        """Admit absence or an exact stopped first-create commit retry."""

        status, deployed_hash, _backend_identity = self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={manifest.program_identity: manifest.program},
        )
        if status is None:
            return None
        if status.state is PipelineState.STOPPED and deployed_hash == manifest.program_identity:
            return status
        raise ControllerDriftError(
            "first deployment refused an untracked backend pipeline (details redacted)"
        )

    def _verify_transition_backend_or_pending(
        self,
        manifest: DeploymentManifest,
        token: _ValidatedResnapshotToken,
        *,
        current_backend_identity: BackendPipelineIdentity | None,
    ) -> PipelineStatus | None:
        """Admit an exact prior object or reassert an exact stopped target."""

        status, deployed_hash, observed_backend_identity = self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={
                manifest.program_identity: manifest.program,
                token._prior_program_identity: token._prior_program,
            },
        )
        if status is None:
            raise ControllerDriftError(
                "native PostgreSQL CDC transition observed a missing backend"
            )
        if status.state is not PipelineState.STOPPED:
            raise ControllerDriftError(
                "native PostgreSQL CDC transition requires a stopped backend (details redacted)"
            )
        if deployed_hash == manifest.program_identity:
            if (
                current_backend_identity is None
                or observed_backend_identity is None
                or observed_backend_identity.pipeline_id != current_backend_identity.pipeline_id
            ):
                raise ControllerDriftError(
                    "native PostgreSQL CDC transition observed target object drift"
                )
            return status
        if deployed_hash == token._prior_program_identity:
            if (
                current_backend_identity is None
                or observed_backend_identity != current_backend_identity
            ):
                raise ControllerDriftError(
                    "native PostgreSQL CDC transition observed prior id/version drift"
                )
            return None
        raise ControllerDriftError(
            "native PostgreSQL CDC transition observed an unrelated backend (details redacted)"
        )

    def _verify_non_native_transition_backend_or_pending(
        self,
        manifest: DeploymentManifest,
        *,
        current_backend_identity: BackendPipelineIdentity | None,
    ) -> PipelineStatus | None:
        """Fence a normal generation advance against deletion and core ABA.

        The durable id/version proves an unchanged prior object even though the
        older compiled program is not retained by the ledger. An uncertain
        target PUT is accepted only as a pending value on that same immutable
        pipeline UUID and is always causally reasserted by :meth:`apply`.
        """

        if current_backend_identity is None:
            raise ControllerDriftError("deployment ledger has no trusted prior backend id/version")
        status, deployed_hash, exact_target_identity = self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={manifest.program_identity: manifest.program},
        )
        if status is None:
            raise ControllerDriftError("generation transition observed a missing backend")
        raw_identity = self._observe_backend_pipeline_identity(manifest.program.name)
        if raw_identity is None:
            raise ControllerDriftError(
                "generation transition could not authenticate backend id/version"
            )
        if deployed_hash == manifest.program_identity:
            if exact_target_identity is None or raw_identity != exact_target_identity:
                raise ControllerDriftError(
                    "generation transition target observation was not stable"
                )
            if exact_target_identity.pipeline_id != current_backend_identity.pipeline_id:
                raise ControllerDriftError(
                    "generation transition target has a different backend object"
                )
            return status
        if raw_identity != current_backend_identity:
            raise ControllerDriftError("generation transition observed backend id/version drift")
        return None

    def apply(
        self,
        manifest: DeploymentManifest,
        *,
        replace: bool = True,
        wait: bool = True,
        resnapshot_token: PostgresResnapshotToken | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentResult:
        """Validate and deploy exactly one manifest under exclusive ownership.

        The operation identity and epochs are explicit crash-recovery
        authority. They are never inferred from a durable in-progress row. A
        native resnapshot token remains the immutable proof of the destructive
        reset; after an interrupted APPLY, the caller supplies the operation's
        current epochs separately so that proof does not become unusable merely
        because ownership advanced.
        """

        if replace is not True or wait is not True:
            raise ControllerCompatibilityError(
                "deployment controller requires replace=True and wait=True"
            )
        recovery_values = (
            resume_operation_id,
            expected_owner_epoch,
            expected_state_epoch,
        )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "apply first-dispatch operation UUID cannot also be recovery authority"
            )
        if operation_id is not None and resnapshot_token is not None:
            raise ControllerCompatibilityError(
                "a resnapshot apply resumes the token operation rather than starting a new UUID"
            )
        if any(value is not None for value in recovery_values) and not all(
            value is not None for value in recovery_values
        ):
            raise ControllerCompatibilityError(
                "apply recovery requires operation UUID, owner epoch, and state epoch"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        with self._exclusive_lock(manifest.program.name) as control_connection:
            begin_transition = self._ledger_method("begin_transition", control_connection)
            ledger_verify = self._ledger_method("verify", control_connection)
            ledger_admit = self._ledger_method("admit", control_connection)
            # Runtime admission is checked before even an idempotent receipt
            # can authorize managed native CDC. A completed operation must not
            # become a bypass after its exact runtime is disqualified.
            self._validate_live_runtime(manifest)
            if operation_id is not None:
                inspect_completion = self._ledger_method(
                    "inspect_completion",
                    control_connection,
                )
                receipt = inspect_completion(operation_id)
                if receipt is not None:
                    if not isinstance(receipt, DeploymentCompletionReceipt):
                        raise DeploymentLedgerError("deployment receipt has an unsupported type")
                    target_ids = _manifest_postgres_pipeline_ids(manifest)
                    if (
                        not receipt.matches_intent(
                            pipeline_name=manifest.program.name,
                            operation_kind=DeploymentOperationKind.APPLY,
                            source_generation=receipt.source_generation,
                            source_manifest_hash=receipt.source_manifest_hash,
                            source_postgres_pipeline_ids=receipt.source_postgres_pipeline_ids,
                            target_generation=manifest.generation,
                            target_manifest_hash=manifest.manifest_hash,
                            target_postgres_pipeline_ids=target_ids,
                        )
                        or receipt.deployment_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "deployment operation UUID was reused with a conflicting intent"
                        )
                    return receipt.deployment_result
            try:
                observed_source_schema = self._source_schema_inspector(manifest)
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "source schema could not be re-observed before deployment"
                    )
                )
            if observed_source_schema != manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "observed source schema does not match the immutable manifest"
                )
            self._revalidate_postgres_preflight(manifest)
            observed_target_ids = (
                self._verify_postgres_state_reset(manifest)
                if manifest.requires_native_postgres_cdc
                else ()
            )
            target_pipeline_ids = _manifest_postgres_pipeline_ids(manifest)
            takeover_token: _ValidatedResnapshotToken | None = None
            token_required = manifest.requires_native_postgres_cdc and manifest.generation > 1
            if token_required and resnapshot_token is None:
                # An already-serving exact retry needs no destructive proof.
                # Every non-idempotent native transition must authenticate its
                # reset operation before a new ledger operation is created.
                try:
                    ledger_verify(
                        manifest.program.name,
                        manifest.generation,
                        manifest.manifest_hash,
                        postgres_pipeline_ids=target_pipeline_ids,
                    )
                except StaleDeploymentGenerationError:
                    raise
                except (ControllerDriftError, DeploymentLedgerError):
                    self._validate_resnapshot_token(
                        None,
                        pipeline_name=manifest.program.name,
                        target_generation=manifest.generation,
                        target_manifest_hash=manifest.manifest_hash,
                        target_program_identity=manifest.program_identity,
                    )
            if resnapshot_token is not None:
                takeover_token = self._validate_resnapshot_token(
                    resnapshot_token,
                    pipeline_name=manifest.program.name,
                    target_generation=manifest.generation,
                    target_manifest_hash=manifest.manifest_hash,
                    target_program_identity=manifest.program_identity,
                )
                completion_name = (
                    "inspect_completion_on_connection"
                    if control_connection is not None
                    else "inspect_completion"
                )
                if callable(getattr(self._ledger, completion_name, None)):
                    receipt = self._ledger_method(
                        "inspect_completion",
                        control_connection,
                    )(takeover_token._operation_id)
                    if receipt is not None:
                        if not isinstance(receipt, DeploymentCompletionReceipt):
                            raise DeploymentLedgerError(
                                "deployment receipt has an unsupported type"
                            )
                        if (
                            not receipt.matches_intent(
                                pipeline_name=manifest.program.name,
                                operation_kind=DeploymentOperationKind.RESNAPSHOT,
                                source_generation=takeover_token._prior_generation,
                                source_manifest_hash=takeover_token._prior_manifest_hash,
                                source_postgres_pipeline_ids=takeover_token._prior_pipeline_ids,
                                target_generation=manifest.generation,
                                target_manifest_hash=manifest.manifest_hash,
                                target_postgres_pipeline_ids=target_pipeline_ids,
                            )
                            or receipt.deployment_result is None
                        ):
                            raise DeploymentGenerationConflictError(
                                "resnapshot operation UUID has a conflicting completion"
                            )
                        return receipt.deployment_result
            if (
                takeover_token is not None
                and resume_operation_id is not None
                and resume_operation_id != takeover_token._operation_id
            ):
                raise ControllerCompatibilityError(
                    "apply recovery operation does not match the resnapshot proof"
                )
            transition_operation_id = (
                takeover_token._operation_id
                if resume_operation_id is None and takeover_token is not None
                else resume_operation_id
            )
            transition_owner_epoch = (
                takeover_token._owner_epoch
                if expected_owner_epoch is None and takeover_token is not None
                else expected_owner_epoch
            )
            transition_state_epoch = (
                takeover_token._state_epoch
                if expected_state_epoch is None and takeover_token is not None
                else expected_state_epoch
            )
            durable_transition = begin_transition(
                manifest.program.name,
                DeploymentPhase.APPLYING,
                manifest.generation,
                manifest.manifest_hash,
                source_generation=(
                    None if takeover_token is None else takeover_token._prior_generation
                ),
                source_manifest_hash=(
                    None if takeover_token is None else takeover_token._prior_manifest_hash
                ),
                source_postgres_pipeline_ids=(
                    () if takeover_token is None else takeover_token._prior_pipeline_ids
                ),
                target_postgres_pipeline_ids=target_pipeline_ids,
                operation_kind=(
                    DeploymentOperationKind.APPLY
                    if takeover_token is None
                    else DeploymentOperationKind.RESNAPSHOT
                ),
                resume_operation_id=transition_operation_id,
                expected_owner_epoch=transition_owner_epoch,
                expected_state_epoch=transition_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            if not isinstance(durable_transition, DeploymentTransition):
                raise ControllerDriftError(
                    "deployment apply did not acquire durable transition authority"
                )
            with ledger_admit(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            ) as admission:
                if (
                    admission.apply_required
                    and admission.operation_id != durable_transition.operation_id
                ):
                    raise ControllerDriftError(
                        "deployment apply operation identity changed under its ledger fence"
                    )
                if not admission.apply_required:
                    backend_identity = admission.current_backend_identity
                    if backend_identity is None:
                        raise ControllerDriftError(
                            "deployment ledger has no trusted backend id/version"
                        )
                    status = self._verify_idempotent_backend(
                        manifest,
                        backend_identity,
                    )
                    idempotent_result = DeploymentResult(
                        pipeline_name=manifest.program.name,
                        operation_id=durable_transition.operation_id,
                        deployment_identity=manifest.program_identity,
                        backend_pipeline_id=backend_identity.pipeline_id,
                        backend_pipeline_version=backend_identity.pipeline_version,
                        replaced=False,
                        applied=False,
                        generation=manifest.generation,
                        status=status,
                    )
                    if durable_transition.operation_id is not None:
                        admission.record_idempotent_terminal_result(
                            durable_transition,
                            idempotent_result,
                        )
                    return idempotent_result
                is_native_transition = bool(
                    admission.current_postgres_pipeline_ids or target_pipeline_ids
                )
                pending_status: PipelineStatus | None = None
                if admission.current_generation is None:
                    pending_status = self._verify_first_create_or_pending(manifest)
                    if target_pipeline_ids:
                        if manifest.generation != 1:
                            raise ControllerCompatibilityError(
                                "the first native PostgreSQL CDC deployment must use generation 1"
                            )
                        if observed_target_ids != target_pipeline_ids:
                            raise ControllerCompatibilityError(
                                "PostgreSQL CDC state identity verification failed"
                            )
                elif is_native_transition:
                    if manifest.generation not in {
                        admission.current_generation,
                        admission.current_generation + 1,
                    }:
                        raise ControllerCompatibilityError(
                            "native PostgreSQL CDC generations must advance exactly once"
                        )
                    token = takeover_token
                    if token is None:
                        raise ControllerCompatibilityError(
                            "native transition lacks resnapshot takeover authority"
                        )
                    if (
                        token._prior_generation != admission.current_generation
                        or token._prior_manifest_hash != admission.current_manifest_hash
                    ):
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match prior ledger admission"
                        )
                    if token._operation_id != admission.operation_id:
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match the durable operation identity"
                        )
                    if token._prior_pipeline_ids != admission.current_postgres_pipeline_ids:
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match prior connector ownership"
                        )
                    if (
                        token._target_pipeline_ids != observed_target_ids
                        or observed_target_ids != target_pipeline_ids
                    ):
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match connector state identity"
                        )
                    pending_status = self._verify_transition_backend_or_pending(
                        manifest,
                        token,
                        current_backend_identity=admission.current_backend_identity,
                    )
                else:
                    pending_status = self._verify_non_native_transition_backend_or_pending(
                        manifest,
                        current_backend_identity=admission.current_backend_identity,
                    )
                # A target observed after an uncertain prior ledger commit is
                # never adopted as authority. Reassert it through a fresh,
                # causal exact PUT and bind that response below.
                replacing = admission.current_generation is not None or pending_status is not None
                admission.poison_if_aborted()
                result = self._backend.deploy(
                    manifest.program,
                    deployment_identity=manifest.program_identity,
                    replace=replacing,
                    wait=True,
                )
                try:
                    if (
                        result.backend_pipeline_id is None
                        or result.backend_pipeline_version is None
                    ):
                        raise ValueError("causal backend id/version is absent")
                    backend_identity = BackendPipelineIdentity(
                        pipeline_id=result.backend_pipeline_id,
                        pipeline_version=result.backend_pipeline_version,
                    )
                except (TypeError, ValueError):
                    raise ControllerDriftError(
                        "backend deploy returned no causal id/version (details redacted)"
                    ) from None
                try:
                    verified_status = self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=backend_identity,
                        require_usable=True,
                    )
                except ControllerDriftError:
                    raise
                admission.record_backend_identity(backend_identity)
                terminal_result = result.model_copy(
                    update={
                        "operation_id": admission.operation_id,
                        "deployment_identity": manifest.program_identity,
                        "applied": True,
                        "generation": manifest.generation,
                        "status": verified_status,
                    }
                )
                admission.record_terminal_result(terminal_result)
                return terminal_result


__all__ = [
    "ControllerCompatibilityError",
    "ControllerDriftError",
    "ControllerLock",
    "ControllerOwnershipError",
    "DeploymentAdmission",
    "DeploymentCheckpoint",
    "DeploymentCompletionReceipt",
    "DeploymentController",
    "DeploymentGenerationConflictError",
    "DeploymentLedger",
    "DeploymentLedgerError",
    "DeploymentManifest",
    "DeploymentOperationKind",
    "DeploymentPhase",
    "DeploymentTransition",
    "PostgresAdvisoryLock",
    "PostgresDeploymentLedger",
    "PostgresPreflightEvidence",
    "PostgresPreflightFact",
    "PostgresResnapshotToken",
    "StaleDeploymentGenerationError",
]
