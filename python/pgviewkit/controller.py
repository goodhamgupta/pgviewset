"""Single-owner deployment controller.

FastAPI workers are deliberately not deployment owners.  Operators run this
controller from a migration, release job, or dedicated singleton process.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Literal, NoReturn, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .backend import Backend, BackendPipelineIdentity
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeIdentity,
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
        "_pipeline_name",
        "_prior_generation",
        "_prior_manifest_hash",
        "_prior_pipeline_ids",
        "_prior_program",
        "_prior_program_identity",
        "_target_generation",
        "_target_manifest_hash",
        "_target_pipeline_ids",
        "_target_program_identity",
    )

    def __init__(
        self,
        *,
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

    body_state: _ExceptionState | None = None
    try:
        with connectable.connect() as connection:
            try:
                yield connection
            except BaseException as exc:
                body_state = _exception_state(exc)
                raise
    except BaseException as exc:
        if body_errors:
            primary = body_errors[0]
            _raise_preserving_exception_state(
                primary,
                body_state or _exception_state(primary),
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


_PREFLIGHT_CHECKS: tuple[tuple[str, Literal["error", "warning"]], ...] = (
    ("session_user_matches_uri", "error"),
    ("session_database_matches_uri", "error"),
    ("control_system_identity", "error"),
    ("control_checkpoint_identity", "error"),
    ("database_oid_identity", "error"),
    ("source_table_oid_identity", "error"),
    ("publication_oid_identity", "error"),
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
    _target_backend_identity: BackendPipelineIdentity | None = None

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


@dataclass(frozen=True, slots=True)
class _ManifestBackendFence:
    status: PipelineStatus
    backend_identity: BackendPipelineIdentity


@runtime_checkable
class DeploymentLedger(Protocol):
    """Durable compare-and-set fence for deployment generations."""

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
                    acquired = bool(
                        connection.execute(
                            text(f"SELECT {acquire_function}(:key)"),
                            {"key": key},
                        ).scalar_one()
                    )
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
                        released = bool(
                            connection.execute(
                                text(f"SELECT {release_function}(:key)"),
                                {"key": key},
                            ).scalar_one()
                        )
                        if not released:
                            raise RuntimeError("advisory unlock returned false")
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
    def setup_sql(self) -> str:
        return "\n\n".join(self.setup_statements) + "\n"

    @property
    def setup_statements(self) -> tuple[str, ...]:
        schema = quote_postgres_identifier(self.schema)
        table = self.qualified_table
        ownership_table = self.qualified_ownership_table
        return (
            f"CREATE SCHEMA IF NOT EXISTS {schema};",
            (
                f"CREATE TABLE IF NOT EXISTS {table} (\n"
                "    pipeline_name TEXT PRIMARY KEY,\n"
                "    generation BIGINT NOT NULL CHECK (generation > 0),\n"
                "    manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    backend_pipeline_id UUID NOT NULL,\n"
                "    backend_pipeline_version BIGINT NOT NULL "
                "CHECK (backend_pipeline_version > 0),\n"
                "    decommissioned BOOLEAN NOT NULL DEFAULT FALSE,\n"
                "    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
                ");"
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
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                "decommissioned BOOLEAN NOT NULL DEFAULT FALSE;"
            ),
            (
                f"CREATE TABLE IF NOT EXISTS {ownership_table} (\n"
                "    pipeline_id NUMERIC(20, 0) PRIMARY KEY "
                "CHECK (pipeline_id >= 0 AND pipeline_id <= 18446744073709551615),\n"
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
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        select_sql = text(
            "SELECT generation, manifest_hash, backend_pipeline_id, "
            "backend_pipeline_version, decommissioned "
            f"FROM {self.qualified_table} "
            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
        )
        upsert_sql = text(
            f"INSERT INTO {self.qualified_table} "
            "(pipeline_name, generation, manifest_hash, backend_pipeline_id, "
            "backend_pipeline_version, applied_at) "
            "VALUES (:pipeline_name, :generation, :manifest_hash, "
            ":backend_pipeline_id, :backend_pipeline_version, CURRENT_TIMESTAMP) "
            "ON CONFLICT (pipeline_name) DO UPDATE SET "
            "generation = EXCLUDED.generation, "
            "manifest_hash = EXCLUDED.manifest_hash, "
            "backend_pipeline_id = EXCLUDED.backend_pipeline_id, "
            "backend_pipeline_version = EXCLUDED.backend_pipeline_version, "
            "decommissioned = FALSE, "
            "applied_at = EXCLUDED.applied_at"
        )
        ownership_table = self.qualified_ownership_table
        select_owned_sql = text(
            "SELECT pipeline_id, generation, manifest_hash "
            f"FROM {ownership_table} "
            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
        )
        select_owner_sql = text(
            "SELECT pipeline_name, generation, manifest_hash "
            f"FROM {ownership_table} "
            "WHERE pipeline_id = :pipeline_id FOR UPDATE"
        )
        upsert_owner_sql = text(
            f"INSERT INTO {ownership_table} "
            "(pipeline_id, pipeline_name, generation, manifest_hash, claimed_at) "
            "VALUES (:pipeline_id, :pipeline_name, :generation, :manifest_hash, "
            "CURRENT_TIMESTAMP) "
            "ON CONFLICT (pipeline_id) DO UPDATE SET "
            "pipeline_name = EXCLUDED.pipeline_name, "
            "generation = EXCLUDED.generation, "
            "manifest_hash = EXCLUDED.manifest_hash, "
            "claimed_at = EXCLUDED.claimed_at"
        )
        delete_owner_sql = text(
            f"DELETE FROM {ownership_table} "
            "WHERE pipeline_id = :pipeline_id AND pipeline_name = :pipeline_name"
        )
        target_ids = tuple(sorted(postgres_pipeline_ids))
        if len(set(target_ids)) != len(target_ids) or any(
            item < 0 or item >= 1 << 64 for item in target_ids
        ):
            raise DeploymentLedgerError("PostgreSQL CDC ownership identities are invalid")

        body_errors: list[BaseException] = []
        with _redacted_ledger_connection(
            self.connectable,
            body_errors=body_errors,
            failure_message="deployment ledger admission failed (details redacted)",
        ) as connection:
            transaction = connection.begin()
            try:
                row = (
                    connection.execute(
                        select_sql,
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                owned_rows = tuple(
                    connection.execute(
                        select_owned_sql,
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
            except Exception:
                transaction.rollback()
                _raise_detached_controller_error(
                    DeploymentLedgerError("deployment ledger read failed (details redacted)")
                )

            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
            current_decommissioned = False if row is None else bool(row["decommissioned"])
            current_backend_id = None if row is None else row["backend_pipeline_id"]
            current_backend_version = None if row is None else row["backend_pipeline_version"]
            if (current_backend_id is None) != (current_backend_version is None):
                transaction.rollback()
                raise DeploymentLedgerError(
                    "deployment ledger has an incomplete backend id/version"
                )
            try:
                if current_backend_id is None:
                    current_backend_identity = None
                else:
                    if not isinstance(current_backend_version, int) or isinstance(
                        current_backend_version, bool
                    ):
                        raise ValueError
                    current_backend_identity = BackendPipelineIdentity(
                        pipeline_id=str(current_backend_id),
                        pipeline_version=current_backend_version,
                    )
            except (TypeError, ValueError):
                transaction.rollback()
                raise DeploymentLedgerError(
                    "deployment ledger has an invalid backend id/version"
                ) from None
            current_ids = tuple(sorted(int(item["pipeline_id"]) for item in owned_rows))
            if current_generation is None and current_ids:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership exists without a deployment ledger row"
                )
            if current_generation is not None and any(
                int(item["generation"]) != current_generation
                or str(item["manifest_hash"]) != current_hash
                for item in owned_rows
            ):
                transaction.rollback()
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership does not match the deployment ledger"
                )
            if current_generation is not None and generation < current_generation:
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"deployment generation {generation} is older than applied "
                    f"generation {current_generation} for pipeline {pipeline_name!r}"
                )
            if current_decommissioned:
                transaction.rollback()
                raise StaleDeploymentGenerationError(
                    f"pipeline {pipeline_name!r} was permanently decommissioned"
                )
            if current_generation == generation and current_hash != manifest_hash:
                transaction.rollback()
                raise DeploymentGenerationConflictError(
                    f"deployment generation {generation} was reused with a different "
                    f"manifest for pipeline {pipeline_name!r}"
                )
            if current_generation is not None and current_backend_identity is None:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "legacy deployment ledger row has no trusted backend id/version"
                )
            try:
                for pipeline_id in sorted(set(current_ids).union(target_ids)):
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
                    )
                for pipeline_id in target_ids:
                    owner = (
                        connection.execute(
                            select_owner_sql,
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
            if current_generation == generation and current_ids != target_ids:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership does not match the idempotent manifest"
                )

            admission = DeploymentAdmission(
                apply_required=current_generation != generation,
                current_generation=current_generation,
                current_manifest_hash=current_hash,
                current_postgres_pipeline_ids=current_ids,
                current_decommissioned=current_decommissioned,
                current_backend_identity=current_backend_identity,
            )
            try:
                yield admission
            except BaseException as exc:
                body_errors.append(exc)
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
                        connection.execute(
                            upsert_sql,
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "manifest_hash": manifest_hash,
                                "backend_pipeline_id": (target_backend_identity.pipeline_id),
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                            },
                        )
                        for pipeline_id in target_ids:
                            connection.execute(
                                upsert_owner_sql,
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                },
                            )
                        for pipeline_id in set(current_ids).difference(target_ids):
                            connection.execute(
                                delete_owner_sql,
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                },
                            )
                    transaction.commit()
                except Exception:
                    transaction.rollback()
                    _raise_detached_controller_error(
                        DeploymentLedgerError(
                            "deployment ledger update failed after backend deployment "
                            "(details redacted; retry the same manifest)"
                        )
                    )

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
    ) -> tuple[Any | None, tuple[Any, ...]]:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        try:
            row = (
                connection.execute(
                    text(
                        "SELECT generation, manifest_hash, backend_pipeline_id, "
                        "backend_pipeline_version, decommissioned "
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
                        "SELECT pipeline_id, generation, manifest_hash "
                        f"FROM {self.qualified_ownership_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                .mappings()
                .all()
            )
        except Exception:
            _raise_detached_controller_error(
                DeploymentLedgerError("deployment ledger verification failed (details redacted)")
            )
        return row, ownership_rows

    def verify_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify an exact admission using a caller-owned database session."""

        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        row, ownership_rows = self._read_deployment_state(connection, pipeline_name)
        if (
            row is None
            or int(row["generation"]) != generation
            or str(row["manifest_hash"]) != manifest_hash
            or bool(row["decommissioned"])
            or row["backend_pipeline_id"] is None
            or row["backend_pipeline_version"] is None
        ):
            raise ControllerDriftError("deployment ledger does not admit the exact manifest")
        observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
        if observed_ids != expected_ids or any(
            int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
            for item in ownership_rows
        ):
            raise ControllerDriftError("PostgreSQL CDC ownership does not admit the exact manifest")
        try:
            return BackendPipelineIdentity(
                pipeline_id=str(row["backend_pipeline_id"]),
                pipeline_version=int(row["backend_pipeline_version"]),
            )
        except (TypeError, ValueError, OverflowError):
            raise ControllerDriftError("deployment ledger backend id/version is invalid") from None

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
    ) -> bool:
        """Recognize either an exact active admission or its exact tombstone."""

        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        try:
            with self.connectable.connect() as connection:
                row, ownership_rows = self._read_deployment_state(connection, pipeline_name)
        except (ControllerDriftError, DeploymentLedgerError):
            raise
        except Exception:
            _raise_detached_controller_error(
                DeploymentLedgerError("deployment ledger verification failed (details redacted)")
            )
        if (
            row is None
            or int(row["generation"]) != generation
            or str(row["manifest_hash"]) != manifest_hash
            or row["backend_pipeline_id"] is None
            or row["backend_pipeline_version"] is None
        ):
            raise ControllerDriftError("deployment ledger does not admit the exact manifest")
        observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
        ownership_matches = observed_ids == expected_ids and not any(
            int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
            for item in ownership_rows
        )
        if bool(row["decommissioned"]):
            if ownership_rows:
                raise ControllerDriftError(
                    "decommissioned deployment retains PostgreSQL CDC ownership"
                )
            return True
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
    ) -> Iterator[None]:
        """Delete an exact ledger/ownership admission after backend cleanup."""

        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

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
                row = (
                    connection.execute(
                        text(
                            "SELECT generation, manifest_hash, backend_pipeline_id, "
                            "backend_pipeline_version, decommissioned "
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
                            "SELECT pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
                observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
                if (
                    row is None
                    or int(row["generation"]) != generation
                    or str(row["manifest_hash"]) != manifest_hash
                    or row["backend_pipeline_id"] is None
                    or row["backend_pipeline_version"] is None
                    or bool(row["decommissioned"])
                    or observed_ids != expected_ids
                    or any(
                        int(item["generation"]) != generation
                        or str(item["manifest_hash"]) != manifest_hash
                        for item in ownership_rows
                    )
                ):
                    raise ControllerDriftError(
                        "decommission requires the exact ledger and ownership admission"
                    )
                for pipeline_id in expected_ids:
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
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
                        "SET decommissioned = TRUE, applied_at = CURRENT_TIMESTAMP "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND generation = :generation "
                        "AND manifest_hash = :manifest_hash "
                        "AND decommissioned = FALSE"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "generation": generation,
                        "manifest_hash": manifest_hash,
                    },
                )
                if updated.rowcount != 1:
                    raise ControllerDriftError(
                        "decommission ledger release lost its exact admission"
                    )
                transaction.commit()
            except BaseException:
                transaction.rollback()
                raise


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

    def _validate_live_runtime(self, manifest: DeploymentManifest) -> None:
        observed_identity: RuntimeIdentity
        if manifest.requires_native_postgres_cdc:
            provider = getattr(self._backend, "capabilities", None)
            if not callable(provider):
                raise UnsupportedRuntimeCapabilityError(
                    "backend cannot verify required native PostgreSQL CDC support",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={"capability": _NATIVE_CDC_PROBE_SCOPE, "state": "unknown"},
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
                        },
                        retryable=exc.retryable,
                    )
                )
            if report.native_postgres_cdc is not NativePostgresCdcCapability.VERIFIED:
                raise UnsupportedRuntimeCapabilityError(
                    f"Feldera native PostgreSQL CDC capability is not verified: {report.reason}",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={
                        "capability": _NATIVE_CDC_PROBE_SCOPE,
                        "state": report.native_postgres_cdc.value,
                        "runtime": report.identity.model_dump(mode="json"),
                    },
                )
            observed_identity = report.identity
        else:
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
        with self._lock.acquire(manifest.program.name):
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
            with self._ledger.admit(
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
        """Return status only when ledger and backend still match the manifest."""

        with self._admit_read_manifest(
            manifest,
            require_usable_backend=False,
        ) as fence:
            return fence.status

    @contextmanager
    def _admit_read_manifest(
        self,
        manifest: DeploymentManifest,
        *,
        require_usable_backend: bool,
    ) -> Iterator[_ManifestBackendFence]:
        """Hold a concurrent read lease across one exact backend operation."""

        self._validate_manifest_structure(manifest)
        shared_lock = getattr(self._lock, "acquire_shared", None)
        ledger_verify = getattr(self._ledger, "verify", None)
        if not callable(shared_lock) or not callable(ledger_verify):
            raise ControllerCompatibilityError(
                "prepared reads require shared controller locks and read-only ledger verification"
            )
        shared_connection_lock = getattr(
            self._lock,
            "acquire_shared_connection",
            None,
        )
        ledger_verify_on_connection = getattr(
            self._ledger,
            "verify_on_connection",
            None,
        )
        lock_connectable = getattr(self._lock, "connectable", None)
        ledger_connectable = getattr(self._ledger, "connectable", None)
        if (
            lock_connectable is not None
            and lock_connectable is ledger_connectable
            and callable(shared_connection_lock)
            and callable(ledger_verify_on_connection)
        ):
            with shared_connection_lock(manifest.program.name) as connection:
                expected_backend_identity = ledger_verify_on_connection(
                    connection,
                    manifest.program.name,
                    manifest.generation,
                    manifest.manifest_hash,
                    postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
                )
                if not isinstance(expected_backend_identity, BackendPipelineIdentity):
                    raise ControllerDriftError(
                        "deployment ledger has no trusted backend id/version"
                    )
                yield _ManifestBackendFence(
                    status=self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=expected_backend_identity,
                        require_usable=require_usable_backend,
                    ),
                    backend_identity=expected_backend_identity,
                )
            return
        with shared_lock(manifest.program.name):
            expected_backend_identity = ledger_verify(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            )
            if not isinstance(expected_backend_identity, BackendPipelineIdentity):
                raise ControllerDriftError("deployment ledger has no trusted backend id/version")
            yield _ManifestBackendFence(
                status=self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=expected_backend_identity,
                    require_usable=require_usable_backend,
                ),
                backend_identity=expected_backend_identity,
            )

    def execute_for_manifest(
        self,
        manifest: DeploymentManifest,
        operation: Callable[[], Any],
    ) -> Any:
        """Execute one synchronous backend read inside the exact manifest fence."""

        with self._admit_read_manifest(
            manifest,
            require_usable_backend=True,
        ) as fence:
            status = fence.status
            if status.state not in {PipelineState.RUNNING, PipelineState.PAUSED}:
                raise InvalidPipelineStateError(
                    "pipeline must be running or paused to execute a prepared read",
                    operation="query",
                    pipeline_name=manifest.program.name,
                    details={"state": status.state.value},
                )
            result = operation()
            # Feldera tags are replayable metadata.  Re-observe live executable
            # content and serving state after the data callback so an
            # out-of-band stop/patch/start race cannot return results produced
            # by a different program under the old tags.
            post_status = self._verify_backend_identity(
                manifest,
                expected_backend_identity=fence.backend_identity,
                require_usable=True,
            )
            if post_status.state not in {
                PipelineState.RUNNING,
                PipelineState.PAUSED,
            }:
                raise ControllerDriftError(
                    "backend serving state changed during a prepared read (details redacted)"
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
    ) -> PostgresResnapshotToken:
        """Reset an exact stopped source generation for one verified transition."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "connector reset requires destructive_acknowledged=True"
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
        ledger_verify = getattr(self._ledger, "verify", None)
        if not callable(ledger_verify):
            raise ControllerCompatibilityError(
                "connector reset requires read-only ledger verification"
            )
        with self._lock.acquire(prior_manifest.program.name):
            self._validate_live_runtime(target_manifest)
            durable_backend_identity = ledger_verify(
                prior_manifest.program.name,
                prior_manifest.generation,
                prior_manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(prior_manifest),
            )
            if not isinstance(durable_backend_identity, BackendPipelineIdentity):
                raise ControllerDriftError("deployment ledger has no trusted backend id/version")
            status, deployed_hash, observed_backend_identity = self._observe_backend_deployment(
                prior_manifest.program.name,
                expected_deployments={
                    prior_manifest.program_identity: prior_manifest.program,
                    target_manifest.program_identity: target_manifest.program,
                },
            )
            if status is None:
                raise ControllerDriftError("connector reset observed a missing backend deployment")
            allowed_hashes = {
                prior_manifest.program_identity,
                target_manifest.program_identity,
            }
            if status.state is not PipelineState.STOPPED or deployed_hash not in allowed_hashes:
                raise ControllerCompatibilityError(
                    "connector reset requires a stopped prior or pending target deployment"
                )
            if (
                deployed_hash == prior_manifest.program_identity
                and observed_backend_identity != durable_backend_identity
            ):
                raise ControllerDriftError("connector reset observed backend id/version drift")
            if deployed_hash == target_manifest.program_identity and (
                observed_backend_identity is None
                or observed_backend_identity.pipeline_id != durable_backend_identity.pipeline_id
            ):
                raise ControllerDriftError(
                    "connector reset observed a different pending target object"
                )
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
                raise ControllerCompatibilityError(
                    "PostgreSQL CDC state reset identity verification failed"
                )
            # A changed target identity is never deleted implicitly: it must
            # already be clean. Ownership admission during apply prevents a
            # different PgViewKit pipeline from claiming it concurrently.
            target_ids = self._verify_postgres_state_reset(target_manifest)
            return PostgresResnapshotToken(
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
    ) -> DeletionResult:
        """Delete an exact stopped backend and release physical CDC ownership."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "decommission requires destructive_acknowledged=True"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        release = getattr(self._ledger, "release", None)
        if not callable(release):
            raise ControllerCompatibilityError(
                "decommission requires an exact atomic ledger release"
            )
        ledger_verify = getattr(self._ledger, "verify", None)
        if not callable(ledger_verify):
            raise ControllerCompatibilityError(
                "decommission requires read-only ledger verification"
            )
        ledger_is_decommissioned = getattr(self._ledger, "is_decommissioned", None)
        if not callable(ledger_is_decommissioned):
            raise ControllerCompatibilityError(
                "decommission requires exact tombstone recovery support"
            )
        pipeline_ids = _manifest_postgres_pipeline_ids(manifest)
        with self._lock.acquire(manifest.program.name):
            already_decommissioned = ledger_is_decommissioned(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
            )
            if already_decommissioned:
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
                    existed=False,
                    storage_cleared=False,
                )
            self._validate_live_runtime(manifest)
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
            durable_backend_identity = ledger_verify(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
            )
            if not isinstance(durable_backend_identity, BackendPipelineIdentity):
                raise ControllerDriftError("deployment ledger has no trusted backend id/version")
            status, deployed_hash, observed_backend_identity = self._observe_backend_deployment(
                manifest.program.name,
                expected_deployments={manifest.program_identity: manifest.program},
            )
            if status is not None and (
                status.state is not PipelineState.STOPPED
                or deployed_hash != manifest.program_identity
                or observed_backend_identity != durable_backend_identity
            ):
                raise ControllerDriftError(
                    "decommission requires the exact stopped backend deployment (details redacted)"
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
                    _raise_detached_controller_error(
                        ControllerCompatibilityError(
                            "decommission could not reset PostgreSQL CDC state (details redacted)"
                        )
                    )
                observed_ids = self._verify_postgres_configs_reset(configs)
                if observed_ids != tuple(sorted(reset_ids)):
                    raise ControllerCompatibilityError(
                        "decommission connector-state identity verification failed"
                    )
            result = (
                DeletionResult(
                    pipeline_name=manifest.program.name,
                    existed=False,
                    storage_cleared=False,
                )
                if status is None
                else self._backend.delete(
                    manifest.program.name,
                    clear_storage=True,
                    missing_ok=False,
                )
            )
            with release(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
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
    ) -> DeploymentResult:
        """Validate and deploy exactly one manifest under exclusive ownership."""

        if replace is not True or wait is not True:
            raise ControllerCompatibilityError(
                "deployment controller requires replace=True and wait=True"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        with self._lock.acquire(manifest.program.name):
            self._validate_live_runtime(manifest)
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
            with self._ledger.admit(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            ) as admission:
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
                    return DeploymentResult(
                        pipeline_name=manifest.program.name,
                        deployment_identity=manifest.program_identity,
                        backend_pipeline_id=backend_identity.pipeline_id,
                        backend_pipeline_version=backend_identity.pipeline_version,
                        replaced=False,
                        applied=False,
                        generation=manifest.generation,
                        status=status,
                    )
                target_pipeline_ids = _manifest_postgres_pipeline_ids(manifest)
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
                    if manifest.generation != admission.current_generation + 1:
                        raise ControllerCompatibilityError(
                            "native PostgreSQL CDC generations must advance exactly once"
                        )
                    token = self._validate_resnapshot_token(
                        resnapshot_token,
                        pipeline_name=manifest.program.name,
                        target_generation=manifest.generation,
                        target_manifest_hash=manifest.manifest_hash,
                        target_program_identity=manifest.program_identity,
                        prior_generation=admission.current_generation,
                        prior_manifest_hash=admission.current_manifest_hash,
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
                verified_status = self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=backend_identity,
                    require_usable=True,
                )
                admission.record_backend_identity(backend_identity)
                return result.model_copy(
                    update={
                        "deployment_identity": manifest.program_identity,
                        "applied": True,
                        "generation": manifest.generation,
                        "status": verified_status,
                    }
                )


__all__ = [
    "ControllerCompatibilityError",
    "ControllerDriftError",
    "ControllerLock",
    "ControllerOwnershipError",
    "DeploymentAdmission",
    "DeploymentController",
    "DeploymentGenerationConflictError",
    "DeploymentLedger",
    "DeploymentLedgerError",
    "DeploymentManifest",
    "PostgresAdvisoryLock",
    "PostgresDeploymentLedger",
    "PostgresPreflightEvidence",
    "PostgresPreflightFact",
    "PostgresResnapshotToken",
    "StaleDeploymentGenerationError",
]
