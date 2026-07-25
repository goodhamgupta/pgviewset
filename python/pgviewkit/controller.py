"""Single-owner deployment controller.

FastAPI workers are deliberately not deployment owners.  Operators run this
controller from a migration, release job, or dedicated singleton process.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import Any, Literal, NoReturn, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .backend import Backend
from .capabilities import NativePostgresCdcCapability, RuntimeIdentity
from .compiler import canonical_json, sha256_json
from .errors import (
    BackendAuthenticationError,
    BackendError,
    UnsupportedRuntimeCapabilityError,
)
from .models import (
    CompiledProgram,
    DeploymentResult,
    PipelineState,
    PipelineStatus,
    ProgramState,
    RelationKind,
    thaw_json,
)
from .postgres import (
    PostgresCDCConfig,
    PostgresCDCSourceIdentity,
    PostgresConfigurationError,
    ReplicationValidationReport,
    postgres_cdc_source_identity,
    quote_postgres_identifier,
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


_PREFLIGHT_CHECKS: tuple[tuple[str, Literal["error", "warning"]], ...] = (
    ("session_user_matches_uri", "error"),
    ("session_database_matches_uri", "error"),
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


def _preflight_identity_payload(
    identity: PostgresCDCSourceIdentity,
) -> dict[str, str | None]:
    return identity.as_dict()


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
    role: str
    database: str
    schema_name: str
    table_name: str
    publication: str
    server_version_num: int = Field(ge=100000)
    wal_level: str
    checks: tuple[PostgresPreflightFact, ...]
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

    @field_validator("identity_fingerprint", "report_fingerprint")
    @classmethod
    def _sha256_digest(cls, value: str) -> str:
        if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
            raise ValueError("preflight fingerprints must be lowercase SHA-256 digests")
        return value

    @property
    def source_identity(self) -> PostgresCDCSourceIdentity:
        return PostgresCDCSourceIdentity(
            source_name=self.source_name,
            connector_name=self.connector_name,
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

        expected_identity = sha256_json(_preflight_identity_payload(self.source_identity))
        if self.identity_fingerprint != expected_identity:
            raise ValueError("preflight source identity fingerprint does not match its facts")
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
        identity_fingerprint = sha256_json(_preflight_identity_payload(identity))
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
            role=identity.role,
            database=identity.database,
            schema_name=identity.schema,
            table_name=identity.table,
            publication=identity.publication,
            server_version_num=report.server_version_num,
            wal_level=report.wal_level,
            checks=checks,
            identity_fingerprint=identity_fingerprint,
            report_fingerprint=report_fingerprint,
        )


@dataclass(frozen=True, slots=True)
class _NativePostgresBinding:
    config: PostgresCDCConfig
    identity: PostgresCDCSourceIdentity
    identity_fingerprint: str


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
            raise ValueError(
                "native PostgreSQL CDC configuration is invalid (details redacted)"
            ) from None
        bindings.append(
            _NativePostgresBinding(
                config=config,
                identity=identity,
                identity_fingerprint=sha256_json(_preflight_identity_payload(identity)),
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
    for native_binding in bindings:
        source = sources[native_binding.identity.source_name]
        if (
            source.postgres_source_schema != native_binding.identity.schema
            or source.postgres_source_table != native_binding.identity.table
        ):
            raise ValueError("v1 source provenance does not match its PostgreSQL CDC identity")
    return bindings


class DeploymentManifest(BaseModel):
    """Immutable identity of one desired deployment generation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    generation: int = Field(ge=1)
    program: CompiledProgram
    runtime_identity: RuntimeIdentity
    sdk_version: str
    alpha_accepted: Literal[True]
    postgres_preflight_evidence: tuple[PostgresPreflightEvidence, ...] = ()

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
            raise ValueError(str(exc)) from None
        expected = tuple(binding.identity_fingerprint for binding in bindings)
        observed = tuple(
            evidence.identity_fingerprint for evidence in self.postgres_preflight_evidence
        )
        if observed != expected:
            raise ValueError(
                "postgres_preflight_evidence must cover every native PostgreSQL CDC "
                "connector exactly once and in compiled order"
            )
        return self

    @property
    def manifest_hash(self) -> str:
        payload = canonical_json(
            self.model_dump(
                mode="json",
                exclude_none=False,
                by_alias=True,
                round_trip=True,
            )
        )
        return hashlib.sha256(payload.encode()).hexdigest()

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


@dataclass(frozen=True, slots=True)
class DeploymentAdmission:
    """Ledger decision held under a row lock until deployment completes."""

    apply_required: bool
    current_generation: int | None = None
    current_manifest_hash: str | None = None


@runtime_checkable
class DeploymentLedger(Protocol):
    """Durable compare-and-set fence for deployment generations."""

    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
    ) -> AbstractContextManager[DeploymentAdmission]:
        """Lock, compare, and record a successful deployment on normal exit."""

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

    @contextmanager
    def acquire(self, pipeline_name: str) -> Iterator[None]:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresAdvisoryLock") from exc

        key = self._key(pipeline_name)
        with self.connectable.connect() as connection:
            acquired = connection.execute(
                text("SELECT pg_try_advisory_lock(:key)"),
                {"key": key},
            ).scalar_one()
            if not acquired:
                raise ControllerOwnershipError(
                    f"another controller owns pipeline {pipeline_name!r}"
                )
            try:
                yield
            finally:
                connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": key},
                )


@dataclass(frozen=True)
class PostgresDeploymentLedger:
    """PostgreSQL compare-and-set ledger in the controller/source database.

    The table is never created implicitly. Operators review and execute
    :attr:`setup_sql` as a normal database migration.
    """

    connectable: Any
    schema: str = "pgviewkit_control"
    table: str = "deployment_ledger"

    @property
    def qualified_table(self) -> str:
        return f"{quote_postgres_identifier(self.schema)}.{quote_postgres_identifier(self.table)}"

    @property
    def setup_sql(self) -> str:
        return "\n\n".join(self.setup_statements) + "\n"

    @property
    def setup_statements(self) -> tuple[str, ...]:
        schema = quote_postgres_identifier(self.schema)
        table = self.qualified_table
        return (
            f"CREATE SCHEMA IF NOT EXISTS {schema};",
            (
                f"CREATE TABLE IF NOT EXISTS {table} (\n"
                "    pipeline_name TEXT PRIMARY KEY,\n"
                "    generation BIGINT NOT NULL CHECK (generation > 0),\n"
                "    manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),\n"
                "    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
                ");"
            ),
        )

    @contextmanager
    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
    ) -> Iterator[DeploymentAdmission]:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - project dependency
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedger") from exc

        select_sql = text(
            "SELECT generation, manifest_hash "
            f"FROM {self.qualified_table} "
            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
        )
        upsert_sql = text(
            f"INSERT INTO {self.qualified_table} "
            "(pipeline_name, generation, manifest_hash, applied_at) "
            "VALUES (:pipeline_name, :generation, :manifest_hash, CURRENT_TIMESTAMP) "
            "ON CONFLICT (pipeline_name) DO UPDATE SET "
            "generation = EXCLUDED.generation, "
            "manifest_hash = EXCLUDED.manifest_hash, "
            "applied_at = EXCLUDED.applied_at"
        )

        with self.connectable.connect() as connection:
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
            except Exception:
                transaction.rollback()
                raise DeploymentLedgerError(
                    "deployment ledger read failed (details redacted)"
                ) from None

            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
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

            admission = DeploymentAdmission(
                apply_required=current_generation != generation,
                current_generation=current_generation,
                current_manifest_hash=current_hash,
            )
            try:
                yield admission
            except BaseException:
                transaction.rollback()
                raise
            else:
                try:
                    if admission.apply_required:
                        connection.execute(
                            upsert_sql,
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "manifest_hash": manifest_hash,
                            },
                        )
                    transaction.commit()
                except Exception:
                    transaction.rollback()
                    raise DeploymentLedgerError(
                        "deployment ledger update failed after backend deployment "
                        "(details redacted; retry the same manifest)"
                    ) from None


class DeploymentController:
    """Apply immutable manifests while holding a cross-process lock."""

    def __init__(
        self,
        backend: Backend,
        lock: ControllerLock,
        ledger: DeploymentLedger,
        *,
        expected_sdk_version: str,
        source_schema_inspector: Callable[[DeploymentManifest], str],
        postgres_preflight_connection_resolver: (Callable[[PostgresCDCConfig], Any] | None) = None,
    ) -> None:
        self._backend = backend
        self._lock = lock
        self._ledger = ledger
        self._expected_sdk_version = expected_sdk_version
        self._source_schema_inspector = source_schema_inspector
        self._postgres_preflight_connection_resolver = postgres_preflight_connection_resolver

    def validate_manifest(self, manifest: DeploymentManifest) -> None:
        # ``model_copy(update=...)`` is intentionally not validating in
        # Pydantic. Recheck security gates at the mutation boundary rather than
        # relying only on construction-time validation.
        if manifest.alpha_accepted is not True:
            raise ControllerCompatibilityError(
                "deployment manifest must explicitly accept the alpha contract"
            )
        try:
            DeploymentManifest.model_validate(manifest.model_dump(mode="python", round_trip=True))
        except Exception:
            raise ControllerCompatibilityError(
                "deployment manifest failed structural or preflight-evidence validation"
            ) from None
        if manifest.sdk_version != self._expected_sdk_version:
            raise ControllerCompatibilityError(
                "manifest SDK version "
                f"{manifest.sdk_version!r} does not match controller "
                f"{self._expected_sdk_version!r}"
            )

        installed_sdk = getattr(self._backend, "sdk_version", None)
        if installed_sdk is not None and installed_sdk != manifest.sdk_version:
            raise ControllerCompatibilityError(
                f"installed SDK {installed_sdk!r} does not match manifest {manifest.sdk_version!r}"
            )

        observed_identity: RuntimeIdentity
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

        if (
            observed_identity.version != manifest.runtime_identity.version
            or observed_identity.revision != manifest.runtime_identity.revision
            or observed_identity.build_id != manifest.runtime_identity.build_id
            or observed_identity.platform != manifest.runtime_identity.platform
            or (
                manifest.runtime_identity.image_digest is not None
                and observed_identity.image_digest != manifest.runtime_identity.image_digest
            )
        ):
            raise ControllerCompatibilityError(
                "observed Feldera runtime identity does not match the immutable manifest"
            )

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
                raise ControllerCompatibilityError(
                    "strict PostgreSQL preflight revalidation failed (details redacted)"
                ) from None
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

    def _verify_idempotent_backend(
        self,
        manifest: DeploymentManifest,
    ) -> PipelineStatus:
        """Fail closed when a ledger hit is not the exact usable deployment."""

        try:
            status = self._backend.status(manifest.program.name)
            hash_provider = getattr(self._backend, "deployed_program_hash", None)
            if not callable(hash_provider):
                raise RuntimeError("backend hash observation is unavailable")
            deployed_hash = hash_provider(manifest.program.name)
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
        if (
            status.state not in usable_states
            or status.program_state not in usable_program_states
            or status.error is not None
            or deployed_hash != manifest.program.program_hash
        ):
            raise ControllerDriftError(
                "deployment ledger/backend drift detected (details redacted)"
            )
        return status

    def apply(
        self,
        manifest: DeploymentManifest,
        *,
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        """Validate and deploy exactly one manifest under exclusive ownership."""

        if replace is not True or wait is not True:
            raise ControllerCompatibilityError(
                "deployment controller requires replace=True and wait=True"
            )
        self.validate_manifest(manifest)
        with self._lock.acquire(manifest.program.name):
            try:
                observed_source_schema = self._source_schema_inspector(manifest)
            except Exception:
                raise ControllerCompatibilityError(
                    "source schema could not be re-observed before deployment"
                ) from None
            if observed_source_schema != manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "observed source schema does not match the immutable manifest"
                )
            self._revalidate_postgres_preflight(manifest)
            with self._ledger.admit(
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
            ) as admission:
                if not admission.apply_required:
                    status = self._verify_idempotent_backend(manifest)
                    return DeploymentResult(
                        pipeline_name=manifest.program.name,
                        program_hash=manifest.program.program_hash,
                        replaced=False,
                        applied=False,
                        generation=manifest.generation,
                        status=status,
                    )
                result = self._backend.deploy(
                    manifest.program,
                    replace=True,
                    wait=True,
                )
                return result.model_copy(
                    update={
                        "applied": True,
                        "generation": manifest.generation,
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
    "StaleDeploymentGenerationError",
]
