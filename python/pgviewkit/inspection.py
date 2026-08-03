"""Read-only deployment inspection and reconciliation advice.

Inspection is deliberately observational.  Its result is never a mutation
token: :class:`~pgviewkit.controller.DeploymentController` must re-observe
runtime identity, capability, schema, preflight, and ledger state while holding
its existing deployment lock before it applies a manifest.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .backend import Backend
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
    runtime_identity_matches,
)
from .controller import (
    DeploymentManifest,
    PostgresPreflightEvidence,
    _validated_deployment_identity_key,
)
from .errors import BackendAuthenticationError, BackendError, PipelineNotFoundError
from .models import PipelineState, ProgramState, RelationKind, thaw_json
from .postgres import (
    PostgresCDCConfig,
    postgres_cdc_pipeline_id,
    validate_logical_replication,
)


class DeploymentDisposition(StrEnum):
    """Advisory reconciliation outcome."""

    APPLY = "apply"
    NOOP = "noop"
    BLOCKED = "blocked"
    DRIFT = "drift"
    STALE = "stale"
    CONFLICT = "conflict"


class InspectionReason(StrEnum):
    APPLY_ABSENT = "APPLY_ABSENT"
    EXACT_DEPLOYMENT = "EXACT_DEPLOYMENT"
    LEDGER_UNAVAILABLE = "LEDGER_UNAVAILABLE"
    RUNTIME_AUTH_FAILED = "RUNTIME_AUTH_FAILED"
    RUNTIME_CAPABILITY_UNKNOWN = "RUNTIME_CAPABILITY_UNKNOWN"
    RUNTIME_CAPABILITY_UNSUPPORTED = "RUNTIME_CAPABILITY_UNSUPPORTED"
    RUNTIME_KNOWN_BROKEN = "RUNTIME_KNOWN_BROKEN"
    RUNTIME_UNQUALIFIED = "RUNTIME_UNQUALIFIED"
    RUNTIME_IDENTITY_MISMATCH = "RUNTIME_IDENTITY_MISMATCH"
    SCHEMA_INSPECTION_FAILED = "SCHEMA_INSPECTION_FAILED"
    SCHEMA_DRIFT = "SCHEMA_DRIFT"
    PREFLIGHT_FAILED = "PREFLIGHT_FAILED"
    PREFLIGHT_DRIFT = "PREFLIGHT_DRIFT"
    BACKEND_UNAVAILABLE = "BACKEND_UNAVAILABLE"
    BACKEND_UNTRACKED = "BACKEND_UNTRACKED"
    BACKEND_MISSING = "BACKEND_MISSING"
    BACKEND_PROGRAM_DRIFT = "BACKEND_PROGRAM_DRIFT"
    BACKEND_STATE_UNUSABLE = "BACKEND_STATE_UNUSABLE"
    GENERATION_STALE = "GENERATION_STALE"
    GENERATION_CONFLICT = "GENERATION_CONFLICT"
    PIPELINE_DECOMMISSIONED = "PIPELINE_DECOMMISSIONED"
    LEDGER_BACKEND_DRIFT = "LEDGER_BACKEND_DRIFT"
    CDC_OWNERSHIP_DRIFT = "CDC_OWNERSHIP_DRIFT"


class LedgerObservationState(StrEnum):
    PRESENT = "present"
    DECOMMISSIONED = "decommissioned"
    ABSENT = "absent"
    UNAVAILABLE = "unavailable"


class DeploymentLedgerRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    generation: int = Field(ge=1)
    manifest_hash: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )
    backend_pipeline_id: str = Field(
        min_length=1,
        max_length=256,
        pattern=r"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$",
        exclude=True,
        repr=False,
    )
    backend_pipeline_version: int = Field(ge=1, exclude=True, repr=False)
    applied_at: datetime


class PostgresCDCOwnershipRecord(BaseModel):
    """One credential-free durable claim on a physical Feldera ETL identity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pipeline_id: int = Field(ge=0, lt=1 << 64)
    generation: int = Field(ge=1)
    manifest_hash: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )


class DeploymentLedgerObservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    state: LedgerObservationState
    record: DeploymentLedgerRecord | None = None
    postgres_ownership: tuple[PostgresCDCOwnershipRecord, ...] = Field(
        default=(),
        exclude=True,
        repr=False,
    )
    reason_code: str | None = Field(
        default=None,
        pattern=r"^[A-Z][A-Z0-9_]*$",
        max_length=128,
    )

    @model_validator(mode="after")
    def _state_matches_record(self) -> DeploymentLedgerObservation:
        recorded_states = {
            LedgerObservationState.PRESENT,
            LedgerObservationState.DECOMMISSIONED,
        }
        if self.state in recorded_states and self.record is None:
            raise ValueError("a recorded ledger observation requires a record")
        if self.state not in recorded_states and self.record is not None:
            raise ValueError("only a recorded ledger observation may contain a record")
        if self.state is LedgerObservationState.UNAVAILABLE and self.reason_code is None:
            raise ValueError("an unavailable ledger observation requires a reason code")
        pipeline_ids = tuple(item.pipeline_id for item in self.postgres_ownership)
        if pipeline_ids != tuple(sorted(pipeline_ids)) or len(set(pipeline_ids)) != len(
            pipeline_ids
        ):
            raise ValueError("PostgreSQL CDC ownership observations must be unique and sorted")
        return self


@runtime_checkable
class ReadableDeploymentLedger(Protocol):
    def read(self, pipeline_name: str) -> DeploymentLedgerObservation:
        """Read one ledger row without creating, locking, or updating it."""

        ...


@dataclass(frozen=True)
class PostgresDeploymentLedgerReader:
    """Read-only view of the existing PostgreSQL deployment ledger."""

    connectable: Any
    schema: str = "pgviewkit_control"
    table: str = "deployment_ledger"
    ownership_table: str = "cdc_source_ownership"

    @property
    def qualified_table(self) -> str:
        from .postgres import quote_postgres_identifier

        return f"{quote_postgres_identifier(self.schema)}.{quote_postgres_identifier(self.table)}"

    @property
    def qualified_ownership_table(self) -> str:
        from .postgres import quote_postgres_identifier

        return (
            f"{quote_postgres_identifier(self.schema)}."
            f"{quote_postgres_identifier(self.ownership_table)}"
        )

    def read(self, pipeline_name: str) -> DeploymentLedgerObservation:
        try:
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("SQLAlchemy is required for PostgresDeploymentLedgerReader") from exc

        statement = text(
            "SELECT generation, manifest_hash, backend_pipeline_id, "
            "backend_pipeline_version, decommissioned, applied_at "
            f"FROM {self.qualified_table} "
            "WHERE pipeline_name = :pipeline_name"
        )
        ownership_statement = text(
            "SELECT pipeline_id, generation, manifest_hash "
            f"FROM {self.qualified_ownership_table} "
            "WHERE pipeline_name = :pipeline_name "
            "ORDER BY pipeline_id"
        )
        try:
            with self.connectable.connect() as connection:
                row = (
                    connection.execute(
                        statement,
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .one_or_none()
                )
                ownership_rows = (
                    connection.execute(
                        ownership_statement,
                        {"pipeline_name": pipeline_name},
                    )
                    .mappings()
                    .all()
                )
        except Exception:
            return DeploymentLedgerObservation(
                state=LedgerObservationState.UNAVAILABLE,
                reason_code="LEDGER_READ_FAILED",
            )
        if row is None:
            return DeploymentLedgerObservation(
                state=LedgerObservationState.ABSENT,
                postgres_ownership=tuple(
                    PostgresCDCOwnershipRecord(
                        pipeline_id=int(item["pipeline_id"]),
                        generation=int(item["generation"]),
                        manifest_hash=str(item["manifest_hash"]),
                    )
                    for item in ownership_rows
                ),
            )
        if row["backend_pipeline_id"] is None or row["backend_pipeline_version"] is None:
            return DeploymentLedgerObservation(
                state=LedgerObservationState.UNAVAILABLE,
                reason_code="LEDGER_BACKEND_IDENTITY_MISSING",
            )
        return DeploymentLedgerObservation(
            state=(
                LedgerObservationState.DECOMMISSIONED
                if bool(row["decommissioned"])
                else LedgerObservationState.PRESENT
            ),
            record=DeploymentLedgerRecord(
                generation=int(row["generation"]),
                manifest_hash=str(row["manifest_hash"]),
                backend_pipeline_id=str(row["backend_pipeline_id"]),
                backend_pipeline_version=int(row["backend_pipeline_version"]),
                applied_at=row["applied_at"],
            ),
            postgres_ownership=tuple(
                PostgresCDCOwnershipRecord(
                    pipeline_id=int(item["pipeline_id"]),
                    generation=int(item["generation"]),
                    manifest_hash=str(item["manifest_hash"]),
                )
                for item in ownership_rows
            ),
        )


class BackendInspection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    exists: bool
    state: PipelineState | None = None
    program_state: ProgramState | None = None
    program_hash: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )
    backend_pipeline_id: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$",
        exclude=True,
        repr=False,
    )
    backend_pipeline_version: int | None = Field(
        default=None,
        ge=1,
        exclude=True,
        repr=False,
    )
    has_error: bool = False


class PreflightInspection(BaseModel):
    """Bounded result for one source; no URI, role, SQL, or raw message."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str = Field(min_length=1, max_length=256)
    connector_name: str | None = Field(default=None, max_length=256)
    ok: bool
    strict_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    failed_check_codes: tuple[str, ...] = ()


class DeploymentInspection(BaseModel):
    """Point-in-time, non-authoritative reconciliation evidence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pipeline_name: str = Field(min_length=1, max_length=128)
    desired_generation: int = Field(ge=1)
    desired_manifest_hash: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )
    desired_program_hash: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )
    desired_source_schema_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    disposition: DeploymentDisposition
    reason_codes: tuple[InspectionReason, ...]
    ledger: DeploymentLedgerObservation
    backend: BackendInspection | None = None
    capability: NativePostgresCdcCapability | None = None
    qualification_reason: RuntimeQualificationReason | None = None
    runtime_identity_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    observed_source_schema_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    preflight: tuple[PreflightInspection, ...] = ()
    connector_cursor: None = None
    connector_lag: None = None
    connector_snapshot_progress: None = None
    authoritative: Literal[False] = False
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


def runtime_identity_fingerprint(
    observation: RuntimeCapabilityReport | RuntimeIdentity,
) -> str:
    """Fingerprint either a capability observation or a bare runtime identity."""

    identity = (
        observation.identity if isinstance(observation, RuntimeCapabilityReport) else observation
    )
    payload = identity.model_dump(mode="json", round_trip=True)
    encoded = json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class _ManifestPostgresBinding:
    source_name: str
    connector_name: str | None
    config: PostgresCDCConfig


def _manifest_postgres_bindings(
    manifest: DeploymentManifest,
) -> tuple[_ManifestPostgresBinding, ...]:
    bindings: list[_ManifestPostgresBinding] = []
    for connector in manifest.program.connectors:
        if connector.relation_kind is not RelationKind.SOURCE:
            continue
        payload = thaw_json(connector.config)
        if not isinstance(payload, dict):  # pragma: no cover
            continue
        transport = payload.get("transport")
        if not isinstance(transport, dict):
            continue
        if transport.get("name") != "postgres_cdc_input":
            continue
        config = transport.get("config")
        if not isinstance(config, dict):
            raise ValueError("compiled native PostgreSQL connector is malformed")
        try:
            cdc = PostgresCDCConfig(
                uri=config["uri"],
                publication=config["publication"],
                source_table=config["source_table"],
                ssl_ca_pem=config.get("ssl_ca_pem"),
                ssl_ca_location=config.get("ssl_ca_location"),
            )
        except Exception:
            raise ValueError(
                "compiled native PostgreSQL connector is invalid (details redacted)"
            ) from None
        name = payload.get("name")
        bindings.append(
            _ManifestPostgresBinding(
                source_name=connector.relation_name,
                connector_name=name if isinstance(name, str) else None,
                config=cdc,
            )
        )
    return tuple(bindings)


_USABLE_STATES = {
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
_USABLE_PROGRAM_STATES = {None, ProgramState.SQL_COMPILED, ProgramState.SUCCESS}


class DeploymentInspector:
    """Observe desired, ledger, PostgreSQL, and Feldera state without mutation."""

    def __init__(
        self,
        backend: Backend,
        ledger: ReadableDeploymentLedger,
        *,
        deployment_identity_key: bytes,
        source_schema_inspector: Callable[[DeploymentManifest], str],
        postgres_preflight_connection_resolver: Callable[[PostgresCDCConfig], Any],
    ) -> None:
        self._backend = backend
        self._ledger = ledger
        self._deployment_identity_key = _validated_deployment_identity_key(deployment_identity_key)
        self._source_schema_inspector = source_schema_inspector
        self._resolver = postgres_preflight_connection_resolver

    def inspect(self, manifest: DeploymentManifest) -> DeploymentInspection:
        """Return advisory evidence; never acquire the controller lock or mutate."""

        manifest.verify_deployment_identities(self._deployment_identity_key)
        reasons: list[InspectionReason] = []
        capability: NativePostgresCdcCapability | None = None
        qualification_reason: RuntimeQualificationReason | None = None
        runtime_fingerprint: str | None = None

        if manifest.requires_native_postgres_cdc:
            try:
                report = self._backend.capabilities()
                capability = report.native_postgres_cdc
                runtime_fingerprint = runtime_identity_fingerprint(report)
            except BackendAuthenticationError:
                capability = NativePostgresCdcCapability.AUTH_FAILED
                qualification_reason = RuntimeQualificationReason.PROBE_FAILED
                reasons.append(InspectionReason.RUNTIME_AUTH_FAILED)
                report = None
            except (BackendError, Exception):
                capability = NativePostgresCdcCapability.UNKNOWN
                qualification_reason = RuntimeQualificationReason.PROBE_FAILED
                reasons.append(InspectionReason.RUNTIME_CAPABILITY_UNKNOWN)
                report = None

            if report is not None:
                decision = evaluate_native_postgres_cdc_admission(
                    report,
                    expected_identity=manifest.runtime_identity,
                )
                qualification_reason = decision.reason
                if capability is NativePostgresCdcCapability.UNSUPPORTED:
                    reasons.append(InspectionReason.RUNTIME_CAPABILITY_UNSUPPORTED)
                elif capability is not NativePostgresCdcCapability.VERIFIED:
                    reasons.append(InspectionReason.RUNTIME_CAPABILITY_UNKNOWN)
                if decision.reason is RuntimeQualificationReason.KNOWN_BROKEN:
                    reasons.append(InspectionReason.RUNTIME_KNOWN_BROKEN)
                elif decision.reason is RuntimeQualificationReason.IDENTITY_MISMATCH:
                    reasons.append(InspectionReason.RUNTIME_IDENTITY_MISMATCH)
                elif (
                    capability is NativePostgresCdcCapability.VERIFIED
                    and not decision.deployment_eligible
                ):
                    reasons.append(InspectionReason.RUNTIME_UNQUALIFIED)
        else:
            try:
                observed_identity = self._backend.runtime_identity()
                runtime_fingerprint = runtime_identity_fingerprint(observed_identity)
            except BackendAuthenticationError:
                reasons.append(InspectionReason.RUNTIME_AUTH_FAILED)
            except (BackendError, Exception):
                reasons.append(InspectionReason.RUNTIME_CAPABILITY_UNKNOWN)
            else:
                if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
                    reasons.append(InspectionReason.RUNTIME_IDENTITY_MISMATCH)

        observed_schema: str | None = None
        try:
            observed_schema = self._source_schema_inspector(manifest)
        except Exception:
            reasons.append(InspectionReason.SCHEMA_INSPECTION_FAILED)
        else:
            if re.fullmatch(r"[0-9a-f]{64}", observed_schema) is None:
                observed_schema = None
                reasons.append(InspectionReason.SCHEMA_INSPECTION_FAILED)
            elif observed_schema != manifest.program.source_schema_fingerprint:
                reasons.append(InspectionReason.SCHEMA_DRIFT)

        preflight: list[PreflightInspection] = []
        try:
            bindings = _manifest_postgres_bindings(manifest)
        except Exception:
            bindings = ()
            reasons.append(InspectionReason.PREFLIGHT_FAILED)
        expected_by_identity = {
            (item.source_name, item.connector_name): item
            for item in manifest.postgres_preflight_evidence
        }
        for binding in bindings:
            try:
                connection = self._resolver(binding.config)
                validation = validate_logical_replication(
                    connection,
                    binding.config,
                    raise_on_error=False,
                )
                failed = tuple(
                    item.code
                    for item in validation.checks
                    if not item.passed and item.severity == "error"
                )
                evidence = (
                    None
                    if failed
                    else PostgresPreflightEvidence.from_report(
                        source_name=binding.source_name,
                        connector_name=binding.connector_name,
                        config=binding.config,
                        report=validation,
                    )
                )
                expected = expected_by_identity.get((binding.source_name, binding.connector_name))
                strict = None if evidence is None else evidence.strict_fingerprint
                ok = evidence is not None and expected is not None
                if (
                    evidence is not None
                    and expected is not None
                    and strict != expected.strict_fingerprint
                ):
                    reasons.append(InspectionReason.PREFLIGHT_DRIFT)
                    ok = False
                elif not ok:
                    reasons.append(InspectionReason.PREFLIGHT_FAILED)
                preflight.append(
                    PreflightInspection(
                        source_name=binding.source_name,
                        connector_name=binding.connector_name,
                        ok=ok,
                        strict_fingerprint=strict,
                        failed_check_codes=failed,
                    )
                )
            except Exception:
                reasons.append(InspectionReason.PREFLIGHT_FAILED)
                preflight.append(
                    PreflightInspection(
                        source_name=binding.source_name,
                        connector_name=binding.connector_name,
                        ok=False,
                        failed_check_codes=("PREFLIGHT_QUERY_FAILED",),
                    )
                )

        try:
            ledger = self._ledger.read(manifest.program.name)
        except Exception:
            ledger = DeploymentLedgerObservation(
                state=LedgerObservationState.UNAVAILABLE,
                reason_code="LEDGER_READ_FAILED",
            )
        if ledger.state is LedgerObservationState.UNAVAILABLE:
            reasons.append(InspectionReason.LEDGER_UNAVAILABLE)

        backend: BackendInspection | None
        try:
            status = self._backend.status(manifest.program.name)
            if status.state is PipelineState.NOT_FOUND:
                backend = BackendInspection(exists=False)
            else:
                identity_provider = getattr(
                    self._backend,
                    "deployed_pipeline_identity",
                    None,
                )
                if not callable(identity_provider):
                    raise RuntimeError("backend physical identity observation is unavailable")
                raw_backend_identity = identity_provider(manifest.program.name)
                if raw_backend_identity is None:
                    raise RuntimeError("backend physical identity observation is incomplete")
                deployed_hash = self._backend.deployed_program_identity(manifest.program.name)
                target_backend_identity = None
                if deployed_hash == manifest.program_identity:
                    target_backend_identity = self._backend.deployed_program_observation(
                        manifest.program.name,
                        manifest.program,
                        deployment_identity=manifest.program_identity,
                    )
                if deployed_hash == manifest.program_identity and target_backend_identity is None:
                    deployed_hash = None
                if (
                    target_backend_identity is not None
                    and target_backend_identity != raw_backend_identity
                ):
                    raise RuntimeError("backend identity changed during inspection")
                backend = BackendInspection(
                    exists=True,
                    state=status.state,
                    program_state=status.program_state,
                    program_hash=deployed_hash,
                    backend_pipeline_id=raw_backend_identity.pipeline_id,
                    backend_pipeline_version=raw_backend_identity.pipeline_version,
                    has_error=status.error is not None,
                )
        except PipelineNotFoundError:
            backend = BackendInspection(exists=False)
        except Exception:
            backend = None
            reasons.append(InspectionReason.BACKEND_UNAVAILABLE)

        blocker_reasons = {
            InspectionReason.LEDGER_UNAVAILABLE,
            InspectionReason.RUNTIME_AUTH_FAILED,
            InspectionReason.RUNTIME_CAPABILITY_UNKNOWN,
            InspectionReason.RUNTIME_CAPABILITY_UNSUPPORTED,
            InspectionReason.RUNTIME_KNOWN_BROKEN,
            InspectionReason.RUNTIME_UNQUALIFIED,
            InspectionReason.RUNTIME_IDENTITY_MISMATCH,
            InspectionReason.SCHEMA_INSPECTION_FAILED,
            InspectionReason.SCHEMA_DRIFT,
            InspectionReason.PREFLIGHT_FAILED,
            InspectionReason.PREFLIGHT_DRIFT,
            InspectionReason.BACKEND_UNAVAILABLE,
        }
        if any(reason in blocker_reasons for reason in reasons):
            disposition = DeploymentDisposition.BLOCKED
        else:
            disposition = self._reconcile(
                manifest,
                ledger=ledger,
                backend=backend,
                reasons=reasons,
            )

        return DeploymentInspection(
            pipeline_name=manifest.program.name,
            desired_generation=manifest.generation,
            desired_manifest_hash=manifest.manifest_hash,
            desired_program_hash=manifest.program_identity,
            desired_source_schema_fingerprint=manifest.program.source_schema_fingerprint,
            disposition=disposition,
            reason_codes=tuple(dict.fromkeys(reasons)),
            ledger=ledger,
            backend=backend,
            capability=capability,
            qualification_reason=qualification_reason,
            runtime_identity_fingerprint=runtime_fingerprint,
            observed_source_schema_fingerprint=observed_schema,
            preflight=tuple(preflight),
        )

    @staticmethod
    def _reconcile(
        manifest: DeploymentManifest,
        *,
        ledger: DeploymentLedgerObservation,
        backend: BackendInspection | None,
        reasons: list[InspectionReason],
    ) -> DeploymentDisposition:
        if backend is None:  # guarded by caller
            reasons.append(InspectionReason.BACKEND_UNAVAILABLE)
            return DeploymentDisposition.BLOCKED
        record = ledger.record
        if ledger.state is LedgerObservationState.ABSENT:
            if ledger.postgres_ownership:
                reasons.append(InspectionReason.CDC_OWNERSHIP_DRIFT)
                return DeploymentDisposition.DRIFT
            if not backend.exists:
                reasons.append(InspectionReason.APPLY_ABSENT)
                return DeploymentDisposition.APPLY
            reasons.append(InspectionReason.BACKEND_UNTRACKED)
            return DeploymentDisposition.DRIFT
        if record is None:
            reasons.append(InspectionReason.LEDGER_UNAVAILABLE)
            return DeploymentDisposition.BLOCKED
        ownership_internally_consistent = all(
            item.generation == record.generation and item.manifest_hash == record.manifest_hash
            for item in ledger.postgres_ownership
        )
        if not ownership_internally_consistent:
            reasons.append(InspectionReason.CDC_OWNERSHIP_DRIFT)
            return DeploymentDisposition.DRIFT
        if ledger.state is LedgerObservationState.DECOMMISSIONED:
            if ledger.postgres_ownership:
                reasons.append(InspectionReason.CDC_OWNERSHIP_DRIFT)
                return DeploymentDisposition.DRIFT
            reasons.append(InspectionReason.PIPELINE_DECOMMISSIONED)
            return DeploymentDisposition.STALE

        if manifest.generation < record.generation:
            reasons.append(InspectionReason.GENERATION_STALE)
            return DeploymentDisposition.STALE
        if (
            manifest.generation == record.generation
            and manifest.manifest_hash != record.manifest_hash
        ):
            reasons.append(InspectionReason.GENERATION_CONFLICT)
            return DeploymentDisposition.CONFLICT
        if not backend.exists:
            reasons.append(InspectionReason.BACKEND_MISSING)
            return DeploymentDisposition.DRIFT
        if (
            backend.state not in _USABLE_STATES
            or backend.program_state not in _USABLE_PROGRAM_STATES
            or backend.has_error
        ):
            reasons.append(InspectionReason.BACKEND_STATE_UNUSABLE)
            return DeploymentDisposition.DRIFT

        if manifest.generation == record.generation:
            expected_pipeline_ids = tuple(
                sorted(
                    postgres_cdc_pipeline_id(binding.config)
                    for binding in _manifest_postgres_bindings(manifest)
                )
            )
            observed_pipeline_ids = tuple(item.pipeline_id for item in ledger.postgres_ownership)
            if observed_pipeline_ids != expected_pipeline_ids:
                reasons.append(InspectionReason.CDC_OWNERSHIP_DRIFT)
                return DeploymentDisposition.DRIFT
            if backend.program_hash != manifest.program_identity:
                reasons.append(InspectionReason.BACKEND_PROGRAM_DRIFT)
                return DeploymentDisposition.DRIFT
            if (
                backend.backend_pipeline_id != record.backend_pipeline_id
                or backend.backend_pipeline_version != record.backend_pipeline_version
            ):
                reasons.append(InspectionReason.LEDGER_BACKEND_DRIFT)
                return DeploymentDisposition.DRIFT
            reasons.append(InspectionReason.EXACT_DEPLOYMENT)
            return DeploymentDisposition.NOOP

        # A newer desired generation is safe only when the exact durable object
        # is unchanged, or when an uncertain target PUT produced exact target
        # content on the same immutable pipeline UUID. The controller will
        # causally reassert either state before committing the new ledger row.
        observed_identity = (
            backend.backend_pipeline_id,
            backend.backend_pipeline_version,
        )
        durable_identity = (
            record.backend_pipeline_id,
            record.backend_pipeline_version,
        )
        if observed_identity != durable_identity and (
            backend.program_hash != manifest.program_identity
            or backend.backend_pipeline_id != record.backend_pipeline_id
        ):
            reasons.append(InspectionReason.LEDGER_BACKEND_DRIFT)
            return DeploymentDisposition.DRIFT
        reasons.append(InspectionReason.APPLY_ABSENT)
        return DeploymentDisposition.APPLY


__all__ = [
    "BackendInspection",
    "DeploymentDisposition",
    "DeploymentInspection",
    "DeploymentInspector",
    "DeploymentLedgerObservation",
    "DeploymentLedgerRecord",
    "InspectionReason",
    "LedgerObservationState",
    "PostgresCDCOwnershipRecord",
    "PostgresDeploymentLedgerReader",
    "PreflightInspection",
    "ReadableDeploymentLedger",
    "runtime_identity_fingerprint",
]
