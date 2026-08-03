"""Native-async deployment inspection and reconciliation advice.

The PostgreSQL and callback portions of inspection are awaited directly.
Only calls to the synchronous :class:`~pgviewkit.backend.Backend` cross the
bounded worker boundary.  Reconciliation itself remains the shared, pure
implementation from :mod:`pgviewkit.inspection`.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ._async import (
    AsyncExecutionClosedError,
    BoundedSyncRunner,
    _positive_finite_timeout,
    complete_async_call,
    run_async_call_with_deadline,
)
from .backend import Backend
from .capabilities import (
    NativePostgresCdcCapability,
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
from .inspection import (
    BackendInspection,
    DeploymentDisposition,
    DeploymentInspection,
    DeploymentInspector,
    DeploymentLedgerObservation,
    DeploymentLedgerRecord,
    InspectionReason,
    LedgerObservationState,
    PostgresCDCOwnershipRecord,
    PostgresDeploymentLedgerReader,
    PreflightInspection,
    _manifest_postgres_bindings,
    runtime_identity_fingerprint,
)
from .models import PipelineState
from .postgres import PostgresCDCConfig, validate_logical_replication_async

AsyncPostgresConnectable = AsyncEngine | AsyncConnection
AsyncSourceSchemaInspector = Callable[[DeploymentManifest], Awaitable[str]]
AsyncPostgresPreflightConnectionResolver = Callable[
    [PostgresCDCConfig],
    Awaitable[AsyncPostgresConnectable],
]


def _require_async_connectable(value: Any) -> AsyncPostgresConnectable:
    if not isinstance(value, (AsyncEngine, AsyncConnection)):
        raise TypeError(
            "expected a SQLAlchemy AsyncEngine or AsyncConnection; "
            "the async inspector does not accept synchronous connectables"
        )
    return value


def _require_async_callable(value: Any, *, name: str) -> None:
    target = value
    if not inspect.iscoroutinefunction(target):
        target = value.__call__ if callable(value) else None
    if not inspect.iscoroutinefunction(target):
        raise TypeError(f"{name} must be an async callable")


@asynccontextmanager
async def _reader_connection(
    connectable: AsyncPostgresConnectable,
) -> AsyncIterator[tuple[AsyncConnection, bool]]:
    """Yield a direct async connection and whether its checkout is ours."""

    resolved = _require_async_connectable(connectable)
    if isinstance(resolved, AsyncConnection):
        if resolved.closed:
            raise RuntimeError("the caller-owned AsyncConnection is closed")
        yield resolved, False
        return
    connection = await resolved.connect()
    body_error: BaseException | None = None
    try:
        yield connection, True
    except BaseException as exc:
        body_error = exc
        raise
    finally:

        async def close_owned_connection() -> None:
            try:
                await connection.close()
            except BaseException:
                with suppress(BaseException):
                    await connection.invalidate()
                raise

        try:
            await complete_async_call(close_owned_connection)
        except BaseException:
            if body_error is None:
                raise


@runtime_checkable
class AsyncReadableDeploymentLedger(Protocol):
    async def read(self, pipeline_name: str) -> DeploymentLedgerObservation:
        """Read one ledger row without creating, locking, or updating it."""

        ...


@dataclass(frozen=True)
class AsyncPostgresDeploymentLedgerReader:
    """Read-only async view of the existing PostgreSQL deployment ledger.

    Engines contribute a temporary connection checkout.  A supplied
    ``AsyncConnection`` is borrowed: it is neither closed nor committed, and
    any transaction already owned by the caller remains owned by the caller.
    """

    connectable: AsyncPostgresConnectable
    schema: str = "pgviewkit_control"
    table: str = "deployment_ledger"
    ownership_table: str = "cdc_source_ownership"
    timeout_s: float = 30.0

    def __post_init__(self) -> None:
        _require_async_connectable(self.connectable)
        object.__setattr__(
            self,
            "timeout_s",
            _positive_finite_timeout(self.timeout_s, label="timeout_s"),
        )

    @property
    def _sync_shape(self) -> PostgresDeploymentLedgerReader:
        # Identifier validation and SQL rendering are pure; ``connectable`` is
        # never accessed by this synchronous shape.
        return PostgresDeploymentLedgerReader(
            self.connectable,
            schema=self.schema,
            table=self.table,
            ownership_table=self.ownership_table,
        )

    @property
    def qualified_table(self) -> str:
        return self._sync_shape.qualified_table

    @property
    def qualified_ownership_table(self) -> str:
        return self._sync_shape.qualified_ownership_table

    async def read(self, pipeline_name: str) -> DeploymentLedgerObservation:
        return await run_async_call_with_deadline(
            lambda: self._read_impl(pipeline_name),
            timeout_s=self.timeout_s,
            operation="PostgreSQL deployment ledger inspection",
        )

    async def _read_impl(self, pipeline_name: str) -> DeploymentLedgerObservation:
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
        connection: AsyncConnection | None = None
        owns_checkout = False
        had_transaction = False
        try:
            async with _reader_connection(self.connectable) as (
                connection,
                owns_checkout,
            ):
                had_transaction = connection.in_transaction()
                body_error: BaseException | None = None
                try:
                    row = (
                        (
                            await connection.execute(
                                statement,
                                {"pipeline_name": pipeline_name},
                            )
                        )
                        .mappings()
                        .one_or_none()
                    )
                    ownership_rows = (
                        (
                            await connection.execute(
                                ownership_statement,
                                {"pipeline_name": pipeline_name},
                            )
                        )
                        .mappings()
                        .all()
                    )
                except BaseException as exc:
                    body_error = exc
                    raise
                finally:
                    # Restore an idle borrowed connection to idle, including
                    # after cancellation. Never end a transaction that was
                    # already owned by the caller.
                    if not owns_checkout and not had_transaction and connection.in_transaction():

                        async def restore_idle_connection() -> None:
                            try:
                                await connection.rollback()
                            except BaseException:
                                with suppress(BaseException):
                                    await connection.invalidate()
                                raise

                        try:
                            await complete_async_call(restore_idle_connection)
                        except BaseException:
                            if body_error is None:
                                raise
        except Exception:
            return DeploymentLedgerObservation(
                state=LedgerObservationState.UNAVAILABLE,
                reason_code="LEDGER_READ_FAILED",
            )

        ownership = tuple(
            PostgresCDCOwnershipRecord(
                pipeline_id=int(item["pipeline_id"]),
                generation=int(item["generation"]),
                manifest_hash=str(item["manifest_hash"]),
            )
            for item in ownership_rows
        )
        if row is None:
            return DeploymentLedgerObservation(
                state=LedgerObservationState.ABSENT,
                postgres_ownership=ownership,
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
            postgres_ownership=ownership,
        )


class AsyncDeploymentInspector:
    """Observe desired, ledger, PostgreSQL, and Feldera state without mutation."""

    def __init__(
        self,
        backend: Backend,
        ledger: AsyncReadableDeploymentLedger,
        *,
        runner: BoundedSyncRunner,
        backend_timeout_s: float = 30.0,
        database_timeout_s: float = 30.0,
        deployment_identity_key: bytes,
        source_schema_inspector: AsyncSourceSchemaInspector,
        postgres_preflight_connection_resolver: AsyncPostgresPreflightConnectionResolver,
    ) -> None:
        if not isinstance(runner, BoundedSyncRunner):
            raise TypeError("runner must be a BoundedSyncRunner")
        if not isinstance(ledger, AsyncReadableDeploymentLedger):
            raise TypeError("ledger must implement AsyncReadableDeploymentLedger")
        _require_async_callable(ledger.read, name="ledger.read")
        _require_async_callable(
            source_schema_inspector,
            name="source_schema_inspector",
        )
        _require_async_callable(
            postgres_preflight_connection_resolver,
            name="postgres_preflight_connection_resolver",
        )
        self._backend = backend
        self._ledger = ledger
        self._runner = runner
        self._backend_timeout_s = _positive_finite_timeout(
            backend_timeout_s,
            label="backend_timeout_s",
        )
        self._database_timeout_s = _positive_finite_timeout(
            database_timeout_s,
            label="database_timeout_s",
        )
        self._deployment_identity_key = _validated_deployment_identity_key(deployment_identity_key)
        self._source_schema_inspector = source_schema_inspector
        self._resolver = postgres_preflight_connection_resolver

    async def inspect(self, manifest: DeploymentManifest) -> DeploymentInspection:
        """Return advisory evidence; never acquire the controller lock or mutate."""

        manifest.verify_deployment_identities(self._deployment_identity_key)
        reasons: list[InspectionReason] = []
        capability: NativePostgresCdcCapability | None = None
        qualification_reason: RuntimeQualificationReason | None = None
        runtime_fingerprint: str | None = None

        if manifest.requires_native_postgres_cdc:
            try:
                report = await self._runner.run_observation(
                    self._backend.capabilities,
                    timeout_s=self._backend_timeout_s,
                    operation="runtime capability inspection",
                )
                capability = report.native_postgres_cdc
                runtime_fingerprint = runtime_identity_fingerprint(report)
            except AsyncExecutionClosedError:
                raise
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
                observed_identity = await self._runner.run_observation(
                    self._backend.runtime_identity,
                    timeout_s=self._backend_timeout_s,
                    operation="runtime identity inspection",
                )
                runtime_fingerprint = runtime_identity_fingerprint(observed_identity)
            except AsyncExecutionClosedError:
                raise
            except BackendAuthenticationError:
                reasons.append(InspectionReason.RUNTIME_AUTH_FAILED)
            except (BackendError, Exception):
                reasons.append(InspectionReason.RUNTIME_CAPABILITY_UNKNOWN)
            else:
                if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
                    reasons.append(InspectionReason.RUNTIME_IDENTITY_MISMATCH)

        observed_schema: str | None = None
        try:
            observed_schema = await run_async_call_with_deadline(
                lambda: self._source_schema_inspector(manifest),
                timeout_s=self._database_timeout_s,
                operation="source schema inspection",
            )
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

                async def inspect_preflight(
                    binding: Any = binding,
                ) -> Any:
                    connection = _require_async_connectable(await self._resolver(binding.config))
                    return await validate_logical_replication_async(
                        connection,
                        binding.config,
                        raise_on_error=False,
                    )

                validation = await run_async_call_with_deadline(
                    inspect_preflight,
                    timeout_s=self._database_timeout_s,
                    operation="PostgreSQL preflight inspection",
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
            ledger = await run_async_call_with_deadline(
                lambda: self._ledger.read(manifest.program.name),
                timeout_s=self._database_timeout_s,
                operation="deployment ledger inspection",
            )
        except Exception:
            ledger = DeploymentLedgerObservation(
                state=LedgerObservationState.UNAVAILABLE,
                reason_code="LEDGER_READ_FAILED",
            )
        if ledger.state is LedgerObservationState.UNAVAILABLE:
            reasons.append(InspectionReason.LEDGER_UNAVAILABLE)

        backend: BackendInspection | None
        try:
            status = await self._runner.run_observation(
                self._backend.status,
                manifest.program.name,
                timeout_s=self._backend_timeout_s,
                operation="backend status inspection",
            )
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
                raw_backend_identity = await self._runner.run_observation(
                    identity_provider,
                    manifest.program.name,
                    timeout_s=self._backend_timeout_s,
                    operation="backend identity inspection",
                )
                if raw_backend_identity is None:
                    raise RuntimeError("backend physical identity observation is incomplete")
                deployed_hash = await self._runner.run_observation(
                    self._backend.deployed_program_identity,
                    manifest.program.name,
                    timeout_s=self._backend_timeout_s,
                    operation="backend program identity inspection",
                )
                target_backend_identity = None
                if deployed_hash == manifest.program_identity:
                    target_backend_identity = await self._runner.run_observation(
                        self._backend.deployed_program_observation,
                        manifest.program.name,
                        manifest.program,
                        deployment_identity=manifest.program_identity,
                        timeout_s=self._backend_timeout_s,
                        operation="backend program inspection",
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
        except AsyncExecutionClosedError:
            raise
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
            disposition = DeploymentInspector._reconcile(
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
            desired_source_schema_fingerprint=(manifest.program.source_schema_fingerprint),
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


__all__ = [
    "AsyncDeploymentInspector",
    "AsyncPostgresDeploymentLedgerReader",
    "AsyncReadableDeploymentLedger",
]
