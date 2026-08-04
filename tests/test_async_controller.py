from __future__ import annotations

import asyncio
import inspect
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import anyio
import pytest

import pgviewkit.async_controller as async_controller_module
import pgviewkit.capabilities as capabilities_module
from pgviewkit._async import AsyncExecutionTimeoutError, BoundedSyncRunner
from pgviewkit.async_controller import AsyncDeploymentController
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    RuntimeQualificationReason,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    ControllerCompatibilityError,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentCompletionReceipt,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresPreflightEvidence,
    StaleDeploymentGenerationError,
)
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendUnavailableError,
    InvalidPipelineStateError,
    PipelineNotFoundError,
    UnsupportedRuntimeCapabilityError,
)
from pgviewkit.models import (
    ColumnSpec,
    ConnectorConfig,
    DeletionResult,
    DeploymentResult,
    LifecycleAction,
    LifecycleResult,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    QueryResult,
    SourceTable,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    postgres_cdc_pipeline_id,
    validate_logical_replication,
)

_IDENTITY_KEY = b"async-controller-test-deployment-identity-key"
_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
_RUNTIME_IDENTITY = RuntimeIdentity(
    version="0.324.0",
    revision="test-revision",
    build_id="test-build",
    platform="linux/arm64",
    image_digest=f"sha256:{'0' * 64}",
)
_CDC_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:secret@db/orders",
    publication="orders_publication",
    source_table="public.orders",
)

pytestmark = pytest.mark.usefixtures("synthetic_qualified_runtime_registry")


def _program():
    return compile_pipeline(
        PipelineSpec(
            name="orders",
            views=(
                MaterializedView(
                    name="order_totals",
                    query="SELECT 1 AS total",
                ),
            ),
        )
    )


def _healthy_preflight_row() -> dict[str, object]:
    return {
        "session_user_matches": True,
        "session_database_matches": True,
        "can_read_control_system": True,
        "can_read_control_checkpoint": True,
        "system_identifier": 7_203_817_239_100_000_001,
        "timeline_id": 1,
        "database_oid": 16_384,
        "source_table_oid": 16_385,
        "source_relfilenode": 24_576,
        "source_reltablespace": 0,
        "source_relpersistence": "p",
        "publication_oid": 16_386,
        "publication_membership_oid": 16_387,
        "truncate_guard_source_owner_oid": 10_001,
        "truncate_guard_trigger_oid": 16_388,
        "truncate_guard_trigger_relid": 16_385,
        "truncate_guard_trigger_name": "pgviewkit_no_truncate_86a1f739f809",
        "truncate_guard_trigger_function_oid": 16_389,
        "truncate_guard_trigger_type": 34,
        "truncate_guard_trigger_enabled": "A",
        "truncate_guard_trigger_is_internal": False,
        "truncate_guard_trigger_argument_count": 0,
        "truncate_guard_trigger_qualifier": None,
        "truncate_guard_trigger_definition": "CREATE TRIGGER exact_guard",
        "truncate_guard_trigger_exact_shape": True,
        "truncate_guard_trigger_function_dependency_count": 1,
        "truncate_guard_function_oid": 16_389,
        "truncate_guard_function_namespace_oid": 2_200,
        "truncate_guard_function_owner_oid": 10_001,
        "truncate_guard_function_namespace": "public",
        "truncate_guard_function_name": "pgviewkit_forbid_truncate_86a1f739f809",
        "truncate_guard_function_identity_arguments": "",
        "truncate_guard_function_result_type": "trigger",
        "truncate_guard_function_language": "plpgsql",
        "truncate_guard_function_security_definer": False,
        "truncate_guard_function_config": ["search_path=pg_catalog"],
        "truncate_guard_function_body": (
            "BEGIN\n"
            "    RAISE EXCEPTION 'TRUNCATE is forbidden for a pgviewkit CDC source'\n"
            "        USING ERRCODE = 'object_not_in_prerequisite_state';\n"
            "END"
        ),
        "truncate_guard_function_definition": "CREATE OR REPLACE FUNCTION exact_guard",
        "truncate_guard_function_exact_shape": True,
        "truncate_guard_function_dependent_trigger_count": 1,
        "truncate_guard_function_same_name_count": 1,
        "truncate_guard_function_extension_dependency_count": 0,
        "server_version_num": 170005,
        "wal_level": "logical",
        "max_replication_slots": 10,
        "max_wal_senders": 10,
        "free_replication_slots": 9,
        "free_wal_senders": 9,
        "has_replication": True,
        "state_store_ddl_ready": True,
        "source_exists": True,
        "source_is_table": True,
        "has_primary_key": True,
        "replica_identity": "f",
        "has_schema_usage": True,
        "has_table_select": True,
        "row_security_safe": True,
        "publication_exists": True,
        "publication_has_table": True,
        "publication_has_no_row_filter": True,
        "publication_includes_all_columns": True,
        "publication_all_tables": False,
        "publication_table_count": 1,
        "publication_schema_count": 0,
        "publishes_insert": True,
        "publishes_update": True,
        "publishes_delete": True,
        "publishes_truncate": False,
    }


class _PreflightConnection:
    def exec_driver_sql(self, _sql: str) -> dict[str, object]:
        return _healthy_preflight_row()


def _native_program(name: str = "orders_cdc"):
    source = SourceTable(
        name="orders_input",
        columns=(
            ColumnSpec(
                name="id",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
        connectors=(
            ConnectorConfig(
                name="orders_input_cdc",
                transport="postgres_cdc_input",
                config=_CDC_CONFIG.transport_config(),
            ),
        ),
        postgres_source_schema="public",
        postgres_source_table="orders",
    )
    return compile_pipeline(PipelineSpec(name=name, sources=(source,)))


def _native_evidence() -> tuple[PostgresPreflightEvidence, ...]:
    return (
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_input_cdc",
            config=_CDC_CONFIG,
            report=validate_logical_replication(
                _PreflightConnection(),
                _CDC_CONFIG,
                raise_on_error=True,
            ),
        ),
    )


def _manifest(
    *,
    generation: int = 1,
    program: Any | None = None,
    runtime_identity: RuntimeIdentity = _RUNTIME_IDENTITY,
) -> DeploymentManifest:
    selected_program = _program() if program is None else program
    evidence = _native_evidence() if selected_program.sources else ()
    return DeploymentManifest.create(
        deployment_identity_key=_IDENTITY_KEY,
        generation=generation,
        program=selected_program,
        runtime_identity=runtime_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_preflight_evidence=evidence,
    )


@dataclass
class _AsyncLock:
    acquired: list[str] = field(default_factory=list)
    shared_acquired: list[str] = field(default_factory=list)
    active: bool = False
    shared_active: int = 0
    fail: bool = False
    cleanup_count: int = 0

    @asynccontextmanager
    async def acquire(self, pipeline_name: str) -> AsyncIterator[None]:
        self.acquired.append(pipeline_name)
        await anyio.lowlevel.checkpoint()
        if self.fail:
            raise ControllerOwnershipError("already owned")
        assert not self.active
        self.active = True
        try:
            yield
        finally:
            await anyio.lowlevel.checkpoint()
            self.active = False
            self.cleanup_count += 1

    @asynccontextmanager
    async def acquire_shared(self, pipeline_name: str) -> AsyncIterator[None]:
        self.shared_acquired.append(pipeline_name)
        await anyio.lowlevel.checkpoint()
        if self.fail:
            raise ControllerOwnershipError("exclusively owned")
        assert not self.active
        self.shared_active += 1
        try:
            yield
        finally:
            await anyio.lowlevel.checkpoint()
            self.shared_active -= 1
            self.cleanup_count += 1

    @asynccontextmanager
    async def acquire_connection(
        self,
        pipeline_name: str,
    ) -> AsyncIterator[object]:
        async with self.acquire(pipeline_name):
            yield self

    @asynccontextmanager
    async def acquire_shared_connection(
        self,
        pipeline_name: str,
    ) -> AsyncIterator[object]:
        async with self.acquire_shared(pipeline_name):
            yield self


@dataclass
class _SerialAsyncLock(_AsyncLock):
    """Test lock that queues competing mutations like a real advisory lock."""

    _mutex: anyio.Lock = field(default_factory=anyio.Lock)

    @asynccontextmanager
    async def acquire(self, pipeline_name: str) -> AsyncIterator[None]:
        self.acquired.append(pipeline_name)
        async with self._mutex:
            if self.fail:
                raise ControllerOwnershipError("already owned")
            assert not self.active
            assert self.shared_active == 0
            self.active = True
            try:
                yield
            finally:
                self.active = False
                self.cleanup_count += 1


@dataclass
class _AsyncLedger:
    lock: _AsyncLock
    records: dict[str, tuple[int, str]] = field(default_factory=dict)
    identities: dict[str, BackendPipelineIdentity] = field(default_factory=dict)
    postgres_ids: dict[str, tuple[int, ...]] = field(default_factory=dict)
    owners: dict[int, str] = field(default_factory=dict)
    decommissioned: set[str] = field(default_factory=set)
    admissions: int = 0
    commits: int = 0
    rollbacks: int = 0
    verifications: int = 0
    releases: int = 0
    transitions: dict[str, DeploymentTransition] = field(default_factory=dict)
    receipts: dict[str, DeploymentCompletionReceipt] = field(default_factory=dict)

    async def inspect_transition(
        self,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        assert self.lock.active or self.lock.shared_active == 1
        transition = self.transitions.get(pipeline_name)
        return transition if transition is not None and transition.active else None

    async def inspect_completion(
        self,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        assert self.lock.active or self.lock.shared_active == 1
        return self.receipts.get(operation_id)

    async def begin_transition(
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
        assert self.lock.active
        current = self.records.get(pipeline_name)
        current_identity = self.identities.get(pipeline_name)
        current_ids = self.postgres_ids.get(pipeline_name, ())
        if operation_id is not None and operation_id in self.receipts:
            raise DeploymentGenerationConflictError("test operation has a completion receipt")
        if (
            current == (target_generation, target_manifest_hash)
            and resume_operation_id is None
            and phase is DeploymentPhase.APPLYING
            and operation_kind is DeploymentOperationKind.APPLY
        ):
            transition = DeploymentTransition(
                operation_kind=(None if operation_id is None else operation_kind),
                phase=DeploymentPhase.SERVING,
                checkpoint=None,
                operation_id=operation_id,
                owner_epoch=None if operation_id is None else 1,
                state_epoch=1,
                source_generation=target_generation,
                source_manifest_hash=target_manifest_hash,
                source_postgres_pipeline_ids=current_ids,
                target_generation=target_generation,
                target_manifest_hash=target_manifest_hash,
                target_postgres_pipeline_ids=current_ids,
                source_backend_identity=current_identity,
                target_backend_identity=current_identity,
            )
            self.transitions[pipeline_name] = transition
            return transition

        existing = self.transitions.get(pipeline_name)
        if resume_operation_id is not None:
            if (
                existing is None
                or existing.operation_id != resume_operation_id
                or existing.owner_epoch != expected_owner_epoch
                or existing.state_epoch != expected_state_epoch
            ):
                raise DeploymentLedgerError("transition resume authority mismatch")
            transition = replace(
                existing,
                phase=phase,
                target_generation=target_generation,
                target_manifest_hash=target_manifest_hash,
                target_postgres_pipeline_ids=tuple(sorted(target_postgres_pipeline_ids)),
                state_epoch=existing.state_epoch + 1,
            )
            self.transitions[pipeline_name] = transition
            return transition

        if existing is not None and existing.operation_id is not None:
            raise ControllerDriftError("test operation requires explicit takeover")

        transition = DeploymentTransition(
            operation_kind=operation_kind,
            phase=phase,
            checkpoint=DeploymentCheckpoint.INTENT_RECORDED,
            operation_id=operation_id or str(uuid4()),
            owner_epoch=1
            if existing is None or existing.owner_epoch is None
            else existing.owner_epoch + 1,
            state_epoch=1,
            source_generation=current[0]
            if source_generation is None and current
            else source_generation,
            source_manifest_hash=(
                current[1] if source_manifest_hash is None and current else source_manifest_hash
            ),
            source_postgres_pipeline_ids=(
                current_ids
                if not source_postgres_pipeline_ids and current is not None
                else tuple(sorted(source_postgres_pipeline_ids))
            ),
            target_generation=target_generation,
            target_manifest_hash=target_manifest_hash,
            target_postgres_pipeline_ids=tuple(sorted(target_postgres_pipeline_ids)),
            source_backend_identity=current_identity,
        )
        self.transitions[pipeline_name] = transition
        return transition

    async def advance_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        target_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        assert self.lock.active
        transition = self.transitions[pipeline_name]
        if (
            transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise DeploymentLedgerError("transition checkpoint authority mismatch")
        transition = replace(
            transition,
            phase=(
                DeploymentPhase.APPLYING
                if transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                and checkpoint is DeploymentCheckpoint.RESET_VERIFIED
                else transition.phase
            ),
            checkpoint=checkpoint,
            state_epoch=expected_state_epoch + 1,
            target_backend_identity=(
                transition.target_backend_identity
                if target_backend_identity is None
                else target_backend_identity
            ),
        )
        self.transitions[pipeline_name] = transition
        return transition

    async def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        assert self.lock.active
        transition = self.transitions[pipeline_name]
        if (
            transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise DeploymentLedgerError("transition poison authority mismatch")
        transition = replace(
            transition,
            phase=DeploymentPhase.POISONED,
            state_epoch=expected_state_epoch + 1,
        )
        self.transitions[pipeline_name] = transition
        return transition

    @asynccontextmanager
    async def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> AsyncIterator[DeploymentAdmission]:
        del allow_in_progress
        assert self.lock.active
        self.admissions += 1
        target_ids = tuple(sorted(postgres_pipeline_ids))
        if pipeline_name in self.decommissioned:
            raise StaleDeploymentGenerationError("decommissioned")
        for pipeline_id in target_ids:
            owner = self.owners.get(pipeline_id)
            if owner is not None and owner != pipeline_name:
                raise ControllerOwnershipError("foreign CDC owner")
        current = self.records.get(pipeline_name)
        if current is not None and generation < current[0]:
            raise StaleDeploymentGenerationError("stale generation")
        if current is not None and generation == current[0] and manifest_hash != current[1]:
            raise DeploymentGenerationConflictError("generation conflict")
        current_ids = self.postgres_ids.get(pipeline_name, ())
        transition = self.transitions.get(pipeline_name)
        admission = DeploymentAdmission(
            apply_required=current is None or generation != current[0],
            current_generation=None if current is None else current[0],
            current_manifest_hash=None if current is None else current[1],
            current_postgres_pipeline_ids=current_ids,
            current_backend_identity=(None if current is None else self.identities[pipeline_name]),
            operation_id=None if transition is None else transition.operation_id,
            operation_kind=None if transition is None else transition.operation_kind,
            owner_epoch=None if transition is None else transition.owner_epoch,
            state_epoch=None if transition is None else transition.state_epoch,
        )
        try:
            yield admission
        except BaseException:
            self.rollbacks += 1
            raise
        else:
            await anyio.lowlevel.checkpoint()
            if admission.apply_required:
                assert transition is not None
                assert transition.operation_id is not None
                assert transition.operation_kind is not None
                assert transition.owner_epoch is not None
                assert transition.state_epoch is not None
                assert admission.terminal_result is not None
                assert admission.target_backend_identity is not None
                for pipeline_id in current_ids:
                    if pipeline_id not in target_ids:
                        self.owners.pop(pipeline_id, None)
                for pipeline_id in target_ids:
                    self.owners[pipeline_id] = pipeline_name
                self.records[pipeline_name] = (generation, manifest_hash)
                self.identities[pipeline_name] = admission.target_backend_identity
                self.postgres_ids[pipeline_name] = target_ids
                self.receipts[transition.operation_id] = DeploymentCompletionReceipt(
                    operation_id=transition.operation_id,
                    operation_kind=transition.operation_kind,
                    pipeline_name=pipeline_name,
                    source_generation=transition.source_generation,
                    source_manifest_hash=transition.source_manifest_hash,
                    source_postgres_pipeline_ids=transition.source_postgres_pipeline_ids,
                    source_backend_identity=transition.source_backend_identity,
                    target_generation=transition.target_generation,
                    target_manifest_hash=transition.target_manifest_hash,
                    target_postgres_pipeline_ids=transition.target_postgres_pipeline_ids,
                    target_backend_identity=admission.target_backend_identity,
                    terminal_owner_epoch=transition.owner_epoch,
                    terminal_state_epoch=transition.state_epoch + 1,
                    terminal_phase=DeploymentPhase.SERVING,
                    completed_at=datetime.now(UTC),
                    deployment_result=admission.terminal_result,
                )
                self.transitions[pipeline_name] = DeploymentTransition(
                    operation_kind=None,
                    phase=DeploymentPhase.SERVING,
                    checkpoint=None,
                    operation_id=None,
                    owner_epoch=None,
                    state_epoch=None,
                    source_generation=generation,
                    source_manifest_hash=manifest_hash,
                    source_postgres_pipeline_ids=target_ids,
                    target_generation=generation,
                    target_manifest_hash=manifest_hash,
                    target_postgres_pipeline_ids=target_ids,
                    source_backend_identity=admission.target_backend_identity,
                    target_backend_identity=admission.target_backend_identity,
                )
                self.commits += 1
            elif admission.terminal_result is not None:
                idempotent_transition = admission.idempotent_transition
                assert idempotent_transition is not None
                assert idempotent_transition.operation_id is not None
                assert idempotent_transition.operation_kind is DeploymentOperationKind.APPLY
                assert idempotent_transition.owner_epoch is not None
                assert idempotent_transition.state_epoch is not None
                self.receipts[idempotent_transition.operation_id] = DeploymentCompletionReceipt(
                    operation_id=idempotent_transition.operation_id,
                    operation_kind=idempotent_transition.operation_kind,
                    pipeline_name=pipeline_name,
                    source_generation=idempotent_transition.source_generation,
                    source_manifest_hash=idempotent_transition.source_manifest_hash,
                    source_postgres_pipeline_ids=(
                        idempotent_transition.source_postgres_pipeline_ids
                    ),
                    source_backend_identity=(idempotent_transition.source_backend_identity),
                    target_generation=idempotent_transition.target_generation,
                    target_manifest_hash=idempotent_transition.target_manifest_hash,
                    target_postgres_pipeline_ids=(
                        idempotent_transition.target_postgres_pipeline_ids
                    ),
                    target_backend_identity=admission.current_backend_identity,
                    terminal_owner_epoch=idempotent_transition.owner_epoch,
                    terminal_state_epoch=idempotent_transition.state_epoch,
                    terminal_phase=DeploymentPhase.SERVING,
                    completed_at=datetime.now(UTC),
                    deployment_result=admission.terminal_result,
                )

    async def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        assert self.lock.active or self.lock.shared_active
        self.verifications += 1
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("ledger verification mismatch")
        if pipeline_name in self.decommissioned:
            raise ControllerDriftError("ledger is decommissioned")
        if self.postgres_ids.get(pipeline_name, ()) != tuple(sorted(postgres_pipeline_ids)):
            raise DeploymentLedgerError("CDC ownership mismatch")
        return self.identities[pipeline_name]

    async def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        del allow_in_progress
        assert self.lock.active
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("tombstone mismatch")
        if pipeline_name in self.decommissioned:
            assert not self.postgres_ids.get(pipeline_name, ())
            return True
        if self.postgres_ids.get(pipeline_name, ()) != tuple(sorted(postgres_pipeline_ids)):
            raise DeploymentLedgerError("active ownership mismatch")
        return False

    @asynccontextmanager
    async def release(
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
    ) -> AsyncIterator[None]:
        assert self.lock.active
        assert result.operation_id == operation_id
        transition = self.transitions[pipeline_name]
        if (
            transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise DeploymentLedgerError("transition release authority mismatch")
        target_ids = tuple(sorted(postgres_pipeline_ids))
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("release mismatch")
        try:
            yield
        except BaseException:
            raise
        else:
            await anyio.lowlevel.checkpoint()
            self.postgres_ids[pipeline_name] = ()
            for pipeline_id in target_ids:
                self.owners.pop(pipeline_id, None)
            self.decommissioned.add(pipeline_name)
            self.receipts[operation_id] = DeploymentCompletionReceipt(
                operation_id=operation_id,
                operation_kind=DeploymentOperationKind.DECOMMISSION,
                pipeline_name=pipeline_name,
                source_generation=transition.source_generation,
                source_manifest_hash=transition.source_manifest_hash,
                source_postgres_pipeline_ids=transition.source_postgres_pipeline_ids,
                source_backend_identity=transition.source_backend_identity,
                target_generation=transition.target_generation,
                target_manifest_hash=transition.target_manifest_hash,
                target_postgres_pipeline_ids=transition.target_postgres_pipeline_ids,
                target_backend_identity=None,
                terminal_owner_epoch=expected_owner_epoch,
                terminal_state_epoch=expected_state_epoch + 1,
                terminal_phase=DeploymentPhase.DECOMMISSIONED,
                completed_at=datetime.now(UTC),
                deletion_result=result,
            )
            self.transitions[pipeline_name] = replace(
                transition,
                phase=DeploymentPhase.DECOMMISSIONED,
                state_epoch=expected_state_epoch + 1,
            )
            self.releases += 1

    async def begin_transition_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> DeploymentTransition:
        return await self.begin_transition(*args, **kwargs)

    async def inspect_transition_on_connection(
        self,
        _connection: object,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        return await self.inspect_transition(pipeline_name)

    async def inspect_completion_on_connection(
        self,
        _connection: object,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        return await self.inspect_completion(operation_id)

    async def advance_transition_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> DeploymentTransition:
        return await self.advance_transition(*args, **kwargs)

    async def poison_transition_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> DeploymentTransition:
        return await self.poison_transition(*args, **kwargs)

    @asynccontextmanager
    async def admit_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> AsyncIterator[DeploymentAdmission]:
        async with self.admit(*args, **kwargs) as admission:
            yield admission

    async def verify_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> BackendPipelineIdentity:
        return await self.verify(*args, **kwargs)

    async def is_decommissioned_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> bool:
        return await self.is_decommissioned(*args, **kwargs)

    @asynccontextmanager
    async def release_on_connection(
        self,
        _connection: object,
        *args: Any,
        **kwargs: Any,
    ) -> AsyncIterator[None]:
        async with self.release(*args, **kwargs):
            yield


@dataclass
class _Backend:
    lock: _AsyncLock
    sdk_version: str = "0.324.0"
    hashes: dict[str, str] = field(default_factory=dict)
    state: PipelineState = PipelineState.RUNNING
    pipeline_id: str = _PIPELINE_ID
    version: int = 1
    deploy_calls: int = 0
    status_calls: int = 0
    observation_calls: int = 0
    lifecycle_calls: list[LifecycleAction] = field(default_factory=list)
    delete_calls: int = 0
    worker_threads: set[int] = field(default_factory=set)
    status_delay_s: float = 0.0
    deploy_started: threading.Event | None = None
    deploy_release: threading.Event | None = None
    capability_report: RuntimeCapabilityReport = field(
        default_factory=lambda: RuntimeCapabilityReport(
            identity=_RUNTIME_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="qualified in test",
        )
    )

    def _thread(self) -> None:
        self.worker_threads.add(threading.get_ident())

    def capabilities(self) -> RuntimeCapabilityReport:
        self._thread()
        return self.capability_report

    def runtime_identity(self) -> RuntimeIdentity:
        self._thread()
        return _RUNTIME_IDENTITY

    def status(self, pipeline_name: str) -> PipelineStatus:
        self._thread()
        self.status_calls += 1
        if self.status_delay_s:
            time.sleep(self.status_delay_s)
        if pipeline_name not in self.hashes:
            raise PipelineNotFoundError(
                "not found",
                operation="status",
                pipeline_name=pipeline_name,
            )
        return PipelineStatus(pipeline_name=pipeline_name, state=self.state)

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        self._thread()
        return self.hashes.get(pipeline_name)

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        self._thread()
        self.observation_calls += 1
        if program.name != pipeline_name or self.hashes.get(pipeline_name) != deployment_identity:
            return None
        return BackendPipelineIdentity(self.pipeline_id, self.version)

    def deployed_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        self._thread()
        if pipeline_name not in self.hashes:
            return None
        return BackendPipelineIdentity(self.pipeline_id, self.version)

    def deploy(
        self,
        program: Any,
        *,
        deployment_identity: str,
        replace: bool,
        wait: bool,
    ) -> DeploymentResult:
        self._thread()
        assert self.lock.active
        assert wait is True
        if self.deploy_started is not None:
            self.deploy_started.set()
        if self.deploy_release is not None:
            assert self.deploy_release.wait(timeout=5)
        self.deploy_calls += 1
        if program.name in self.hashes:
            self.version += 1
        self.hashes[program.name] = deployment_identity
        self.state = PipelineState.STOPPED
        return DeploymentResult(
            pipeline_name=program.name,
            deployment_identity=deployment_identity,
            backend_pipeline_id=self.pipeline_id,
            backend_pipeline_version=self.version,
            replaced=replace,
            status=PipelineStatus(
                pipeline_name=program.name,
                state=PipelineState.STOPPED,
            ),
        )

    def _lifecycle(
        self,
        pipeline_name: str,
        action: LifecycleAction,
        target: PipelineState,
    ) -> LifecycleResult:
        self._thread()
        assert self.lock.active
        previous = self.state
        self.state = target
        self.lifecycle_calls.append(action)
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=action,
            state=target,
            previous_state=previous,
            changed=previous is not target,
        )

    def start(
        self,
        pipeline_name: str,
        *,
        paused: bool,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del wait, timeout_s
        return self._lifecycle(
            pipeline_name,
            LifecycleAction.START_PAUSED if paused else LifecycleAction.START,
            PipelineState.PAUSED if paused else PipelineState.RUNNING,
        )

    def pause(
        self,
        pipeline_name: str,
        *,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del wait, timeout_s
        return self._lifecycle(
            pipeline_name,
            LifecycleAction.PAUSE,
            PipelineState.PAUSED,
        )

    def resume(
        self,
        pipeline_name: str,
        *,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del wait, timeout_s
        return self._lifecycle(
            pipeline_name,
            LifecycleAction.RESUME,
            PipelineState.RUNNING,
        )

    def shutdown(
        self,
        pipeline_name: str,
        *,
        force: bool,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del force, wait, timeout_s
        return self._lifecycle(
            pipeline_name,
            LifecycleAction.STOP,
            PipelineState.STOPPED,
        )

    def delete(
        self,
        pipeline_name: str,
        *,
        clear_storage: bool,
        missing_ok: bool,
    ) -> DeletionResult:
        self._thread()
        assert self.lock.active
        assert clear_storage and not missing_ok
        self.delete_calls += 1
        existed = self.hashes.pop(pipeline_name, None) is not None
        self.state = PipelineState.NOT_FOUND
        return DeletionResult(
            pipeline_name=pipeline_name,
            existed=existed,
            storage_cleared=existed,
        )

    def delete_exact(
        self,
        pipeline_name: str,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        clear_storage: bool,
    ) -> DeletionResult:
        assert expected_backend_identity == BackendPipelineIdentity(
            self.pipeline_id,
            self.version,
        )
        return self.delete(
            pipeline_name,
            clear_storage=clear_storage,
            missing_ok=False,
        )

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
        self._thread()
        assert not self.lock.active
        assert not self.lock.shared_active
        return QueryResult(
            pipeline_name=pipeline_name,
            sql=sql,
            columns=("value",),
            rows=({"value": 1},),
            observed_state=self.state,
        )


async def _source_schema(
    manifest: DeploymentManifest,
    _control_connection: Any | None,
) -> str:
    await anyio.lowlevel.checkpoint()
    return manifest.program.source_schema_fingerprint


def _runner_pair(max_concurrency: int = 2) -> dict[str, BoundedSyncRunner]:
    return {
        "runner": BoundedSyncRunner(max_concurrency),
        "observation_runner": BoundedSyncRunner(max_concurrency),
    }


def _controller(
    backend: _Backend,
    lock: _AsyncLock,
    ledger: _AsyncLedger,
    *,
    resolver: Callable[[PostgresCDCConfig], Any] | None = None,
    source_schema_inspector: Callable[
        [DeploymentManifest, Any | None],
        Any,
    ] = _source_schema,
    max_backend_concurrency: int = 2,
    backend_observation_timeout_s: float = 30.0,
    database_timeout_s: float = 30.0,
) -> AsyncDeploymentController:
    resolved_resolver: Callable[[PostgresCDCConfig], Any] | None = None
    if resolver is not None:

        async def resolve(config: PostgresCDCConfig) -> Any:
            result = resolver(config)
            if inspect.isawaitable(result):
                return await result
            return result

        resolved_resolver = resolve

    return AsyncDeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_IDENTITY_KEY,
        source_schema_inspector=source_schema_inspector,
        postgres_preflight_connection_resolver=resolved_resolver,
        backend_observation_timeout_s=backend_observation_timeout_s,
        database_timeout_s=database_timeout_s,
        **_runner_pair(max_backend_concurrency),
    )


def _install_reset_native_async_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[PostgresCDCConfig], Any]:
    preflight_report = validate_logical_replication(
        _PreflightConnection(),
        _CDC_CONFIG,
        raise_on_error=True,
    )

    async def validate_async(
        _connectable: object,
        _config: PostgresCDCConfig,
        *,
        raise_on_error: bool,
        timeout_s: float,
    ) -> Any:
        assert raise_on_error
        assert timeout_s == 30.0
        await anyio.lowlevel.checkpoint()
        return preflight_report

    async def is_reset_async(
        _connectable: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        timeout_s: float,
    ) -> bool:
        assert timeout_s == 30.0
        await anyio.lowlevel.checkpoint()
        return True

    async def forbidden_reset_async(
        _connectable: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        destructive_acknowledged: bool,
        timeout_s: float,
    ) -> tuple[int, ...]:
        del destructive_acknowledged, timeout_s
        raise AssertionError("already-reset native CDC state must not be reset again")

    monkeypatch.setattr(
        async_controller_module,
        "validate_logical_replication_async",
        validate_async,
    )
    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        is_reset_async,
    )
    monkeypatch.setattr(
        async_controller_module,
        "reset_postgres_cdc_state_async",
        forbidden_reset_async,
    )

    async def resolver(_config: PostgresCDCConfig) -> object:
        await anyio.lowlevel.checkpoint()
        return object()

    return resolver


@pytest.mark.asyncio
async def test_apply_is_idempotent_and_all_backend_work_is_offloaded() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    event_loop_thread = threading.get_ident()

    first = await controller.apply(manifest)
    second = await controller.apply(manifest)

    assert first.applied is True
    assert second.applied is False
    assert backend.deploy_calls == 1
    assert ledger.commits == 1
    assert backend.worker_threads
    assert event_loop_thread not in backend.worker_threads
    assert not lock.active


@pytest.mark.asyncio
async def test_async_caller_keyed_apply_and_decommission_retries_use_receipts() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    apply_operation_id = "00000000-0000-0000-0000-000000000881"
    delete_operation_id = "00000000-0000-0000-0000-000000000882"

    first = await controller.apply(manifest, operation_id=apply_operation_id)
    backend_calls = (backend.deploy_calls, backend.status_calls)
    repeated = await controller.apply(manifest, operation_id=apply_operation_id)

    assert repeated == first
    assert repeated.operation_id == apply_operation_id
    assert (backend.deploy_calls, backend.status_calls) == backend_calls
    with pytest.raises(DeploymentGenerationConflictError, match="conflicting intent"):
        await controller.apply(
            _manifest(generation=2),
            operation_id=apply_operation_id,
        )

    deleted = await controller.decommission(
        manifest,
        destructive_acknowledged=True,
        operation_id=delete_operation_id,
    )
    backend_calls = (backend.delete_calls, backend.status_calls)
    repeated_delete = await controller.decommission(
        manifest,
        destructive_acknowledged=True,
        operation_id=delete_operation_id,
    )
    assert repeated_delete == deleted
    assert repeated_delete.operation_id == delete_operation_id
    assert (backend.delete_calls, backend.status_calls) == backend_calls
    with pytest.raises(StaleDeploymentGenerationError, match="no immutable completion"):
        await controller.decommission(
            manifest,
            destructive_acknowledged=True,
            operation_id="00000000-0000-0000-0000-000000000883",
        )


@pytest.mark.asyncio
async def test_slow_backend_status_does_not_starve_event_loop_heartbeat() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock, status_delay_s=0.08)
    controller = _controller(backend, lock, ledger)
    backend.hashes["orders"] = _manifest().program_identity
    ticks = 0
    finished = False

    async def call_status() -> None:
        nonlocal finished
        await controller.status("orders")
        finished = True

    async def heartbeat() -> None:
        nonlocal ticks
        while not finished:
            ticks += 1
            await anyio.sleep(0.002)

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(call_status)
        task_group.start_soon(heartbeat)

    assert ticks >= 5


@pytest.mark.asyncio
async def test_execute_for_manifest_uses_short_shared_fences_and_postverifies() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    backend.state = PipelineState.RUNNING

    result = await controller.execute_for_manifest(
        manifest,
        lambda: backend.query("orders", "SELECT 1"),
    )

    assert result.rows == ({"value": 1},)
    assert backend.observation_calls >= 3
    assert lock.shared_acquired == ["orders", "orders"]
    assert not lock.shared_active


@pytest.mark.parametrize("fused", (False, True))
@pytest.mark.asyncio
async def test_read_ledger_deadline_releases_shared_lock_before_backend_io(
    fused: bool,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    if fused:
        connectable = object()
        lock.connectable = connectable
        ledger.connectable = connectable
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        database_timeout_s=0.01,
    )
    manifest = _manifest()
    await controller.apply(manifest)
    observations_before = backend.observation_calls

    async def never_verify(*_args: Any, **_kwargs: Any) -> BackendPipelineIdentity:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    if fused:
        ledger.verify_on_connection = never_verify  # type: ignore[method-assign]
    else:
        ledger.verify = never_verify  # type: ignore[method-assign]

    with pytest.raises(
        AsyncExecutionTimeoutError,
        match="deployment ledger read fence",
    ):
        await controller.status_for_manifest(manifest)

    assert lock.shared_active == 0
    assert lock.cleanup_count >= 2
    assert backend.observation_calls == observations_before


@pytest.mark.asyncio
async def test_source_inspector_deadline_remains_typed_and_releases_exclusive_lock() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)

    async def never_inspect(
        _manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=never_inspect,
        database_timeout_s=0.01,
    )

    with pytest.raises(AsyncExecutionTimeoutError, match="source schema inspection"):
        await controller.apply(_manifest())

    assert lock.active is False
    assert lock.cleanup_count == 1
    assert backend.deploy_calls == 0


@pytest.mark.asyncio
async def test_exclusive_lock_acquisition_has_a_cleanup_first_database_deadline() -> None:
    class NeverAcquiredLock(_AsyncLock):
        @asynccontextmanager
        async def acquire(self, _pipeline_name: str) -> AsyncIterator[None]:
            await anyio.sleep_forever()
            yield

    lock = NeverAcquiredLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        database_timeout_s=0.01,
    )

    with pytest.raises(AsyncExecutionTimeoutError, match="exclusive controller lock"):
        await controller.apply(_manifest())

    assert lock.active is False
    assert backend.worker_threads == set()


@pytest.mark.asyncio
async def test_late_lock_acquisition_is_released_before_timeout_is_reported() -> None:
    class CancellationSuppressingLock(_AsyncLock):
        @asynccontextmanager
        async def acquire(self, _pipeline_name: str) -> AsyncIterator[None]:
            with suppress(BaseException):
                await anyio.sleep_forever()
            # Model a faulty driver/context manager that catches the deadline
            # and nevertheless hands ownership to the caller.
            self.active = True
            try:
                yield
            finally:
                self.active = False
                self.cleanup_count += 1

    lock = CancellationSuppressingLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        database_timeout_s=0.01,
    )

    with pytest.raises(AsyncExecutionTimeoutError, match="exclusive controller lock"):
        await controller.apply(_manifest())

    assert lock.active is False
    assert lock.cleanup_count == 1
    assert backend.deploy_calls == 0


@pytest.mark.asyncio
async def test_preflight_resolver_deadline_remains_typed_and_never_deploys() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)

    async def never_resolve(_config: PostgresCDCConfig) -> Any:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=never_resolve,
        database_timeout_s=0.01,
    )

    with pytest.raises(AsyncExecutionTimeoutError, match="preflight resolution"):
        await controller.apply(_manifest(program=_native_program()))

    assert lock.active is False
    assert lock.cleanup_count == 1
    assert backend.deploy_calls == 0


@pytest.mark.asyncio
async def test_execute_rejects_async_callbacks_and_closes_returned_coroutines() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    backend.state = PipelineState.RUNNING

    async def asynchronous() -> int:
        return 1

    with pytest.raises(TypeError, match="synchronous callback"):
        await controller.execute_for_manifest(manifest, asynchronous)

    created: list[Any] = []

    def returns_coroutine() -> Any:
        coroutine = asynchronous()
        created.append(coroutine)
        return coroutine

    with pytest.raises(TypeError, match="returned an awaitable"):
        await controller.execute_for_manifest(manifest, returns_coroutine)
    assert created[0].cr_frame is None


@pytest.mark.asyncio
async def test_execute_post_fence_rejects_backend_version_aba() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    backend.state = PipelineState.RUNNING

    def mutate_backend() -> str:
        backend.version += 1
        return "untrusted"

    with pytest.raises(ControllerDriftError):
        await controller.execute_for_manifest(manifest, mutate_backend)


@pytest.mark.asyncio
async def test_apply_cancellation_after_dispatch_commits_and_cleans_up_first() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    started = threading.Event()
    release = threading.Event()
    backend = _Backend(
        lock,
        deploy_started=started,
        deploy_release=release,
    )
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    cancelled = False
    cancel_scope: anyio.CancelScope | None = None

    async def apply() -> None:
        nonlocal cancelled, cancel_scope
        with anyio.CancelScope() as scope:
            cancel_scope = scope
            try:
                await controller.apply(manifest)
            except asyncio.CancelledError:
                cancelled = True

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(apply)
        assert await anyio.to_thread.run_sync(started.wait, 2)
        assert cancel_scope is not None
        cancel_scope.cancel()
        release.set()

    assert cancelled
    assert ledger.records["orders"] == (
        manifest.generation,
        manifest.manifest_hash,
    )
    assert ledger.commits == 1
    assert lock.cleanup_count == 1
    assert not lock.active


@pytest.mark.asyncio
async def test_direct_asyncio_cancel_waits_for_dispatched_backend_and_commit() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    started = threading.Event()
    release = threading.Event()
    backend = _Backend(
        lock,
        deploy_started=started,
        deploy_release=release,
    )
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()

    task = asyncio.create_task(controller.apply(manifest))
    assert await anyio.to_thread.run_sync(started.wait, 2)
    task.cancel()
    await anyio.lowlevel.checkpoint()

    assert not task.done()
    assert lock.active
    task.cancel()
    await anyio.lowlevel.checkpoint()
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert ledger.records["orders"] == (
        manifest.generation,
        manifest.manifest_hash,
    )
    assert ledger.commits == 1
    assert lock.cleanup_count == 1
    assert not lock.active


@pytest.mark.asyncio
async def test_cancelled_mutation_with_blocked_identity_cannot_be_overtaken() -> None:
    lock = _SerialAsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        max_backend_concurrency=1,
    )
    manifest = _manifest()
    await controller.apply(manifest)
    await controller.start(manifest, resnapshot_acknowledged=True)

    identity_started = threading.Event()
    identity_release = threading.Event()
    backend_order: list[str] = []
    block_next_identity = True
    original_observation = backend.deployed_program_observation
    original_pause = backend.pause
    original_shutdown = backend.shutdown

    def blocking_identity(
        pipeline_name: str,
        program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        nonlocal block_next_identity
        result = original_observation(
            pipeline_name,
            program,
            deployment_identity=deployment_identity,
        )
        if block_next_identity:
            block_next_identity = False
            backend_order.append("identity-start")
            identity_started.set()
            assert identity_release.wait(timeout=5)
            backend_order.append("identity-finish")
        return result

    def ordered_pause(
        pipeline_name: str,
        *,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        backend_order.append("pause")
        return original_pause(
            pipeline_name,
            wait=wait,
            timeout_s=timeout_s,
        )

    def ordered_shutdown(
        pipeline_name: str,
        *,
        force: bool,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        backend_order.append("shutdown")
        return original_shutdown(
            pipeline_name,
            force=force,
            wait=wait,
            timeout_s=timeout_s,
        )

    backend.deployed_program_observation = blocking_identity  # type: ignore[method-assign]
    backend.pause = ordered_pause  # type: ignore[method-assign]
    backend.shutdown = ordered_shutdown  # type: ignore[method-assign]

    pause_task = asyncio.create_task(controller.pause(manifest))
    assert await anyio.to_thread.run_sync(identity_started.wait, 2)
    pause_task.cancel()
    await anyio.lowlevel.checkpoint()
    assert not pause_task.done()
    assert lock.active

    shutdown_task = asyncio.create_task(controller.shutdown(manifest))
    with anyio.fail_after(2):
        while len(lock.acquired) < 4:
            await anyio.lowlevel.checkpoint()

    assert not shutdown_task.done()
    assert backend_order == ["identity-start"]
    assert backend.lifecycle_calls == [LifecycleAction.START]

    identity_release.set()
    with pytest.raises(asyncio.CancelledError):
        await pause_task
    stopped = await shutdown_task

    assert stopped.state is PipelineState.STOPPED
    assert backend_order == [
        "identity-start",
        "identity-finish",
        "pause",
        "shutdown",
    ]
    assert backend.lifecycle_calls == [
        LifecycleAction.START,
        LifecycleAction.PAUSE,
        LifecycleAction.STOP,
    ]
    assert lock.cleanup_count == 4
    assert not lock.active


@pytest.mark.asyncio
async def test_direct_cancel_remains_primary_over_late_dispatched_failure() -> None:
    acquired = asyncio.Event()
    release = asyncio.Event()

    async def fail_after_acquire(mark_acquired: Callable[[], None]) -> None:
        mark_acquired()
        acquired.set()
        await release.wait()
        raise RuntimeError("late reconciliation failure")

    task = asyncio.create_task(async_controller_module._run_dispatched(fail_after_acquire))
    await acquired.wait()
    task.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_direct_asyncio_cancel_during_ledger_cleanup_waits_for_unlock() -> None:
    cleanup_started = anyio.Event()
    cleanup_release = anyio.Event()

    class CleanupLedger(_AsyncLedger):
        @asynccontextmanager
        async def admit(
            self,
            *args: Any,
            **kwargs: Any,
        ) -> AsyncIterator[DeploymentAdmission]:
            async with _AsyncLedger.admit(self, *args, **kwargs) as admission:
                yield admission
                cleanup_started.set()
                await cleanup_release.wait()

    lock = _AsyncLock()
    ledger = CleanupLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    task = asyncio.create_task(controller.apply(manifest))
    await cleanup_started.wait()

    task.cancel()
    await anyio.lowlevel.checkpoint()

    assert not task.done()
    assert lock.active
    assert ledger.commits == 0
    cleanup_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert ledger.commits == 1
    assert lock.cleanup_count == 1
    assert not lock.active


@pytest.mark.asyncio
async def test_direct_cancel_before_lock_acquisition_cancels_cleanly() -> None:
    acquisition_started = anyio.Event()
    acquisition_cancelled = anyio.Event()
    never_acquire = anyio.Event()

    class WaitingLock(_AsyncLock):
        @asynccontextmanager
        async def acquire(self, pipeline_name: str) -> AsyncIterator[None]:
            self.acquired.append(pipeline_name)
            acquisition_started.set()
            try:
                await never_acquire.wait()
                raise AssertionError("test lock unexpectedly acquired")
                yield  # pragma: no cover
            except asyncio.CancelledError:
                acquisition_cancelled.set()
                raise

    lock = WaitingLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    task = asyncio.create_task(controller.apply(_manifest()))
    await acquisition_started.wait()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert acquisition_cancelled.is_set()
    assert not lock.active
    assert ledger.admissions == 0
    assert backend.deploy_calls == 0


@pytest.mark.asyncio
async def test_generation_transition_rejects_physical_backend_aba() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    first = _manifest()
    await controller.apply(first)
    backend.pipeline_id = "01983f1e-7b2a-7c4d-8e9f-0123456789ac"

    with pytest.raises(ControllerDriftError):
        await controller.apply(_manifest(generation=2))

    assert ledger.rollbacks == 1
    assert backend.deploy_calls == 1


@pytest.mark.asyncio
async def test_status_and_every_lifecycle_method_preserve_fences() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)

    assert (await controller.status_for_manifest(manifest)).state is PipelineState.STOPPED
    started = await controller.start(
        manifest,
        resnapshot_acknowledged=True,
    )
    paused = await controller.pause(manifest)
    resumed = await controller.resume(manifest)
    stopped = await controller.shutdown(manifest, force=True)

    assert [
        started.state,
        paused.state,
        resumed.state,
        stopped.state,
    ] == [
        PipelineState.RUNNING,
        PipelineState.PAUSED,
        PipelineState.RUNNING,
        PipelineState.STOPPED,
    ]
    assert backend.lifecycle_calls == [
        LifecycleAction.START,
        LifecycleAction.PAUSE,
        LifecycleAction.RESUME,
        LifecycleAction.STOP,
    ]
    assert not lock.active


@pytest.mark.asyncio
async def test_native_reset_transition_and_decommission_are_async_and_idempotent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    state_reset = False
    state_checks = 0
    state_resets = 0
    preflight_report = validate_logical_replication(
        _PreflightConnection(),
        _CDC_CONFIG,
        raise_on_error=True,
    )

    async def validate_async(
        _connectable: object,
        _config: PostgresCDCConfig,
        *,
        raise_on_error: bool,
        timeout_s: float,
    ) -> Any:
        assert raise_on_error
        assert timeout_s == 30.0
        await anyio.lowlevel.checkpoint()
        return preflight_report

    async def is_reset_async(
        _connectable: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        timeout_s: float,
    ) -> bool:
        nonlocal state_checks
        assert timeout_s == 30.0
        state_checks += 1
        await anyio.lowlevel.checkpoint()
        return state_reset

    async def reset_async(
        _connectable: object,
        configs: tuple[PostgresCDCConfig, ...],
        *,
        destructive_acknowledged: bool,
        timeout_s: float,
    ) -> tuple[int, ...]:
        nonlocal state_reset, state_resets
        assert destructive_acknowledged
        assert timeout_s == 30.0
        state_resets += 1
        state_reset = True
        await anyio.lowlevel.checkpoint()
        return tuple(postgres_cdc_pipeline_id(config) for config in configs)

    monkeypatch.setattr(
        async_controller_module,
        "validate_logical_replication_async",
        validate_async,
    )
    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        is_reset_async,
    )
    monkeypatch.setattr(
        async_controller_module,
        "reset_postgres_cdc_state_async",
        reset_async,
    )

    async def resolver(_config: PostgresCDCConfig) -> object:
        await anyio.lowlevel.checkpoint()
        return object()

    controller = _controller(backend, lock, ledger, resolver=resolver)
    program = _native_program()
    prior = _manifest(program=program)
    state_reset = True
    await controller.apply(prior)
    target = _manifest(generation=2, program=program)
    state_reset = False
    operation_id = "00000000-0000-0000-0000-000000000884"

    token = await controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    active_retry_counts = (state_resets, backend.deploy_calls, backend.status_calls)
    active_retry_token = await controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    assert active_retry_token._operation_id == token._operation_id
    assert (state_resets, backend.deploy_calls, backend.status_calls) == active_retry_counts
    applied = await controller.apply(target, resnapshot_token=active_retry_token)
    receipt_retry_counts = (state_resets, backend.deploy_calls, backend.status_calls)
    repeated_token = await controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    repeated_apply = await controller.apply(target, resnapshot_token=repeated_token)
    assert repeated_apply == applied
    assert repeated_apply.operation_id == operation_id
    assert (state_resets, backend.deploy_calls, backend.status_calls) == receipt_retry_counts
    await controller.start(
        target,
        resnapshot_acknowledged=True,
        resnapshot_token=token,
    )
    idempotent_start = await controller.start(
        target,
        resnapshot_acknowledged=True,
        resnapshot_token=token,
    )
    assert idempotent_start.changed is False
    await controller.shutdown(target)
    await controller.decommission(
        target,
        destructive_acknowledged=True,
    )
    repeated = await controller.decommission(
        target,
        destructive_acknowledged=True,
    )

    assert state_checks >= 6
    assert state_resets == 1
    assert backend.delete_calls == 1
    assert ledger.releases == 1
    assert repeated.existed is False
    assert not lock.active


@pytest.mark.asyncio
async def test_native_decommission_survives_withdrawn_runtime_qualification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    resolver = _install_reset_native_async_dependencies(monkeypatch)
    controller = _controller(backend, lock, ledger, resolver=resolver)
    manifest = _manifest(program=_native_program())
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    await controller.apply(manifest)
    identity_calls = 0

    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset(),
    )

    def forbidden_capability_probe() -> RuntimeCapabilityReport:
        raise AssertionError("decommission must not probe native CDC qualification")

    def runtime_identity() -> RuntimeIdentity:
        nonlocal identity_calls
        identity_calls += 1
        backend._thread()
        return _RUNTIME_IDENTITY

    monkeypatch.setattr(backend, "capabilities", forbidden_capability_probe)
    monkeypatch.setattr(backend, "runtime_identity", runtime_identity)

    deleted = await controller.decommission(
        manifest,
        destructive_acknowledged=True,
    )

    assert deleted.existed is True
    assert identity_calls == 1
    assert backend.delete_calls == 1
    assert ledger.owners == {}
    assert ledger.postgres_ids[manifest.program.name] == ()
    assert ledger.decommissioned == {manifest.program.name}
    assert pipeline_id not in ledger.owners


@pytest.mark.asyncio
async def test_native_decommission_rejects_mismatched_runtime_after_qualification_withdrawal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    resolver = _install_reset_native_async_dependencies(monkeypatch)
    controller = _controller(backend, lock, ledger, resolver=resolver)
    manifest = _manifest(program=_native_program())
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    await controller.apply(manifest)

    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset(),
    )

    def forbidden_capability_probe() -> RuntimeCapabilityReport:
        raise AssertionError("decommission must not probe native CDC qualification")

    def mismatched_runtime_identity() -> RuntimeIdentity:
        backend._thread()
        return manifest.runtime_identity.model_copy(update={"build_id": "different-build"})

    monkeypatch.setattr(backend, "capabilities", forbidden_capability_probe)
    monkeypatch.setattr(backend, "runtime_identity", mismatched_runtime_identity)

    with pytest.raises(ControllerCompatibilityError, match="runtime identity"):
        await controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    assert backend.delete_calls == 0
    assert ledger.owners == {pipeline_id: manifest.program.name}
    assert ledger.postgres_ids[manifest.program.name] == (pipeline_id,)
    assert ledger.decommissioned == set()


@pytest.mark.asyncio
async def test_validate_manifest_uses_async_runtime_path_and_rejects_mismatch() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()

    await controller.validate_manifest(manifest)

    backend.runtime_identity = lambda: RuntimeIdentity(  # type: ignore[method-assign]
        version="0.324.1",
        revision="different",
        build_id="different",
        platform="linux/arm64",
    )
    with pytest.raises(ControllerCompatibilityError, match="runtime identity"):
        await controller.validate_manifest(manifest)


@pytest.mark.asyncio
async def test_native_runtime_capability_failures_are_fail_closed() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: object(),
    )
    manifest = _manifest(program=_native_program())

    backend.capabilities = lambda: RuntimeCapabilityReport(  # type: ignore[method-assign]
        identity=_RUNTIME_IDENTITY,
        native_postgres_cdc=NativePostgresCdcCapability.UNSUPPORTED,
        reason="unsupported",
    )
    with pytest.raises(UnsupportedRuntimeCapabilityError):
        await controller.validate_manifest(manifest)

    def authentication_failure() -> RuntimeCapabilityReport:
        raise BackendAuthenticationError(
            "secret detail",
            operation="probe",
        )

    backend.capabilities = authentication_failure  # type: ignore[method-assign]
    with pytest.raises(BackendAuthenticationError, match="authentication failed"):
        await controller.validate_manifest(manifest)

    def unavailable() -> RuntimeCapabilityReport:
        raise BackendUnavailableError(
            "secret detail",
            operation="probe",
            retryable=True,
        )

    backend.capabilities = unavailable  # type: ignore[method-assign]
    with pytest.raises(UnsupportedRuntimeCapabilityError) as exc_info:
        await controller.validate_manifest(manifest)
    assert exc_info.value.retryable is True

    backend.capabilities = None  # type: ignore[method-assign]
    with pytest.raises(UnsupportedRuntimeCapabilityError, match="cannot verify"):
        await controller.validate_manifest(manifest)


@pytest.mark.asyncio
async def test_known_broken_runtime_rejects_before_async_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    known_broken_identity = RuntimeIdentity(
        version="0.324.0",
        revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214",
        build_id="pgviewkit-test-postgres-cdc-atomic-completion-v2",
        platform="linux/arm64",
        image_digest=("sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042"),
    )
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(
        lock,
        capability_report=RuntimeCapabilityReport(
            identity=known_broken_identity,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="the exact test runtime is known broken",
        ),
    )
    resolver_calls: list[PostgresCDCConfig] = []
    schema_calls = 0

    def resolver(config: PostgresCDCConfig) -> object:
        resolver_calls.append(config)
        return object()

    async def inspect_source(
        manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        nonlocal schema_calls
        schema_calls += 1
        return manifest.program.source_schema_fingerprint

    async def forbidden_source_state_call(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("source-side connector state must not be touched")

    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        forbidden_source_state_call,
    )
    monkeypatch.setattr(
        async_controller_module,
        "reset_postgres_cdc_state_async",
        forbidden_source_state_call,
    )
    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=resolver,
        source_schema_inspector=inspect_source,
    )

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        await controller.apply(
            _manifest(
                program=_native_program(),
                runtime_identity=known_broken_identity,
            )
        )

    assert raised.value.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert raised.value.details["state"] == NativePostgresCdcCapability.VERIFIED.value
    assert raised.value.details["reason"] == RuntimeQualificationReason.KNOWN_BROKEN.value
    assert backend.deploy_calls == 0
    assert backend.hashes == {}
    assert ledger.records == {}
    assert ledger.identities == {}
    assert ledger.postgres_ids == {}
    assert ledger.owners == {}
    assert ledger.transitions == {}
    assert ledger.receipts == {}
    assert ledger.admissions == 0
    assert ledger.commits == 0
    assert resolver_calls == []
    assert schema_calls == 0


@pytest.mark.asyncio
async def test_source_and_preflight_failures_are_redacted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    manifest = _manifest()

    async def schema_failure(
        _manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        raise RuntimeError("secret schema failure")

    controller = AsyncDeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_IDENTITY_KEY,
        source_schema_inspector=schema_failure,
        **_runner_pair(),
    )
    with pytest.raises(
        ControllerCompatibilityError,
        match="could not be re-observed",
    ) as exc_info:
        await controller.apply(manifest)
    assert "secret" not in str(exc_info.value)

    native = _manifest(program=_native_program())
    native_controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: object(),
    )

    async def preflight_failure(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("secret preflight failure")

    monkeypatch.setattr(
        async_controller_module,
        "validate_logical_replication_async",
        preflight_failure,
    )
    with pytest.raises(
        ControllerCompatibilityError,
        match="preflight revalidation failed",
    ) as exc_info:
        await native_controller.apply(native)
    assert "secret" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_fused_shared_connection_keeps_lock_and_ledger_on_one_session() -> None:
    shared_connectable = object()
    connection = object()

    class ConnectionLock(_AsyncLock):
        connection_acquisitions = 0

        @asynccontextmanager
        async def acquire_shared_connection(
            self,
            pipeline_name: str,
        ) -> AsyncIterator[object]:
            self.shared_acquired.append(pipeline_name)
            self.connection_acquisitions += 1
            self.shared_active += 1
            try:
                yield connection
            finally:
                await anyio.lowlevel.checkpoint()
                self.shared_active -= 1

    class ConnectionLedger(_AsyncLedger):
        connection_verifications = 0

        async def verify_on_connection(
            self,
            observed_connection: object,
            pipeline_name: str,
            generation: int,
            manifest_hash: str,
            *,
            postgres_pipeline_ids: tuple[int, ...] = (),
        ) -> BackendPipelineIdentity:
            assert observed_connection is connection
            assert self.records[pipeline_name] == (generation, manifest_hash)
            assert not postgres_pipeline_ids
            self.connection_verifications += 1
            return self.identities[pipeline_name]

    lock = ConnectionLock()
    ledger = ConnectionLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    lock.connectable = shared_connectable
    ledger.connectable = shared_connectable

    status = await controller.status_for_manifest(manifest)

    assert status.state is PipelineState.STOPPED
    assert lock.connection_acquisitions == 2
    assert ledger.connection_verifications == 2


@pytest.mark.asyncio
async def test_fused_exclusive_control_plane_never_borrows_a_second_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared_connectable = object()

    class TransactionTrackingConnection:
        active = False
        rollbacks = 0

        def in_transaction(self) -> bool:
            return self.active

        def begin_implicit_read(self) -> None:
            assert not self.active
            self.active = True

        async def rollback(self) -> None:
            assert self.active
            self.active = False
            self.rollbacks += 1

    connection = TransactionTrackingConnection()

    class ConnectionLock(_AsyncLock):
        connectable = shared_connectable
        connection_acquisitions = 0

        @asynccontextmanager
        async def acquire(self, _pipeline_name: str) -> AsyncIterator[None]:
            raise AssertionError("generic exclusive lock must not be used")
            yield  # pragma: no cover

        @asynccontextmanager
        async def acquire_connection(
            self,
            pipeline_name: str,
        ) -> AsyncIterator[object]:
            self.acquired.append(pipeline_name)
            self.connection_acquisitions += 1
            assert not self.active
            self.active = True
            try:
                yield connection
            finally:
                await anyio.lowlevel.checkpoint()
                self.active = False

    class ConnectionLedger(_AsyncLedger):
        connectable = shared_connectable

        @asynccontextmanager
        async def admit(
            self,
            *_args: Any,
            **_kwargs: Any,
        ) -> AsyncIterator[DeploymentAdmission]:
            raise AssertionError("generic ledger admission must not be used")
            yield  # pragma: no cover

        async def verify(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("generic ledger verification must not be used")

        async def is_decommissioned(
            self,
            *_args: Any,
            **_kwargs: Any,
        ) -> bool:
            raise AssertionError("generic tombstone read must not be used")

        @asynccontextmanager
        async def release(
            self,
            *_args: Any,
            **_kwargs: Any,
        ) -> AsyncIterator[None]:
            raise AssertionError("generic ledger release must not be used")
            yield  # pragma: no cover

        @asynccontextmanager
        async def admit_on_connection(
            self,
            observed_connection: object,
            *args: Any,
            **kwargs: Any,
        ) -> AsyncIterator[DeploymentAdmission]:
            assert observed_connection is connection
            self.admit_connections.append(observed_connection)
            async with _AsyncLedger.admit(self, *args, **kwargs) as admission:
                yield admission

        async def verify_on_connection(
            self,
            observed_connection: object,
            *args: Any,
            **kwargs: Any,
        ) -> BackendPipelineIdentity:
            assert observed_connection is connection
            self.verify_connections.append(observed_connection)
            return await _AsyncLedger.verify(self, *args, **kwargs)

        async def is_decommissioned_on_connection(
            self,
            observed_connection: object,
            *args: Any,
            **kwargs: Any,
        ) -> bool:
            assert observed_connection is connection
            self.tombstone_connections.append(observed_connection)
            return await _AsyncLedger.is_decommissioned(self, *args, **kwargs)

        @asynccontextmanager
        async def release_on_connection(
            self,
            observed_connection: object,
            *args: Any,
            **kwargs: Any,
        ) -> AsyncIterator[None]:
            assert observed_connection is connection
            self.release_connections.append(observed_connection)
            async with _AsyncLedger.release(self, *args, **kwargs):
                yield

    lock = ConnectionLock()
    ledger = ConnectionLedger(lock)
    ledger.admit_connections = []
    ledger.verify_connections = []
    ledger.tombstone_connections = []
    ledger.release_connections = []
    backend = _Backend(lock)
    preflight_report = validate_logical_replication(
        _PreflightConnection(),
        _CDC_CONFIG,
        raise_on_error=True,
    )
    source_connection_observations = 0
    state_reset = True
    state_resets = 0

    async def validate_on_lock_connection(
        observed_connection: object,
        _config: PostgresCDCConfig,
        *,
        raise_on_error: bool,
        timeout_s: float,
    ) -> Any:
        nonlocal source_connection_observations
        assert observed_connection is connection
        assert raise_on_error
        assert timeout_s == 30.0
        connection.begin_implicit_read()
        source_connection_observations += 1
        return preflight_report

    async def state_on_lock_connection(
        observed_connection: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        timeout_s: float,
    ) -> bool:
        nonlocal source_connection_observations
        assert observed_connection is connection
        assert timeout_s == 30.0
        connection.begin_implicit_read()
        source_connection_observations += 1
        return state_reset

    async def reset_on_lock_connection(
        observed_connection: object,
        configs: tuple[PostgresCDCConfig, ...],
        *,
        destructive_acknowledged: bool,
        timeout_s: float,
    ) -> tuple[int, ...]:
        nonlocal source_connection_observations, state_reset, state_resets
        assert observed_connection is connection
        assert destructive_acknowledged
        assert timeout_s == 30.0
        assert not connection.in_transaction()
        state_reset = True
        state_resets += 1
        # The real helper's post-commit verification auto-begins this read.
        connection.begin_implicit_read()
        source_connection_observations += 1
        return tuple(postgres_cdc_pipeline_id(config) for config in configs)

    async def schema_on_lock_connection(
        manifest: DeploymentManifest,
        observed_connection: object,
    ) -> str:
        nonlocal source_connection_observations
        assert observed_connection is connection
        connection.begin_implicit_read()
        source_connection_observations += 1
        return manifest.program.source_schema_fingerprint

    monkeypatch.setattr(
        async_controller_module,
        "validate_logical_replication_async",
        validate_on_lock_connection,
    )
    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        state_on_lock_connection,
    )
    monkeypatch.setattr(
        async_controller_module,
        "reset_postgres_cdc_state_async",
        reset_on_lock_connection,
    )
    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: shared_connectable,
        source_schema_inspector=schema_on_lock_connection,
    )
    manifest = _manifest(program=_native_program())

    with anyio.fail_after(2):
        await controller.apply(manifest)
        await controller.start(
            manifest,
            resnapshot_acknowledged=True,
        )
        await controller.shutdown(manifest)
        state_reset = False
        await controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    assert lock.connection_acquisitions == 4
    assert len(ledger.admit_connections) == 4
    # Mutations are authorized by their epoch-fenced transition/admission,
    # while read-only verification remains reserved for prepared reads.
    assert len(ledger.verify_connections) == 0
    assert len(ledger.tombstone_connections) == 1
    assert len(ledger.release_connections) == 1
    assert state_resets == 1
    assert source_connection_observations >= 4
    assert connection.rollbacks == source_connection_observations
    assert not connection.in_transaction()


@pytest.mark.asyncio
async def test_execute_rejects_stopped_state_and_detects_post_read_state_change() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)

    with pytest.raises(InvalidPipelineStateError):
        await controller.execute_for_manifest(manifest, lambda: 1)

    backend.state = PipelineState.RUNNING

    def stop_during_read() -> int:
        backend.state = PipelineState.STOPPED
        return 1

    with pytest.raises(ControllerDriftError, match="serving state changed"):
        await controller.execute_for_manifest(manifest, stop_during_read)


@pytest.mark.asyncio
async def test_execute_cancels_non_coroutine_awaitable_results() -> None:
    class AwaitableResult:
        cancelled = False

        def __await__(self):
            if False:  # pragma: no cover - makes this a valid iterator
                yield
            return 1

        def cancel(self) -> None:
            self.cancelled = True

    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    backend.state = PipelineState.RUNNING
    result = AwaitableResult()

    with pytest.raises(TypeError, match="returned an awaitable"):
        await controller.execute_for_manifest(manifest, lambda: result)

    assert result.cancelled


@pytest.mark.asyncio
async def test_postgres_grouping_and_reset_failures_stay_native_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    without_resolver = _controller(backend, lock, ledger)
    assert await without_resolver._postgres_state_groups_for_configs(()) == ()
    with pytest.raises(ControllerCompatibilityError, match="trusted connection"):
        await without_resolver._postgres_state_groups_for_configs((_CDC_CONFIG,))

    broken_resolver = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: (_ for _ in ()).throw(RuntimeError("secret")),
    )
    with pytest.raises(
        ControllerCompatibilityError,
        match="connection resolution failed",
    ):
        await broken_resolver._postgres_state_groups_for_configs((_CDC_CONFIG,))

    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: object(),
    )

    async def not_reset(
        _connectable: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        timeout_s: float,
    ) -> bool:
        assert timeout_s == 30.0
        return False

    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        not_reset,
    )
    with pytest.raises(
        ControllerCompatibilityError,
        match="verified full PostgreSQL CDC resnapshot",
    ):
        await controller._verify_postgres_configs_reset((_CDC_CONFIG,))


@pytest.mark.asyncio
async def test_public_destructive_and_fixed_apply_guards_fail_before_mutation() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()

    with pytest.raises(ControllerCompatibilityError, match="replace=True"):
        await controller.apply(manifest, replace=False)
    with pytest.raises(ControllerCompatibilityError, match="wait=True"):
        await controller.apply(manifest, wait=False)
    with pytest.raises(ControllerCompatibilityError, match="acknowledged"):
        await controller.start(manifest, resnapshot_acknowledged=False)  # type: ignore[arg-type]
    with pytest.raises(ControllerCompatibilityError, match="acknowledged"):
        await controller.decommission(
            manifest,
            destructive_acknowledged=False,  # type: ignore[arg-type]
        )
    with pytest.raises(ControllerCompatibilityError, match="native PostgreSQL CDC"):
        await controller.reset_for_resnapshot(
            manifest,
            target_manifest=manifest,
            destructive_acknowledged=True,
        )

    native = _manifest(program=_native_program())
    with pytest.raises(ControllerCompatibilityError, match="acknowledged"):
        await controller.reset_for_resnapshot(
            native,
            target_manifest=native,
            destructive_acknowledged=False,  # type: ignore[arg-type]
        )
    with pytest.raises(ControllerCompatibilityError, match="immediately next"):
        await controller.reset_for_resnapshot(
            native,
            target_manifest=_manifest(generation=3, program=_native_program()),
            destructive_acknowledged=True,
        )
    with pytest.raises(ControllerCompatibilityError, match="same pipeline"):
        await controller.reset_for_resnapshot(
            native,
            target_manifest=_manifest(
                generation=2,
                program=_native_program("other_cdc"),
            ),
            destructive_acknowledged=True,
        )

    assert backend.deploy_calls == 0
    assert not lock.acquired


def test_constructor_rejects_one_argument_schema_inspector_before_io() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)

    with pytest.raises(TypeError, match="control_connection"):
        AsyncDeploymentController(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            expected_sdk_version="0.324.0",
            deployment_identity_key=_IDENTITY_KEY,
            source_schema_inspector=lambda _manifest: "unused",  # type: ignore[arg-type]
            **_runner_pair(),
        )

    with pytest.raises(TypeError, match=r"inspector.*native async"):
        AsyncDeploymentController(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            expected_sdk_version="0.324.0",
            deployment_identity_key=_IDENTITY_KEY,
            source_schema_inspector=lambda _manifest, _connection: "unused",  # type: ignore[arg-type]
            **_runner_pair(),
        )

    async def schema(
        manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        return manifest.program.source_schema_fingerprint

    with pytest.raises(TypeError, match=r"resolver.*native async"):
        AsyncDeploymentController(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            expected_sdk_version="0.324.0",
            deployment_identity_key=_IDENTITY_KEY,
            source_schema_inspector=schema,
            postgres_preflight_connection_resolver=lambda _config: object(),  # type: ignore[arg-type]
            **_runner_pair(),
        )

    assert not lock.acquired
    assert not backend.worker_threads


@pytest.mark.parametrize(
    ("component", "method_name"),
    (
        ("lock", "acquire"),
        ("lock", "acquire_shared"),
        ("ledger", "admit"),
        ("ledger", "release"),
        ("ledger", "verify"),
        ("ledger", "is_decommissioned"),
        ("ledger", "inspect_transition"),
        ("ledger", "inspect_completion"),
        ("ledger", "begin_transition"),
        ("ledger", "advance_transition"),
        ("ledger", "poison_transition"),
    ),
)
def test_constructor_rejects_sync_control_protocol_before_invocation(
    component: str,
    method_name: str,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    calls = 0

    def sync_method(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        raise AssertionError("synchronous control protocol was invoked")

    target = lock if component == "lock" else ledger
    setattr(target, method_name, sync_method)

    with pytest.raises(TypeError, match=rf"{method_name}.*native async"):
        AsyncDeploymentController(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            expected_sdk_version="0.324.0",
            deployment_identity_key=_IDENTITY_KEY,
            source_schema_inspector=_source_schema,
            **_runner_pair(),
        )

    assert calls == 0
    assert not lock.acquired
    assert not backend.worker_threads


@pytest.mark.parametrize(
    ("component", "method_name"),
    (
        ("lock", "acquire_connection"),
        ("lock", "acquire_shared_connection"),
        ("ledger", "admit_on_connection"),
        ("ledger", "release_on_connection"),
        ("ledger", "verify_on_connection"),
        ("ledger", "is_decommissioned_on_connection"),
        ("ledger", "inspect_transition_on_connection"),
        ("ledger", "inspect_completion_on_connection"),
        ("ledger", "begin_transition_on_connection"),
        ("ledger", "advance_transition_on_connection"),
        ("ledger", "poison_transition_on_connection"),
    ),
)
def test_constructor_rejects_sync_connection_bound_protocol_before_invocation(
    component: str,
    method_name: str,
) -> None:
    shared_connectable = object()
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    lock.connectable = shared_connectable
    ledger.connectable = shared_connectable
    backend = _Backend(lock)
    calls = 0

    def sync_method(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        raise AssertionError("synchronous connection-bound protocol was invoked")

    target = lock if component == "lock" else ledger
    setattr(target, method_name, sync_method)

    with pytest.raises(TypeError, match=rf"{method_name}.*native async"):
        AsyncDeploymentController(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            expected_sdk_version="0.324.0",
            deployment_identity_key=_IDENTITY_KEY,
            source_schema_inspector=_source_schema,
            **_runner_pair(),
        )

    assert calls == 0
    assert not lock.acquired
    assert not backend.worker_threads


def test_constructor_rejects_nonidentical_connectables_on_same_pool_before_io() -> None:
    class SyncEngine:
        def __init__(self, pool: object) -> None:
            self.pool = pool

    class Engine:
        def __init__(self, pool: object) -> None:
            self.sync_engine = SyncEngine(pool)
            self.connect_calls = 0

        def connect(self) -> None:
            self.connect_calls += 1
            raise AssertionError("constructor performed I/O")

    class Connection:
        def __init__(self, engine: Engine) -> None:
            self.engine = engine

    async def schema(
        manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        return manifest.program.source_schema_fingerprint

    pool = object()
    engine = Engine(pool)
    other_engine_same_pool = Engine(pool)
    first_connection = Connection(engine)
    second_connection = Connection(engine)
    cases = (
        (engine, first_connection),
        (first_connection, engine),
        (first_connection, second_connection),
        (engine, other_engine_same_pool),
    )
    backend_lock = _AsyncLock()
    backend = _Backend(backend_lock)
    for lock_connectable, ledger_connectable in cases:
        lock = _AsyncLock()
        ledger = _AsyncLedger(lock)
        lock.connectable = lock_connectable
        ledger.connectable = ledger_connectable
        with pytest.raises(
            ControllerCompatibilityError,
            match="identical connectable",
        ):
            AsyncDeploymentController(
                backend,  # type: ignore[arg-type]
                lock,
                ledger,
                expected_sdk_version="0.324.0",
                deployment_identity_key=_IDENTITY_KEY,
                source_schema_inspector=schema,
                **_runner_pair(),
            )

    assert engine.connect_calls == 0
    assert other_engine_same_pool.connect_calls == 0
    assert not backend.worker_threads


@pytest.mark.asyncio
async def test_direct_controller_rejects_source_alias_of_locked_pool_before_io() -> None:
    class SyncEngine:
        def __init__(self, pool: object) -> None:
            self.pool = pool

    class Engine:
        def __init__(self, pool: object) -> None:
            self.sync_engine = SyncEngine(pool)
            self.connect_calls = 0

        def connect(self) -> None:
            self.connect_calls += 1
            raise AssertionError("alias rejection performed a second checkout")

    class Connection:
        def __init__(self, engine: Engine) -> None:
            self.engine = engine

    pool = object()
    control_engine = Engine(pool)
    locked_connection = Connection(control_engine)
    aliased_source_connection = Connection(control_engine)
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    lock.connectable = control_engine
    ledger.connectable = control_engine
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: aliased_source_connection,
    )

    with pytest.raises(
        ControllerCompatibilityError,
        match="connection resolution failed",
    ):
        await controller._postgres_state_groups_for_configs(
            (_CDC_CONFIG,),
            control_connection=locked_connection,
        )

    assert control_engine.connect_calls == 0
    assert not backend.worker_threads


@pytest.mark.asyncio
async def test_unapplied_lifecycle_and_missing_durable_identity_fail_closed() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()

    with pytest.raises(ControllerDriftError, match="applied first"):
        await controller.pause(manifest)

    await controller.apply(manifest)
    ledger.identities["orders"] = None  # type: ignore[assignment]
    with pytest.raises(ControllerDriftError, match="trusted backend"):
        await controller.pause(manifest)


@pytest.mark.asyncio
async def test_first_create_retry_is_reasserted_and_untracked_backend_is_refused() -> None:
    manifest = _manifest()
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    backend.hashes["orders"] = manifest.program_identity
    backend.state = PipelineState.STOPPED
    controller = _controller(backend, lock, ledger)

    result = await controller.apply(manifest)

    assert result.applied is True
    assert result.replaced is True
    assert backend.deploy_calls == 1

    foreign_lock = _AsyncLock()
    foreign_ledger = _AsyncLedger(foreign_lock)
    foreign_backend = _Backend(foreign_lock)
    foreign_backend.hashes["orders"] = "f" * 64
    foreign_controller = _controller(
        foreign_backend,
        foreign_lock,
        foreign_ledger,
    )
    with pytest.raises(ControllerDriftError, match="untracked"):
        await foreign_controller.apply(manifest)


@pytest.mark.asyncio
async def test_async_apply_explicitly_takes_over_pre_dispatch_failure() -> None:
    manifest = _manifest()
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    backend.hashes[manifest.program.name] = "f" * 64
    backend.state = PipelineState.STOPPED
    controller = _controller(backend, lock, ledger)

    with pytest.raises(ControllerDriftError, match="untracked"):
        await controller.apply(manifest)

    transition = ledger.transitions[manifest.program.name]
    assert transition.operation_id is not None
    assert transition.owner_epoch is not None
    assert transition.state_epoch is not None
    with pytest.raises(ControllerDriftError, match="explicit takeover"):
        await controller.apply(manifest)

    backend.hashes.clear()
    result = await controller.apply(
        manifest,
        resume_operation_id=transition.operation_id,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )

    assert result.applied is True
    assert backend.deploy_calls == 1


@pytest.mark.asyncio
async def test_async_recreated_controller_can_inspect_exact_recovery_authority() -> None:
    manifest = _manifest()
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    backend.hashes[manifest.program.name] = "f" * 64
    backend.state = PipelineState.STOPPED
    first = _controller(backend, lock, ledger)

    with pytest.raises(ControllerDriftError, match="untracked"):
        await first.apply(manifest)

    recreated = _controller(backend, lock, ledger)
    authority = await recreated.inspect_transition(manifest.program.name)

    assert authority == ledger.transitions[manifest.program.name]
    assert authority is not None
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    assert lock.shared_active == 0
    with pytest.raises(ControllerCompatibilityError, match="pipeline_name"):
        await recreated.inspect_transition("bad\x00name")


@pytest.mark.asyncio
async def test_async_apply_recovery_authority_is_all_or_none() -> None:
    lock = _AsyncLock()
    controller = _controller(_Backend(lock), lock, _AsyncLedger(lock))

    with pytest.raises(ControllerCompatibilityError, match="operation UUID"):
        await controller.apply(
            _manifest(),
            expected_owner_epoch=1,
            expected_state_epoch=1,
        )


@pytest.mark.asyncio
async def test_normal_generation_transition_and_decommission_without_backend() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    first = _manifest()
    second = _manifest(generation=2)
    await controller.apply(first)

    transitioned = await controller.apply(second)
    repeated = await controller.apply(second)

    assert transitioned.applied is True
    assert repeated.applied is False
    assert backend.deploy_calls == 2

    backend.hashes.clear()
    backend.state = PipelineState.NOT_FOUND
    deletion = await controller.decommission(
        second,
        destructive_acknowledged=True,
    )
    assert deletion.existed is False
    assert ledger.releases == 1


@pytest.mark.asyncio
async def test_decommissioned_tombstone_rejects_backend_reappearance() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    await controller.decommission(
        manifest,
        destructive_acknowledged=True,
    )
    backend.hashes["orders"] = manifest.program_identity
    backend.state = PipelineState.STOPPED

    with pytest.raises(ControllerDriftError, match="tombstone"):
        await controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )


@pytest.mark.asyncio
async def test_preflight_fingerprint_and_lifecycle_schema_drift_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    native = _manifest(program=_native_program())
    original_report = validate_logical_replication(
        _PreflightConnection(),
        _CDC_CONFIG,
        raise_on_error=True,
    )

    async def changed_preflight(*_args: Any, **_kwargs: Any) -> Any:
        return replace(
            original_report,
            server_version_num=original_report.server_version_num + 1,
        )

    async def is_reset(
        _connectable: object,
        _configs: tuple[PostgresCDCConfig, ...],
        *,
        timeout_s: float,
    ) -> bool:
        assert timeout_s == 30.0
        return True

    monkeypatch.setattr(
        async_controller_module,
        "validate_logical_replication_async",
        changed_preflight,
    )
    monkeypatch.setattr(
        async_controller_module,
        "postgres_cdc_state_is_reset_async",
        is_reset,
    )
    native_controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: object(),
    )
    with pytest.raises(ControllerCompatibilityError, match="immutable manifest"):
        await native_controller.apply(native)

    manifest = _manifest()
    controller = _controller(backend, lock, ledger)
    await controller.apply(manifest)

    async def wrong_schema(
        _manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        return "0" * 64

    drift_controller = AsyncDeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_IDENTITY_KEY,
        source_schema_inspector=wrong_schema,
        **_runner_pair(),
    )
    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        await drift_controller.resume(manifest)


@pytest.mark.asyncio
async def test_read_fence_capability_and_identity_guards() -> None:
    manifest = _manifest()

    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    await controller.apply(manifest)
    lock.acquire_shared = None  # type: ignore[method-assign]
    with pytest.raises(ControllerCompatibilityError, match="shared controller"):
        await controller.status_for_manifest(manifest)

    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    await controller.apply(manifest)

    async def invalid_verify(*_args: Any, **_kwargs: Any) -> Any:
        return None

    ledger.verify = invalid_verify  # type: ignore[method-assign]
    with pytest.raises(ControllerDriftError, match="trusted backend"):
        await controller.status_for_manifest(manifest)


@pytest.mark.asyncio
async def test_fused_read_rejects_invalid_connection_bound_identity() -> None:
    shared_connectable = object()

    class ConnectionLock(_AsyncLock):
        @asynccontextmanager
        async def acquire_shared_connection(
            self,
            _pipeline_name: str,
        ) -> AsyncIterator[object]:
            self.shared_active += 1
            try:
                yield object()
            finally:
                self.shared_active -= 1

    class ConnectionLedger(_AsyncLedger):
        async def verify_on_connection(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    lock = ConnectionLock()
    ledger = ConnectionLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)
    lock.connectable = shared_connectable
    ledger.connectable = shared_connectable

    with pytest.raises(ControllerDriftError, match="trusted backend"):
        await controller.status_for_manifest(manifest)


@pytest.mark.asyncio
async def test_reset_same_generation_conflict_and_missing_verify_are_rejected() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        resolver=lambda _config: object(),
    )
    native = _manifest(program=_native_program())
    changed_identity = RuntimeIdentity(
        version="0.324.0",
        revision="other-revision",
        build_id="test-build",
        platform="linux/arm64",
        image_digest=f"sha256:{'0' * 64}",
    )
    conflicting = DeploymentManifest.create(
        deployment_identity_key=_IDENTITY_KEY,
        generation=1,
        program=native.program,
        runtime_identity=changed_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_preflight_evidence=native.postgres_preflight_evidence,
    )
    with pytest.raises(ControllerCompatibilityError, match="same-generation"):
        await controller.reset_for_resnapshot(
            native,
            target_manifest=conflicting,
            destructive_acknowledged=True,
        )

    ledger.begin_transition = None  # type: ignore[method-assign]
    with pytest.raises(ControllerCompatibilityError, match="durable transition"):
        await controller.reset_for_resnapshot(
            native,
            target_manifest=native,
            destructive_acknowledged=True,
        )


@pytest.mark.asyncio
async def test_decommission_capability_source_and_backend_drift_guards() -> None:
    manifest = _manifest()
    for missing_method, message in (
        ("release", "atomic ledger release"),
        ("is_decommissioned", "tombstone recovery"),
    ):
        lock = _AsyncLock()
        ledger = _AsyncLedger(lock)
        backend = _Backend(lock)
        controller = _controller(backend, lock, ledger)
        setattr(ledger, missing_method, None)
        with pytest.raises(ControllerCompatibilityError, match=message):
            await controller.decommission(
                manifest,
                destructive_acknowledged=True,
            )

    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    await controller.apply(manifest)

    async def wrong_schema(
        _manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        return "f" * 64

    source_drift_controller = AsyncDeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_IDENTITY_KEY,
        source_schema_inspector=wrong_schema,
        **_runner_pair(),
    )
    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        await source_drift_controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    backend.state = PipelineState.RUNNING
    with pytest.raises(ControllerDriftError, match="exact stopped"):
        await controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )


@pytest.mark.asyncio
async def test_backend_observation_failures_are_normalized() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    await controller.apply(manifest)

    backend.state = PipelineState.FAILED
    with pytest.raises(ControllerDriftError, match="drift detected"):
        await controller.execute_for_manifest(manifest, lambda: 1)

    def status_failure(_pipeline_name: str) -> PipelineStatus:
        raise RuntimeError("secret")

    backend.status = status_failure  # type: ignore[method-assign]
    with pytest.raises(ControllerDriftError, match="observation failed"):
        await controller._observe_backend_deployment(
            "orders",
            expected_deployments={manifest.program_identity: manifest.program},
        )

    backend = _Backend(lock)
    backend.hashes["orders"] = manifest.program_identity
    controller = _controller(backend, lock, ledger)
    backend.deployed_program_identity = None  # type: ignore[method-assign]
    with pytest.raises(ControllerDriftError, match="hash observation failed"):
        await controller._observe_backend_deployment(
            "orders",
            expected_deployments={manifest.program_identity: manifest.program},
        )

    backend = _Backend(lock)
    backend.hashes["orders"] = manifest.program_identity
    controller = _controller(backend, lock, ledger)
    backend.deployed_program_observation = None  # type: ignore[method-assign]
    with pytest.raises(ControllerDriftError, match="hash observation failed"):
        await controller._observe_backend_deployment(
            "orders",
            expected_deployments={manifest.program_identity: manifest.program},
        )

    backend = _Backend(lock)
    backend.hashes["orders"] = manifest.program_identity
    controller = _controller(backend, lock, ledger)
    backend.deployed_program_observation = (  # type: ignore[method-assign]
        lambda *_args, **_kwargs: None
    )
    with pytest.raises(ControllerDriftError, match="content drift"):
        await controller._observe_backend_deployment(
            "orders",
            expected_deployments={manifest.program_identity: manifest.program},
        )


@pytest.mark.asyncio
async def test_raw_backend_identity_and_not_found_observation_guards() -> None:
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)
    backend.status = lambda pipeline_name: PipelineStatus(  # type: ignore[method-assign]
        pipeline_name=pipeline_name,
        state=PipelineState.NOT_FOUND,
    )
    controller = _controller(backend, lock, ledger)
    assert await controller._observe_backend_deployment(
        "orders",
        expected_deployments={},
    ) == (None, None, None)

    backend.deployed_pipeline_identity = None  # type: ignore[method-assign]
    with pytest.raises(ControllerDriftError, match="physical identity"):
        await controller._observe_backend_pipeline_identity("orders")

    backend.deployed_pipeline_identity = (  # type: ignore[method-assign]
        lambda _pipeline_name: "invalid"
    )
    with pytest.raises(ControllerDriftError, match="physical identity"):
        await controller._observe_backend_pipeline_identity("orders")


@pytest.mark.asyncio
async def test_apply_schema_missing_identity_and_backend_result_guards() -> None:
    manifest = _manifest()
    lock = _AsyncLock()
    ledger = _AsyncLedger(lock)
    backend = _Backend(lock)

    async def wrong_schema(
        _manifest: DeploymentManifest,
        _connection: Any | None,
    ) -> str:
        return "f" * 64

    controller = AsyncDeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_IDENTITY_KEY,
        source_schema_inspector=wrong_schema,
        **_runner_pair(),
    )
    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        await controller.apply(manifest)

    controller = _controller(backend, lock, ledger)
    await controller.apply(manifest)
    ledger.identities["orders"] = None  # type: ignore[assignment]
    with pytest.raises(ControllerDriftError, match="trusted prior"):
        await controller.apply(_manifest(generation=2))

    fresh_lock = _AsyncLock()
    fresh_ledger = _AsyncLedger(fresh_lock)
    missing_backend = _Backend(fresh_lock)
    original_deploy = missing_backend.deploy

    def deploy_without_identity(*args: Any, **kwargs: Any) -> DeploymentResult:
        return original_deploy(*args, **kwargs).model_copy(
            update={
                "backend_pipeline_id": None,
                "backend_pipeline_version": None,
            }
        )

    missing_backend.deploy = deploy_without_identity  # type: ignore[method-assign]
    missing_controller = _controller(
        missing_backend,
        fresh_lock,
        fresh_ledger,
    )
    with pytest.raises(ControllerDriftError, match="causal id/version"):
        await missing_controller.apply(manifest)
