from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import BaseModel

import pgviewkit.capabilities as capabilities_module
import pgviewkit.controller as controller_module
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    RuntimeQualificationReason,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    CONTROL_SCHEMA_VERSION,
    ControllerCompatibilityError,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentCompletionReceipt,
    DeploymentController,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresAdvisoryLock,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
    StaleDeploymentGenerationError,
)
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendError,
    BackendUnavailableError,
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
    normalize_postgres_relation,
    postgres_cdc_pipeline_id,
    validate_logical_replication,
)

_CDC_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:secret@db/orders",
    publication="orders_publication",
    source_table="public.orders",
)
_TEST_BUILD_ID = "feldera-test-build"
_TEST_PLATFORM = "linux/arm64"
_DEPLOYMENT_IDENTITY_KEY = b"pgviewkit-test-deployment-identity-key-v1"
_BACKEND_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"

pytestmark = pytest.mark.usefixtures("synthetic_qualified_runtime_registry")


def _healthy_preflight_row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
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
    values.update(overrides)
    if "source_table_oid" in overrides and "truncate_guard_trigger_relid" not in overrides:
        values["truncate_guard_trigger_relid"] = overrides["source_table_oid"]
    if (
        "truncate_guard_function_oid" in overrides
        and "truncate_guard_trigger_function_oid" not in overrides
    ):
        values["truncate_guard_trigger_function_oid"] = overrides["truncate_guard_function_oid"]
    return values


class _PreflightConnection:
    def __init__(self, row: dict[str, object] | None = None):
        self.row = row or _healthy_preflight_row()
        self.statements: list[str] = []

    def exec_driver_sql(self, sql: str) -> dict[str, object]:
        self.statements.append(sql)
        return self.row


@dataclass
class _PreflightResolver:
    connection: _PreflightConnection = field(default_factory=_PreflightConnection)
    configs: list[PostgresCDCConfig] = field(default_factory=list)

    def __call__(self, config: PostgresCDCConfig) -> _PreflightConnection:
        self.configs.append(config)
        schema, table = normalize_postgres_relation(config.source_table)
        digest = hashlib.sha256(f"{schema}\0{table}".encode()).hexdigest()[:12]
        self.connection.row.update(
            {
                "truncate_guard_trigger_name": f"pgviewkit_no_truncate_{digest}",
                "truncate_guard_function_namespace": schema,
                "truncate_guard_function_name": (f"pgviewkit_forbid_truncate_{digest}"),
            }
        )
        return self.connection


@dataclass
class _CDCStateModel:
    reset_ids: set[int]
    checks: list[tuple[int, ...]] = field(default_factory=list)
    resets: list[tuple[int, ...]] = field(default_factory=list)

    def state_is_reset(
        self,
        _connectable: object,
        configs: tuple[PostgresCDCConfig, ...],
    ) -> bool:
        pipeline_ids = tuple(sorted(postgres_cdc_pipeline_id(config) for config in configs))
        self.checks.append(pipeline_ids)
        return all(pipeline_id in self.reset_ids for pipeline_id in pipeline_ids)

    def reset(
        self,
        _connectable: object,
        configs: tuple[PostgresCDCConfig, ...],
        *,
        destructive_acknowledged: bool,
    ) -> tuple[int, ...]:
        assert destructive_acknowledged is True
        pipeline_ids = tuple(sorted(postgres_cdc_pipeline_id(config) for config in configs))
        self.resets.append(pipeline_ids)
        self.reset_ids.update(pipeline_ids)
        return pipeline_ids


def _install_cdc_state_model(
    monkeypatch: pytest.MonkeyPatch,
    *,
    reset_configs: tuple[PostgresCDCConfig, ...] = (),
) -> _CDCStateModel:
    state = _CDCStateModel({postgres_cdc_pipeline_id(config) for config in reset_configs})
    monkeypatch.setattr(
        controller_module,
        "postgres_cdc_state_is_reset",
        state.state_is_reset,
    )
    monkeypatch.setattr(
        controller_module,
        "reset_postgres_cdc_state",
        state.reset,
    )
    return state


def _default_preflight_resolver(config: PostgresCDCConfig) -> _PreflightConnection:
    row = _healthy_preflight_row()
    schema, table = normalize_postgres_relation(config.source_table)
    digest = hashlib.sha256(f"{schema}\0{table}".encode()).hexdigest()[:12]
    row.update(
        {
            "truncate_guard_trigger_name": f"pgviewkit_no_truncate_{digest}",
            "truncate_guard_function_namespace": schema,
            "truncate_guard_function_name": f"pgviewkit_forbid_truncate_{digest}",
        }
    )
    return _PreflightConnection(row)


def _program():
    return compile_pipeline(
        PipelineSpec(
            name="orders",
            views=(MaterializedView(name="order_totals", query="SELECT 1 AS total"),),
        )
    )


def _native_cdc_program(
    *,
    raw_ddl: bool = False,
    config: PostgresCDCConfig = _CDC_CONFIG,
):
    source_schema, source_table = config.normalized_source_table.split(".", 1)
    if raw_ddl:
        source = SourceTable(
            name="orders_input",
            ddl=f"""
                CREATE TABLE orders_input (
                    id BIGINT NOT NULL PRIMARY KEY
                ) WITH (
                    'connectors' = '[{{
                        "transport": {{
                            "name": "postgres_cdc_input",
                            "config": {{
                                "uri": "{config.uri}",
                                "publication": "{config.publication}",
                                "source_table": "{config.normalized_source_table}"
                            }}
                        }}
                    }}]'
                )
            """,
        )
    else:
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
                    config=config.transport_config(),
                ),
            ),
            postgres_source_schema=source_schema,
            postgres_source_table=source_table,
        )
    return compile_pipeline(PipelineSpec(name="orders_cdc", sources=(source,)))


def _native_preflight_evidence(
    *,
    row: dict[str, object] | None = None,
    config: PostgresCDCConfig = _CDC_CONFIG,
) -> tuple[PostgresPreflightEvidence, ...]:
    if row is None:
        row = _healthy_preflight_row()
        schema, table = normalize_postgres_relation(config.source_table)
        digest = hashlib.sha256(f"{schema}\0{table}".encode()).hexdigest()[:12]
        row.update(
            {
                "truncate_guard_trigger_name": f"pgviewkit_no_truncate_{digest}",
                "truncate_guard_function_namespace": schema,
                "truncate_guard_function_name": (f"pgviewkit_forbid_truncate_{digest}"),
            }
        )
    report = validate_logical_replication(
        _PreflightConnection(row),
        config,
        raise_on_error=True,
    )
    return (
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_input_cdc",
            config=config,
            report=report,
        ),
    )


def _capability(
    state: NativePostgresCdcCapability = NativePostgresCdcCapability.VERIFIED,
    *,
    identity: RuntimeIdentity | None = None,
) -> RuntimeCapabilityReport:
    return RuntimeCapabilityReport(
        identity=identity
        or RuntimeIdentity(
            version="0.324.0",
            revision="test-revision",
            build_id=_TEST_BUILD_ID,
            platform=_TEST_PLATFORM,
            image_digest=f"sha256:{'0' * 64}",
        ),
        native_postgres_cdc=state,
        reason=f"test capability is {state.value}",
    )


@dataclass
class _Lock:
    acquired: list[str] = field(default_factory=list)
    shared_acquired: list[str] = field(default_factory=list)
    active: bool = False
    shared_active: int = 0
    fail: bool = False
    acquire_hook: Callable[[str], None] | None = None

    @contextmanager
    def acquire(self, pipeline_name: str) -> Iterator[None]:
        self.acquired.append(pipeline_name)
        if self.fail:
            raise ControllerOwnershipError("already owned")
        assert self.active is False
        self.active = True
        try:
            if self.acquire_hook is not None:
                self.acquire_hook(pipeline_name)
            yield
        finally:
            self.active = False

    @contextmanager
    def acquire_shared(self, pipeline_name: str) -> Iterator[None]:
        self.shared_acquired.append(pipeline_name)
        if self.fail:
            raise ControllerOwnershipError("already exclusively owned")
        assert self.active is False
        self.shared_active += 1
        try:
            yield
        finally:
            self.shared_active -= 1


@dataclass
class _Ledger:
    lock: _Lock
    records: dict[str, tuple[int, str]] = field(default_factory=dict)
    backend_identities: dict[str, BackendPipelineIdentity] = field(default_factory=dict)
    postgres_pipeline_ids: dict[str, tuple[int, ...]] = field(default_factory=dict)
    owners: dict[int, str] = field(default_factory=dict)
    admissions: list[tuple[str, int, str, tuple[int, ...]]] = field(default_factory=list)
    active: bool = False
    verifications: list[tuple[str, int, str, tuple[int, ...]]] = field(default_factory=list)
    decommissioned: set[str] = field(default_factory=set)
    release_commit_failures: int = 0
    release_applied_commit_failures: int = 0
    transitions: dict[str, DeploymentTransition] = field(default_factory=dict)
    receipts: dict[str, DeploymentCompletionReceipt] = field(default_factory=dict)
    head_phases: dict[str, DeploymentPhase] = field(default_factory=dict)
    operation_counter: int = 0

    def inspect_transition(self, pipeline_name: str) -> DeploymentTransition | None:
        assert self.lock.active or self.lock.shared_active > 0
        return self.transitions.get(pipeline_name)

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
        assert self.lock.active
        derived_kind = {
            DeploymentPhase.APPLYING: DeploymentOperationKind.APPLY,
            DeploymentPhase.RESETTING: DeploymentOperationKind.RESNAPSHOT,
            DeploymentPhase.DECOMMISSIONING: DeploymentOperationKind.DECOMMISSION,
        }[phase]
        kind = derived_kind if operation_kind is None else operation_kind
        current = self.records.get(pipeline_name)
        current_generation = None if current is None else current[0]
        current_hash = None if current is None else current[1]
        current_ids = self.postgres_pipeline_ids.get(pipeline_name, ())
        current_backend = self.backend_identities.get(pipeline_name)
        target_ids = tuple(sorted(target_postgres_pipeline_ids))
        source_ids = tuple(sorted(source_postgres_pipeline_ids))
        if operation_id is not None and operation_id in self.receipts:
            raise DeploymentGenerationConflictError("test operation has a completion receipt")
        if pipeline_name in self.decommissioned:
            raise StaleDeploymentGenerationError("test pipeline was permanently decommissioned")
        if source_generation is not None and (
            (current_generation, current_hash, current_ids)
            != (source_generation, source_manifest_hash, source_ids)
        ):
            raise ControllerDriftError("test transition source mismatch")
        if current_generation is not None and target_generation < current_generation:
            raise StaleDeploymentGenerationError("stale test generation")
        if current_generation == target_generation and current_hash != target_manifest_hash:
            raise DeploymentGenerationConflictError("conflicting test generation")
        for pipeline_id in target_ids:
            owner = self.owners.get(pipeline_id)
            if owner is not None and owner != pipeline_name:
                raise ControllerOwnershipError("foreign test PostgreSQL CDC owner")

        transition = self.transitions.get(pipeline_name)
        if transition is None:
            if resume_operation_id is not None:
                raise ControllerDriftError("test takeover target is absent")
            if (
                phase is DeploymentPhase.APPLYING
                and current == (target_generation, target_manifest_hash)
                and current_ids == target_ids
                and self.head_phases.get(pipeline_name, DeploymentPhase.SERVING)
                is DeploymentPhase.SERVING
            ):
                return DeploymentTransition(
                    operation_kind=None if operation_id is None else kind,
                    phase=DeploymentPhase.SERVING,
                    checkpoint=None,
                    operation_id=operation_id,
                    owner_epoch=None if operation_id is None else 1,
                    state_epoch=1,
                    source_generation=current_generation,
                    source_manifest_hash=current_hash,
                    source_postgres_pipeline_ids=current_ids,
                    target_generation=target_generation,
                    target_manifest_hash=target_manifest_hash,
                    target_postgres_pipeline_ids=target_ids,
                    source_backend_identity=current_backend,
                    target_backend_identity=current_backend,
                )
            self.operation_counter += 1
            transition = DeploymentTransition(
                operation_kind=kind,
                phase=phase,
                checkpoint=DeploymentCheckpoint.INTENT_RECORDED,
                operation_id=(
                    operation_id or f"00000000-0000-0000-0000-{self.operation_counter:012d}"
                ),
                owner_epoch=1,
                state_epoch=1,
                source_generation=current_generation,
                source_manifest_hash=current_hash,
                source_postgres_pipeline_ids=current_ids,
                target_generation=target_generation,
                target_manifest_hash=target_manifest_hash,
                target_postgres_pipeline_ids=target_ids,
                source_backend_identity=current_backend,
            )
            self.transitions[pipeline_name] = transition
            if current is not None:
                self.head_phases[pipeline_name] = phase
            return transition

        if resume_operation_id is None:
            raise ControllerDriftError("test operation requires explicit takeover")
        if (
            transition.operation_id != resume_operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
            or transition.operation_kind is not kind
            or transition.target_generation != target_generation
            or transition.target_manifest_hash != target_manifest_hash
            or transition.target_postgres_pipeline_ids != target_ids
        ):
            raise ControllerDriftError("test operation takeover mismatch")
        if transition.phase is DeploymentPhase.POISONED:
            raise ControllerDriftError("test operation is poisoned")
        phase_change = transition.phase is not phase
        if phase_change and not (
            transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
            and transition.phase is DeploymentPhase.RESETTING
            and transition.checkpoint is DeploymentCheckpoint.RESET_VERIFIED
            and phase is DeploymentPhase.APPLYING
        ):
            raise ControllerDriftError("test operation phase change is invalid")
        transition = DeploymentTransition(
            operation_kind=transition.operation_kind,
            phase=phase,
            checkpoint=transition.checkpoint,
            operation_id=transition.operation_id,
            owner_epoch=transition.owner_epoch + 1,
            state_epoch=transition.state_epoch + 1,
            source_generation=transition.source_generation,
            source_manifest_hash=transition.source_manifest_hash,
            source_postgres_pipeline_ids=transition.source_postgres_pipeline_ids,
            target_generation=transition.target_generation,
            target_manifest_hash=transition.target_manifest_hash,
            target_postgres_pipeline_ids=transition.target_postgres_pipeline_ids,
            source_backend_identity=transition.source_backend_identity,
            target_backend_identity=transition.target_backend_identity,
        )
        self.transitions[pipeline_name] = transition
        if phase_change:
            self.head_phases[pipeline_name] = phase
        return transition

    def inspect_completion(self, operation_id: str) -> DeploymentCompletionReceipt | None:
        assert self.lock.active or self.lock.shared_active > 0
        return self.receipts.get(operation_id)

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
        assert self.lock.active
        transition = self.transitions.get(pipeline_name)
        if (
            transition is None
            or transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise ControllerDriftError("test transition checkpoint CAS was lost")
        sequence = {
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
        }[transition.operation_kind]
        current_index = sequence.index(transition.checkpoint)
        target_index = sequence.index(checkpoint)
        if target_index < current_index or target_index > current_index + 1:
            raise ControllerDriftError("test transition checkpoint is not monotonic")
        if target_index == current_index:
            if transition.target_backend_identity != target_backend_identity:
                raise ControllerDriftError("test idempotent checkpoint target changed")
            return transition
        transition = DeploymentTransition(
            operation_kind=transition.operation_kind,
            phase=(
                DeploymentPhase.APPLYING
                if transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                and checkpoint is DeploymentCheckpoint.RESET_VERIFIED
                else transition.phase
            ),
            checkpoint=checkpoint,
            operation_id=transition.operation_id,
            owner_epoch=transition.owner_epoch,
            state_epoch=transition.state_epoch + 1,
            source_generation=transition.source_generation,
            source_manifest_hash=transition.source_manifest_hash,
            source_postgres_pipeline_ids=transition.source_postgres_pipeline_ids,
            target_generation=transition.target_generation,
            target_manifest_hash=transition.target_manifest_hash,
            target_postgres_pipeline_ids=transition.target_postgres_pipeline_ids,
            source_backend_identity=transition.source_backend_identity,
            target_backend_identity=target_backend_identity,
        )
        self.transitions[pipeline_name] = transition
        if (
            transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
            and checkpoint is DeploymentCheckpoint.RESET_VERIFIED
        ):
            self.head_phases[pipeline_name] = DeploymentPhase.POISONED
        return transition

    def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        assert self.lock.active
        transition = self.transitions.get(pipeline_name)
        if (
            transition is None
            or transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise ControllerDriftError("test transition poison CAS was lost")
        poisoned = DeploymentTransition(
            operation_kind=transition.operation_kind,
            phase=DeploymentPhase.POISONED,
            checkpoint=transition.checkpoint,
            operation_id=transition.operation_id,
            owner_epoch=transition.owner_epoch,
            state_epoch=transition.state_epoch + 1,
            source_generation=transition.source_generation,
            source_manifest_hash=transition.source_manifest_hash,
            source_postgres_pipeline_ids=transition.source_postgres_pipeline_ids,
            target_generation=transition.target_generation,
            target_manifest_hash=transition.target_manifest_hash,
            target_postgres_pipeline_ids=transition.target_postgres_pipeline_ids,
            source_backend_identity=transition.source_backend_identity,
            target_backend_identity=transition.target_backend_identity,
        )
        self.transitions[pipeline_name] = poisoned
        if pipeline_name in self.records:
            self.head_phases[pipeline_name] = DeploymentPhase.POISONED
        return poisoned

    @contextmanager
    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> Iterator[DeploymentAdmission]:
        assert self.lock.active, "ledger admission must occur under the controller lock"
        target_ids = tuple(sorted(postgres_pipeline_ids))
        self.admissions.append((pipeline_name, generation, manifest_hash, target_ids))
        if len(set(target_ids)) != len(target_ids):
            raise DeploymentLedgerError("duplicate test PostgreSQL CDC identity")
        if pipeline_name in self.decommissioned:
            raise StaleDeploymentGenerationError("test pipeline was permanently decommissioned")
        for pipeline_id in target_ids:
            owner = self.owners.get(pipeline_id)
            if owner is not None and owner != pipeline_name:
                raise ControllerOwnershipError("foreign test PostgreSQL CDC owner")
        current = self.records.get(pipeline_name)
        if current is not None and generation < current[0]:
            raise StaleDeploymentGenerationError("stale test generation")
        if current is not None and generation == current[0] and manifest_hash != current[1]:
            raise DeploymentGenerationConflictError("conflicting test generation")
        current_ids = self.postgres_pipeline_ids.get(pipeline_name, ())
        transition = self.transitions.get(pipeline_name)
        idempotent = (
            current == (generation, manifest_hash)
            and current_ids == target_ids
            and transition is None
            and self.head_phases.get(pipeline_name, DeploymentPhase.SERVING)
            is DeploymentPhase.SERVING
        )
        if not idempotent and (
            transition is None
            or transition.phase is not DeploymentPhase.APPLYING
            or transition.operation_kind
            not in {DeploymentOperationKind.APPLY, DeploymentOperationKind.RESNAPSHOT}
            or transition.target_generation != generation
            or transition.target_manifest_hash != manifest_hash
            or transition.target_postgres_pipeline_ids != target_ids
            or transition.source_generation != (None if current is None else current[0])
            or transition.source_manifest_hash != (None if current is None else current[1])
            or transition.source_postgres_pipeline_ids != current_ids
        ):
            raise ControllerDriftError("test apply has no exact transition intent")
        if transition is not None:
            expected_checkpoint = (
                DeploymentCheckpoint.RESET_VERIFIED
                if transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                else DeploymentCheckpoint.INTENT_RECORDED
            )
            if transition.checkpoint is not expected_checkpoint:
                raise ControllerDriftError("test apply transition checkpoint mismatch")
        admission = DeploymentAdmission(
            apply_required=not idempotent,
            current_generation=None if current is None else current[0],
            current_manifest_hash=None if current is None else current[1],
            current_postgres_pipeline_ids=current_ids,
            current_backend_identity=(
                None
                if current is None
                else self.backend_identities.get(
                    pipeline_name,
                    BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
                )
            ),
            operation_id=None if transition is None else transition.operation_id,
            operation_kind=None if transition is None else transition.operation_kind,
            owner_epoch=None if transition is None else transition.owner_epoch,
            state_epoch=None if transition is None else transition.state_epoch,
        )
        assert self.active is False
        self.active = True
        try:
            yield admission
        except BaseException:
            if admission._poison_on_abort and transition is not None:
                self.poison_transition(
                    pipeline_name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
            raise
        else:
            if admission.apply_required:
                assert transition is not None
                assert transition.operation_id is not None
                assert transition.operation_kind is not None
                assert transition.owner_epoch is not None
                assert transition.state_epoch is not None
                assert admission.terminal_result is not None
                for pipeline_id in current_ids:
                    if pipeline_id not in target_ids:
                        self.owners.pop(pipeline_id, None)
                for pipeline_id in target_ids:
                    self.owners[pipeline_id] = pipeline_name
                self.records[pipeline_name] = (generation, manifest_hash)
                self.postgres_pipeline_ids[pipeline_name] = target_ids
                assert admission.target_backend_identity is not None
                self.backend_identities[pipeline_name] = admission.target_backend_identity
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
                self.head_phases[pipeline_name] = DeploymentPhase.SERVING
                self.transitions.pop(pipeline_name, None)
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
        finally:
            self.active = False

    def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        assert self.lock.active or self.lock.shared_active > 0
        target_ids = tuple(sorted(postgres_pipeline_ids))
        self.verifications.append((pipeline_name, generation, manifest_hash, target_ids))
        if pipeline_name in self.decommissioned:
            if self.records.get(pipeline_name) == (generation, manifest_hash):
                raise ControllerDriftError("test ledger entry is decommissioned")
            raise StaleDeploymentGenerationError("test pipeline was permanently decommissioned")
        if (
            pipeline_name in self.transitions
            or self.head_phases.get(pipeline_name, DeploymentPhase.SERVING)
            is not DeploymentPhase.SERVING
        ):
            raise ControllerDriftError("test ledger has an in-progress operation")
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("test ledger verification mismatch")
        if self.postgres_pipeline_ids.get(pipeline_name, ()) != target_ids:
            raise DeploymentLedgerError("test ledger ownership verification mismatch")
        if any(self.owners.get(pipeline_id) != pipeline_name for pipeline_id in target_ids):
            raise DeploymentLedgerError("test foreign ownership verification mismatch")
        return self.backend_identities.get(
            pipeline_name,
            BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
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
        assert self.lock.active
        target_ids = tuple(sorted(postgres_pipeline_ids))
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("test ledger tombstone verification mismatch")
        transition = self.transitions.get(pipeline_name)
        if transition is not None and not allow_in_progress:
            raise ControllerDriftError("test ledger has an in-progress operation")
        if transition is not None and (
            transition.operation_kind is not DeploymentOperationKind.DECOMMISSION
            or transition.phase
            not in {
                DeploymentPhase.DECOMMISSIONING,
                DeploymentPhase.POISONED,
            }
        ):
            raise ControllerDriftError("test ledger has a different in-progress operation")
        if pipeline_name in self.decommissioned:
            if self.postgres_pipeline_ids.get(pipeline_name, ()) or any(
                owner == pipeline_name for owner in self.owners.values()
            ):
                raise ControllerDriftError("test decommissioned ledger retained ownership")
            return True
        if self.postgres_pipeline_ids.get(pipeline_name, ()) != target_ids:
            raise DeploymentLedgerError("test active ledger ownership verification mismatch")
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
        assert self.lock.active
        assert result.operation_id == operation_id
        target_ids = tuple(sorted(postgres_pipeline_ids))
        if pipeline_name in self.decommissioned:
            raise ControllerDriftError("test ledger entry is decommissioned")
        if self.records.get(pipeline_name) != (generation, manifest_hash):
            raise DeploymentLedgerError("test ledger release mismatch")
        if self.postgres_pipeline_ids.get(pipeline_name, ()) != target_ids:
            raise DeploymentLedgerError("test ledger release ownership mismatch")
        transition = self.transitions.get(pipeline_name)
        if (
            transition is None
            or transition.operation_kind is not DeploymentOperationKind.DECOMMISSION
            or transition.phase is not DeploymentPhase.DECOMMISSIONING
            or transition.checkpoint is not DeploymentCheckpoint.BACKEND_VERIFIED
            or transition.operation_id != operation_id
            or transition.owner_epoch != expected_owner_epoch
            or transition.state_epoch != expected_state_epoch
        ):
            raise ControllerDriftError("test ledger release transition mismatch")
        try:
            yield
        except BaseException:
            raise
        else:
            if self.release_commit_failures:
                self.release_commit_failures -= 1
                raise DeploymentLedgerError("simulated ledger release commit failure")
            self.postgres_pipeline_ids[pipeline_name] = ()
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
            self.head_phases[pipeline_name] = DeploymentPhase.DECOMMISSIONED
            self.transitions.pop(pipeline_name, None)
            if self.release_applied_commit_failures:
                self.release_applied_commit_failures -= 1
                raise DeploymentLedgerError("simulated applied ledger release commit uncertainty")


@dataclass
class _Backend:
    lock: _Lock
    sdk_version: str = "0.324.0"
    capability_report: RuntimeCapabilityReport = field(default_factory=_capability)
    deploy_calls: list[tuple[Any, bool, bool]] = field(default_factory=list)
    status_calls: list[str] = field(default_factory=list)
    capability_calls: int = 0
    capability_error: BackendError | None = None
    identity_calls: int = 0
    pipeline_state: PipelineState = PipelineState.RUNNING
    deployed_hashes: dict[str, str] = field(default_factory=dict)
    hash_calls: list[str] = field(default_factory=list)
    content_matches: bool = True
    content_calls: list[str] = field(default_factory=list)
    backend_pipeline_id: str = _BACKEND_PIPELINE_ID
    backend_pipeline_version: int = 1
    lifecycle_calls: list[tuple[str, str, dict[str, object]]] = field(default_factory=list)
    query_calls: list[tuple[str, str]] = field(default_factory=list)
    delete_calls: list[tuple[str, bool, bool]] = field(default_factory=list)

    def capabilities(self) -> RuntimeCapabilityReport:
        self.capability_calls += 1
        if self.capability_error is not None:
            raise self.capability_error
        return self.capability_report

    def runtime_identity(self) -> RuntimeIdentity:
        self.identity_calls += 1
        return self.capability_report.identity

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.status_calls.append(pipeline_name)
        if pipeline_name not in self.deployed_hashes:
            raise PipelineNotFoundError(
                "not found",
                operation="status",
                pipeline_name=pipeline_name,
            )
        return PipelineStatus(pipeline_name=pipeline_name, state=self.pipeline_state)

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        self.hash_calls.append(pipeline_name)
        return self.deployed_hashes.get(pipeline_name)

    def deployed_program_matches(self, pipeline_name: str, program: Any) -> bool:
        assert program.name == pipeline_name
        self.content_calls.append(pipeline_name)
        return self.content_matches

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        assert program.name == pipeline_name
        self.content_calls.append(pipeline_name)
        if not self.content_matches or deployment_identity != self.deployed_hashes.get(
            pipeline_name
        ):
            return None
        return BackendPipelineIdentity(
            self.backend_pipeline_id,
            self.backend_pipeline_version,
        )

    def deployed_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        if pipeline_name not in self.deployed_hashes:
            return None
        return BackendPipelineIdentity(
            self.backend_pipeline_id,
            self.backend_pipeline_version,
        )

    def deploy(
        self,
        program: Any,
        *,
        deployment_identity: str,
        replace: bool,
        wait: bool,
    ) -> DeploymentResult:
        assert self.lock.active, "deployment must occur while the controller lock is held"
        self.deploy_calls.append((program, replace, wait))
        if program.name in self.deployed_hashes:
            self.backend_pipeline_version += 1
        else:
            self.backend_pipeline_version = 1
        self.deployed_hashes[program.name] = deployment_identity
        self.pipeline_state = PipelineState.STOPPED
        return DeploymentResult(
            pipeline_name=program.name,
            deployment_identity=deployment_identity,
            backend_pipeline_id=self.backend_pipeline_id,
            backend_pipeline_version=self.backend_pipeline_version,
            replaced=replace,
            status=PipelineStatus(
                pipeline_name=program.name,
                state=PipelineState.STOPPED,
            ),
        )

    def _lifecycle(
        self,
        pipeline_name: str,
        *,
        action: LifecycleAction,
        target: PipelineState,
        **options: object,
    ) -> LifecycleResult:
        assert self.lock.active, "lifecycle mutation must occur inside the controller fence"
        previous = self.pipeline_state
        self.lifecycle_calls.append((action.value, pipeline_name, options))
        self.pipeline_state = target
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
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        return self._lifecycle(
            pipeline_name,
            action=LifecycleAction.START_PAUSED if paused else LifecycleAction.START,
            target=PipelineState.PAUSED if paused else PipelineState.RUNNING,
            paused=paused,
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
            target=PipelineState.PAUSED,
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
            target=PipelineState.RUNNING,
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
            target=PipelineState.STOPPED,
            force=force,
            wait=wait,
            timeout_s=timeout_s,
        )

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
        # Read callbacks deliberately run without a PostgreSQL advisory lock;
        # exact short pre/post ledger and backend observations fence the result.
        assert self.lock.active is False
        assert self.lock.shared_active == 0
        self.query_calls.append((pipeline_name, sql))
        return QueryResult(
            pipeline_name=pipeline_name,
            sql=sql,
            columns=("value",),
            rows=({"value": 1},),
            observed_state=self.pipeline_state,
        )

    def delete(
        self,
        pipeline_name: str,
        *,
        clear_storage: bool = True,
        missing_ok: bool = False,
    ) -> DeletionResult:
        assert self.lock.active, "delete must occur inside the controller fence"
        self.delete_calls.append((pipeline_name, clear_storage, missing_ok))
        existed = pipeline_name in self.deployed_hashes
        self.deployed_hashes.pop(pipeline_name, None)
        self.pipeline_state = PipelineState.NOT_FOUND
        return DeletionResult(
            pipeline_name=pipeline_name,
            existed=existed,
            storage_cleared=existed and clear_storage,
        )

    def delete_exact(
        self,
        pipeline_name: str,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        clear_storage: bool = True,
    ) -> DeletionResult:
        observed = self.deployed_pipeline_identity(pipeline_name)
        if observed != expected_backend_identity:
            raise BackendError(
                "test exact delete identity mismatch",
                operation="delete",
                pipeline_name=pipeline_name,
            )
        return self.delete(
            pipeline_name,
            clear_storage=clear_storage,
            missing_ok=False,
        )


def _manifest(
    *,
    deployment_identity_key: bytes = _DEPLOYMENT_IDENTITY_KEY,
    **overrides: object,
) -> DeploymentManifest:
    values: dict[str, object] = {
        "generation": 1,
        "program": _program(),
        "runtime_identity": RuntimeIdentity(
            version="0.324.0",
            revision="test-revision",
            build_id=_TEST_BUILD_ID,
            platform=_TEST_PLATFORM,
            image_digest=f"sha256:{'0' * 64}",
        ),
        "sdk_version": "0.324.0",
        "alpha_accepted": True,
    }
    values.update(overrides)
    program = values["program"]
    if (
        "postgres_preflight_evidence" not in overrides
        and getattr(program, "connectors", ())
        and any(
            connector.config["transport"]["name"] == "postgres_cdc_input"
            for connector in program.connectors  # type: ignore[union-attr]
        )
    ):
        values["postgres_preflight_evidence"] = _native_preflight_evidence()
    return DeploymentManifest.create(
        deployment_identity_key=deployment_identity_key,
        **values,  # type: ignore[arg-type]
    )


def _native_manifest(
    *,
    config: PostgresCDCConfig = _CDC_CONFIG,
    generation: int = 1,
    runtime_identity: RuntimeIdentity | None = None,
) -> DeploymentManifest:
    return _manifest(
        generation=generation,
        program=_native_cdc_program(config=config),
        postgres_preflight_evidence=_native_preflight_evidence(config=config),
        **({} if runtime_identity is None else {"runtime_identity": runtime_identity}),
    )


def _controller(
    backend: _Backend,
    lock: _Lock,
    ledger: _Ledger | None = None,
    *,
    source_schema_inspector: Callable[[DeploymentManifest], str] | None = None,
    postgres_preflight_connection_resolver: (
        Callable[[PostgresCDCConfig], Any] | None
    ) = _default_preflight_resolver,
    deployment_identity_key: bytes = _DEPLOYMENT_IDENTITY_KEY,
) -> DeploymentController:
    return DeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger or _Ledger(lock),
        expected_sdk_version="0.324.0",
        deployment_identity_key=deployment_identity_key,
        source_schema_inspector=source_schema_inspector
        or (lambda manifest: manifest.program.source_schema_fingerprint),
        postgres_preflight_connection_resolver=postgres_preflight_connection_resolver,
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", " "),
        ("revision", ""),
        ("build_id", "\t"),
        ("platform", " "),
        ("platform", "Linux/ARM64"),
        ("platform", "linux"),
        ("platform", "linux/arm64/"),
        ("image_digest", "sha256:not-hex"),
    ],
)
def test_runtime_identity_rejects_ambiguous_or_malformed_values(
    field: str,
    value: str,
) -> None:
    with pytest.raises(ValueError):
        RuntimeIdentity(
            version=value if field == "version" else "0.324.0",
            revision=value if field == "revision" else "test-revision",
            build_id=value if field == "build_id" else _TEST_BUILD_ID,
            platform=value if field == "platform" else _TEST_PLATFORM,
            image_digest=value if field == "image_digest" else None,
        )


def test_runtime_identity_normalizes_oci_platform_whitespace() -> None:
    identity = RuntimeIdentity(
        version="0.324.0",
        revision="test-revision",
        build_id=_TEST_BUILD_ID,
        platform=" linux/arm64 ",
    )

    assert identity.platform == "linux/arm64"


def test_manifest_hash_is_deterministic_and_covers_generation_and_compatibility() -> None:
    manifest = _manifest()

    assert manifest.manifest_hash == _manifest().manifest_hash
    assert manifest.manifest_hash != _manifest(generation=2).manifest_hash
    assert (
        manifest.manifest_hash
        != _manifest(
            runtime_identity=RuntimeIdentity(
                version="0.324.1",
                revision="other-revision",
                build_id="other-build",
                platform="linux/amd64",
            )
        ).manifest_hash
    )
    assert len(manifest.manifest_hash) == 64
    assert manifest.program_identity != manifest.program.program_hash
    assert manifest.manifest_identity != manifest.program_identity
    rotated = _manifest(deployment_identity_key=b"pgviewkit-rotated-deployment-identity-key")
    assert rotated.program_identity != manifest.program_identity
    assert rotated.manifest_identity != manifest.manifest_identity


def test_wrong_deployment_identity_key_fails_before_lock_or_backend_access() -> None:
    manifest = _manifest()
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        deployment_identity_key=b"pgviewkit-rotated-deployment-identity-key",
    )

    with pytest.raises(
        ControllerCompatibilityError,
        match="structural or preflight-evidence validation",
    ):
        controller.apply(manifest)

    assert lock.acquired == []
    assert backend.capability_calls == 0
    assert backend.status_calls == []
    assert backend.deploy_calls == []


def test_structural_validation_detaches_secret_bearing_validation_context() -> None:
    manifest = _native_manifest()
    connector = manifest.program.connectors[0]
    connector_config = connector.config.to_dict()
    connector_config["transport"]["config"]["uri"] = "postgresql://user:super-secret@db/orders"
    changed_connector = BaseModel.model_copy(
        connector,
        update={"config": connector_config},
    )
    changed_program = BaseModel.model_copy(
        manifest.program, update={"connectors": (changed_connector,)}
    )
    changed_manifest = manifest.model_copy(update={"program": changed_program})
    lock = _Lock()
    backend = _Backend(lock)

    with pytest.raises(ControllerCompatibilityError) as raised:
        _controller(backend, lock).apply(changed_manifest)

    assert "super-secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_manifest_repr_hides_secret_bearing_program_and_raw_verifiers() -> None:
    manifest = _native_manifest()
    rendered = repr(manifest)

    assert _CDC_CONFIG.uri not in rendered
    assert "secret" not in rendered
    assert manifest.program.program_hash not in rendered
    assert manifest.program.spec_hash not in rendered


def test_manifest_requires_explicit_literal_alpha_acceptance() -> None:
    values = _manifest().model_dump()
    values.pop("alpha_accepted")
    with pytest.raises(ValueError, match="alpha_accepted"):
        DeploymentManifest.model_validate(values)
    with pytest.raises(ValueError, match="alpha_accepted"):
        DeploymentManifest.model_validate({**values, "alpha_accepted": False})

    # Pydantic's model_copy is an explicitly unvalidated escape hatch. The
    # deployment boundary must still fail closed when handed such an instance.
    copied = _manifest().model_copy(update={"alpha_accepted": False})
    lock = _Lock()
    backend = _Backend(lock)
    with pytest.raises(ControllerCompatibilityError, match="alpha contract"):
        _controller(backend, lock).apply(copied)
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_native_manifest_requires_exact_hash_bound_successful_preflight_evidence() -> None:
    program = _native_cdc_program()
    evidence = _native_preflight_evidence()[0]
    manifest = _manifest(
        program=program,
        postgres_preflight_evidence=(evidence,),
    )

    assert manifest.postgres_preflight_evidence == (evidence,)
    assert evidence.observed_identity.system_identifier == 7_203_817_239_100_000_001
    without_evidence = manifest.model_dump(mode="json")
    without_evidence["postgres_preflight_evidence"] = []
    with pytest.raises(ValueError, match="cover every native"):
        DeploymentManifest.model_validate(without_evidence)

    tampered = evidence.model_dump(mode="json")
    tampered["database"] = "another_database"
    with pytest.raises(ValueError, match="identity fingerprint"):
        PostgresPreflightEvidence.model_validate(tampered)
    tampered_physical = evidence.model_dump(mode="json")
    tampered_physical["observed_identity"]["timeline_id"] = 2
    with pytest.raises(ValueError, match="physical source identity fingerprint"):
        PostgresPreflightEvidence.model_validate(tampered_physical)
    tampered_guard = evidence.model_dump(mode="json")
    tampered_guard["observed_identity"]["truncate_guard_fingerprint"] = "f" * 64
    with pytest.raises(ValueError, match="physical source identity fingerprint"):
        PostgresPreflightEvidence.model_validate(tampered_guard)

    capacity_warning = _native_preflight_evidence(
        row=_healthy_preflight_row(free_replication_slots=0)
    )[0]
    warning_manifest = _manifest(
        program=program,
        postgres_preflight_evidence=(capacity_warning,),
    )
    assert capacity_warning.strict_fingerprint == evidence.strict_fingerprint
    assert capacity_warning.report_fingerprint != evidence.report_fingerprint
    assert warning_manifest.manifest_hash != manifest.manifest_hash
    assert "secret" not in evidence.model_dump_json()

    copied_without_evidence = manifest.model_copy(update={"postgres_preflight_evidence": ()})
    lock = _Lock()
    backend = _Backend(lock)
    with pytest.raises(ControllerCompatibilityError, match="preflight-evidence"):
        _controller(backend, lock).apply(copied_without_evidence)
    assert backend.capability_calls == 0
    assert lock.acquired == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("system_identifier", 7_203_817_239_100_000_002),
        ("timeline_id", 2),
        ("database_oid", 26_384),
        ("source_table_oid", 26_385),
        ("publication_oid", 26_386),
        ("truncate_guard_trigger_oid", 26_388),
        ("truncate_guard_function_oid", 26_389),
    ],
)
def test_manifest_binds_physical_postgres_identity_separately_from_compiled_config(
    field: str,
    value: int,
) -> None:
    baseline_evidence = _native_preflight_evidence()[0]
    changed_evidence = _native_preflight_evidence(row=_healthy_preflight_row(**{field: value}))[0]

    assert (
        changed_evidence.config_identity_fingerprint
        == baseline_evidence.config_identity_fingerprint
    )
    assert changed_evidence.identity_fingerprint != baseline_evidence.identity_fingerprint
    baseline = _manifest(
        program=_native_cdc_program(),
        postgres_preflight_evidence=(baseline_evidence,),
    )
    changed = _manifest(
        program=_native_cdc_program(),
        postgres_preflight_evidence=(changed_evidence,),
    )
    assert changed.manifest_hash != baseline.manifest_hash


def test_native_manifest_rejects_evidence_for_another_database_or_table() -> None:
    program = _native_cdc_program()
    other_config = PostgresCDCConfig(
        uri="postgresql://cdc:secret@db/other",
        publication="orders_publication",
        source_table="archive.orders",
    )
    other_evidence = _native_preflight_evidence(config=other_config)[0]

    with pytest.raises(ValueError, match="cover every native"):
        _manifest(
            program=program,
            postgres_preflight_evidence=(other_evidence,),
        )


def test_manifest_detects_structured_and_raw_native_postgres_cdc() -> None:
    structured = _manifest(program=_native_cdc_program())
    ordinary = _manifest()

    assert structured.requires_native_postgres_cdc is True
    assert structured.has_structured_native_postgres_cdc is True
    assert structured.program.source_schema_inspectable is True
    assert ordinary.requires_native_postgres_cdc is False


def test_raw_native_cdc_ddl_fails_at_manifest_construction() -> None:
    lock = _Lock()
    backend = _Backend(lock)

    with pytest.raises(ValueError, match="structured source"):
        _manifest(program=_native_cdc_program(raw_ddl=True))

    assert backend.capability_calls == 0
    assert backend.deploy_calls == []
    assert lock.acquired == []


@pytest.mark.parametrize(
    "program",
    [
        compile_pipeline(
            PipelineSpec(
                name="raw_source",
                sources=(
                    SourceTable(
                        name="orders_input",
                        ddl=(
                            "CREATE TABLE orders_input (id BIGINT) WITH "
                            '(\'connectors\' = \'[{"transport":{"name":'
                            '"postgres\\u005fcdc_input","config":{}}}]\')'
                        ),
                    ),
                ),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="raw_view",
                views=(
                    MaterializedView(
                        name="order_totals",
                        ddl="CREATE MATERIALIZED VIEW order_totals AS SELECT 1 AS total",
                    ),
                ),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="prelude",
                prelude_sql=("CREATE TABLE hidden_relation (id BIGINT)",),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="epilogue",
                epilogue_sql=("CREATE MATERIALIZED VIEW hidden_view AS SELECT 1",),
            )
        ),
    ],
)
def test_v1_manifest_rejects_all_opaque_relation_escape_hatches(program: Any) -> None:
    with pytest.raises(ValueError, match="v1 deployment"):
        _manifest(program=program)


def _source_with_connectors(*connectors: ConnectorConfig) -> SourceTable:
    return SourceTable(
        name="orders_input",
        columns=(
            ColumnSpec(
                name="id",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
        connectors=connectors,
        postgres_source_schema="public",
        postgres_source_table="orders",
    )


def test_v1_manifest_rejects_duplicate_mixed_and_non_postgres_source_connectors() -> None:
    postgres_one = ConnectorConfig(
        name="orders_cdc_one",
        transport="postgres_cdc_input",
        config={
            "uri": _CDC_CONFIG.uri,
            "publication": _CDC_CONFIG.publication,
            "source_table": _CDC_CONFIG.source_table,
        },
    )
    postgres_two = postgres_one.model_copy(update={"name": "orders_cdc_two"})
    non_postgres = ConnectorConfig(
        name="orders_kafka",
        transport="kafka_input",
        config={"topics": ["orders"]},
    )

    for connectors in (
        (postgres_one, postgres_two),
        (postgres_one, non_postgres),
        (non_postgres,),
    ):
        program = compile_pipeline(
            PipelineSpec(
                name="invalid_connectors",
                sources=(_source_with_connectors(*connectors),),
            )
        )
        with pytest.raises(ValueError, match="v1"):
            _manifest(program=program)


def test_v1_manifest_rejects_view_connectors_and_duplicate_connector_names() -> None:
    output_program = compile_pipeline(
        PipelineSpec(
            name="output_connector",
            views=(
                MaterializedView(
                    name="order_totals",
                    query="SELECT 1 AS total",
                    connectors=(
                        ConnectorConfig(
                            name="totals_output",
                            transport="kafka_output",
                            config={"topic": "totals"},
                        ),
                    ),
                ),
            ),
        )
    )
    with pytest.raises(ValueError, match="view or output"):
        _manifest(program=output_program)

    first = _source_with_connectors(
        ConnectorConfig(
            name="shared_cdc",
            transport="postgres_cdc_input",
            config={
                "uri": _CDC_CONFIG.uri,
                "publication": _CDC_CONFIG.publication,
                "source_table": _CDC_CONFIG.source_table,
            },
        )
    )
    second = first.model_copy(
        update={
            "name": "orders_copy",
            "postgres_source_table": "orders",
        }
    )
    duplicate_names = compile_pipeline(
        PipelineSpec(name="duplicate_names", sources=(first, second))
    )
    with pytest.raises(ValueError, match="connector names"):
        _manifest(program=duplicate_names)


@pytest.mark.parametrize("overrides", [{"sdk_version": "0.323.0"}])
def test_manifest_compatibility_fails_before_lock_or_deployment(
    overrides: dict[str, object],
) -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(backend, lock)

    with pytest.raises(ControllerCompatibilityError):
        controller.apply(_manifest(**overrides))

    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_installed_sdk_mismatch_fails_closed() -> None:
    lock = _Lock()
    backend = _Backend(lock, sdk_version="0.325.0")

    with pytest.raises(ControllerCompatibilityError, match="installed SDK"):
        _controller(backend, lock).validate_manifest(_manifest())


def test_controller_applies_exact_program_under_single_owner_lock() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(backend, lock)
    manifest = _manifest()

    result = controller.apply(manifest)

    assert result.pipeline_name == "orders"
    assert result.deployment_identity == manifest.program_identity
    assert result.applied is True
    assert result.generation == 1
    assert lock.acquired == ["orders"]
    assert lock.active is False
    assert backend.deploy_calls == [(manifest.program, False, True)]
    assert backend.capability_calls == 0
    assert backend.identity_calls == 1
    assert controller.status("orders").state is PipelineState.STOPPED
    assert backend.status_calls == ["orders", "orders", "orders"]


def test_deployment_tag_is_read_back_before_ledger_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    original_deploy = backend.deploy

    def deploy_with_wrong_tag(
        program: Any,
        *,
        deployment_identity: str,
        replace: bool,
        wait: bool,
    ) -> DeploymentResult:
        result = original_deploy(
            program,
            deployment_identity=deployment_identity,
            replace=replace,
            wait=wait,
        )
        backend.deployed_hashes[program.name] = "f" * 64
        return result

    monkeypatch.setattr(backend, "deploy", deploy_with_wrong_tag)

    with pytest.raises(ControllerDriftError, match="ledger/backend drift"):
        controller.apply(manifest)

    assert ledger.records == {}
    assert backend.deploy_calls == [(manifest.program, False, True)]


def test_manifest_may_omit_the_operator_asserted_image_digest() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    manifest_identity = backend.capability_report.identity.model_copy(update={"image_digest": None})

    result = _controller(backend, lock).apply(_manifest(runtime_identity=manifest_identity))

    assert result.applied is True
    assert backend.identity_calls == 1


@pytest.mark.parametrize(
    ("replace", "wait"),
    [(False, True), (True, False), (False, False)],
)
def test_controller_rejects_non_replacing_or_non_waiting_deployments_before_observation(
    replace: bool,
    wait: bool,
) -> None:
    lock = _Lock()
    backend = _Backend(lock)
    inspector_calls: list[str] = []
    controller = _controller(
        backend,
        lock,
        source_schema_inspector=lambda manifest: (
            inspector_calls.append(manifest.program.name)
            or manifest.program.source_schema_fingerprint
        ),
    )

    with pytest.raises(ControllerCompatibilityError, match="replace=True and wait=True"):
        controller.apply(_manifest(), replace=replace, wait=wait)

    assert backend.identity_calls == 0
    assert inspector_calls == []
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_controller_reobserves_schema_inside_lock_before_opening_ledger() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    observations: list[str] = []

    def inspect(manifest: DeploymentManifest) -> str:
        assert lock.active
        assert len(ledger.admissions) == len(observations)
        observations.append(manifest.program.name)
        return manifest.program.source_schema_fingerprint

    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=inspect,
    )
    manifest = _manifest()

    assert controller.apply(manifest).applied is True
    assert controller.apply(manifest).applied is False
    assert observations == ["orders", "orders"]
    assert len(backend.deploy_calls) == 1


@pytest.mark.parametrize("live_change", ["runtime_identity", "native_capability"])
def test_apply_reobserves_live_runtime_after_exclusive_lock_acquisition(
    live_change: str,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    resolver = _PreflightResolver()
    inspections: list[str] = []
    manifest = _native_manifest() if live_change == "native_capability" else _manifest()
    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=lambda observed: (
            inspections.append(observed.program.name) or observed.program.source_schema_fingerprint
        ),
        postgres_preflight_connection_resolver=resolver,
    )

    def change_live_runtime(pipeline_name: str) -> None:
        assert lock.active
        assert pipeline_name == manifest.program.name
        if live_change == "native_capability":
            backend.capability_report = _capability(NativePostgresCdcCapability.UNSUPPORTED)
        else:
            changed_identity = backend.capability_report.identity.model_copy(
                update={"revision": "changed-after-pre-lock-validation"}
            )
            backend.capability_report = backend.capability_report.model_copy(
                update={"identity": changed_identity}
            )

    lock.acquire_hook = change_live_runtime
    expected_error = (
        UnsupportedRuntimeCapabilityError
        if live_change == "native_capability"
        else ControllerCompatibilityError
    )

    with pytest.raises(expected_error):
        controller.apply(manifest)

    assert lock.acquired == [manifest.program.name]
    assert inspections == []
    assert resolver.configs == []
    assert ledger.admissions == []
    assert ledger.records == {}
    assert backend.status_calls == []
    assert backend.hash_calls == []
    assert backend.deploy_calls == []


@pytest.mark.parametrize("action", ["start", "resume"])
@pytest.mark.parametrize("live_change", ["runtime_identity", "native_capability"])
def test_live_source_lifecycle_reobserves_runtime_inside_exclusive_fence(
    action: str,
    live_change: str,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    resolver = _PreflightResolver()
    inspections: list[str] = []
    manifest = _native_manifest() if live_change == "native_capability" else _manifest()
    pipeline_ids = (
        (postgres_cdc_pipeline_id(_CDC_CONFIG),) if manifest.requires_native_postgres_cdc else ()
    )
    ledger.records[manifest.program.name] = (
        manifest.generation,
        manifest.manifest_hash,
    )
    ledger.postgres_pipeline_ids[manifest.program.name] = pipeline_ids
    for pipeline_id in pipeline_ids:
        ledger.owners[pipeline_id] = manifest.program.name
    backend.deployed_hashes[manifest.program.name] = manifest.program_identity
    backend.pipeline_state = PipelineState.STOPPED if action == "start" else PipelineState.PAUSED
    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=lambda observed: (
            inspections.append(observed.program.name) or observed.program.source_schema_fingerprint
        ),
        postgres_preflight_connection_resolver=resolver,
    )

    def change_live_runtime(pipeline_name: str) -> None:
        assert lock.active
        assert pipeline_name == manifest.program.name
        if live_change == "native_capability":
            backend.capability_report = _capability(NativePostgresCdcCapability.UNSUPPORTED)
        else:
            changed_identity = backend.capability_report.identity.model_copy(
                update={"build_id": "changed-after-lock-acquisition"}
            )
            backend.capability_report = backend.capability_report.model_copy(
                update={"identity": changed_identity}
            )

    lock.acquire_hook = change_live_runtime
    expected_error = (
        UnsupportedRuntimeCapabilityError
        if live_change == "native_capability"
        else ControllerCompatibilityError
    )

    with pytest.raises(expected_error):
        if action == "start":
            controller.start(manifest, resnapshot_acknowledged=True)
        else:
            controller.resume(manifest)

    assert lock.acquired == [manifest.program.name]
    assert inspections == []
    assert resolver.configs == []
    assert ledger.admissions == []
    assert backend.status_calls == []
    assert backend.hash_calls == []
    assert backend.lifecycle_calls == []


def test_source_schema_drift_aborts_backend_and_ledger_mutation() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=lambda _manifest: "f" * 64,
    )

    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        controller.apply(_manifest())

    assert lock.active is False
    assert backend.deploy_calls == []
    assert ledger.admissions == []
    assert ledger.records == {}


def test_source_schema_observation_failure_detaches_secret_context() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)

    def fail_observation(_manifest: DeploymentManifest) -> str:
        raise RuntimeError("inspector leaked postgresql://user:secret@db/orders")

    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=fail_observation,
    )

    with pytest.raises(ControllerCompatibilityError) as raised:
        controller.apply(_manifest())

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert ledger.admissions == []
    assert backend.deploy_calls == []


def test_generation_ledger_is_idempotent_and_rejects_stale_or_conflicting_reuse() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    generation_one = _manifest()

    first = controller.apply(generation_one)
    retry = controller.apply(generation_one)

    assert first.applied is True
    assert retry.applied is False
    assert retry.generation == 1
    assert len(backend.deploy_calls) == 1
    assert backend.status_calls == ["orders", "orders", "orders"]
    assert ledger.records["orders"] == (1, generation_one.manifest_hash)

    generation_two = _manifest(generation=2)
    advanced = controller.apply(generation_two)
    assert advanced.applied is True
    assert advanced.generation == 2
    assert ledger.records["orders"] == (2, generation_two.manifest_hash)

    with pytest.raises(StaleDeploymentGenerationError):
        controller.apply(generation_one)
    with pytest.raises(DeploymentGenerationConflictError):
        controller.apply(
            _manifest(
                generation=2,
                program=compile_pipeline(
                    PipelineSpec(
                        name="orders",
                        views=(
                            MaterializedView(
                                name="order_totals",
                                query="SELECT 2 AS total",
                            ),
                        ),
                    )
                ),
            )
        )
    assert len(backend.deploy_calls) == 2


def test_generation_transition_rejects_delete_recreate_uuid_aba() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    generation_one = _manifest()
    controller.apply(generation_one)

    # An external delete/recreate can reset the core version while restoring
    # the exact target content and keyed tags. The immutable UUID still changes.
    backend.backend_pipeline_id = "01983f1e-7b2a-7c4d-8e9f-fedcba987654"
    backend.backend_pipeline_version = 1

    with pytest.raises(ControllerDriftError, match="different backend object"):
        controller.apply(_manifest(generation=2))

    assert len(backend.deploy_calls) == 1
    assert ledger.records[generation_one.program.name] == (
        generation_one.generation,
        generation_one.manifest_hash,
    )


def test_first_create_rejects_an_untracked_backend_without_mutation() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock, pipeline_state=PipelineState.STOPPED)
    manifest = _manifest()
    backend.deployed_hashes[manifest.program.name] = "f" * 64

    with pytest.raises(ControllerDriftError, match="untracked backend"):
        _controller(backend, lock, ledger).apply(manifest)

    assert backend.deploy_calls == []
    assert ledger.records == {}
    assert ledger.postgres_pipeline_ids == {}
    assert lock.active is False
    assert ledger.active is False


def test_first_create_pre_dispatch_failure_requires_explicit_apply_takeover() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock, pipeline_state=PipelineState.STOPPED)
    manifest = _manifest()
    backend.deployed_hashes[manifest.program.name] = "f" * 64
    controller = _controller(backend, lock, ledger)

    with pytest.raises(ControllerDriftError, match="untracked backend"):
        controller.apply(manifest)

    transition = controller.inspect_transition(manifest.program.name)
    assert transition is not None
    assert transition.operation_id is not None
    assert transition.owner_epoch is not None
    assert transition.state_epoch is not None
    with pytest.raises(ControllerDriftError, match="explicit takeover"):
        controller.apply(manifest)

    backend.deployed_hashes.clear()
    result = controller.apply(
        manifest,
        resume_operation_id=transition.operation_id,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )

    assert result.applied is True
    assert len(backend.deploy_calls) == 1
    assert manifest.program.name not in ledger.transitions


def test_recreated_controller_inspects_authority_and_stale_takeover_loses_cas() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock, pipeline_state=PipelineState.STOPPED)
    manifest = _manifest()
    backend.deployed_hashes[manifest.program.name] = "f" * 64
    first_controller = _controller(backend, lock, ledger)

    with pytest.raises(ControllerDriftError, match="untracked backend"):
        first_controller.apply(manifest)
    original = first_controller.inspect_transition(manifest.program.name)
    assert original is not None

    recreated = _controller(backend, lock, ledger)
    observed = recreated.inspect_transition(manifest.program.name)
    assert observed == original
    assert observed is not None
    assert observed.operation_id is not None
    assert observed.owner_epoch is not None
    assert observed.state_epoch is not None
    with pytest.raises(ControllerDriftError, match="untracked backend"):
        recreated.apply(
            manifest,
            resume_operation_id=observed.operation_id,
            expected_owner_epoch=observed.owner_epoch,
            expected_state_epoch=observed.state_epoch,
        )

    current = recreated.inspect_transition(manifest.program.name)
    assert current is not None
    assert current.operation_id == observed.operation_id
    assert current.owner_epoch == observed.owner_epoch + 1
    with pytest.raises(ControllerDriftError, match="takeover mismatch"):
        first_controller.apply(
            manifest,
            resume_operation_id=observed.operation_id,
            expected_owner_epoch=observed.owner_epoch,
            expected_state_epoch=observed.state_epoch,
        )

    backend.deployed_hashes.clear()
    result = recreated.apply(
        manifest,
        resume_operation_id=current.operation_id,
        expected_owner_epoch=current.owner_epoch,
        expected_state_epoch=current.state_epoch,
    )
    assert result.applied is True
    assert recreated.inspect_transition(manifest.program.name) is None


@pytest.mark.parametrize(
    "recovery",
    [
        {"resume_operation_id": "00000000-0000-0000-0000-000000000001"},
        {"expected_owner_epoch": 1, "expected_state_epoch": 1},
    ],
)
def test_apply_recovery_authority_is_all_or_none(recovery: dict[str, object]) -> None:
    lock = _Lock()
    with pytest.raises(ControllerCompatibilityError, match="operation UUID"):
        _controller(_Backend(lock), lock).apply(_manifest(), **recovery)  # type: ignore[arg-type]


def test_first_create_causally_reasserts_stopped_backend_before_ledger_commit() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock, pipeline_state=PipelineState.STOPPED)
    manifest = _manifest()
    backend.deployed_hashes[manifest.program.name] = manifest.program_identity

    result = _controller(backend, lock, ledger).apply(manifest)

    assert result.applied is True
    assert result.replaced is True
    assert result.status.state is PipelineState.STOPPED
    assert len(backend.deploy_calls) == 1
    assert backend.deploy_calls[0][1:] == (True, True)
    assert ledger.records == {manifest.program.name: (manifest.generation, manifest.manifest_hash)}


def test_non_native_generation_two_start_needs_no_postgres_resolver_or_token() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=None,
    )
    manifest = _manifest(generation=2)
    controller.apply(manifest)

    result = controller.start(
        manifest,
        resnapshot_acknowledged=True,
    )

    assert result.action is LifecycleAction.START
    assert result.state is PipelineState.RUNNING
    assert backend.lifecycle_calls == [
        (
            "start",
            manifest.program.name,
            {"paused": False, "wait": True, "timeout_s": None},
        )
    ]


def test_same_generation_changed_manifest_reset_is_rejected_before_mutation() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_v2_publication",
        source_table="public.orders",
    )
    target = _native_manifest(config=target_config)

    with pytest.raises(
        ControllerCompatibilityError,
        match="same-generation resnapshot",
    ):
        controller.reset_for_resnapshot(
            prior,
            target_manifest=target,
            destructive_acknowledged=True,
        )

    assert lock.acquired == []
    assert ledger.admissions == []
    assert backend.status_calls == []
    assert backend.deploy_calls == []


def test_caller_keyed_apply_retry_returns_original_receipt_without_backend_work() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    operation_id = "00000000-0000-0000-0000-000000000777"

    first = controller.apply(manifest, operation_id=operation_id)
    observed_counts = (
        len(backend.deploy_calls),
        len(backend.status_calls),
        backend.capability_calls,
    )
    repeated = controller.apply(manifest, operation_id=operation_id)

    assert repeated == first
    assert repeated.operation_id == operation_id
    assert (
        len(backend.deploy_calls),
        len(backend.status_calls),
        backend.capability_calls,
    ) == observed_counts
    with pytest.raises(DeploymentGenerationConflictError, match="conflicting intent"):
        controller.apply(_manifest(generation=2), operation_id=operation_id)
    assert len(backend.deploy_calls) == 1


def test_caller_keyed_idempotent_apply_is_receipted_before_exact_retry() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    operation_id = "00000000-0000-0000-0000-000000000778"
    controller.apply(manifest)

    idempotent = controller.apply(manifest, operation_id=operation_id)
    status_calls = len(backend.status_calls)
    repeated = controller.apply(manifest, operation_id=operation_id)

    assert idempotent.applied is False
    assert idempotent.operation_id == operation_id
    assert repeated == idempotent
    assert len(backend.deploy_calls) == 1
    assert len(backend.status_calls) == status_calls
    assert ledger.receipts[operation_id].deployment_result == idempotent


def test_caller_keyed_decommission_retry_returns_receipt_and_new_uuid_fails_closed() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    operation_id = "00000000-0000-0000-0000-000000000779"
    controller.apply(manifest)

    first = controller.decommission(
        manifest,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    backend_calls = (len(backend.status_calls), len(backend.delete_calls))
    repeated = controller.decommission(
        manifest,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )

    assert repeated == first
    assert repeated.operation_id == operation_id
    assert (len(backend.status_calls), len(backend.delete_calls)) == backend_calls
    with pytest.raises(StaleDeploymentGenerationError, match="no immutable completion"):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
            operation_id="00000000-0000-0000-0000-000000000780",
        )
    assert len(backend.delete_calls) == 1


def test_completed_caller_keyed_resnapshot_reconstructs_token_without_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_retry_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    state = _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))
    operation_id = "00000000-0000-0000-0000-000000000781"
    controller.apply(prior)
    prior_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    state.reset_ids.remove(prior_id)
    state.reset_ids.add(postgres_cdc_pipeline_id(target_config))
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    active_retry_counts = (len(state.resets), len(backend.deploy_calls), len(backend.status_calls))
    active_retry_token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    assert active_retry_token._operation_id == token._operation_id
    assert (len(state.resets), len(backend.deploy_calls), len(backend.status_calls)) == (
        active_retry_counts
    )
    first = controller.apply(target, resnapshot_token=active_retry_token)
    observed = (len(state.resets), len(backend.deploy_calls), len(backend.status_calls))

    repeated_token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
        operation_id=operation_id,
    )
    repeated = controller.apply(target, resnapshot_token=repeated_token)

    assert repeated == first
    assert repeated.operation_id == operation_id
    assert (len(state.resets), len(backend.deploy_calls), len(backend.status_calls)) == observed


def test_identity_changing_transition_requires_reset_token_for_apply_and_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    resolver = _PreflightResolver()
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolver,
    )
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_v2_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    state = _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))

    assert controller.apply(prior).applied is True
    prior_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    target_id = postgres_cdc_pipeline_id(target_config)
    state.reset_ids.remove(prior_id)
    state.reset_ids.add(target_id)

    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )
    assert token._prior_program_identity == prior.program_identity
    assert token._target_program_identity == target.program_identity

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.apply(target)
    applied = controller.apply(target, resnapshot_token=token)
    assert applied.applied is True
    assert applied.generation == 2
    assert ledger.postgres_pipeline_ids[target.program.name] == (target_id,)
    assert ledger.owners == {target_id: target.program.name}

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.start(target, resnapshot_acknowledged=True)
    started = controller.start(
        target,
        resnapshot_acknowledged=True,
        resnapshot_token=token,
    )
    assert started.state is PipelineState.RUNNING
    assert state.resets == [(prior_id,)]


def test_apply_rejects_resnapshot_token_retargeted_without_target_program_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    authorized_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_authorized_publication",
        source_table="archive.orders",
    )
    changed_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_changed_publication",
        source_table="archive.orders",
    )
    authorized = _native_manifest(config=authorized_config, generation=2)
    changed = _native_manifest(config=changed_config, generation=2)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, authorized_config, changed_config),
    )
    controller.apply(prior)
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=authorized,
        destructive_acknowledged=True,
    )

    # Simulate hostile retargeting of every pre-existing target field. The
    # separately bound keyed program identity must still make the token fail.
    object.__setattr__(token, "_target_manifest_hash", changed.manifest_hash)
    object.__setattr__(
        token,
        "_target_pipeline_ids",
        (postgres_cdc_pipeline_id(changed_config),),
    )
    assert token._target_program_identity == authorized.program_identity
    assert token._target_program_identity != changed.program_identity

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.apply(changed, resnapshot_token=token)

    assert len(backend.deploy_calls) == 1
    assert ledger.records[prior.program.name] == (
        prior.generation,
        prior.manifest_hash,
    )


def test_apply_rejects_authenticated_resnapshot_token_prior_program_tampering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_authenticated_target_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, target_config),
    )
    controller.apply(prior)
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )

    # Model a hostile caller bypassing __setattr__. Keeping the genuine prior
    # identity while replacing its program used to redefine what live content
    # that identity was allowed to represent.
    object.__setattr__(token, "_prior_program", target.program)

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.apply(target, resnapshot_token=token)

    assert len(backend.deploy_calls) == 1
    assert backend.deployed_hashes[prior.program.name] == prior.program_identity
    assert ledger.records[prior.program.name] == (
        prior.generation,
        prior.manifest_hash,
    )


def test_apply_uses_canonical_prior_program_not_token_duck_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_canonical_target_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, target_config),
    )
    controller.apply(prior)
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )

    class TrojanProgram:
        # Preserve every field read by the token MAC while presenting different
        # executable attributes to a later backend content verifier.
        name = prior.program.name
        program_hash = prior.program.program_hash
        spec_hash = prior.program.spec_hash
        sql = target.program.sql
        udf_rust = target.program.udf_rust
        udf_toml = target.program.udf_toml
        runtime_config = target.program.runtime_config

        @staticmethod
        def model_dump(**_kwargs: Any) -> dict[str, Any]:
            return prior.program.model_dump(mode="python", round_trip=True)

    object.__setattr__(token, "_prior_program", TrojanProgram())

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.apply(target, resnapshot_token=token)

    assert len(backend.deploy_calls) == 1
    assert backend.deployed_hashes[prior.program.name] == prior.program_identity


def test_start_requires_resnapshot_token_target_program_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_target_identity_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, target_config),
    )
    controller.apply(prior)
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )
    controller.apply(target, resnapshot_token=token)
    object.__setattr__(token, "_target_program_identity", "f" * 64)

    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.start(
            target,
            resnapshot_acknowledged=True,
            resnapshot_token=token,
        )

    assert backend.lifecycle_calls == []


@pytest.mark.parametrize("paused", [False, True])
def test_start_retry_reconciles_exact_target_before_rechecking_connector_state(
    monkeypatch: pytest.MonkeyPatch,
    paused: bool,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_uncertain_start_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    state = _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))
    controller.apply(prior)
    prior_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    target_id = postgres_cdc_pipeline_id(target_config)
    state.reset_ids.remove(prior_id)
    state.reset_ids.add(target_id)
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )
    controller.apply(target, resnapshot_token=token)
    attempts: list[bool] = []
    target_state = PipelineState.PAUSED if paused else PipelineState.RUNNING

    def start_then_lose_response(
        pipeline_name: str,
        *,
        paused: bool,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        assert pipeline_name == target.program.name
        assert wait is True
        assert timeout_s is None
        attempts.append(paused)
        backend.pipeline_state = target_state
        state.reset_ids.remove(target_id)
        raise BackendUnavailableError(
            "response lost after server applied start",
            operation="start",
            pipeline_name=pipeline_name,
            retryable=True,
        )

    monkeypatch.setattr(backend, "start", start_then_lose_response)
    with pytest.raises(BackendUnavailableError):
        controller.start(
            target,
            resnapshot_acknowledged=True,
            resnapshot_token=token,
            paused=paused,
        )

    expected_identity = token._target_program_identity
    object.__setattr__(token, "_target_program_identity", "f" * 64)
    with pytest.raises(ControllerCompatibilityError, match="resnapshot token"):
        controller.start(
            target,
            resnapshot_acknowledged=True,
            resnapshot_token=token,
            paused=paused,
        )
    object.__setattr__(token, "_target_program_identity", expected_identity)

    recovered = controller.start(
        target,
        resnapshot_acknowledged=True,
        resnapshot_token=token,
        paused=paused,
    )

    assert recovered.pipeline_name == target.program.name
    assert recovered.action is (LifecycleAction.START_PAUSED if paused else LifecycleAction.START)
    assert recovered.state is target_state
    assert recovered.previous_state is target_state
    assert recovered.changed is False
    assert attempts == [paused]
    assert target_id not in state.reset_ids


def test_stopped_pending_target_can_remint_token_and_commit_ledger(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_v2_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    state = _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, target_config),
    )
    controller.apply(prior)
    prior_deploy_calls = tuple(backend.deploy_calls)

    # Simulate create_or_replace succeeding before the durable ledger commit,
    # followed by loss of the original process-local transition token.
    backend.deployed_hashes[target.program.name] = target.program_identity
    backend.pipeline_state = PipelineState.STOPPED
    token = controller.reset_for_resnapshot(
        prior,
        target_manifest=target,
        destructive_acknowledged=True,
    )
    recovered = controller.apply(target, resnapshot_token=token)

    assert recovered.applied is True
    assert recovered.replaced is True
    assert tuple(backend.deploy_calls[: len(prior_deploy_calls)]) == prior_deploy_calls
    assert len(backend.deploy_calls) == len(prior_deploy_calls) + 1
    assert ledger.records[target.program.name] == (
        target.generation,
        target.manifest_hash,
    )
    assert ledger.postgres_pipeline_ids[target.program.name] == (
        postgres_cdc_pipeline_id(target_config),
    )
    assert state.resets == []


def test_resnapshot_rejects_recreated_pending_target_before_destructive_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    prior = _native_manifest()
    target_config = PostgresCDCConfig(
        uri=_CDC_CONFIG.uri,
        publication="orders_recreated_target_publication",
        source_table="archive.orders",
    )
    target = _native_manifest(config=target_config, generation=2)
    state = _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG, target_config),
    )
    controller.apply(prior)
    state.reset_ids.remove(postgres_cdc_pipeline_id(_CDC_CONFIG))

    backend.deployed_hashes[target.program.name] = target.program_identity
    backend.pipeline_state = PipelineState.STOPPED
    backend.backend_pipeline_id = "01983f1e-7b2a-7c4d-8e9f-fedcba987654"
    backend.backend_pipeline_version = 1

    with pytest.raises(ControllerDriftError, match="different pending target object"):
        controller.reset_for_resnapshot(
            prior,
            target_manifest=target,
            destructive_acknowledged=True,
        )

    assert state.resets == []
    assert ledger.records[prior.program.name] == (
        prior.generation,
        prior.manifest_hash,
    )


@pytest.mark.parametrize(
    "readable_state",
    [PipelineState.RUNNING, PipelineState.PAUSED],
)
def test_query_operation_executes_between_short_exact_manifest_fences(
    readable_state: PipelineState,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = readable_state

    def query() -> QueryResult:
        assert lock.active is False
        assert lock.shared_active == 0
        return backend.query(manifest.program.name, "SELECT * FROM order_totals")

    result = controller.execute_for_manifest(manifest, query)

    assert result.rows == ({"value": 1},)
    assert backend.query_calls == [(manifest.program.name, "SELECT * FROM order_totals")]
    assert lock.active is False
    assert lock.shared_active == 0
    assert ledger.active is False
    assert lock.shared_acquired == [manifest.program.name, manifest.program.name]
    assert len(ledger.verifications) == 2


@pytest.mark.parametrize("callback_kind", ["coroutine", "async_generator", "generator"])
def test_prepared_read_rejects_deferred_callback_functions_before_fencing(
    callback_kind: str,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)

    async def coroutine_callback() -> str:
        return "deferred"

    async def async_generator_callback() -> Any:
        yield "deferred"

    def generator_callback() -> Any:
        yield "deferred"

    callback = {
        "coroutine": coroutine_callback,
        "async_generator": async_generator_callback,
        "generator": generator_callback,
    }[callback_kind]
    with pytest.raises(ControllerCompatibilityError, match="must be synchronous"):
        controller.execute_for_manifest(manifest, callback)

    assert ledger.verifications == []


def test_prepared_read_closes_returned_coroutine_before_rejecting_it() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING
    returned: list[Any] = []

    async def deferred_result() -> str:
        return "deferred"

    def operation() -> Any:
        value = deferred_result()
        returned.append(value)
        return value

    with pytest.raises(ControllerCompatibilityError, match="eager buffered"):
        controller.execute_for_manifest(manifest, operation)

    assert len(returned) == 1
    assert returned[0].cr_frame is None
    assert len(ledger.verifications) == 1


def test_prepared_read_closes_returned_lazy_iterator_before_rejecting_it() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING

    class LazyRows(Iterator[dict[str, int]]):
        def __init__(self) -> None:
            self.closed = False

        def __next__(self) -> dict[str, int]:
            raise StopIteration

        def close(self) -> None:
            self.closed = True

    rows = LazyRows()
    with pytest.raises(ControllerCompatibilityError, match="eager buffered"):
        controller.execute_for_manifest(manifest, lambda: rows)

    assert rows.closed is True
    assert len(ledger.verifications) == 1


def test_tag_stable_backend_content_drift_blocks_status_and_prepared_reads() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING
    backend.content_matches = False
    operations: list[str] = []

    with pytest.raises(ControllerDriftError, match="backend drift"):
        controller.status_for_manifest(manifest)
    with pytest.raises(ControllerDriftError, match="backend drift"):
        controller.execute_for_manifest(
            manifest,
            lambda: operations.append("executed"),
        )

    assert backend.deployed_hashes[manifest.program.name] == manifest.program_identity
    assert operations == []


def test_post_callback_verification_discards_result_after_tag_stable_content_patch() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING

    def query_during_out_of_band_patch() -> QueryResult:
        result = backend.query(manifest.program.name, "SELECT * FROM order_totals")
        backend.content_matches = False
        return result

    with pytest.raises(ControllerDriftError, match="backend drift"):
        controller.execute_for_manifest(manifest, query_during_out_of_band_patch)

    assert backend.query_calls == [(manifest.program.name, "SELECT * FROM order_totals")]
    assert backend.deployed_hashes[manifest.program.name] == manifest.program_identity
    assert backend.content_calls[-2:] == [manifest.program.name, manifest.program.name]


def test_post_callback_verification_rejects_content_restore_version_aba() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING

    def query_during_patch_and_restore() -> QueryResult:
        result = backend.query(manifest.program.name, "SELECT * FROM order_totals")
        backend.content_matches = False
        backend.backend_pipeline_version += 1
        backend.content_matches = True
        backend.backend_pipeline_version += 1
        return result

    with pytest.raises(ControllerDriftError, match="backend drift"):
        controller.execute_for_manifest(manifest, query_during_patch_and_restore)

    assert backend.content_matches is True
    assert backend.deployed_hashes[manifest.program.name] == manifest.program_identity
    assert backend.backend_pipeline_version == 3


def test_lifecycle_post_fence_rejects_content_restore_version_aba(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING
    pause = backend.pause

    def pause_during_patch_and_restore(
        pipeline_name: str,
        *,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        result = pause(pipeline_name, wait=wait, timeout_s=timeout_s)
        backend.content_matches = False
        backend.backend_pipeline_version += 1
        backend.content_matches = True
        backend.backend_pipeline_version += 1
        return result

    monkeypatch.setattr(backend, "pause", pause_during_patch_and_restore)

    with pytest.raises(ControllerDriftError, match="backend drift"):
        controller.pause(manifest)

    assert backend.pipeline_state is PipelineState.PAUSED
    assert backend.content_matches is True
    assert backend.backend_pipeline_version == 3


def test_post_callback_verification_discards_result_after_out_of_band_stop() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING

    def query_during_out_of_band_stop() -> QueryResult:
        result = backend.query(manifest.program.name, "SELECT * FROM order_totals")
        backend.pipeline_state = PipelineState.STOPPED
        return result

    with pytest.raises(ControllerDriftError, match="serving state changed"):
        controller.execute_for_manifest(manifest, query_during_out_of_band_stop)

    assert backend.query_calls == [(manifest.program.name, "SELECT * FROM order_totals")]


def test_prepared_read_never_passes_a_dedicated_lock_connection_to_ledger() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    backend.pipeline_state = PipelineState.RUNNING
    shared_connection_calls: list[str] = []
    cross_connectable_verifications: list[object] = []

    @contextmanager
    def acquire_shared_connection(pipeline_name: str) -> Iterator[object]:
        shared_connection_calls.append(pipeline_name)
        yield object()

    def verify_on_connection(connection: object, *_args: object, **_kwargs: object) -> None:
        cross_connectable_verifications.append(connection)

    lock.connectable = object()  # type: ignore[attr-defined]
    ledger.connectable = object()  # type: ignore[attr-defined]
    lock.acquire_shared_connection = acquire_shared_connection  # type: ignore[attr-defined]
    ledger.verify_on_connection = verify_on_connection  # type: ignore[attr-defined]

    result = controller.execute_for_manifest(
        manifest,
        lambda: backend.query(manifest.program.name, "SELECT * FROM order_totals"),
    )

    assert result.rows == ({"value": 1},)
    assert shared_connection_calls == []
    assert cross_connectable_verifications == []
    assert lock.shared_acquired == [manifest.program.name, manifest.program.name]
    assert len(ledger.verifications) == 2


def test_same_connectable_read_fails_fast_without_connection_bound_protocol() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)
    shared_connectable = object()
    lock.connectable = shared_connectable  # type: ignore[attr-defined]
    ledger.connectable = shared_connectable  # type: ignore[attr-defined]

    with pytest.raises(ControllerCompatibilityError, match="same-connectable"):
        controller.execute_for_manifest(manifest, lambda: pytest.fail("unreachable"))

    assert lock.shared_acquired == []
    assert ledger.verifications == []


def test_reset_for_resnapshot_leaves_prepared_reads_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    state = _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG,),
    )
    controller.apply(manifest)
    state.reset_ids.remove(pipeline_id)

    controller.reset_for_resnapshot(
        manifest,
        target_manifest=manifest,
        destructive_acknowledged=True,
    )
    operations: list[str] = []

    with pytest.raises(ControllerDriftError, match="in-progress operation"):
        controller.execute_for_manifest(
            manifest,
            lambda: operations.append("executed"),
        )

    assert operations == []


def test_decommission_pre_delete_failure_leaves_prepared_reads_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    state = _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG,),
    )
    controller.apply(manifest)
    state.reset_ids.remove(pipeline_id)

    def fail_delete(
        pipeline_name: str,
        *,
        clear_storage: bool,
        missing_ok: bool,
    ) -> DeletionResult:
        assert pipeline_name == manifest.program.name
        assert clear_storage is True
        assert missing_ok is False
        raise BackendUnavailableError(
            "response lost before delete",
            operation="delete",
            pipeline_name=pipeline_name,
            retryable=True,
        )

    monkeypatch.setattr(backend, "delete", fail_delete)
    with pytest.raises(BackendUnavailableError):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    operations: list[str] = []
    with pytest.raises(ControllerDriftError, match="in-progress operation"):
        controller.execute_for_manifest(
            manifest,
            lambda: operations.append("executed"),
        )

    assert state.resets == [(pipeline_id,)]
    assert manifest.program.name in backend.deployed_hashes
    assert ledger.decommissioned == set()
    assert operations == []


def test_decommission_revalidates_source_schema_before_state_reset_or_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    ledger.records[manifest.program.name] = (
        manifest.generation,
        manifest.manifest_hash,
    )
    ledger.postgres_pipeline_ids[manifest.program.name] = (pipeline_id,)
    ledger.owners[pipeline_id] = manifest.program.name
    backend.deployed_hashes[manifest.program.name] = manifest.program_identity
    backend.pipeline_state = PipelineState.STOPPED
    state = _install_cdc_state_model(monkeypatch)
    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=lambda _manifest: "f" * 64,
    )

    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    assert state.checks == []
    assert state.resets == []
    assert backend.delete_calls == []
    assert ledger.decommissioned == set()


def test_native_decommission_resets_state_releases_ownership_and_tombstones_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    state = _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG,),
    )
    controller.apply(manifest)
    state.reset_ids.remove(pipeline_id)

    deleted = controller.decommission(
        manifest,
        destructive_acknowledged=True,
    )

    assert deleted == DeletionResult(
        pipeline_name=manifest.program.name,
        operation_id="00000000-0000-0000-0000-000000000002",
        existed=True,
        storage_cleared=True,
    )
    assert state.resets == [(pipeline_id,)]
    assert backend.delete_calls == [(manifest.program.name, True, False)]
    assert ledger.records[manifest.program.name] == (
        manifest.generation,
        manifest.manifest_hash,
    )
    assert ledger.postgres_pipeline_ids[manifest.program.name] == ()
    assert ledger.owners == {}
    assert ledger.decommissioned == {manifest.program.name}
    assert controller.decommission(
        manifest,
        destructive_acknowledged=True,
    ) == DeletionResult(
        pipeline_name=manifest.program.name,
        existed=False,
        storage_cleared=False,
    )

    deploy_count = len(backend.deploy_calls)
    with pytest.raises(StaleDeploymentGenerationError, match="decommissioned"):
        controller.apply(manifest)
    with pytest.raises(StaleDeploymentGenerationError, match="decommissioned"):
        controller.apply(_native_manifest(generation=2))
    with pytest.raises(ControllerDriftError, match="decommissioned"):
        controller.status_for_manifest(manifest)
    assert len(backend.deploy_calls) == deploy_count


def test_native_decommission_survives_withdrawn_runtime_qualification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG,),
    )
    controller.apply(manifest)
    capability_calls_after_apply = backend.capability_calls

    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset(),
    )

    def forbidden_capability_probe() -> RuntimeCapabilityReport:
        raise AssertionError("decommission must not probe native CDC qualification")

    monkeypatch.setattr(backend, "capabilities", forbidden_capability_probe)

    deleted = controller.decommission(
        manifest,
        destructive_acknowledged=True,
    )

    assert deleted.existed is True
    assert backend.capability_calls == capability_calls_after_apply
    assert backend.identity_calls == 1
    assert backend.delete_calls == [(manifest.program.name, True, False)]
    assert ledger.owners == {}
    assert ledger.postgres_pipeline_ids[manifest.program.name] == ()
    assert ledger.decommissioned == {manifest.program.name}
    assert pipeline_id not in ledger.owners


def test_native_decommission_rejects_mismatched_runtime_after_qualification_withdrawal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    _install_cdc_state_model(
        monkeypatch,
        reset_configs=(_CDC_CONFIG,),
    )
    controller.apply(manifest)
    capability_calls_after_apply = backend.capability_calls

    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset(),
    )

    def forbidden_capability_probe() -> RuntimeCapabilityReport:
        raise AssertionError("decommission must not probe native CDC qualification")

    def mismatched_runtime_identity() -> RuntimeIdentity:
        return manifest.runtime_identity.model_copy(update={"build_id": "different-build"})

    monkeypatch.setattr(backend, "capabilities", forbidden_capability_probe)
    monkeypatch.setattr(backend, "runtime_identity", mismatched_runtime_identity)

    with pytest.raises(ControllerCompatibilityError, match="runtime identity"):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    assert backend.capability_calls == capability_calls_after_apply
    assert backend.delete_calls == []
    assert ledger.owners == {pipeline_id: manifest.program.name}
    assert ledger.postgres_pipeline_ids[manifest.program.name] == (pipeline_id,)
    assert ledger.decommissioned == set()


def test_decommission_retry_tombstones_after_backend_delete_ledger_commit_failure() -> None:
    lock = _Lock()
    ledger = _Ledger(lock, release_commit_failures=1)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)

    with pytest.raises(DeploymentLedgerError, match="release commit failure"):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )
    interrupted = ledger.transitions[manifest.program.name]

    assert manifest.program.name not in backend.deployed_hashes
    assert ledger.decommissioned == set()
    assert ledger.records[manifest.program.name] == (
        manifest.generation,
        manifest.manifest_hash,
    )
    operations: list[str] = []
    with pytest.raises(ControllerDriftError):
        controller.execute_for_manifest(
            manifest,
            lambda: operations.append("executed"),
        )
    assert operations == []

    recovered = controller.decommission(
        manifest,
        destructive_acknowledged=True,
        resume_operation_id=interrupted.operation_id,
        expected_owner_epoch=interrupted.owner_epoch,
        expected_state_epoch=interrupted.state_epoch,
    )

    assert recovered == DeletionResult(
        pipeline_name=manifest.program.name,
        operation_id=interrupted.operation_id,
        existed=False,
        storage_cleared=False,
    )
    assert backend.delete_calls == [(manifest.program.name, True, False)]
    assert ledger.decommissioned == {manifest.program.name}
    assert controller.decommission(
        manifest,
        destructive_acknowledged=True,
    ) == DeletionResult(
        pipeline_name=manifest.program.name,
        existed=False,
        storage_cleared=False,
    )


def test_decommission_retry_recovers_server_applied_commit_after_client_failure() -> None:
    lock = _Lock()
    ledger = _Ledger(lock, release_applied_commit_failures=1)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)

    with pytest.raises(DeploymentLedgerError, match="commit uncertainty"):
        controller.decommission(
            manifest,
            destructive_acknowledged=True,
        )

    assert manifest.program.name not in backend.deployed_hashes
    assert ledger.decommissioned == {manifest.program.name}
    assert ledger.postgres_pipeline_ids[manifest.program.name] == ()
    assert ledger.owners == {}
    assert controller.decommission(
        manifest,
        destructive_acknowledged=True,
    ) == DeletionResult(
        pipeline_name=manifest.program.name,
        existed=False,
        storage_cleared=False,
    )
    assert backend.delete_calls == [(manifest.program.name, True, False)]
    with pytest.raises(StaleDeploymentGenerationError, match="decommissioned"):
        controller.apply(_manifest(generation=2))


@pytest.mark.parametrize(
    "drift",
    ["deleted", "hash_mismatch", "failed"],
)
def test_idempotent_ledger_hit_fails_closed_on_backend_drift(drift: str) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)

    if drift == "deleted":
        backend.pipeline_state = PipelineState.NOT_FOUND
    elif drift == "hash_mismatch":
        backend.deployed_hashes[manifest.program.name] = "f" * 64
    else:
        backend.pipeline_state = PipelineState.FAILED

    with pytest.raises(ControllerDriftError) as raised:
        controller.apply(manifest)
    assert str(raised.value) == ("deployment ledger/backend drift detected (details redacted)")
    assert manifest.program.program_hash not in str(raised.value)
    assert len(backend.deploy_calls) == 1


def test_postgres_ledger_setup_is_explicit_schema_qualified_and_constrained() -> None:
    ledger = PostgresDeploymentLedger(object(), schema="Control Schema", table="Deployments")

    assert ledger.qualified_table == '"Control Schema"."Deployments"'
    assert ledger.qualified_ownership_table == '"Control Schema"."cdc_source_ownership"'
    assert ledger.setup_statements[0] == 'CREATE SCHEMA IF NOT EXISTS "Control Schema";'
    assert "generation > 0" in ledger.setup_sql
    assert "manifest_hash ~ '^[0-9a-f]{64}$'" in ledger.setup_sql
    assert "pipeline_name TEXT PRIMARY KEY" in ledger.setup_sql
    assert "backend_pipeline_id UUID NOT NULL" in ledger.setup_sql
    assert "TYPE UUID USING backend_pipeline_id::uuid" in ledger.setup_sql
    assert "chr(0)" not in ledger.setup_sql
    assert "decommissioned BOOLEAN NOT NULL DEFAULT FALSE" in ledger.setup_sql
    assert "ADD COLUMN IF NOT EXISTS decommissioned" in ledger.setup_sql
    assert "pipeline_id NUMERIC(20, 0) PRIMARY KEY" in ledger.setup_sql


def test_postgres_ledger_v2_attests_the_physical_catalog_and_migration_data() -> None:
    ledger = PostgresDeploymentLedger(object(), schema="Control Schema", table="Deployments")
    attestation = ledger.catalog_attestation_sql

    assert "pg_catalog.pg_attribute" in attestation
    assert "pg_catalog.pg_constraint" in attestation
    assert "pg_catalog.pg_index" in attestation
    assert "pg_catalog.pg_proc" in attestation
    assert "pg_catalog.pg_trigger" in attestation
    assert "idx.indisvalid AND idx.indisready AND idx.indislive" in attestation
    assert "trg.tgenabled = 'O' AND trg.tgtype = 27" in attestation
    assert "Deployments_revisions_immutable" in attestation
    assert "postgresql://" not in attestation
    assert "password" not in attestation.lower()
    assert "orphan or mismatched ownership" in ledger.setup_sql
    assert "orphan or invalid revision" in ledger.setup_sql
    assert "conflicting revisions" in ledger.setup_sql
    assert "deployment head, revision, and ownership mismatch" in ledger.setup_sql
    assert attestation.rstrip(";") in ledger.setup_sql


def test_postgres_ledger_runtime_rejects_a_forged_static_schema_checksum() -> None:
    connection = _LedgerDBConnection(catalog_attested=False)
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    with pytest.raises(DeploymentLedgerError, match="physical catalog does not match v3"):
        ledger._require_schema_version(connection)

    assert any("AS catalog_attested" in sql for sql, _parameters in connection.executions)


@pytest.mark.parametrize(
    "state",
    [
        NativePostgresCdcCapability.UNSUPPORTED,
        NativePostgresCdcCapability.UNKNOWN,
    ],
)
def test_native_cdc_capability_failure_is_stable_and_precedes_creation(
    state: NativePostgresCdcCapability,
) -> None:
    lock = _Lock()
    backend = _Backend(lock, capability_report=_capability(state))
    controller = _controller(backend, lock)
    manifest = _manifest(program=_native_cdc_program())

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        controller.apply(manifest)

    error = raised.value
    assert error.operation == "deploy"
    assert error.pipeline_name == "orders_cdc"
    assert error.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert error.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": state.value,
        "reason": RuntimeQualificationReason.PROBE_FAILED.value,
        "runtime": {
            "version": "0.324.0",
            "revision": "test-revision",
            "build_id": _TEST_BUILD_ID,
            "platform": _TEST_PLATFORM,
            "image_digest": f"sha256:{'0' * 64}",
        },
    }
    assert backend.capability_calls == 1
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == []


def test_known_broken_runtime_rejects_before_pipeline_ledger_or_source_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    known_broken_identity = RuntimeIdentity(
        version="0.324.0",
        revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214",
        build_id="pgviewkit-test-postgres-cdc-atomic-completion-v2",
        platform="linux/arm64",
        image_digest=("sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042"),
    )
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(
        lock,
        capability_report=_capability(
            NativePostgresCdcCapability.VERIFIED,
            identity=known_broken_identity,
        ),
    )
    preflight = _PreflightResolver()
    state = _install_cdc_state_model(monkeypatch)
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=preflight,
    )

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        controller.apply(_native_manifest(runtime_identity=known_broken_identity))

    assert raised.value.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert raised.value.details["state"] == NativePostgresCdcCapability.VERIFIED.value
    assert raised.value.details["reason"] == RuntimeQualificationReason.KNOWN_BROKEN.value
    assert backend.deploy_calls == []
    assert backend.deployed_hashes == {}
    assert ledger.records == {}
    assert ledger.backend_identities == {}
    assert ledger.postgres_pipeline_ids == {}
    assert ledger.owners == {}
    assert ledger.transitions == {}
    assert ledger.receipts == {}
    assert ledger.head_phases == {}
    assert preflight.configs == []
    assert preflight.connection.statements == []
    assert state.checks == []
    assert state.resets == []


def test_completed_apply_receipt_does_not_bypass_runtime_disqualification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operation_id = "00000000-0000-0000-0000-000000000991"
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    preflight = _PreflightResolver()
    state = _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=preflight,
    )
    manifest = _native_manifest()
    completed = controller.apply(manifest, operation_id=operation_id)
    before = (
        list(backend.deploy_calls),
        dict(backend.deployed_hashes),
        dict(ledger.records),
        dict(ledger.backend_identities),
        dict(ledger.postgres_pipeline_ids),
        dict(ledger.owners),
        dict(ledger.transitions),
        dict(ledger.receipts),
        dict(ledger.head_phases),
        list(preflight.configs),
        list(preflight.connection.statements),
        list(state.checks),
        list(state.resets),
    )
    assert completed.operation_id == operation_id

    backend.capability_report = _capability(
        NativePostgresCdcCapability.UNSUPPORTED,
    )
    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        controller.apply(manifest, operation_id=operation_id)

    assert raised.value.details["reason"] == RuntimeQualificationReason.PROBE_FAILED.value
    assert before == (
        backend.deploy_calls,
        backend.deployed_hashes,
        ledger.records,
        ledger.backend_identities,
        ledger.postgres_pipeline_ids,
        ledger.owners,
        ledger.transitions,
        ledger.receipts,
        ledger.head_phases,
        preflight.configs,
        preflight.connection.statements,
        state.checks,
        state.resets,
    )


def test_verified_native_cdc_capability_allows_normal_validation_and_apply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(
        lock,
        capability_report=_capability(NativePostgresCdcCapability.VERIFIED),
    )
    preflight = _PreflightResolver()

    def resolve(config: PostgresCDCConfig) -> _PreflightConnection:
        assert lock.active
        assert ledger.active is False
        return preflight(config)

    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolve,
    )
    manifest = _manifest(program=_native_cdc_program())
    _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))

    controller.validate_manifest(manifest)
    result = controller.apply(manifest)

    assert result.pipeline_name == "orders_cdc"
    assert backend.capability_calls == 2
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == [(manifest.program, False, True)]
    assert preflight.configs == [_CDC_CONFIG, _CDC_CONFIG]
    assert len(preflight.connection.statements) == 2


def test_native_cdc_requires_trusted_preflight_resolver_before_locking() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        postgres_preflight_connection_resolver=None,
    )

    with pytest.raises(ControllerCompatibilityError, match="preflight connection resolver"):
        controller.apply(_manifest(program=_native_cdc_program()))

    assert backend.capability_calls == 0
    assert lock.acquired == []
    assert backend.deploy_calls == []


@pytest.mark.parametrize(
    "failed_fact",
    [
        {"session_user_matches": False},
        {"session_database_matches": False},
        {"replica_identity": "d"},
        {"publication_table_count": 2},
        {"state_store_ddl_ready": False},
    ],
)
def test_native_cdc_reruns_strict_preflight_and_fails_before_ledger(
    failed_fact: dict[str, object],
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    connection = _PreflightConnection(_healthy_preflight_row(**failed_fact))
    resolver = _PreflightResolver(connection=connection)
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolver,
    )

    with pytest.raises(ControllerCompatibilityError, match="revalidation failed") as raised:
        controller.apply(_manifest(program=_native_cdc_program()))

    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == ["orders_cdc"]
    assert len(connection.statements) == 2
    assert ledger.admissions == []
    assert backend.deploy_calls == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("system_identifier", 7_203_817_239_100_000_002),
        ("timeline_id", 2),
        ("database_oid", 26_384),
        ("source_table_oid", 26_385),
        ("publication_oid", 26_386),
        ("truncate_guard_trigger_oid", 26_388),
        ("truncate_guard_function_oid", 26_389),
    ],
)
@pytest.mark.parametrize(
    "operation",
    ["apply", "start", "resume", "reset", "decommission"],
)
def test_physical_postgres_identity_drift_fails_inside_exclusive_fence_before_mutation(
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    field: str,
    value: int,
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    manifest = _native_manifest()
    pipeline_id = postgres_cdc_pipeline_id(_CDC_CONFIG)
    state = _install_cdc_state_model(monkeypatch, reset_configs=(_CDC_CONFIG,))
    connection = _PreflightConnection(_healthy_preflight_row(**{field: value}))
    resolver_calls: list[PostgresCDCConfig] = []

    def resolve(config: PostgresCDCConfig) -> _PreflightConnection:
        assert lock.active
        resolver_calls.append(config)
        return connection

    if operation != "apply":
        ledger.records[manifest.program.name] = (
            manifest.generation,
            manifest.manifest_hash,
        )
        ledger.postgres_pipeline_ids[manifest.program.name] = (pipeline_id,)
        ledger.owners[pipeline_id] = manifest.program.name
        backend.deployed_hashes[manifest.program.name] = manifest.program_identity
        backend.pipeline_state = (
            PipelineState.PAUSED if operation == "resume" else PipelineState.STOPPED
        )
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolve,
    )

    with pytest.raises(ControllerCompatibilityError, match="immutable manifest"):
        if operation == "apply":
            controller.apply(manifest)
        elif operation == "start":
            controller.start(manifest, resnapshot_acknowledged=True)
        elif operation == "resume":
            controller.resume(manifest)
        elif operation == "reset":
            controller.reset_for_resnapshot(
                manifest,
                target_manifest=manifest,
                destructive_acknowledged=True,
            )
        else:
            controller.decommission(
                manifest,
                destructive_acknowledged=True,
            )

    assert lock.acquired == [manifest.program.name]
    assert resolver_calls == [_CDC_CONFIG]
    assert backend.deploy_calls == []
    assert backend.lifecycle_calls == []
    assert backend.delete_calls == []
    assert state.resets == []
    assert ledger.decommissioned == set()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", "0.325.0"),
        ("revision", "different-runtime"),
        ("build_id", "different-build"),
        ("platform", "linux/amd64"),
        ("image_digest", f"sha256:{'1' * 64}"),
    ],
)
def test_verified_native_cdc_requires_the_exact_manifest_runtime_identity(
    field: str,
    value: str,
) -> None:
    lock = _Lock()
    observed_values = _manifest().runtime_identity.model_dump(mode="python")
    observed_values[field] = value
    backend = _Backend(
        lock,
        capability_report=RuntimeCapabilityReport(
            identity=RuntimeIdentity.model_validate(observed_values),
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="connector generation succeeded",
        ),
    )

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert raised.value.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert raised.value.details["reason"] == RuntimeQualificationReason.IDENTITY_MISMATCH.value
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == []


def test_capability_transport_failure_is_normalized_to_stable_unknown_error() -> None:
    lock = _Lock()
    backend = _Backend(
        lock,
        capability_error=BackendUnavailableError(
            "upstream details must not escape",
            operation="capabilities",
            retryable=True,
        ),
    )

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert raised.value.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert raised.value.retryable is True
    assert raised.value.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": "unknown",
        "reason": RuntimeQualificationReason.PROBE_FAILED.value,
    }
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == []


def test_capability_authentication_failure_remains_distinct_and_blocks_deploy() -> None:
    lock = _Lock()
    backend = _Backend(
        lock,
        capability_error=BackendAuthenticationError(
            "credentials rejected",
            operation="capabilities",
        ),
    )

    with pytest.raises(BackendAuthenticationError) as raised:
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert raised.value.error_code == "PGVK_RUNTIME_AUTH_FAILED"
    assert raised.value.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": "auth_failed",
    }
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == []


def test_controller_never_deploys_when_another_owner_holds_the_lock() -> None:
    lock = _Lock(fail=True)
    backend = _Backend(lock)

    with pytest.raises(ControllerOwnershipError):
        _controller(backend, lock).apply(_manifest())

    assert backend.deploy_calls == []


class _Scalar:
    def __init__(self, value: bool, error: BaseException | None = None):
        self.value = value
        self.error = error

    def scalar_one(self) -> bool:
        if self.error is not None:
            raise self.error
        return self.value


class _AdvisoryConnection:
    def __init__(
        self,
        acquired: bool,
        *,
        fail_on: str | None = None,
        fail_scalar_on: str | None = None,
        unlock_succeeds: bool = True,
        exit_error: BaseException | None = None,
        invalidate_error: BaseException | None = None,
    ):
        self.acquired = acquired
        self.fail_on = fail_on
        self.fail_scalar_on = fail_scalar_on
        self.unlock_succeeds = unlock_succeeds
        self.exit_error = exit_error
        self.invalidate_error = invalidate_error
        self.calls: list[tuple[str, dict[str, int]]] = []
        self.invalidations = 0
        self.exit_saw_invalidated = False

    def __enter__(self) -> _AdvisoryConnection:
        return self

    def __exit__(self, *_args: object) -> None:
        self.exit_saw_invalidated = self.invalidations > 0
        if self.exit_error is not None:
            raise self.exit_error
        return None

    def invalidate(self) -> None:
        self.invalidations += 1
        if self.invalidate_error is not None:
            raise self.invalidate_error

    def execute(self, statement: object, parameters: dict[str, int]) -> _Scalar:
        sql = str(statement)
        self.calls.append((sql, parameters))
        if self.fail_on is not None and self.fail_on in sql:
            raise RuntimeError("driver leaked postgresql://user:secret@db/control")
        scalar_error = (
            RuntimeError("scalar leaked postgresql://user:secret@db/control")
            if self.fail_scalar_on is not None and self.fail_scalar_on in sql
            else None
        )
        value = self.acquired if "pg_try_advisory_lock" in sql else self.unlock_succeeds
        return _Scalar(value, scalar_error)


class _Connectable:
    def __init__(
        self,
        connection: _AdvisoryConnection,
        *,
        connect_error: BaseException | None = None,
    ):
        self.connection = connection
        self.connect_error = connect_error

    def connect(self) -> _AdvisoryConnection:
        if self.connect_error is not None:
            raise self.connect_error
        return self.connection


class _TransactionStateAdvisoryConnection(_AdvisoryConnection):
    def __init__(
        self,
        *,
        active: bool,
        state_error: BaseException | None = None,
    ) -> None:
        super().__init__(acquired=True)
        self.active = active
        self.state_error = state_error
        self.commits = 0

    def in_transaction(self) -> bool:
        if self.state_error is not None:
            raise self.state_error
        return self.active

    def commit(self) -> None:
        self.commits += 1
        self.active = False


def test_postgres_advisory_lock_uses_stable_scoped_key_and_always_unlocks() -> None:
    connection = _AdvisoryConnection(acquired=True)
    lock = PostgresAdvisoryLock(_Connectable(connection))

    key = lock._key("orders")
    assert key == lock._key("orders")
    assert key != lock._key("customers")
    assert -(2**63) <= key < 2**63

    with pytest.raises(RuntimeError, match="deployment failed"), lock.acquire("orders"):
        raise RuntimeError("deployment failed")

    assert [sql for sql, _ in connection.calls] == [
        "SELECT pg_try_advisory_lock(:key)",
        "SELECT pg_advisory_unlock(:key)",
    ]
    assert connection.calls[0][1] == {"key": key}
    assert connection.calls[1][1] == {"key": key}


def test_postgres_advisory_lock_rejects_an_already_active_transaction() -> None:
    connection = _TransactionStateAdvisoryConnection(active=True)
    lock = PostgresAdvisoryLock(_Connectable(connection))

    with (
        pytest.raises(ControllerOwnershipError, match="idle database connection"),
        lock.acquire("orders"),
    ):
        pytest.fail("unreachable")

    assert connection.calls == []
    assert connection.commits == 0
    assert connection.invalidations == 0


def test_postgres_advisory_lock_redacts_transaction_state_failure() -> None:
    connection = _TransactionStateAdvisoryConnection(
        active=False,
        state_error=RuntimeError("driver leaked postgresql://user:secret@db/control"),
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))

    with pytest.raises(ControllerOwnershipError) as raised, lock.acquire("orders"):
        pytest.fail("unreachable")

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.calls == []
    assert connection.invalidations == 1


def test_postgres_advisory_lock_reports_ownership_without_unlocking_unowned_key() -> None:
    connection = _AdvisoryConnection(acquired=False)
    lock = PostgresAdvisoryLock(_Connectable(connection))

    with (
        pytest.raises(ControllerOwnershipError, match="another controller"),
        lock.acquire("orders"),
    ):
        pytest.fail("unreachable")

    assert len(connection.calls) == 1
    assert "pg_try_advisory_lock" in connection.calls[0][0]


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("failure", ["connect", "acquire", "release", "exit"])
def test_postgres_advisory_lock_redacts_driver_lifecycle_failures(
    shared: bool,
    failure: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    connection = _AdvisoryConnection(
        acquired=True,
        fail_on=(
            ("pg_advisory_unlock_shared" if shared else "pg_advisory_unlock")
            if failure == "release"
            else (
                ("pg_try_advisory_lock_shared" if shared else "pg_try_advisory_lock")
                if failure == "acquire"
                else None
            )
        ),
        exit_error=secret_error if failure == "exit" else None,
    )
    lock = PostgresAdvisoryLock(
        _Connectable(
            connection,
            connect_error=secret_error if failure == "connect" else None,
        )
    )
    acquire = lock.acquire_shared if shared else lock.acquire

    with pytest.raises(ControllerOwnershipError) as raised, acquire("orders"):
        pass

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidations == (1 if failure in {"acquire", "release"} else 0)
    assert connection.exit_saw_invalidated is (failure in {"acquire", "release"})


@pytest.mark.parametrize("shared", [False, True])
def test_postgres_advisory_unlock_failure_never_masks_body_error(shared: bool) -> None:
    unlock_name = "pg_advisory_unlock_shared" if shared else "pg_advisory_unlock"
    connection = _AdvisoryConnection(
        acquired=True,
        fail_on=unlock_name,
        invalidate_error=RuntimeError("discard failed"),
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))
    acquire = lock.acquire_shared if shared else lock.acquire

    with pytest.raises(RuntimeError, match="primary operation failed") as raised, acquire("orders"):
        raise RuntimeError("primary operation failed")

    assert str(raised.value) == "primary operation failed"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidations == 1
    assert connection.exit_saw_invalidated is True


@pytest.mark.parametrize("shared", [False, True])
def test_advisory_connection_exit_failure_preserves_detached_body_error(
    shared: bool,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    connection = _AdvisoryConnection(
        acquired=True,
        exit_error=secret_error,
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))
    acquire = lock.acquire_shared if shared else lock.acquire
    primary = RuntimeError("primary operation failed")

    with pytest.raises(RuntimeError, match="primary operation failed") as raised, acquire("orders"):
        raise primary

    assert raised.value is primary
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("phase", ["acquire", "release"])
def test_postgres_advisory_lock_discards_scalar_failure_sessions(
    shared: bool,
    phase: str,
) -> None:
    function = (
        ("pg_try_advisory_lock_shared" if shared else "pg_try_advisory_lock")
        if phase == "acquire"
        else ("pg_advisory_unlock_shared" if shared else "pg_advisory_unlock")
    )
    connection = _AdvisoryConnection(
        acquired=True,
        fail_scalar_on=function,
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))
    acquire = lock.acquire_shared if shared else lock.acquire

    with pytest.raises(ControllerOwnershipError) as raised, acquire("orders"):
        pass

    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidations == 1
    assert connection.exit_saw_invalidated is True


@pytest.mark.parametrize("shared", [False, True])
def test_postgres_advisory_lock_discards_false_unlock_sessions(shared: bool) -> None:
    connection = _AdvisoryConnection(
        acquired=True,
        unlock_succeeds=False,
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))
    acquire = lock.acquire_shared if shared else lock.acquire

    with pytest.raises(ControllerOwnershipError, match="release failed"), acquire("orders"):
        pass

    assert connection.invalidations == 1
    assert connection.exit_saw_invalidated is True


@pytest.mark.parametrize("shared", [False, True])
def test_false_advisory_unlock_never_masks_body_error(shared: bool) -> None:
    connection = _AdvisoryConnection(
        acquired=True,
        unlock_succeeds=False,
        invalidate_error=RuntimeError("discard failed"),
    )
    lock = PostgresAdvisoryLock(_Connectable(connection))
    acquire = lock.acquire_shared if shared else lock.acquire

    with pytest.raises(RuntimeError, match="primary operation failed") as raised, acquire("orders"):
        raise RuntimeError("primary operation failed")

    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidations == 1
    assert connection.exit_saw_invalidated is True


class _LedgerDBResult:
    def __init__(
        self,
        *,
        row: dict[str, object] | None = None,
        rows: tuple[dict[str, object], ...] = (),
        rowcount: int = 1,
        scalar: bool = True,
    ) -> None:
        self.row = row
        self.rows = rows
        self.rowcount = rowcount
        self.scalar = scalar

    def mappings(self) -> _LedgerDBResult:
        return self

    def one_or_none(self) -> dict[str, object] | None:
        return self.row

    def all(self) -> tuple[dict[str, object], ...]:
        return self.rows

    def scalar_one(self) -> bool:
        return self.scalar


class _LedgerTransaction:
    def __init__(
        self,
        *,
        commit_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
    ) -> None:
        self.commit_error = commit_error
        self.rollback_error = rollback_error

    def commit(self) -> None:
        if self.commit_error is not None:
            raise self.commit_error

    def rollback(self) -> None:
        if self.rollback_error is not None:
            raise self.rollback_error


class _LedgerDBConnection:
    def __init__(
        self,
        *,
        row: dict[str, object] | None = None,
        operation_row: dict[str, object] | None = None,
        begin_error: BaseException | None = None,
        fail_on: str | None = None,
        exit_error: BaseException | None = None,
        transaction: _LedgerTransaction | None = None,
        catalog_attested: bool = True,
    ) -> None:
        self.row = row
        self.operation_row = operation_row
        self.begin_error = begin_error
        self.fail_on = fail_on
        self.exit_error = exit_error
        self.transaction = transaction or _LedgerTransaction()
        self.catalog_attested = catalog_attested
        self.executions: list[tuple[str, dict[str, object]]] = []

    def __enter__(self) -> _LedgerDBConnection:
        return self

    def __exit__(self, *_args: object) -> None:
        if self.exit_error is not None:
            raise self.exit_error
        return None

    def begin(self) -> _LedgerTransaction:
        if self.begin_error is not None:
            raise self.begin_error
        return self.transaction

    def execute(
        self,
        statement: object,
        _parameters: dict[str, object] | None = None,
    ) -> _LedgerDBResult:
        sql = str(statement)
        parameters = dict(_parameters or {})
        self.executions.append((sql, parameters))
        head_query = sql.lstrip().startswith(
            "SELECT schema_version, generation, manifest_hash, backend_pipeline_id"
        )
        aliased_head_failure = (
            self.fail_on == "SELECT generation, manifest_hash, backend_pipeline_id" and head_query
        )
        if self.fail_on is not None and (self.fail_on in sql or aliased_head_failure):
            raise RuntimeError("driver leaked postgresql://user:secret@db/control")
        if "pg_try_advisory_lock" in sql or "pg_advisory_unlock" in sql:
            return _LedgerDBResult(scalar=True)
        if sql.lstrip().startswith("SELECT schema_version, schema_checksum, migration_in_progress"):
            return _LedgerDBResult(
                row={
                    "schema_version": CONTROL_SCHEMA_VERSION,
                    "schema_checksum": PostgresDeploymentLedger(object()).schema_checksum,
                    "migration_in_progress": False,
                }
            )
        if "AS catalog_attested" in sql:
            return _LedgerDBResult(scalar=self.catalog_attested)
        if head_query:
            if self.row is None:
                return _LedgerDBResult()
            return _LedgerDBResult(
                row={
                    "schema_version": CONTROL_SCHEMA_VERSION,
                    "admission_state": "serving",
                    "state_epoch": 1,
                    **self.row,
                }
            )
        if sql.lstrip().startswith("SELECT schema_version, pipeline_id, generation, manifest_hash"):
            return _LedgerDBResult()
        if "operation_id, operation_kind" in sql and "SELECT" in sql:
            if self.operation_row is not None:
                return _LedgerDBResult(row=self.operation_row)
            if self.row is None:
                return _LedgerDBResult(
                    row={
                        "schema_version": CONTROL_SCHEMA_VERSION,
                        "operation_id": "00000000-0000-0000-0000-000000000001",
                        "operation_kind": "apply",
                        "phase": "applying",
                        "checkpoint": "intent_recorded",
                        "owner_epoch": 1,
                        "state_epoch": 1,
                        "source_generation": None,
                        "source_manifest_hash": None,
                        "source_postgres_pipeline_ids": (),
                        "source_backend_pipeline_id": None,
                        "source_backend_pipeline_version": None,
                        "target_generation": 1,
                        "target_manifest_hash": "a" * 64,
                        "target_postgres_pipeline_ids": (),
                        "target_backend_pipeline_id": None,
                        "target_backend_pipeline_version": None,
                    }
                )
            return _LedgerDBResult()
        if "_revisions" in sql and "SELECT manifest_hash, postgres_pipeline_ids" in sql:
            if self.row is None:
                return _LedgerDBResult()
            return _LedgerDBResult(
                row={
                    "manifest_hash": self.row["manifest_hash"],
                    "postgres_pipeline_ids": (),
                    "backend_pipeline_id": self.row["backend_pipeline_id"],
                    "backend_pipeline_version": self.row["backend_pipeline_version"],
                }
            )
        return _LedgerDBResult()


class _TransactionalLedgerDBConnection(_LedgerDBConnection):
    def __init__(
        self,
        *,
        rollback_error: BaseException | None = None,
        **options: Any,
    ) -> None:
        super().__init__(**options)
        self.active = False
        self.rollback_error = rollback_error
        self.rollbacks = 0
        self.invalidations = 0

    def in_transaction(self) -> bool:
        return self.active

    def execute(
        self,
        statement: object,
        _parameters: dict[str, object] | None = None,
    ) -> _LedgerDBResult:
        result = super().execute(statement, _parameters)
        self.active = True
        return result

    def rollback(self) -> None:
        self.rollbacks += 1
        if self.rollback_error is not None:
            raise self.rollback_error
        self.active = False

    def invalidate(self) -> None:
        self.invalidations += 1
        self.active = False


def _release_operation_row() -> dict[str, object]:
    return {
        "schema_version": CONTROL_SCHEMA_VERSION,
        "operation_id": "00000000-0000-0000-0000-000000000001",
        "operation_kind": "decommission",
        "phase": "decommissioning",
        "checkpoint": "backend_verified",
        "owner_epoch": 1,
        "state_epoch": 1,
        "source_generation": 1,
        "source_manifest_hash": "a" * 64,
        "source_postgres_pipeline_ids": (),
        "source_backend_pipeline_id": _BACKEND_PIPELINE_ID,
        "source_backend_pipeline_version": 1,
        "target_generation": 1,
        "target_manifest_hash": "a" * 64,
        "target_postgres_pipeline_ids": (),
        "target_backend_pipeline_id": None,
        "target_backend_pipeline_version": None,
    }


def _first_apply_operation_row() -> dict[str, object]:
    return {
        "schema_version": CONTROL_SCHEMA_VERSION,
        "operation_id": "00000000-0000-0000-0000-000000000001",
        "operation_kind": "apply",
        "phase": "applying",
        "checkpoint": "intent_recorded",
        "owner_epoch": 3,
        "state_epoch": 5,
        "source_generation": None,
        "source_manifest_hash": None,
        "source_postgres_pipeline_ids": (),
        "source_backend_pipeline_id": None,
        "source_backend_pipeline_version": None,
        "target_generation": 1,
        "target_manifest_hash": "a" * 64,
        "target_postgres_pipeline_ids": (),
        "target_backend_pipeline_id": None,
        "target_backend_pipeline_version": None,
    }


class _LedgerDBConnectable:
    def __init__(
        self,
        connection: _LedgerDBConnection,
        *,
        connect_error: BaseException | None = None,
    ) -> None:
        self.connection = connection
        self.connect_error = connect_error

    def connect(self) -> _LedgerDBConnection:
        if self.connect_error is not None:
            raise self.connect_error
        return self.connection


@pytest.mark.parametrize("operation", ["begin", "admit", "release"])
def test_postgres_ledger_source_locks_precede_control_row_locks(operation: str) -> None:
    connection = _LedgerDBConnection(
        fail_on="SELECT schema_version, generation, manifest_hash, backend_pipeline_id"
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    with pytest.raises(DeploymentLedgerError):
        if operation == "begin":
            ledger.begin_transition(
                "orders",
                DeploymentPhase.APPLYING,
                1,
                "a" * 64,
                target_postgres_pipeline_ids=(9, 2),
                operation_kind=DeploymentOperationKind.APPLY,
            )
        elif operation == "admit":
            with ledger.admit(
                "orders",
                1,
                "a" * 64,
                postgres_pipeline_ids=(9, 2),
            ):
                pytest.fail("the injected control-row failure was not reached")
        else:
            with ledger.release(
                "orders",
                1,
                "a" * 64,
                postgres_pipeline_ids=(9, 2),
                operation_id="00000000-0000-0000-0000-000000000001",
                expected_owner_epoch=1,
                expected_state_epoch=1,
                result=DeletionResult(
                    pipeline_name="orders",
                    operation_id="00000000-0000-0000-0000-000000000001",
                    existed=False,
                    storage_cleared=False,
                ),
            ):
                pytest.fail("the injected control-row failure was not reached")

    source_locks = [
        (index, int(parameters["pipeline_id"]))
        for index, (sql, parameters) in enumerate(connection.executions)
        if "pg_catalog.pg_advisory_xact_lock" in sql
    ]
    first_control_row_lock = next(
        index
        for index, (sql, _parameters) in enumerate(connection.executions)
        if "FOR UPDATE" in sql
    )
    assert [pipeline_id for _, pipeline_id in source_locks] == [2, 9]
    assert max(index for index, _ in source_locks) < first_control_row_lock


@pytest.mark.parametrize(
    "failure",
    ["connect", "begin", "read", "ownership", "update", "commit"],
)
def test_postgres_ledger_admission_redacts_connection_lifecycle_failures(
    failure: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    fail_on = {
        "read": "SELECT generation, manifest_hash, backend_pipeline_id",
        "ownership": "pg_catalog.pg_advisory_xact_lock",
        "update": "INSERT INTO",
    }.get(failure)
    connection = _LedgerDBConnection(
        begin_error=secret_error if failure == "begin" else None,
        fail_on=fail_on,
        transaction=_LedgerTransaction(commit_error=secret_error if failure == "commit" else None),
    )
    ledger = PostgresDeploymentLedger(
        _LedgerDBConnectable(
            connection,
            connect_error=secret_error if failure == "connect" else None,
        )
    )

    with (
        pytest.raises(DeploymentLedgerError) as raised,
        ledger.admit(
            "orders",
            1,
            "a" * 64,
            postgres_pipeline_ids=(1,) if failure == "ownership" else (),
        ),
    ):
        pass

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_postgres_ledger_verify_on_connection_detaches_driver_failure() -> None:
    connection = _LedgerDBConnection(
        fail_on="SELECT generation, manifest_hash, backend_pipeline_id"
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    with pytest.raises(DeploymentLedgerError) as raised:
        ledger.verify_on_connection(
            connection,
            "orders",
            1,
            "a" * 64,
        )

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_postgres_ledger_bound_verify_returns_connection_transaction_neutral() -> None:
    connection = _TransactionalLedgerDBConnection(
        row={
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "decommissioned": False,
        }
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    identity = ledger.verify_on_connection(connection, "orders", 1, "a" * 64)

    assert identity == BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1)
    assert connection.active is False
    assert connection.rollbacks == 1
    assert connection.invalidations == 0


def test_postgres_ledger_bound_read_cleanup_failure_is_redacted_and_invalidated() -> None:
    connection = _TransactionalLedgerDBConnection(
        row={
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "decommissioned": False,
        },
        rollback_error=RuntimeError("driver leaked postgresql://user:secret@db/control"),
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    with pytest.raises(DeploymentLedgerError) as raised:
        ledger.verify_on_connection(connection, "orders", 1, "a" * 64)

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidations == 1


def test_borrowed_connection_cleanup_failure_never_masks_body_error() -> None:
    connection = _TransactionalLedgerDBConnection(
        rollback_error=RuntimeError("driver leaked postgresql://user:secret@db/control")
    )
    connection.active = True
    primary = RuntimeError("primary controller operation failed")

    with (
        pytest.raises(RuntimeError, match="primary controller operation failed") as raised,
        controller_module._BorrowedSyncConnectable(connection).connect(),
    ):
        raise primary

    assert raised.value is primary
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert "secret" not in str(raised.value)
    assert connection.invalidations == 1


def test_postgres_ledger_bound_transition_inspection_is_read_only_and_neutral() -> None:
    connection = _TransactionalLedgerDBConnection(operation_row=_first_apply_operation_row())
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    first = ledger.inspect_transition_on_connection(connection, "orders")
    second = ledger.inspect_transition_on_connection(connection, "orders")

    assert first == second
    assert first is not None
    assert first.operation_id == "00000000-0000-0000-0000-000000000001"
    assert first.owner_epoch == 3
    assert first.state_epoch == 5
    assert connection.active is False
    assert connection.rollbacks == 2


@pytest.mark.parametrize("failure", ["connect", "exit"])
def test_postgres_ledger_verify_detaches_connection_lifecycle_failure(
    failure: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    connection = _LedgerDBConnection(
        row={
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "decommissioned": False,
        },
        exit_error=secret_error if failure == "exit" else None,
    )
    ledger = PostgresDeploymentLedger(
        _LedgerDBConnectable(
            connection,
            connect_error=secret_error if failure == "connect" else None,
        )
    )

    with pytest.raises(DeploymentLedgerError) as raised:
        ledger.verify("orders", 1, "a" * 64)

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize("failure", ["connect", "query", "exit"])
def test_postgres_ledger_tombstone_probe_detaches_driver_failure(
    failure: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    connection = _LedgerDBConnection(
        row={
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "decommissioned": True,
        },
        fail_on=(
            "SELECT generation, manifest_hash, backend_pipeline_id" if failure == "query" else None
        ),
        exit_error=secret_error if failure == "exit" else None,
    )
    ledger = PostgresDeploymentLedger(
        _LedgerDBConnectable(
            connection,
            connect_error=secret_error if failure == "connect" else None,
        )
    )

    with pytest.raises(DeploymentLedgerError) as raised:
        ledger.is_decommissioned("orders", 1, "a" * 64)

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_same_session_prepared_read_preserves_detached_ledger_error() -> None:
    connectable = _LedgerDBConnectable(
        _LedgerDBConnection(fail_on="SELECT generation, manifest_hash, backend_pipeline_id")
    )
    manifest = _manifest()
    backend = _Backend(_Lock())
    backend.deployed_hashes[manifest.program.name] = manifest.program_identity
    controller = DeploymentController(
        backend,  # type: ignore[arg-type]
        PostgresAdvisoryLock(connectable),
        PostgresDeploymentLedger(connectable),
        expected_sdk_version="0.324.0",
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        source_schema_inspector=lambda observed: observed.program.source_schema_fingerprint,
    )

    with pytest.raises(DeploymentLedgerError) as raised:
        controller.execute_for_manifest(manifest, lambda: pytest.fail("unreachable"))

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize("failure", ["connect", "begin", "delete", "commit"])
def test_postgres_ledger_release_redacts_driver_lifecycle_failures(
    failure: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    transaction = _LedgerTransaction(commit_error=secret_error if failure == "commit" else None)
    connection = _LedgerDBConnection(
        row={
            "schema_version": CONTROL_SCHEMA_VERSION,
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "admission_state": "decommissioning",
            "state_epoch": 1,
            "decommissioned": False,
        },
        operation_row=_release_operation_row(),
        begin_error=secret_error if failure == "begin" else None,
        fail_on="DELETE FROM" if failure == "delete" else None,
        transaction=transaction,
    )
    ledger = PostgresDeploymentLedger(
        _LedgerDBConnectable(
            connection,
            connect_error=secret_error if failure == "connect" else None,
        )
    )

    with (
        pytest.raises(DeploymentLedgerError) as raised,
        ledger.release(
            "orders",
            1,
            "a" * 64,
            operation_id="00000000-0000-0000-0000-000000000001",
            expected_owner_epoch=1,
            expected_state_epoch=1,
            result=DeletionResult(
                pipeline_name="orders",
                operation_id="00000000-0000-0000-0000-000000000001",
                existed=False,
                storage_cleared=False,
            ),
        ),
    ):
        pass

    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_postgres_ledger_rollback_failure_never_masks_release_body_error() -> None:
    connection = _LedgerDBConnection(
        row={
            "schema_version": CONTROL_SCHEMA_VERSION,
            "generation": 1,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 1,
            "admission_state": "decommissioning",
            "state_epoch": 1,
            "decommissioned": False,
        },
        operation_row=_release_operation_row(),
        transaction=_LedgerTransaction(
            rollback_error=RuntimeError("driver leaked postgresql://user:secret@db/control")
        ),
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))

    with (
        pytest.raises(RuntimeError, match="primary cleanup failed") as raised,
        ledger.release(
            "orders",
            1,
            "a" * 64,
            operation_id="00000000-0000-0000-0000-000000000001",
            expected_owner_epoch=1,
            expected_state_epoch=1,
            result=DeletionResult(
                pipeline_name="orders",
                operation_id="00000000-0000-0000-0000-000000000001",
                existed=False,
                storage_cleared=False,
            ),
        ),
    ):
        raise RuntimeError("primary cleanup failed")

    assert str(raised.value) == "primary cleanup failed"


@pytest.mark.parametrize("operation", ["admit", "release"])
def test_ledger_connection_exit_failure_preserves_detached_body_error(
    operation: str,
) -> None:
    secret_error = RuntimeError("driver leaked postgresql://user:secret@db/control")
    connection = _LedgerDBConnection(
        row=(
            {
                "schema_version": CONTROL_SCHEMA_VERSION,
                "generation": 1,
                "manifest_hash": "a" * 64,
                "backend_pipeline_id": _BACKEND_PIPELINE_ID,
                "backend_pipeline_version": 1,
                "admission_state": "decommissioning",
                "state_epoch": 1,
                "decommissioned": False,
            }
            if operation == "release"
            else None
        ),
        exit_error=secret_error,
        operation_row=_release_operation_row() if operation == "release" else None,
    )
    ledger = PostgresDeploymentLedger(_LedgerDBConnectable(connection))
    manager = (
        ledger.admit("orders", 1, "a" * 64)
        if operation == "admit"
        else ledger.release(
            "orders",
            1,
            "a" * 64,
            operation_id="00000000-0000-0000-0000-000000000001",
            expected_owner_epoch=1,
            expected_state_epoch=1,
            result=DeletionResult(
                pipeline_name="orders",
                operation_id="00000000-0000-0000-0000-000000000001",
                existed=False,
                storage_cleared=False,
            ),
        )
    )
    primary = RuntimeError("primary operation failed")

    with pytest.raises(RuntimeError, match="primary operation failed") as raised, manager:
        raise primary

    assert raised.value is primary
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert "secret" not in str(raised.value)
    assert "postgresql://" not in str(raised.value)
