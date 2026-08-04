from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

import pgviewkit.controller as controller_module
import pgviewkit.pipeline as pipeline_module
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
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
)
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendUnavailableError,
    PipelineNotFoundError,
)
from pgviewkit.fastapi import create_router
from pgviewkit.inspection import (
    DeploymentDisposition,
    DeploymentInspection,
    DeploymentInspector,
    DeploymentLedgerObservation,
    DeploymentLedgerRecord,
    InspectionReason,
    LedgerObservationState,
    PostgresCDCOwnershipRecord,
    PostgresDeploymentLedgerReader,
)
from pgviewkit.models import (
    DeploymentResult,
    LifecycleAction,
    LifecycleResult,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    ProgramState,
    QueryResult,
)
from pgviewkit.observer import OperationAction, OperationEvent, OperationOutcome
from pgviewkit.pipeline import (
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    PipelinePreparationError,
    PreparationBlocker,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    postgres_cdc_pipeline_id,
    validate_logical_replication,
)
from pgviewkit.schema import (
    FelderaField,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
    ViewKey,
)
from pgviewkit.sqlalchemy import SQLAlchemyTableRegistration, register_table

_SECRET = "never-serialize-this-password"
_TLS_SECRET = "-----BEGIN CERTIFICATE-----\nnever-serialize-this-pem\n-----END CERTIFICATE-----"
_CURSOR_SIGNING_KEY = b"pgviewkit-test-cursor-signing-key-v1"
_DEPLOYMENT_IDENTITY_KEY = b"pgviewkit-test-deployment-identity-key-v1"
_BACKEND_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
_CONFIG = PostgresCDCConfig(
    uri=f"postgresql://cdc:{_SECRET}@postgres.internal/chinook",
    publication="orders_publication",
    source_table="public.orders",
    ssl_ca_pem=_TLS_SECRET,
)
_IDENTITY = RuntimeIdentity(
    version="0.324.0",
    revision="test-revision",
    build_id="test-build",
    platform="linux/arm64",
    image_digest=f"sha256:{'a' * 64}",
)

pytestmark = pytest.mark.usefixtures("synthetic_qualified_runtime_registry")
_ORDER_TOTALS_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="id",
            data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
        ),
        FelderaField(
            name="amount",
            data_type=FelderaType.scalar(FelderaSqlType.INTEGER, nullable=False),
        ),
    )
)
_ID_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="id",
            data_type=FelderaType.scalar(FelderaSqlType.INTEGER, nullable=False),
        ),
    )
)


def _healthy_preflight_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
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
    row.update(overrides)
    if "source_table_oid" in overrides and "truncate_guard_trigger_relid" not in overrides:
        row["truncate_guard_trigger_relid"] = overrides["source_table_oid"]
    if (
        "truncate_guard_function_oid" in overrides
        and "truncate_guard_trigger_function_oid" not in overrides
    ):
        row["truncate_guard_trigger_function_oid"] = overrides["truncate_guard_function_oid"]
    return row


@dataclass
class _PreflightConnection:
    row: dict[str, object] = field(default_factory=_healthy_preflight_row)
    statements: list[str] = field(default_factory=list)
    error: BaseException | None = None

    def exec_driver_sql(self, sql: str) -> dict[str, object]:
        normalized = sql.lstrip().upper()
        assert normalized.startswith(("SELECT", "WITH")), "preflight must be read-only"
        self.statements.append(sql)
        if self.error is not None:
            raise self.error
        return self.row


@dataclass
class _Resolver:
    connection: _PreflightConnection = field(default_factory=_PreflightConnection)
    configs: list[PostgresCDCConfig] = field(default_factory=list)
    error: BaseException | None = None

    def __call__(self, config: PostgresCDCConfig) -> _PreflightConnection:
        self.configs.append(config)
        if self.error is not None:
            raise self.error
        return self.connection


def _capability(
    state: NativePostgresCdcCapability = NativePostgresCdcCapability.VERIFIED,
    *,
    identity: RuntimeIdentity = _IDENTITY,
) -> RuntimeCapabilityReport:
    return RuntimeCapabilityReport(
        identity=identity,
        native_postgres_cdc=state,
        reason=f"test capability is {state.value}",
    )


@dataclass
class _Lock:
    acquisitions: list[str] = field(default_factory=list)
    shared_acquisitions: list[str] = field(default_factory=list)
    active: bool = False

    @contextmanager
    def acquire(self, pipeline_name: str) -> Iterator[None]:
        self.acquisitions.append(pipeline_name)
        assert not self.active
        self.active = True
        try:
            yield
        finally:
            self.active = False

    @contextmanager
    def acquire_shared(self, pipeline_name: str) -> Iterator[None]:
        self.shared_acquisitions.append(pipeline_name)
        assert not self.active
        self.active = True
        try:
            yield
        finally:
            self.active = False


@dataclass
class _WriteLedger:
    lock: _Lock
    records: dict[str, tuple[int, str, tuple[int, ...]]] = field(default_factory=dict)
    backend_identities: dict[str, BackendPipelineIdentity] = field(default_factory=dict)
    admissions: list[tuple[str, int, str]] = field(default_factory=list)
    verifications: list[tuple[str, int, str]] = field(default_factory=list)
    transitions: dict[str, DeploymentTransition] = field(default_factory=dict)

    def inspect_transition(self, pipeline_name: str) -> DeploymentTransition | None:
        assert self.lock.active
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
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentTransition:
        assert self.lock.active
        operation_id = resume_operation_id or str(uuid4())
        prior = self.transitions.get(pipeline_name)
        owner_epoch = 1 if prior is None else (prior.owner_epoch or 0) + 1
        if expected_owner_epoch is not None:
            assert prior is not None
            assert prior.operation_id == operation_id
            assert prior.owner_epoch == expected_owner_epoch
            assert prior.state_epoch == expected_state_epoch
        transition = DeploymentTransition(
            operation_kind=operation_kind,
            phase=phase,
            checkpoint=DeploymentCheckpoint.INTENT_RECORDED,
            operation_id=operation_id,
            owner_epoch=owner_epoch,
            state_epoch=1 if prior is None else (prior.state_epoch or 0) + 1,
            source_generation=source_generation,
            source_manifest_hash=source_manifest_hash,
            source_postgres_pipeline_ids=tuple(sorted(source_postgres_pipeline_ids)),
            target_generation=target_generation,
            target_manifest_hash=target_manifest_hash,
            target_postgres_pipeline_ids=tuple(sorted(target_postgres_pipeline_ids)),
            source_backend_identity=self.backend_identities.get(pipeline_name),
        )
        self.transitions[pipeline_name] = transition
        return transition

    def advance_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        phase: DeploymentPhase | None = None,
    ) -> DeploymentTransition:
        assert self.lock.active
        prior = self.transitions[pipeline_name]
        assert prior.operation_id == operation_id
        assert prior.owner_epoch == expected_owner_epoch
        assert prior.state_epoch == expected_state_epoch
        transition = DeploymentTransition(
            operation_kind=prior.operation_kind,
            phase=prior.phase if phase is None else phase,
            checkpoint=checkpoint,
            operation_id=prior.operation_id,
            owner_epoch=prior.owner_epoch,
            state_epoch=(prior.state_epoch or 0) + 1,
            source_generation=prior.source_generation,
            source_manifest_hash=prior.source_manifest_hash,
            source_postgres_pipeline_ids=prior.source_postgres_pipeline_ids,
            target_generation=prior.target_generation,
            target_manifest_hash=prior.target_manifest_hash,
            target_postgres_pipeline_ids=prior.target_postgres_pipeline_ids,
            source_backend_identity=prior.source_backend_identity,
            target_backend_identity=prior.target_backend_identity,
        )
        self.transitions[pipeline_name] = transition
        return transition

    def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> None:
        assert self.lock.active
        prior = self.transitions[pipeline_name]
        assert prior.operation_id == operation_id
        assert prior.owner_epoch == expected_owner_epoch
        assert prior.state_epoch == expected_state_epoch

    @contextmanager
    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> Iterator[DeploymentAdmission]:
        assert self.lock.active
        self.admissions.append((pipeline_name, generation, manifest_hash))
        previous = self.records.get(pipeline_name)
        admission = DeploymentAdmission(
            apply_required=previous is None or previous[0] != generation,
            current_generation=None if previous is None else previous[0],
            current_manifest_hash=None if previous is None else previous[1],
            current_postgres_pipeline_ids=() if previous is None else previous[2],
            current_backend_identity=self.backend_identities.get(pipeline_name),
            operation_id=self.transitions[pipeline_name].operation_id,
            operation_kind=self.transitions[pipeline_name].operation_kind,
            owner_epoch=self.transitions[pipeline_name].owner_epoch,
            state_epoch=self.transitions[pipeline_name].state_epoch,
        )
        yield admission
        if admission.apply_required:
            assert admission.target_backend_identity is not None
            self.records[pipeline_name] = (
                generation,
                manifest_hash,
                tuple(sorted(postgres_pipeline_ids)),
            )
            self.backend_identities[pipeline_name] = admission.target_backend_identity

    def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        assert self.lock.active
        self.verifications.append((pipeline_name, generation, manifest_hash))
        expected = (
            generation,
            manifest_hash,
            tuple(sorted(postgres_pipeline_ids)),
        )
        if self.records.get(pipeline_name) != expected:
            raise ControllerDriftError("deployment ledger does not admit the exact manifest")
        return self.backend_identities[pipeline_name]


@dataclass
class _ReadableLedger:
    observation: DeploymentLedgerObservation
    reads: list[str] = field(default_factory=list)
    error: BaseException | None = None

    def read(self, pipeline_name: str) -> DeploymentLedgerObservation:
        self.reads.append(pipeline_name)
        if self.error is not None:
            raise self.error
        return self.observation


def _not_found() -> PipelineNotFoundError:
    return PipelineNotFoundError(
        "pipeline not found",
        operation="status",
        pipeline_name="orders_pipeline",
    )


@dataclass
class _Backend:
    capability_report: RuntimeCapabilityReport = field(default_factory=_capability)
    sdk_version: str = "0.324.0"
    status_result: PipelineStatus = field(
        default_factory=lambda: PipelineStatus(
            pipeline_name="orders_pipeline",
            state=PipelineState.RUNNING,
            program_state=ProgramState.SUCCESS,
        )
    )
    deployed_hash: str | None = None
    content_matches: bool = True
    capability_error: BaseException | None = None
    status_error: BaseException | None = None
    hash_error: BaseException | None = None
    backend_pipeline_id: str = _BACKEND_PIPELINE_ID
    backend_pipeline_version: int = 1
    lock: _Lock | None = None
    reads: list[str] = field(default_factory=list)
    mutations: list[str] = field(default_factory=list)

    def capabilities(self) -> RuntimeCapabilityReport:
        self.reads.append("capabilities")
        if self.capability_error is not None:
            raise self.capability_error
        return self.capability_report

    def runtime_identity(self) -> RuntimeIdentity:
        self.reads.append("runtime_identity")
        return self.capability_report.identity

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.reads.append(f"status:{pipeline_name}")
        if self.status_error is not None:
            raise self.status_error
        return self.status_result

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        self.reads.append(f"hash:{pipeline_name}")
        if self.hash_error is not None:
            raise self.hash_error
        return self.deployed_hash

    def deployed_program_matches(self, pipeline_name: str, program: Any) -> bool:
        self.reads.append(f"content:{pipeline_name}")
        return self.content_matches and program.name == pipeline_name

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        self.reads.append(f"observation:{pipeline_name}")
        if (
            not self.content_matches
            or program.name != pipeline_name
            or deployment_identity != self.deployed_hash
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
        self.reads.append(f"identity:{pipeline_name}")
        if self.status_result.state is PipelineState.NOT_FOUND or self.status_error is not None:
            return None
        return BackendPipelineIdentity(
            self.backend_pipeline_id,
            self.backend_pipeline_version,
        )

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
        self.reads.append(f"query:{pipeline_name}")
        return QueryResult(
            pipeline_name=pipeline_name,
            sql=sql,
            rows=({"id": 1, "amount": 42},),
            observed_state=self.status_result.state,
        )

    def deploy(
        self,
        program: Any,
        *,
        deployment_identity: str,
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        if self.lock is not None:
            assert self.lock.active
        assert wait is True
        self.mutations.append(f"deploy:{program.name}")
        if self.deployed_hash is not None:
            self.backend_pipeline_version += 1
        else:
            self.backend_pipeline_version = 1
        self.deployed_hash = deployment_identity
        self.status_error = None
        self.status_result = PipelineStatus(
            pipeline_name=program.name,
            state=PipelineState.STOPPED,
            program_state=ProgramState.SUCCESS,
        )
        return DeploymentResult(
            pipeline_name=program.name,
            deployment_identity=deployment_identity,
            backend_pipeline_id=self.backend_pipeline_id,
            backend_pipeline_version=self.backend_pipeline_version,
            replaced=replace,
            status=self.status_result,
        )

    def start(
        self,
        pipeline_name: str,
        *,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        assert wait is True
        assert timeout_s == 17
        previous = self.status_result.state
        state = PipelineState.PAUSED if paused else PipelineState.RUNNING
        self.mutations.append(f"start:{pipeline_name}:{paused}")
        self.status_result = self.status_result.model_copy(update={"state": state})
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=LifecycleAction.START_PAUSED if paused else LifecycleAction.START,
            state=state,
            previous_state=previous,
            changed=state is not previous,
        )

    def pause(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        assert wait is True
        assert timeout_s == 17
        previous = self.status_result.state
        self.mutations.append(f"pause:{pipeline_name}")
        self.status_result = self.status_result.model_copy(update={"state": PipelineState.PAUSED})
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=LifecycleAction.PAUSE,
            state=PipelineState.PAUSED,
            previous_state=previous,
            changed=previous is not PipelineState.PAUSED,
        )

    def resume(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        assert wait is True
        assert timeout_s == 17
        previous = self.status_result.state
        self.mutations.append(f"resume:{pipeline_name}")
        self.status_result = self.status_result.model_copy(update={"state": PipelineState.RUNNING})
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=LifecycleAction.RESUME,
            state=PipelineState.RUNNING,
            previous_state=previous,
            changed=previous is not PipelineState.RUNNING,
        )

    def shutdown(
        self,
        pipeline_name: str,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        assert force is True
        assert wait is True
        assert timeout_s == 17
        previous = self.status_result.state
        self.mutations.append(f"shutdown:{pipeline_name}:{force}")
        self.status_result = self.status_result.model_copy(update={"state": PipelineState.STOPPED})
        return LifecycleResult(
            pipeline_name=pipeline_name,
            action=LifecycleAction.STOP,
            state=PipelineState.STOPPED,
            previous_state=previous,
            changed=previous is not PipelineState.STOPPED,
        )


@dataclass
class _ReflectionSpy:
    registration: SQLAlchemyTableRegistration
    calls: list[tuple[Any, str, str | None, str | None, bool]] = field(default_factory=list)
    error: BaseException | None = None

    def __call__(
        self,
        bind: Any,
        table_name: str,
        *,
        schema: str | None = None,
        feldera_name: str | None = None,
        require_primary_key: bool = False,
    ) -> SQLAlchemyTableRegistration:
        self.calls.append((bind, table_name, schema, feldera_name, require_primary_key))
        if self.error is not None:
            raise self.error
        return self.registration


def _registration(*, drifted: bool = False) -> SQLAlchemyTableRegistration:
    metadata = sa.MetaData()
    columns = [
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("amount", sa.Integer(), nullable=False),
    ]
    if drifted:
        columns.append(sa.Column("currency", sa.String(3), nullable=True))
    table = sa.Table("orders", metadata, *columns, schema="public")
    return register_table(
        table,
        feldera_name="orders_input",
        require_primary_key=True,
    )


def _pipeline(
    *,
    declared_table_or_model: Any | None = None,
) -> NativePostgresPipeline:
    binding = (
        NativePostgresSourceBinding.reflected(
            _CONFIG,
            source_name="orders_input",
            connector_name="orders_cdc",
        )
        if declared_table_or_model is None
        else NativePostgresSourceBinding.from_table(
            declared_table_or_model,
            _CONFIG,
            source_name="orders_input",
            connector_name="orders_cdc",
        )
    )
    return NativePostgresPipeline(
        name="orders_pipeline",
        sources=(binding,),
        views=(
            MaterializedView(
                name="order_totals",
                query="SELECT id, amount FROM orders_input",
                key=ViewKey(("id",)),
                output_schema=_ORDER_TOTALS_OUTPUT_SCHEMA,
            ),
        ),
        description="Native PostgreSQL order totals",
    )


def _source_from_registration(registration: SQLAlchemyTableRegistration) -> Any:
    return registration.to_source_table(connector=_CONFIG.to_connector_config(name="orders_cdc"))


def _manifest(
    *,
    generation: int = 2,
    identity: RuntimeIdentity = _IDENTITY,
    preflight_row: dict[str, object] | None = None,
) -> DeploymentManifest:
    source = _source_from_registration(_registration())
    program = compile_pipeline(
        PipelineSpec(
            name="orders_pipeline",
            sources=(source,),
            views=(
                MaterializedView(
                    name="order_totals",
                    query="SELECT id, amount FROM orders_input",
                    key=ViewKey(("id",)),
                    output_schema=_ORDER_TOTALS_OUTPUT_SCHEMA,
                ),
            ),
            description="Native PostgreSQL order totals",
        )
    )
    report = validate_logical_replication(
        _PreflightConnection(preflight_row or _healthy_preflight_row()),
        _CONFIG,
        raise_on_error=True,
    )
    evidence = PostgresPreflightEvidence.from_report(
        source_name="orders_input",
        connector_name="orders_cdc",
        config=_CONFIG,
        report=report,
    )
    return DeploymentManifest.create(
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        generation=generation,
        program=program,
        runtime_identity=identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_preflight_evidence=(evidence,),
    )


def _non_native_manifest(*, identity: RuntimeIdentity = _IDENTITY) -> DeploymentManifest:
    program = compile_pipeline(
        PipelineSpec(
            name="ordinary_pipeline",
            views=(
                MaterializedView(
                    name="constant_view",
                    query="SELECT 1 AS id",
                    key=ViewKey(("id",)),
                    output_schema=_ID_OUTPUT_SCHEMA,
                ),
            ),
        )
    )
    return DeploymentManifest.create(
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        generation=1,
        program=program,
        runtime_identity=identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
    )


def _record(
    manifest: DeploymentManifest,
    *,
    generation: int | None = None,
    manifest_hash: str | None = None,
) -> DeploymentLedgerRecord:
    return DeploymentLedgerRecord(
        generation=manifest.generation if generation is None else generation,
        manifest_hash=manifest.manifest_hash if manifest_hash is None else manifest_hash,
        backend_pipeline_id=_BACKEND_PIPELINE_ID,
        backend_pipeline_version=1,
        applied_at=datetime(2026, 7, 25, tzinfo=UTC),
    )


def _ledger_absent() -> DeploymentLedgerObservation:
    return DeploymentLedgerObservation(state=LedgerObservationState.ABSENT)


def _ledger_present(
    record: DeploymentLedgerRecord,
    *,
    pipeline_ids: tuple[int, ...] | None = None,
) -> DeploymentLedgerObservation:
    if pipeline_ids is None:
        pipeline_ids = (postgres_cdc_pipeline_id(_CONFIG),)
    return DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=record,
        postgres_ownership=tuple(
            PostgresCDCOwnershipRecord(
                pipeline_id=pipeline_id,
                generation=record.generation,
                manifest_hash=record.manifest_hash,
            )
            for pipeline_id in sorted(pipeline_ids)
        ),
    )


def _inspect(
    manifest: DeploymentManifest,
    *,
    backend: _Backend,
    ledger: _ReadableLedger,
    source_schema_inspector: Callable[[DeploymentManifest], str] | None = None,
    resolver: _Resolver | None = None,
) -> DeploymentInspection:
    inspector = DeploymentInspector(
        backend,  # type: ignore[arg-type]
        ledger,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        source_schema_inspector=source_schema_inspector
        or (lambda desired: desired.program.source_schema_fingerprint),
        postgres_preflight_connection_resolver=resolver or _Resolver(),
    )
    return inspector.inspect(manifest)


def test_inspector_rejects_a_manifest_authenticated_by_another_key() -> None:
    manifest = DeploymentManifest.create(
        deployment_identity_key=b"pgviewkit-rotated-deployment-identity-key",
        generation=2,
        program=_manifest().program,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_preflight_evidence=_manifest().postgres_preflight_evidence,
    )

    with pytest.raises(ValueError, match="do not authenticate"):
        _inspect(
            manifest,
            backend=_Backend(),
            ledger=_ReadableLedger(_ledger_absent()),
        )


def test_inspection_of_non_native_manifest_checks_identity_without_cdc_qualification() -> None:
    unqualified_identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})
    manifest = _non_native_manifest(identity=unqualified_identity)
    backend = _Backend(
        capability_report=_capability(identity=unqualified_identity),
        deployed_hash=manifest.program_identity,
        status_error=_not_found(),
    )

    inspected = _inspect(
        manifest,
        backend=backend,
        ledger=_ReadableLedger(_ledger_absent()),
    )

    assert inspected.disposition is DeploymentDisposition.APPLY
    assert inspected.capability is None
    assert inspected.qualification_reason is None
    assert InspectionReason.RUNTIME_UNQUALIFIED not in inspected.reason_codes
    assert InspectionReason.RUNTIME_CAPABILITY_UNKNOWN not in inspected.reason_codes
    assert backend.reads[0] == "runtime_identity"
    assert "capabilities" not in backend.reads


def test_plan_and_inspection_treat_omitted_expected_image_digest_as_wildcard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        pipeline_module,
        "reflect_table",
        _ReflectionSpy(_registration()),
    )
    expected_identity = _IDENTITY.model_copy(update={"image_digest": None})
    backend = _Backend()

    plan = _pipeline().plan(
        backend,  # type: ignore[arg-type]
        generation=2,
        runtime_identity=expected_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=_Resolver(),
    )
    assert plan.report.ready is True
    assert PreparationBlocker.RUNTIME_IDENTITY_MISMATCH not in plan.report.blockers

    manifest = _manifest(identity=expected_identity)
    backend.deployed_hash = manifest.program_identity
    inspected = _inspect(
        manifest,
        backend=backend,
        ledger=_ReadableLedger(_ledger_present(_record(manifest))),
    )
    assert inspected.disposition is DeploymentDisposition.NOOP
    assert InspectionReason.RUNTIME_IDENTITY_MISMATCH not in inspected.reason_codes


def test_plan_rejects_verified_but_unqualified_runtime_without_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unqualified_identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})
    monkeypatch.setattr(
        pipeline_module,
        "reflect_table",
        _ReflectionSpy(_registration()),
    )
    backend = _Backend(capability_report=_capability(identity=unqualified_identity))

    plan = _pipeline().plan(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=unqualified_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
    )

    assert plan.report.ready is False
    assert plan.report.blockers == (PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED,)
    assert plan.report.capability is NativePostgresCdcCapability.VERIFIED
    assert plan.report.qualification_reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME
    assert backend.mutations == []


def test_plan_is_mutation_free_deterministic_and_equivalent_to_primitives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registration = _registration()
    reflection = _ReflectionSpy(registration)
    monkeypatch.setattr(pipeline_module, "reflect_table", reflection)
    backend = _Backend()
    resolver = _Resolver()
    facade = _pipeline()

    first = facade.plan(
        backend,  # type: ignore[arg-type]
        generation=7,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
    )
    second = facade.plan(
        backend,  # type: ignore[arg-type]
        generation=7,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
    )

    expected_source = _source_from_registration(registration)
    expected = compile_pipeline(
        PipelineSpec(
            name="orders_pipeline",
            sources=(expected_source,),
            views=facade.views,
            description=facade.description,
            compilation_profile=facade.compilation_profile,
        )
    )
    assert first.report == second.report
    assert first.report.ready is True
    assert first.report.mutation_free is True
    assert not hasattr(first.report, "program_hash")
    assert not hasattr(first.report, "spec_hash")
    assert first.report.source_schema_fingerprint == expected.source_schema_fingerprint
    assert first.report.resnapshot_required is True
    assert first.report.resnapshot_acknowledged is True
    public_report = first.report.model_dump(mode="json")
    assert "program_hash" not in public_report
    assert "spec_hash" not in public_report
    assert "source_schema_fingerprint" not in public_report
    assert backend.mutations == []
    assert backend.reads == ["capabilities", "capabilities"]
    assert all(
        sql.lstrip().upper().startswith(("SELECT", "WITH"))
        for sql in resolver.connection.statements
    )
    assert reflection.calls == [
        (resolver.connection, "orders", "public", "orders_input", True),
        (resolver.connection, "orders", "public", "orders_input", True),
    ]
    assert resolver.configs == [_CONFIG, _CONFIG]


def test_upgrade_plan_fails_closed_without_resnapshot_acknowledgement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))

    plan = _pipeline().plan(
        _Backend(),  # type: ignore[arg-type]
        generation=2,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
    )

    assert plan.report.resnapshot_required is True
    assert plan.report.resnapshot_acknowledged is False
    assert plan.report.ready is False
    assert plan.report.blockers == (PreparationBlocker.RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED,)
    with pytest.raises(PipelinePreparationError) as raised:
        plan._manifest(
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        )
    assert raised.value.blockers == (PreparationBlocker.RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED,)


def test_plan_and_prepared_reports_and_reprs_never_serialize_connector_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registration = _registration()
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(registration))
    backend = _Backend(status_error=_not_found())
    resolver = _Resolver()
    facade = _pipeline()
    plan = facade.plan(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
    )
    lock = _Lock()
    backend.lock = lock
    prepared = facade.prepare(
        backend,  # type: ignore[arg-type]
        lock,
        _WriteLedger(lock),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )

    public_text = "\n".join(
        (
            plan.report.model_dump_json(),
            repr(plan),
            prepared.report.model_dump_json(),
            repr(prepared),
        )
    )
    assert _SECRET not in public_text
    assert _TLS_SECRET not in public_text
    assert _CONFIG.uri not in public_text
    assert "postgres.internal" not in public_text
    assert "orders_publication" in public_text
    assert prepared.report == plan.report
    assert backend.mutations == []
    assert lock.acquisitions == []


def test_prepare_wires_the_exact_primitive_manifest_without_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registration = _registration()
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(registration))
    backend = _Backend()
    lock = _Lock()
    backend.lock = lock
    ledger = _WriteLedger(lock)
    readable = _ReadableLedger(_ledger_absent())
    resolver = _Resolver()
    facade = _pipeline()

    prepared = facade.prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=3,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
        readable_ledger=readable,
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )
    expected = _manifest(generation=3)

    assert prepared._manifest == expected
    assert not hasattr(prepared.report, "program_hash")
    assert prepared.service is not None
    assert not hasattr(prepared, "controller")
    assert prepared.service._deployment_executor is None
    assert prepared.service._async_deployment_executor is None
    assert prepared.service._deployment_verifier is not None
    assert lock.acquisitions == []
    assert ledger.admissions == []
    assert readable.reads == []
    assert backend.mutations == []


def test_prepare_default_reader_uses_the_ledgers_custom_ownership_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    backend = _Backend()
    lock = _Lock()
    backend.lock = lock
    ledger = PostgresDeploymentLedger(
        object(),
        schema="custom_control",
        table="custom_deployments",
        ownership_table="custom_ownership",
    )

    prepared = _pipeline().prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )

    reader = prepared._inspector._ledger
    assert isinstance(reader, PostgresDeploymentLedgerReader)
    assert reader.schema == "custom_control"
    assert reader.table == "custom_deployments"
    assert reader.ownership_table == "custom_ownership"
    assert backend.mutations == []
    assert lock.acquisitions == []


@pytest.mark.parametrize(
    ("cursor_key", "deployment_key", "message"),
    [
        (b"too-short", _DEPLOYMENT_IDENTITY_KEY, "cursor_signing_key"),
        (_CURSOR_SIGNING_KEY, b"too-short", "deployment_identity_key"),
        (_CURSOR_SIGNING_KEY, _CURSOR_SIGNING_KEY, "must be distinct"),
    ],
)
def test_prepare_validates_distinct_application_owned_keys_before_external_reads(
    monkeypatch: pytest.MonkeyPatch,
    cursor_key: bytes,
    deployment_key: bytes,
    message: str,
) -> None:
    reflection = _ReflectionSpy(_registration())
    monkeypatch.setattr(pipeline_module, "reflect_table", reflection)
    lock = _Lock()
    backend = _Backend()

    with pytest.raises(ValueError, match=message):
        _pipeline().prepare(
            backend,  # type: ignore[arg-type]
            lock,
            _WriteLedger(lock),
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=_Resolver(),
            readable_ledger=_ReadableLedger(_ledger_absent()),
            cursor_signing_key=cursor_key,
            deployment_identity_key=deployment_key,
        )
    assert reflection.calls == []
    assert backend.reads == []
    assert backend.mutations == []
    assert lock.acquisitions == []


def test_upgrade_transition_resets_through_target_and_binds_opaque_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    monkeypatch.setattr(
        controller_module,
        "postgres_cdc_state_is_reset",
        lambda _connectable, _configs: True,
    )
    backend = _Backend(status_error=_not_found())
    lock = _Lock()
    ledger = _WriteLedger(lock)
    resolver = _Resolver()
    readable = _ReadableLedger(_ledger_absent())
    facade = _pipeline()
    old = facade.prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=readable,
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )
    old.apply()
    target = facade.prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=2,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
        readable_ledger=readable,
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )

    token = target.reset_for_resnapshot(
        prior=old,
        destructive_acknowledged=True,
    )
    assert "manifest_hash" not in repr(token)
    assert target.apply(resnapshot_token=token).generation == 2
    assert (
        target.start(
            resnapshot_acknowledged=True,
            resnapshot_token=token,
            timeout_s=17,
        ).state
        is PipelineState.RUNNING
    )
    assert ledger.records["orders_pipeline"][0] == 2


def test_prepared_fastapi_fails_closed_on_backend_drift_and_missing_deployment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    monkeypatch.setattr(
        controller_module,
        "postgres_cdc_state_is_reset",
        lambda _connectable, _configs: True,
    )
    backend = _Backend(status_error=_not_found())
    lock = _Lock()
    prepared = _pipeline().prepare(
        backend,  # type: ignore[arg-type]
        lock,
        _WriteLedger(lock),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )
    prepared.apply()
    app = FastAPI()
    app.include_router(create_router(prepared.service, allow_unauthenticated=True))
    client = TestClient(app)

    backend.deployed_hash = "f" * 64
    drifted = client.get("/pgviewkit/views/order_totals")
    assert drifted.status_code == 503
    assert drifted.json()["detail"]["code"] == "PGVK_DEPLOYMENT_UNAVAILABLE"
    assert not any(item.startswith("query:") for item in backend.reads)

    backend.deployed_hash = None
    backend.status_error = _not_found()
    missing = client.get("/pgviewkit/health")
    assert missing.status_code == 503
    assert missing.json()["detail"]["code"] == "PGVK_DEPLOYMENT_UNAVAILABLE"
    assert _SECRET not in drifted.text + missing.text


def test_plan_aggregates_all_fail_closed_blockers_and_prepare_rejects_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reflected = _registration()
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(reflected))
    metadata = sa.MetaData()
    declared = sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("amount", sa.String(32), nullable=False),
        schema="public",
    )
    different_identity = _IDENTITY.model_copy(update={"revision": "other-revision"})
    backend = _Backend(
        capability_report=_capability(
            NativePostgresCdcCapability.UNSUPPORTED,
            identity=different_identity,
        ),
        sdk_version="0.999.0",
    )
    resolver = _Resolver(_PreflightConnection(_healthy_preflight_row(has_replication=False)))
    facade = _pipeline(declared_table_or_model=declared)

    plan = facade.plan(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=False,
        postgres_connection_resolver=resolver,
    )

    assert plan.report.ready is False
    assert plan.report.blockers == (
        PreparationBlocker.ALPHA_NOT_ACCEPTED,
        PreparationBlocker.DECLARED_SCHEMA_MISMATCH,
        PreparationBlocker.PREFLIGHT_FAILED,
        PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED,
        PreparationBlocker.RUNTIME_IDENTITY_MISMATCH,
        PreparationBlocker.SDK_VERSION_MISMATCH,
    )
    with pytest.raises(PipelinePreparationError) as error:
        plan._manifest(
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        )
    assert _SECRET not in str(error.value)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            BackendAuthenticationError("denied", operation="capabilities"),
            PreparationBlocker.RUNTIME_AUTH_FAILED,
        ),
        (
            BackendUnavailableError("offline", operation="capabilities"),
            PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED,
        ),
    ],
)
def test_plan_distinguishes_authentication_from_unknown_capability(
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    expected: PreparationBlocker,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    backend = _Backend(capability_error=error)
    plan = _pipeline().plan(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
    )

    assert plan.report.blockers == (expected,)
    assert plan.report.capability is None


def test_plan_redacts_reflection_and_preflight_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reflection = _ReflectionSpy(_registration(), error=RuntimeError(f"leaked {_SECRET}"))
    monkeypatch.setattr(pipeline_module, "reflect_table", reflection)
    with pytest.raises(PipelinePreparationError) as reflection_error:
        _pipeline().plan(
            _Backend(),  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=_Resolver(),
        )
    assert reflection_error.value.blockers == (PreparationBlocker.SOURCE_REFLECTION_FAILED,)
    assert _SECRET not in str(reflection_error.value)
    assert reflection_error.value.__cause__ is None
    assert reflection_error.value.__context__ is None
    assert reflection_error.value.__suppress_context__ is True

    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    original_compile_source_contracts = pipeline_module.compile_source_contracts
    monkeypatch.setattr(
        pipeline_module,
        "compile_source_contracts",
        lambda _sources: (_ for _ in ()).throw(RuntimeError(f"leaked {_SECRET}")),
    )
    with pytest.raises(PipelinePreparationError) as contract_error:
        _pipeline().plan(
            _Backend(),  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=_Resolver(),
        )
    assert contract_error.value.blockers == (PreparationBlocker.SOURCE_CONTRACT_FAILED,)
    assert _SECRET not in str(contract_error.value)
    assert contract_error.value.__cause__ is None
    assert contract_error.value.__context__ is None
    assert contract_error.value.__suppress_context__ is True

    monkeypatch.setattr(
        pipeline_module,
        "compile_source_contracts",
        original_compile_source_contracts,
    )
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    plan = _pipeline().plan(
        _Backend(),  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(
            _PreflightConnection(error=RuntimeError(f"leaked {_SECRET}"))
        ),
    )
    assert plan.report.blockers == (PreparationBlocker.PREFLIGHT_FAILED,)
    assert plan.report.preflight[0].failed_check_codes == ("PREFLIGHT_QUERY_FAILED",)
    assert _SECRET not in plan.report.model_dump_json()


@pytest.mark.parametrize(
    ("case", "expected_disposition", "expected_reason"),
    [
        ("absent", DeploymentDisposition.APPLY, InspectionReason.APPLY_ABSENT),
        ("exact", DeploymentDisposition.NOOP, InspectionReason.EXACT_DEPLOYMENT),
        ("stale", DeploymentDisposition.STALE, InspectionReason.GENERATION_STALE),
        ("conflict", DeploymentDisposition.CONFLICT, InspectionReason.GENERATION_CONFLICT),
        ("untracked", DeploymentDisposition.DRIFT, InspectionReason.BACKEND_UNTRACKED),
        ("missing", DeploymentDisposition.DRIFT, InspectionReason.BACKEND_MISSING),
        ("program_drift", DeploymentDisposition.DRIFT, InspectionReason.BACKEND_PROGRAM_DRIFT),
        (
            "content_drift",
            DeploymentDisposition.DRIFT,
            InspectionReason.BACKEND_PROGRAM_DRIFT,
        ),
        ("state_drift", DeploymentDisposition.DRIFT, InspectionReason.BACKEND_STATE_UNUSABLE),
        (
            "ownership_missing",
            DeploymentDisposition.DRIFT,
            InspectionReason.CDC_OWNERSHIP_DRIFT,
        ),
        (
            "ownership_mismatch",
            DeploymentDisposition.DRIFT,
            InspectionReason.CDC_OWNERSHIP_DRIFT,
        ),
        (
            "orphan_ownership",
            DeploymentDisposition.DRIFT,
            InspectionReason.CDC_OWNERSHIP_DRIFT,
        ),
        (
            "ledger_backend_drift",
            DeploymentDisposition.DRIFT,
            InspectionReason.LEDGER_BACKEND_DRIFT,
        ),
        ("upgrade", DeploymentDisposition.APPLY, InspectionReason.APPLY_ABSENT),
    ],
)
def test_inspection_reconciliation_matrix(
    case: str,
    expected_disposition: DeploymentDisposition,
    expected_reason: InspectionReason,
) -> None:
    manifest = _manifest()
    backend = _Backend(deployed_hash=manifest.program_identity)
    record = _record(manifest)
    observation = _ledger_present(record)

    if case == "absent":
        observation = _ledger_absent()
        backend.status_error = _not_found()
    elif case == "stale":
        observation = _ledger_present(_record(manifest, generation=manifest.generation + 1))
    elif case == "conflict":
        observation = _ledger_present(_record(manifest, manifest_hash="f" * 64))
    elif case == "untracked":
        observation = _ledger_absent()
    elif case == "missing":
        backend.status_error = _not_found()
    elif case == "program_drift":
        backend.deployed_hash = "e" * 64
    elif case == "content_drift":
        backend.content_matches = False
    elif case == "state_drift":
        backend.status_result = backend.status_result.model_copy(
            update={"state": PipelineState.FAILED, "error": "redacted by inspection"}
        )
    elif case == "ownership_missing":
        observation = _ledger_present(record, pipeline_ids=())
    elif case == "ownership_mismatch":
        observation = DeploymentLedgerObservation(
            state=LedgerObservationState.PRESENT,
            record=record,
            postgres_ownership=(
                PostgresCDCOwnershipRecord(
                    pipeline_id=postgres_cdc_pipeline_id(_CONFIG),
                    generation=record.generation + 1,
                    manifest_hash=record.manifest_hash,
                ),
            ),
        )
    elif case == "orphan_ownership":
        observation = DeploymentLedgerObservation(
            state=LedgerObservationState.ABSENT,
            postgres_ownership=_ledger_present(record).postgres_ownership,
        )
        backend.status_error = _not_found()
    elif case == "ledger_backend_drift":
        observation = _ledger_present(_record(manifest, generation=manifest.generation - 1))
        backend.deployed_hash = None
        backend.backend_pipeline_version += 1
    elif case == "upgrade":
        observation = _ledger_present(_record(manifest, generation=manifest.generation - 1))

    result = _inspect(
        manifest,
        backend=backend,
        ledger=_ReadableLedger(observation),
    )

    assert result.disposition is expected_disposition
    assert expected_reason in result.reason_codes
    assert result.authoritative is False
    assert result.connector_cursor is None
    assert result.connector_lag is None
    assert result.connector_snapshot_progress is None
    serialized = result.model_dump(mode="json")
    assert "desired_manifest_hash" not in serialized
    assert "desired_program_hash" not in serialized
    if result.ledger.record is not None:
        assert "manifest_hash" not in serialized["ledger"]["record"]
    assert backend.mutations == []


def test_normalized_backend_not_found_is_absent_without_hash_lookup() -> None:
    manifest = _manifest()
    backend = _Backend(
        status_result=PipelineStatus(
            pipeline_name=manifest.program.name,
            state=PipelineState.NOT_FOUND,
        ),
        hash_error=AssertionError("hash must not be requested for an absent pipeline"),
    )

    result = _inspect(
        manifest,
        backend=backend,
        ledger=_ReadableLedger(_ledger_absent()),
    )

    assert result.disposition is DeploymentDisposition.APPLY
    assert result.reason_codes == (InspectionReason.APPLY_ABSENT,)
    assert result.backend is not None
    assert result.backend.exists is False
    assert backend.reads == ["capabilities", "status:orders_pipeline"]


@pytest.mark.parametrize(
    ("case", "expected_reason"),
    [
        ("auth", InspectionReason.RUNTIME_AUTH_FAILED),
        ("capability_error", InspectionReason.RUNTIME_CAPABILITY_UNKNOWN),
        ("capability_unknown", InspectionReason.RUNTIME_CAPABILITY_UNKNOWN),
        ("unsupported", InspectionReason.RUNTIME_CAPABILITY_UNSUPPORTED),
        ("known_broken", InspectionReason.RUNTIME_KNOWN_BROKEN),
        ("unqualified", InspectionReason.RUNTIME_UNQUALIFIED),
        ("identity", InspectionReason.RUNTIME_IDENTITY_MISMATCH),
        ("schema_error", InspectionReason.SCHEMA_INSPECTION_FAILED),
        ("schema_malformed", InspectionReason.SCHEMA_INSPECTION_FAILED),
        ("schema_drift", InspectionReason.SCHEMA_DRIFT),
        ("preflight_error", InspectionReason.PREFLIGHT_FAILED),
        ("preflight_query_error", InspectionReason.PREFLIGHT_FAILED),
        ("preflight_drift", InspectionReason.PREFLIGHT_DRIFT),
        ("ledger", InspectionReason.LEDGER_UNAVAILABLE),
        ("backend", InspectionReason.BACKEND_UNAVAILABLE),
    ],
)
def test_inspection_fail_closed_blocker_matrix(
    case: str,
    expected_reason: InspectionReason,
) -> None:
    manifest = _manifest()
    backend = _Backend(status_error=_not_found())
    ledger = _ReadableLedger(_ledger_absent())
    resolver = _Resolver()

    def schema_inspector(desired: DeploymentManifest) -> str:
        return desired.program.source_schema_fingerprint

    if case == "auth":
        backend.capability_error = BackendAuthenticationError(
            f"denied {_SECRET}",
            operation="capabilities",
        )
    elif case == "capability_error":
        backend.capability_error = BackendUnavailableError(
            f"offline {_SECRET}",
            operation="capabilities",
        )
    elif case == "capability_unknown":
        backend.capability_report = _capability(NativePostgresCdcCapability.UNKNOWN)
    elif case == "unsupported":
        backend.capability_report = _capability(NativePostgresCdcCapability.UNSUPPORTED)
    elif case == "known_broken":
        identity = RuntimeIdentity(
            version="0.324.0",
            revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214",
            build_id="pgviewkit-test-postgres-cdc-atomic-completion-v2",
            platform="linux/arm64",
            image_digest=(
                "sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042"
            ),
        )
        manifest = _manifest(identity=identity)
        backend.capability_report = _capability(identity=identity)
    elif case == "unqualified":
        identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})
        manifest = _manifest(identity=identity)
        backend.capability_report = _capability(identity=identity)
    elif case == "identity":
        backend.capability_report = _capability(
            identity=_IDENTITY.model_copy(update={"build_id": "different-build"})
        )
    elif case == "schema_error":

        def schema_inspector(_desired: DeploymentManifest) -> str:
            raise RuntimeError(f"schema failed {_SECRET}")

    elif case == "schema_malformed":

        def schema_inspector(_desired: DeploymentManifest) -> str:
            return f"not-a-fingerprint-{_SECRET}"

    elif case == "schema_drift":

        def schema_inspector(_desired: DeploymentManifest) -> str:
            return "d" * 64

    elif case == "preflight_error":
        resolver.connection.row = _healthy_preflight_row(has_replication=False)
    elif case == "preflight_query_error":
        resolver.error = RuntimeError(f"preflight failed {_SECRET}")
    elif case == "preflight_drift":
        resolver.connection.row = _healthy_preflight_row(server_version_num=160000)
    elif case == "ledger":
        ledger.error = RuntimeError(f"ledger failed {_SECRET}")
    elif case == "backend":
        backend.status_error = BackendUnavailableError(
            f"backend failed {_SECRET}",
            operation="status",
        )

    result = _inspect(
        manifest,
        backend=backend,
        ledger=ledger,
        source_schema_inspector=schema_inspector,
        resolver=resolver,
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert expected_reason in result.reason_codes
    if case == "schema_malformed":
        assert result.observed_source_schema_fingerprint is None
    if case == "preflight_query_error":
        assert result.preflight[0].failed_check_codes == ("PREFLIGHT_QUERY_FAILED",)
    assert _SECRET not in result.model_dump_json()
    assert backend.mutations == []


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
def test_inspection_reports_preflight_drift_for_changed_physical_postgres_identity(
    field: str,
    value: int,
) -> None:
    manifest = _manifest()
    resolver = _Resolver(_PreflightConnection(_healthy_preflight_row(**{field: value})))

    result = _inspect(
        manifest,
        backend=_Backend(status_error=_not_found()),
        ledger=_ReadableLedger(_ledger_absent()),
        resolver=resolver,
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert InspectionReason.PREFLIGHT_DRIFT in result.reason_codes
    assert result.preflight[0].ok is False
    assert result.preflight[0].strict_fingerprint is not None


def test_inspection_only_uses_allowlisted_reads_and_is_deterministic_and_secret_free() -> None:
    manifest = _manifest()
    backend = _Backend(status_error=_not_found())
    ledger = _ReadableLedger(_ledger_absent())
    resolver = _Resolver()
    schema_calls: list[str] = []

    def inspect_schema(desired: DeploymentManifest) -> str:
        schema_calls.append(desired.program.name)
        return desired.program.source_schema_fingerprint

    first = _inspect(
        manifest,
        backend=backend,
        ledger=ledger,
        source_schema_inspector=inspect_schema,
        resolver=resolver,
    )
    second = _inspect(
        manifest,
        backend=backend,
        ledger=ledger,
        source_schema_inspector=inspect_schema,
        resolver=resolver,
    )

    assert first.model_dump(exclude={"observed_at"}) == second.model_dump(exclude={"observed_at"})
    assert backend.reads == [
        "capabilities",
        "status:orders_pipeline",
        "capabilities",
        "status:orders_pipeline",
    ]
    assert backend.mutations == []
    assert ledger.reads == ["orders_pipeline", "orders_pipeline"]
    assert schema_calls == ["orders_pipeline", "orders_pipeline"]
    assert len(resolver.connection.statements) == 4
    public_text = first.model_dump_json() + repr(first)
    assert _SECRET not in public_text
    assert _TLS_SECRET not in public_text
    assert _CONFIG.uri not in public_text


def test_postgres_ledger_reader_observes_ledger_and_ownership_without_mutation() -> None:
    applied_at = datetime(2026, 7, 25, tzinfo=UTC)

    @dataclass
    class Result:
        row: dict[str, object] | None
        rows: list[dict[str, object]]

        def mappings(self) -> Result:
            return self

        def one_or_none(self) -> dict[str, object] | None:
            return self.row

        def all(self) -> list[dict[str, object]]:
            return self.rows

    @dataclass
    class Connection:
        row: dict[str, object] | None
        ownership_rows: list[dict[str, object]]
        calls: list[tuple[str, dict[str, object]]] = field(default_factory=list)

        def __enter__(self) -> Connection:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def execute(self, statement: Any, params: dict[str, object]) -> Result:
            sql = str(statement)
            assert sql.lstrip().upper().startswith("SELECT ")
            assert "FOR UPDATE" not in sql.upper()
            self.calls.append((sql, params))
            if "cdc_source_ownership" in sql:
                return Result(None, self.ownership_rows)
            return Result(self.row, [])

    @dataclass
    class Connectable:
        connection: Connection
        connects: int = 0

        def connect(self) -> Connection:
            self.connects += 1
            return self.connection

    connection = Connection(
        row={
            "generation": 4,
            "manifest_hash": "b" * 64,
            "backend_pipeline_id": _BACKEND_PIPELINE_ID,
            "backend_pipeline_version": 7,
            "decommissioned": False,
            "applied_at": applied_at,
        },
        ownership_rows=[
            {
                "pipeline_id": 42,
                "generation": 4,
                "manifest_hash": "b" * 64,
            }
        ],
    )
    connectable = Connectable(connection)
    reader = PostgresDeploymentLedgerReader(connectable)

    present = reader.read("orders_pipeline")
    assert present == DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=DeploymentLedgerRecord(
            generation=4,
            manifest_hash="b" * 64,
            backend_pipeline_id=_BACKEND_PIPELINE_ID,
            backend_pipeline_version=7,
            applied_at=applied_at,
        ),
        postgres_ownership=(
            PostgresCDCOwnershipRecord(
                pipeline_id=42,
                generation=4,
                manifest_hash="b" * 64,
            ),
        ),
    )
    assert connection.calls[0][1] == {"pipeline_name": "orders_pipeline"}
    assert connection.calls[1][1] == {"pipeline_name": "orders_pipeline"}
    assert "ORDER BY pipeline_id" in connection.calls[1][0]
    assert connectable.connects == 1

    assert connection.row is not None
    connection.row["decommissioned"] = True
    connection.ownership_rows = []
    assert reader.read("orders_pipeline").state is LedgerObservationState.DECOMMISSIONED

    connection.row = None
    assert reader.read("orders_pipeline").state is LedgerObservationState.ABSENT


def test_postgres_ledger_reader_redacts_read_failures() -> None:
    class BrokenConnectable:
        def connect(self) -> Any:
            raise RuntimeError(f"database error {_SECRET}")

    result = PostgresDeploymentLedgerReader(BrokenConnectable()).read("orders_pipeline")

    assert result == DeploymentLedgerObservation(
        state=LedgerObservationState.UNAVAILABLE,
        reason_code="LEDGER_READ_FAILED",
    )
    assert _SECRET not in result.model_dump_json()


def test_observer_receives_bounded_prepare_and_inspection_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    events: list[OperationEvent] = []
    backend = _Backend(status_error=_not_found())
    resolver = _Resolver()
    facade = _pipeline()
    lock = _Lock()
    prepared = facade.prepare(
        backend,  # type: ignore[arg-type]
        lock,
        _WriteLedger(lock),
        generation=5,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        observer=events.append,
    )

    inspection = prepared.inspect()

    assert inspection.disposition is DeploymentDisposition.APPLY
    assert [event.action for event in events] == [
        OperationAction.PREPARE,
        OperationAction.INSPECT,
    ]
    assert all(event.outcome is OperationOutcome.SUCCEEDED for event in events)
    assert events[1].disposition == DeploymentDisposition.APPLY.value
    assert events[1].reason_code == InspectionReason.APPLY_ABSENT.value
    serialized = "".join(event.model_dump_json() for event in events)
    assert _SECRET not in serialized
    assert _CONFIG.uri not in serialized


def test_prepared_lifecycle_facade_delegates_and_observes_normalized_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    monkeypatch.setattr(
        controller_module,
        "postgres_cdc_state_is_reset",
        lambda _connectable, _configs: True,
    )
    events: list[OperationEvent] = []
    backend = _Backend(status_error=_not_found())
    lock = _Lock()
    ledger = _WriteLedger(lock)
    prepared = _pipeline().prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        observer=events.append,
    )

    with pytest.raises(ControllerDriftError, match="exact manifest"):
        prepared.status()

    assert prepared.apply().status.state is PipelineState.STOPPED
    assert prepared.status().state is PipelineState.STOPPED
    assert (
        prepared.start(
            resnapshot_acknowledged=True,
            paused=True,
            timeout_s=17,
        ).state
        is PipelineState.PAUSED
    )
    assert prepared.pause(timeout_s=17).state is PipelineState.PAUSED
    assert prepared.resume(timeout_s=17).state is PipelineState.RUNNING
    assert prepared.shutdown(force=True, timeout_s=17).state is PipelineState.STOPPED

    assert backend.mutations == [
        "deploy:orders_pipeline",
        "start:orders_pipeline:True",
        "pause:orders_pipeline",
        "resume:orders_pipeline",
        "shutdown:orders_pipeline:True",
    ]
    assert [event.action for event in events] == [
        OperationAction.PREPARE,
        OperationAction.STATUS,
        OperationAction.APPLY,
        OperationAction.STATUS,
        OperationAction.START,
        OperationAction.PAUSE,
        OperationAction.RESUME,
        OperationAction.SHUTDOWN,
    ]
    assert events[1].outcome is OperationOutcome.FAILED
    assert all(event.outcome is OperationOutcome.SUCCEEDED for event in (*events[:1], *events[2:]))
    assert [event.state for event in events[3:]] == [
        "stopped",
        "paused",
        "paused",
        "running",
        "stopped",
    ]
    assert all(event.generation == 1 for event in events)
    assert all(
        event.runtime_identity_fingerprint == prepared.report.runtime_identity_fingerprint
        for event in events
    )


def test_prepared_facade_exposes_read_only_transition_recovery_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))
    backend = _Backend(status_error=_not_found())
    lock = _Lock()
    ledger = _WriteLedger(lock)
    prepared = _pipeline().prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
    )
    authority = DeploymentTransition(
        operation_kind=DeploymentOperationKind.APPLY,
        phase=DeploymentPhase.APPLYING,
        checkpoint=DeploymentCheckpoint.INTENT_RECORDED,
        operation_id="00000000-0000-0000-0000-000000000001",
        owner_epoch=4,
        state_epoch=7,
        source_generation=None,
        source_manifest_hash=None,
        source_postgres_pipeline_ids=(),
        target_generation=1,
        target_manifest_hash="a" * 64,
        target_postgres_pipeline_ids=(),
        source_backend_identity=None,
    )
    ledger.transitions["orders_pipeline"] = authority

    assert prepared.inspect_transition() == authority
    assert ledger.transitions["orders_pipeline"] == authority
    assert lock.shared_acquisitions == ["orders_pipeline"]


def test_observer_failure_never_changes_plan_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pipeline_module, "reflect_table", _ReflectionSpy(_registration()))

    def broken_observer(_event: OperationEvent) -> None:
        raise RuntimeError(f"observer leaked {_SECRET}")

    plan = _pipeline().plan(
        _Backend(),  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=_Resolver(),
        observer=broken_observer,
    )

    assert plan.report.ready is True


def test_inspection_is_not_authorization_and_apply_revalidates_schema_under_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reflection = _ReflectionSpy(_registration())
    monkeypatch.setattr(pipeline_module, "reflect_table", reflection)
    events: list[OperationEvent] = []
    backend = _Backend(status_error=_not_found())
    lock = _Lock()
    backend.lock = lock
    ledger = _WriteLedger(lock)
    prepared = _pipeline().prepare(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=8,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=_Resolver(),
        readable_ledger=_ReadableLedger(_ledger_absent()),
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        deployment_identity_key=_DEPLOYMENT_IDENTITY_KEY,
        observer=events.append,
    )
    inspection = prepared.inspect()
    assert inspection.disposition is DeploymentDisposition.APPLY
    assert inspection.authoritative is False

    reflection.registration = _registration(drifted=True)
    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        prepared.apply()

    assert lock.acquisitions == ["orders_pipeline"]
    assert ledger.admissions == []
    assert backend.mutations == []
    assert events[-1].action is OperationAction.APPLY
    assert events[-1].outcome is OperationOutcome.FAILED
    assert _SECRET not in events[-1].model_dump_json()


def test_ledger_observation_rejects_contradictory_states_and_models_are_immutable() -> None:
    manifest = _manifest()
    record = _record(manifest)
    with pytest.raises(ValidationError, match="recorded ledger observation requires"):
        DeploymentLedgerObservation(state=LedgerObservationState.PRESENT)
    with pytest.raises(ValidationError, match="only a recorded ledger observation"):
        DeploymentLedgerObservation(
            state=LedgerObservationState.ABSENT,
            record=record,
        )
    with pytest.raises(ValidationError, match="requires a reason code"):
        DeploymentLedgerObservation(state=LedgerObservationState.UNAVAILABLE)

    result = _inspect(
        manifest,
        backend=_Backend(status_error=_not_found()),
        ledger=_ReadableLedger(_ledger_absent()),
    )

    assert result.disposition is DeploymentDisposition.APPLY
    with pytest.raises(ValidationError):
        result.disposition = DeploymentDisposition.APPLY
    with pytest.raises(ValidationError):
        result.ledger.state = LedgerObservationState.ABSENT


def test_source_binding_requires_explicit_unique_native_source_names() -> None:
    reflected = NativePostgresSourceBinding.reflected(_CONFIG)
    assert reflected.source_name == "orders"
    assert reflected.connector_name == "orders_postgres_cdc"
    assert _SECRET not in repr(reflected)

    with pytest.raises(ValueError, match="require an OutputSchema and ViewKey"):
        NativePostgresPipeline(
            name="unkeyed_pipeline",
            sources=(reflected,),
            views=(MaterializedView(name="output", query="SELECT 1"),),
        )
    duplicate = NativePostgresSourceBinding.reflected(
        _CONFIG,
        source_name="ORDERS",
        connector_name="other",
    )
    with pytest.raises(ValueError, match="unique ignoring case"):
        NativePostgresPipeline(
            name="duplicate_pipeline",
            sources=(reflected, duplicate),
            views=(
                MaterializedView(
                    name="output",
                    query="SELECT 1 AS id",
                    key=ViewKey(("id",)),
                    output_schema=_ID_OUTPUT_SCHEMA,
                ),
            ),
        )
    duplicate_physical_source = NativePostgresSourceBinding.reflected(
        _CONFIG,
        source_name="orders_copy",
        connector_name="orders_copy_cdc",
    )
    with pytest.raises(ValueError, match="distinct Feldera ETL pipeline identities"):
        NativePostgresPipeline(
            name="duplicate_physical_pipeline",
            sources=(reflected, duplicate_physical_source),
            views=(
                MaterializedView(
                    name="output",
                    query="SELECT 1 AS id",
                    key=ViewKey(("id",)),
                    output_schema=_ID_OUTPUT_SCHEMA,
                ),
            ),
        )
    with pytest.raises(ValueError, match="at least one source"):
        NativePostgresPipeline(
            name="empty_source_pipeline",
            sources=(),
            views=(
                MaterializedView(
                    name="output",
                    query="SELECT 1 AS id",
                    primary_key=("id",),
                ),
            ),
        )
    with pytest.raises(ValueError, match="at least one materialized view"):
        NativePostgresPipeline(
            name="empty_view_pipeline",
            sources=(reflected,),
            views=(),
        )
    with pytest.raises(ValueError, match="source_name"):
        NativePostgresSourceBinding(
            config=_CONFIG,
            source_name="",
            connector_name="orders_cdc",
        )


def test_native_pipeline_requires_a_complete_compiler_authenticated_view_contract() -> None:
    source = NativePostgresSourceBinding.reflected(_CONFIG)
    incomplete = (
        MaterializedView(
            name="key_only",
            query="SELECT 1 AS id",
            key=ViewKey(("id",)),
        ),
        MaterializedView(
            name="schema_only",
            query="SELECT 1 AS id",
            output_schema=_ID_OUTPUT_SCHEMA,
        ),
    )

    with pytest.raises(ValueError, match=r"OutputSchema and ViewKey.*key_only, schema_only"):
        NativePostgresPipeline(
            name="incomplete_contracts",
            sources=(source,),
            views=incomplete,
        )

    accepted = NativePostgresPipeline(
        name="complete_contract",
        sources=(source,),
        views=(
            MaterializedView(
                name="output",
                query="SELECT 1 AS id",
                key=ViewKey(("id",)),
                output_schema=_ID_OUTPUT_SCHEMA,
            ),
        ),
    )
    assert accepted.views[0].key == ViewKey(("id",))
    assert accepted.views[0].output_schema == _ID_OUTPUT_SCHEMA
