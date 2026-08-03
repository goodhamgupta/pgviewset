from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import anyio
import pytest
import sqlalchemy as sa

import pgviewkit.async_inspection as async_inspection_module
from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
    BoundedSyncRunner,
)
from pgviewkit.async_inspection import (
    AsyncDeploymentInspector,
    AsyncPostgresDeploymentLedgerReader,
)
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    RuntimeQualificationReason,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import DeploymentManifest, PostgresPreflightEvidence
from pgviewkit.errors import PipelineNotFoundError
from pgviewkit.inspection import (
    DeploymentDisposition,
    DeploymentInspector,
    DeploymentLedgerObservation,
    DeploymentLedgerRecord,
    InspectionReason,
    LedgerObservationState,
    PostgresCDCOwnershipRecord,
)
from pgviewkit.models import (
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    ProgramState,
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
from pgviewkit.sqlalchemy import register_table

_KEY = b"pgviewkit-async-inspection-test-key"
_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
_OTHER_PIPELINE_ID = "11983f1e-7b2a-7c4d-8e9f-0123456789ab"
_IDENTITY = RuntimeIdentity(
    version="0.324.0",
    revision="async-test",
    build_id="async-test-build",
    platform="linux/arm64",
    image_digest=f"sha256:{'b' * 64}",
)

pytestmark = pytest.mark.usefixtures("synthetic_qualified_runtime_registry")
_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:secret@postgres.internal/chinook",
    publication="orders_publication",
    source_table="public.orders",
)
_ID_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="id",
            data_type=FelderaType.scalar(FelderaSqlType.INTEGER, nullable=False),
        ),
    )
)


def _healthy_row(**overrides: object) -> dict[str, object]:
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
class _SyncPreflightConnection:
    row: dict[str, object] = field(default_factory=_healthy_row)

    def exec_driver_sql(self, _sql: str) -> dict[str, object]:
        return self.row


def _manifest(
    *,
    generation: int = 2,
    identity: RuntimeIdentity = _IDENTITY,
) -> tuple[DeploymentManifest, Any]:
    metadata = sa.MetaData()
    table = sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("amount", sa.Integer(), nullable=False),
        schema="public",
    )
    source = register_table(
        table,
        feldera_name="orders_input",
        require_primary_key=True,
    ).to_source_table(connector=_CONFIG.to_connector_config(name="orders_cdc"))
    program = compile_pipeline(
        PipelineSpec(
            name="orders_pipeline",
            sources=(source,),
            views=(
                MaterializedView(
                    name="order_totals",
                    query="SELECT id, amount FROM orders_input",
                    primary_key=("id",),
                ),
            ),
        )
    )
    report = validate_logical_replication(
        _SyncPreflightConnection(),
        _CONFIG,
        raise_on_error=True,
    )
    evidence = PostgresPreflightEvidence.from_report(
        source_name="orders_input",
        connector_name="orders_cdc",
        config=_CONFIG,
        report=report,
    )
    manifest = DeploymentManifest.create(
        deployment_identity_key=_KEY,
        generation=generation,
        program=program,
        runtime_identity=identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_preflight_evidence=(evidence,),
    )
    return manifest, report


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
        deployment_identity_key=_KEY,
        generation=1,
        program=program,
        runtime_identity=identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
    )


def _capability() -> RuntimeCapabilityReport:
    return RuntimeCapabilityReport(
        identity=_IDENTITY,
        native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
        reason="native PostgreSQL CDC verified in async inspection test",
    )


def _not_found() -> PipelineNotFoundError:
    return PipelineNotFoundError(
        "pipeline not found",
        operation="status",
        pipeline_name="orders_pipeline",
    )


@dataclass
class _Backend:
    manifest: DeploymentManifest
    capability_report: RuntimeCapabilityReport = field(default_factory=_capability)
    status_error: BaseException | None = None
    block_capabilities: threading.Event | None = None
    capability_started: threading.Event | None = None
    race_identity: bool = False
    call_threads: list[int] = field(default_factory=list)

    @property
    def sdk_version(self) -> str:
        return "0.324.0"

    def _called(self) -> None:
        self.call_threads.append(threading.get_ident())

    def capabilities(self) -> RuntimeCapabilityReport:
        self._called()
        if self.capability_started is not None:
            self.capability_started.set()
        if self.block_capabilities is not None:
            assert self.block_capabilities.wait(timeout=5)
        return self.capability_report

    def runtime_identity(self) -> RuntimeIdentity:
        self._called()
        return self.capability_report.identity

    def status(self, _pipeline_name: str) -> PipelineStatus:
        self._called()
        if self.status_error is not None:
            raise self.status_error
        return PipelineStatus(
            pipeline_name="orders_pipeline",
            state=PipelineState.RUNNING,
            program_state=ProgramState.SUCCESS,
        )

    def deployed_pipeline_identity(
        self,
        _pipeline_name: str,
    ) -> BackendPipelineIdentity:
        self._called()
        return BackendPipelineIdentity(_PIPELINE_ID, 1)

    def deployed_program_identity(self, _pipeline_name: str) -> str:
        self._called()
        return self.manifest.program_identity

    def deployed_program_observation(
        self,
        _pipeline_name: str,
        _program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        self._called()
        if deployment_identity != self.manifest.program_identity:
            return None
        return BackendPipelineIdentity(
            _OTHER_PIPELINE_ID if self.race_identity else _PIPELINE_ID,
            1,
        )


@dataclass
class _AsyncLedger:
    observation: DeploymentLedgerObservation
    awaited: bool = False

    async def read(self, _pipeline_name: str) -> DeploymentLedgerObservation:
        await asyncio.sleep(0)
        self.awaited = True
        return self.observation


@dataclass
class _SyncLedger:
    observation: DeploymentLedgerObservation

    def read(self, _pipeline_name: str) -> DeploymentLedgerObservation:
        return self.observation


class _FakeAsyncConnection:
    def __init__(
        self,
        *,
        row: dict[str, object] | None = None,
        ownership_rows: list[dict[str, object]] | None = None,
        active_transaction: bool = False,
    ) -> None:
        self.closed = False
        self.row = row
        self.ownership_rows = ownership_rows or []
        self._in_transaction = active_transaction
        self.executions: list[tuple[str, dict[str, object], int]] = []
        self.rollbacks = 0
        self.invalidations = 0
        self.closes = 0

    def in_transaction(self) -> bool:
        return self._in_transaction

    async def execute(
        self,
        statement: object,
        parameters: dict[str, object],
    ) -> _FakeResult:
        self._in_transaction = True
        sql = str(statement)
        self.executions.append((sql, parameters, threading.get_ident()))
        if "cdc_source_ownership" in sql:
            return _FakeResult(rows=self.ownership_rows)
        return _FakeResult(row=self.row)

    async def rollback(self) -> None:
        self.rollbacks += 1
        self._in_transaction = False

    async def invalidate(self) -> None:
        self.invalidations += 1

    async def close(self) -> None:
        self.closes += 1
        self.closed = True


class _FakeResult:
    def __init__(
        self,
        *,
        row: dict[str, object] | None = None,
        rows: list[dict[str, object]] | None = None,
    ) -> None:
        self.row = row
        self.rows = rows or []

    def mappings(self) -> _FakeResult:
        return self

    def one_or_none(self) -> dict[str, object] | None:
        return self.row

    def all(self) -> list[dict[str, object]]:
        return self.rows


class _FakeAsyncEngine:
    def __init__(self, connection: _FakeAsyncConnection) -> None:
        self.connection = connection
        self.connects = 0

    async def connect(self) -> _FakeAsyncConnection:
        self.connects += 1
        return self.connection


@pytest.fixture
def fake_async_sqlalchemy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(async_inspection_module, "AsyncConnection", _FakeAsyncConnection)
    monkeypatch.setattr(async_inspection_module, "AsyncEngine", _FakeAsyncEngine)


def _record(
    manifest: DeploymentManifest,
    *,
    manifest_hash: str | None = None,
) -> DeploymentLedgerRecord:
    return DeploymentLedgerRecord(
        generation=manifest.generation,
        manifest_hash=manifest.manifest_hash if manifest_hash is None else manifest_hash,
        backend_pipeline_id=_PIPELINE_ID,
        backend_pipeline_version=1,
        applied_at=datetime(2026, 7, 26, tzinfo=UTC),
    )


def _present(
    record: DeploymentLedgerRecord,
) -> DeploymentLedgerObservation:
    return DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=record,
        postgres_ownership=(
            PostgresCDCOwnershipRecord(
                pipeline_id=postgres_cdc_pipeline_id(_CONFIG),
                generation=record.generation,
                manifest_hash=record.manifest_hash,
            ),
        ),
    )


async def _async_inspect(
    monkeypatch: pytest.MonkeyPatch,
    manifest: DeploymentManifest,
    report: Any,
    *,
    backend: _Backend,
    ledger: _AsyncLedger,
    schema_error: BaseException | None = None,
    resolver_error: BaseException | None = None,
    runner: BoundedSyncRunner | None = None,
    backend_timeout_s: float = 30.0,
    database_timeout_s: float = 30.0,
    schema_block: asyncio.Event | None = None,
) -> Any:
    connection = _FakeAsyncConnection()

    async def schema_inspector(desired: DeploymentManifest) -> str:
        await asyncio.sleep(0)
        if schema_block is not None:
            await schema_block.wait()
        if schema_error is not None:
            raise schema_error
        return desired.program.source_schema_fingerprint

    async def resolver(_config: PostgresCDCConfig) -> _FakeAsyncConnection:
        await asyncio.sleep(0)
        if resolver_error is not None:
            raise resolver_error
        return connection

    async def preflight(
        resolved: Any,
        _config: PostgresCDCConfig,
        *,
        raise_on_error: bool = False,
    ) -> Any:
        assert resolved is connection
        assert raise_on_error is False
        await asyncio.sleep(0)
        return report

    monkeypatch.setattr(
        async_inspection_module,
        "validate_logical_replication_async",
        preflight,
    )
    inspector = AsyncDeploymentInspector(
        backend,  # type: ignore[arg-type]
        ledger,
        runner=BoundedSyncRunner(2) if runner is None else runner,
        backend_timeout_s=backend_timeout_s,
        database_timeout_s=database_timeout_s,
        deployment_identity_key=_KEY,
        source_schema_inspector=schema_inspector,
        postgres_preflight_connection_resolver=resolver,
    )
    return await inspector.inspect(manifest)


@pytest.mark.parametrize(
    ("ledger_factory", "not_found", "disposition", "reason"),
    [
        (
            lambda manifest: DeploymentLedgerObservation(state=LedgerObservationState.ABSENT),
            True,
            DeploymentDisposition.APPLY,
            InspectionReason.APPLY_ABSENT,
        ),
        (
            lambda manifest: DeploymentLedgerObservation(state=LedgerObservationState.ABSENT),
            False,
            DeploymentDisposition.DRIFT,
            InspectionReason.BACKEND_UNTRACKED,
        ),
        (
            lambda manifest: _present(_record(manifest)),
            False,
            DeploymentDisposition.NOOP,
            InspectionReason.EXACT_DEPLOYMENT,
        ),
        (
            lambda manifest: _present(_record(manifest, manifest_hash="f" * 64)),
            False,
            DeploymentDisposition.CONFLICT,
            InspectionReason.GENERATION_CONFLICT,
        ),
    ],
)
async def test_async_inspection_has_sync_reconciliation_parity(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
    ledger_factory: Any,
    not_found: bool,
    disposition: DeploymentDisposition,
    reason: InspectionReason,
) -> None:
    manifest, report = _manifest()
    observation = ledger_factory(manifest)
    async_backend = _Backend(
        manifest,
        status_error=_not_found() if not_found else None,
    )
    async_result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=async_backend,
        ledger=_AsyncLedger(observation),
    )

    sync_backend = _Backend(
        manifest,
        status_error=_not_found() if not_found else None,
    )
    sync_result = DeploymentInspector(
        sync_backend,  # type: ignore[arg-type]
        _SyncLedger(observation),
        deployment_identity_key=_KEY,
        source_schema_inspector=lambda desired: desired.program.source_schema_fingerprint,
        postgres_preflight_connection_resolver=lambda _config: _SyncPreflightConnection(),
    ).inspect(manifest)

    assert async_result.disposition is disposition
    assert reason in async_result.reason_codes
    assert async_result.model_dump(exclude={"observed_at"}) == sync_result.model_dump(
        exclude={"observed_at"}
    )


async def test_async_inspection_blocks_verified_but_unqualified_runtime(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    del fake_async_sqlalchemy
    unqualified_identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})
    manifest, report = _manifest(identity=unqualified_identity)
    backend = _Backend(
        manifest,
        capability_report=RuntimeCapabilityReport(
            identity=unqualified_identity,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="probe succeeded but exact runtime is unqualified",
        ),
    )

    result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=backend,
        ledger=_AsyncLedger(_present(_record(manifest))),
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert InspectionReason.RUNTIME_UNQUALIFIED in result.reason_codes
    assert result.qualification_reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME


async def test_async_inspection_of_non_native_manifest_uses_identity_without_cdc_qualification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unqualified_identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})
    manifest = _non_native_manifest(identity=unqualified_identity)
    backend = _Backend(
        manifest,
        capability_report=RuntimeCapabilityReport(
            identity=unqualified_identity,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="exact identity is intentionally outside the CDC qualification registry",
        ),
        status_error=_not_found(),
    )

    result = await _async_inspect(
        monkeypatch,
        manifest,
        None,
        backend=backend,
        ledger=_AsyncLedger(DeploymentLedgerObservation(state=LedgerObservationState.ABSENT)),
    )

    assert result.disposition is DeploymentDisposition.APPLY
    assert result.capability is None
    assert result.qualification_reason is None
    assert InspectionReason.RUNTIME_UNQUALIFIED not in result.reason_codes
    assert InspectionReason.RUNTIME_CAPABILITY_UNKNOWN not in result.reason_codes


async def test_async_callbacks_are_awaited_and_backend_calls_leave_event_loop(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    ledger = _AsyncLedger(_present(_record(manifest)))
    backend = _Backend(manifest)
    event_loop_thread = threading.get_ident()

    result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=backend,
        ledger=ledger,
    )

    assert result.disposition is DeploymentDisposition.NOOP
    assert ledger.awaited is True
    assert backend.call_threads
    assert all(thread != event_loop_thread for thread in backend.call_threads)


async def test_event_loop_heartbeat_continues_while_backend_worker_is_blocked(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    release = threading.Event()
    started = threading.Event()
    backend = _Backend(
        manifest,
        block_capabilities=release,
        capability_started=started,
    )
    task = asyncio.create_task(
        _async_inspect(
            monkeypatch,
            manifest,
            report,
            backend=backend,
            ledger=_AsyncLedger(_present(_record(manifest))),
        )
    )
    for _ in range(100):
        if started.is_set():
            break
        await asyncio.sleep(0.001)
    assert started.is_set()

    heartbeat = 0
    for _ in range(5):
        await asyncio.sleep(0)
        heartbeat += 1
    release.set()

    result = await task
    assert heartbeat == 5
    assert result.disposition is DeploymentDisposition.NOOP


async def test_blackholed_backend_observation_is_bounded_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    release = threading.Event()
    started = threading.Event()
    runner = BoundedSyncRunner(1)
    backend = _Backend(
        manifest,
        block_capabilities=release,
        capability_started=started,
    )
    try:
        result = await _async_inspect(
            monkeypatch,
            manifest,
            report,
            backend=backend,
            ledger=_AsyncLedger(_present(_record(manifest))),
            runner=runner,
            backend_timeout_s=0.02,
        )
        assert started.is_set()
        assert result.disposition is DeploymentDisposition.BLOCKED
        assert InspectionReason.RUNTIME_CAPABILITY_UNKNOWN in result.reason_codes
        assert InspectionReason.BACKEND_UNAVAILABLE in result.reason_codes
        assert runner.active_workers == 1
    finally:
        release.set()

    for _ in range(100):
        if runner.active_workers == 0:
            break
        await asyncio.sleep(0.001)
    await runner.aclose(timeout_s=0.5)
    assert runner.state is AsyncExecutionState.CLOSED


async def test_closed_inspection_budget_rejects_new_protocol(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    runner = BoundedSyncRunner(1)
    await runner.aclose()

    with pytest.raises(AsyncExecutionClosedError) as raised:
        await _async_inspect(
            monkeypatch,
            manifest,
            report,
            backend=_Backend(manifest),
            ledger=_AsyncLedger(_present(_record(manifest))),
            runner=runner,
        )
    assert raised.value.state is AsyncExecutionState.CLOSED


async def test_backend_identity_race_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=_Backend(manifest, race_identity=True),
        ledger=_AsyncLedger(_present(_record(manifest))),
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert InspectionReason.BACKEND_UNAVAILABLE in result.reason_codes
    assert result.backend is None


async def test_schema_and_preflight_failures_are_bounded_and_blocking(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=_Backend(manifest),
        ledger=_AsyncLedger(_present(_record(manifest))),
        schema_error=RuntimeError("schema secret"),
        resolver_error=RuntimeError("preflight secret"),
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert InspectionReason.SCHEMA_INSPECTION_FAILED in result.reason_codes
    assert InspectionReason.PREFLIGHT_FAILED in result.reason_codes
    assert result.preflight[0].failed_check_codes == ("PREFLIGHT_QUERY_FAILED",)
    assert "secret" not in result.model_dump_json()


async def test_blackholed_async_schema_callback_has_finite_inspection_deadline(
    monkeypatch: pytest.MonkeyPatch,
    fake_async_sqlalchemy: None,
) -> None:
    manifest, report = _manifest()
    result = await _async_inspect(
        monkeypatch,
        manifest,
        report,
        backend=_Backend(manifest),
        ledger=_AsyncLedger(_present(_record(manifest))),
        database_timeout_s=0.02,
        schema_block=asyncio.Event(),
    )

    assert result.disposition is DeploymentDisposition.BLOCKED
    assert InspectionReason.SCHEMA_INSPECTION_FAILED in result.reason_codes


async def test_async_ledger_reader_timeout_finishes_borrowed_rollback(
    fake_async_sqlalchemy: None,
) -> None:
    class BlockingReadConnection(_FakeAsyncConnection):
        def __init__(self) -> None:
            super().__init__()
            self.execute_started = asyncio.Event()
            self.rollback_started = asyncio.Event()
            self.rollback_release = asyncio.Event()

        async def execute(
            self,
            statement: object,
            parameters: dict[str, object],
        ) -> _FakeResult:
            self._in_transaction = True
            self.executions.append((str(statement), parameters, threading.get_ident()))
            self.execute_started.set()
            await asyncio.Event().wait()
            raise AssertionError("cancelled ledger read resumed")

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.rollback_started.set()
            await self.rollback_release.wait()
            self._in_transaction = False

    connection = BlockingReadConnection()
    read = asyncio.create_task(
        AsyncPostgresDeploymentLedgerReader(connection, timeout_s=0.02).read("orders_pipeline")
    )
    await asyncio.wait_for(connection.execute_started.wait(), timeout=1)
    await asyncio.wait_for(connection.rollback_started.wait(), timeout=1)
    assert read.done() is False
    assert connection.in_transaction() is True
    connection.rollback_release.set()

    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await read
    assert raised.value.operation == "PostgreSQL deployment ledger inspection"
    assert connection.in_transaction() is False
    assert connection.rollbacks == 1
    assert connection.closes == 0


async def test_async_ledger_reader_borrows_connection_and_runs_on_event_loop(
    fake_async_sqlalchemy: None,
) -> None:
    applied_at = datetime(2026, 7, 26, tzinfo=UTC)
    connection = _FakeAsyncConnection(
        row={
            "generation": 4,
            "manifest_hash": "b" * 64,
            "backend_pipeline_id": _PIPELINE_ID,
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
    event_loop_thread = threading.get_ident()

    observed = await AsyncPostgresDeploymentLedgerReader(connection).read("orders_pipeline")

    assert observed.state is LedgerObservationState.PRESENT
    assert observed.record is not None
    assert observed.record.backend_pipeline_version == 7
    assert observed.postgres_ownership[0].pipeline_id == 42
    assert connection.closes == 0
    assert connection.rollbacks == 1
    assert all(call[2] == event_loop_thread for call in connection.executions)
    assert all(call[1] == {"pipeline_name": "orders_pipeline"} for call in connection.executions)


async def test_async_ledger_reader_preserves_caller_transaction_and_engine_checkout(
    fake_async_sqlalchemy: None,
) -> None:
    borrowed = _FakeAsyncConnection(active_transaction=True)
    assert (
        await AsyncPostgresDeploymentLedgerReader(borrowed).read("orders_pipeline")
    ).state is LedgerObservationState.ABSENT
    assert borrowed.rollbacks == borrowed.closes == 0
    assert borrowed.in_transaction() is True

    owned = _FakeAsyncConnection()
    engine = _FakeAsyncEngine(owned)
    assert (
        await AsyncPostgresDeploymentLedgerReader(engine).read("orders_pipeline")
    ).state is LedgerObservationState.ABSENT
    assert engine.connects == 1
    assert owned.rollbacks == 0
    assert owned.closes == 1


async def test_async_ledger_reader_repeated_cancel_completes_borrowed_rollback(
    fake_async_sqlalchemy: None,
) -> None:
    class BlockingRollbackConnection(_FakeAsyncConnection):
        def __init__(self) -> None:
            super().__init__()
            self.rollback_entered = anyio.Event()
            self.rollback_release = anyio.Event()

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.rollback_entered.set()
            await self.rollback_release.wait()
            self._in_transaction = False

    connection = BlockingRollbackConnection()
    read_task = asyncio.create_task(
        AsyncPostgresDeploymentLedgerReader(connection).read("orders_pipeline")
    )
    await connection.rollback_entered.wait()

    read_task.cancel()
    await anyio.lowlevel.checkpoint()
    read_task.cancel()
    await anyio.sleep(0.02)

    assert read_task.done() is False
    assert connection.in_transaction() is True
    connection.rollback_release.set()
    with pytest.raises(asyncio.CancelledError):
        await read_task

    assert connection.in_transaction() is False
    assert connection.rollbacks == 1
    assert connection.invalidations == 0
    assert connection.closes == 0


async def test_async_ledger_reader_invalidates_owned_connection_when_close_fails(
    fake_async_sqlalchemy: None,
) -> None:
    class CloseFailingConnection(_FakeAsyncConnection):
        async def close(self) -> None:
            self.closes += 1
            raise RuntimeError("synthetic close failure")

    owned = CloseFailingConnection()
    observed = await AsyncPostgresDeploymentLedgerReader(_FakeAsyncEngine(owned)).read(
        "orders_pipeline"
    )

    assert observed.state is LedgerObservationState.UNAVAILABLE
    assert observed.reason_code == "LEDGER_READ_FAILED"
    assert owned.closes == 1
    assert owned.invalidations == 1


def test_async_inspection_rejects_mixed_mode_before_io(
    fake_async_sqlalchemy: None,
) -> None:
    with pytest.raises(TypeError, match="does not accept synchronous"):
        AsyncPostgresDeploymentLedgerReader(object())  # type: ignore[arg-type]

    manifest, _ = _manifest()

    def sync_schema(_manifest: DeploymentManifest) -> str:
        raise AssertionError("must not be called")

    async def resolver(_config: PostgresCDCConfig) -> _FakeAsyncConnection:
        return _FakeAsyncConnection()

    with pytest.raises(TypeError, match="source_schema_inspector must be an async"):
        AsyncDeploymentInspector(
            _Backend(manifest),  # type: ignore[arg-type]
            _AsyncLedger(DeploymentLedgerObservation(state=LedgerObservationState.ABSENT)),
            runner=BoundedSyncRunner(1),
            deployment_identity_key=_KEY,
            source_schema_inspector=sync_schema,  # type: ignore[arg-type]
            postgres_preflight_connection_resolver=resolver,
        )
