from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

import pgviewkit.async_pipeline as async_pipeline_module
from pgviewkit.async_inspection import AsyncPostgresDeploymentLedgerReader
from pgviewkit.async_pipeline import AsyncPreparedNativePostgresPipeline
from pgviewkit.async_postgres import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
)
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
)
from pgviewkit.inspection import (
    DeploymentDisposition,
    DeploymentLedgerObservation,
    LedgerObservationState,
)
from pgviewkit.models import MaterializedView, PipelineState, PipelineStatus
from pgviewkit.pipeline import (
    NativePostgresPipeline,
    NativePostgresSourceBinding,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    validate_logical_replication,
)
from pgviewkit.sqlalchemy import SQLAlchemyTableRegistration, register_table

_CURSOR_KEY = b"async-pipeline-cursor-signing-key-v1"
_DEPLOYMENT_KEY = b"async-pipeline-deployment-identity-key-v1"
_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:never-print@postgres.invalid/chinook",
    publication="orders_publication",
    source_table="public.orders",
)
_IDENTITY = RuntimeIdentity(
    version="0.324.0",
    revision="async-facade-test",
    build_id="async-facade-test-build",
    platform="linux/arm64",
)
_BACKEND_IDENTITY = BackendPipelineIdentity(
    pipeline_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
    pipeline_version=1,
)


def _healthy_row() -> dict[str, object]:
    return {
        "session_user_matches": True,
        "session_database_matches": True,
        "can_read_control_system": True,
        "can_read_control_checkpoint": True,
        "system_identifier": 7_203_817_239_100_000_001,
        "timeline_id": 1,
        "database_oid": 16_384,
        "source_table_oid": 16_385,
        "publication_oid": 16_386,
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
    }


class _SyncPreflightConnection:
    def exec_driver_sql(self, _sql: str) -> dict[str, object]:
        return _healthy_row()


def _validation_report():
    return validate_logical_replication(
        _SyncPreflightConnection(),
        _CONFIG,
        raise_on_error=True,
    )


def _registration() -> SQLAlchemyTableRegistration:
    metadata = sa.MetaData()
    table = sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("amount", sa.Integer(), nullable=False),
        schema="public",
    )
    return register_table(
        table,
        feldera_name="orders_input",
        require_primary_key=True,
    )


def _pipeline() -> NativePostgresPipeline:
    return NativePostgresPipeline(
        name="orders_pipeline",
        sources=(
            NativePostgresSourceBinding.reflected(
                _CONFIG,
                source_name="orders_input",
                connector_name="orders_cdc",
            ),
        ),
        views=(
            MaterializedView(
                name="order_totals",
                query="SELECT id, amount FROM orders_input",
                primary_key=("id",),
            ),
        ),
    )


@dataclass
class _Backend:
    sdk_version: str = "0.324.0"
    reads: list[str] = field(default_factory=list)
    capability_threads: list[int] = field(default_factory=list)

    def capabilities(self) -> RuntimeCapabilityReport:
        self.reads.append("capabilities")
        self.capability_threads.append(threading.get_ident())
        return RuntimeCapabilityReport(
            identity=_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="verified for test",
        )


class _AsyncLock:
    @asynccontextmanager
    async def acquire(self, _pipeline_name: str) -> AsyncIterator[None]:
        yield

    @asynccontextmanager
    async def acquire_shared(self, _pipeline_name: str) -> AsyncIterator[None]:
        yield

    @asynccontextmanager
    async def acquire_connection(
        self,
        _pipeline_name: str,
    ) -> AsyncIterator[Any]:
        yield object()

    @asynccontextmanager
    async def acquire_shared_connection(
        self,
        _pipeline_name: str,
    ) -> AsyncIterator[Any]:
        yield object()


class _AsyncLedger:
    @asynccontextmanager
    async def admit(
        self,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[Any]:
        del postgres_pipeline_ids
        yield None

    @asynccontextmanager
    async def admit_on_connection(
        self,
        _connection: Any,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[Any]:
        del postgres_pipeline_ids
        yield None

    async def verify(
        self,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        del postgres_pipeline_ids
        return _BACKEND_IDENTITY

    async def verify_on_connection(
        self,
        _connection: Any,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        del postgres_pipeline_ids
        return _BACKEND_IDENTITY

    async def is_decommissioned(
        self,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> bool:
        del postgres_pipeline_ids
        return False

    async def is_decommissioned_on_connection(
        self,
        _connection: Any,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> bool:
        del postgres_pipeline_ids
        return False

    @asynccontextmanager
    async def release(
        self,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[None]:
        del postgres_pipeline_ids
        yield

    @asynccontextmanager
    async def release_on_connection(
        self,
        _connection: Any,
        _pipeline_name: str,
        _generation: int,
        _manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[None]:
        del postgres_pipeline_ids
        yield


class _ReadableLedger:
    async def read(self, _pipeline_name: str) -> DeploymentLedgerObservation:
        return DeploymentLedgerObservation(state=LedgerObservationState.ABSENT)


@pytest.fixture
def async_engine() -> AsyncEngine:
    return create_async_engine("postgresql+psycopg://pgviewkit:secret@invalid.invalid/test")


@pytest.fixture
def async_primitives(
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, list[Any]]:
    state: dict[str, list[Any]] = {
        "connections": [],
        "reflections": [],
        "preflights": [],
    }
    marker = object()

    @asynccontextmanager
    async def source_connection(
        connectable: Any,
    ) -> AsyncIterator[Any]:
        state["connections"].append(connectable)
        yield marker if not isinstance(connectable, AsyncConnection) else connectable

    async def reflect(
        connection: Any,
        table_name: str,
        **kwargs: Any,
    ) -> SQLAlchemyTableRegistration:
        state["reflections"].append((connection, table_name, kwargs))
        return _registration()

    async def validate(
        connection: Any,
        config: PostgresCDCConfig,
        *,
        raise_on_error: bool = False,
    ):
        state["preflights"].append((connection, config, raise_on_error))
        return _validation_report()

    monkeypatch.setattr(
        async_pipeline_module,
        "_source_connection",
        source_connection,
    )
    monkeypatch.setattr(async_pipeline_module, "reflect_table_async", reflect)
    monkeypatch.setattr(
        async_pipeline_module,
        "validate_logical_replication_async",
        validate,
    )
    return state


async def test_plan_async_is_deterministic_mode_pure_and_uses_one_source_session(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    backend = _Backend()
    event_loop_thread = threading.get_ident()

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    first = await _pipeline().plan_async(
        backend,  # type: ignore[arg-type]
        generation=2,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
    )
    second = await _pipeline().plan_async(
        backend,  # type: ignore[arg-type]
        generation=2,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
    )

    assert first.report == second.report
    assert first.report.ready is True
    assert first.report.mutation_free is True
    public_text = first.report.model_dump_json() + repr(first)
    assert "never-print" not in public_text
    assert "postgres.invalid" not in public_text
    assert backend.reads == ["capabilities", "capabilities"]
    assert all(item != event_loop_thread for item in backend.capability_threads)
    for reflection, preflight in zip(
        async_primitives["reflections"],
        async_primitives["preflights"],
        strict=True,
    ):
        assert reflection[0] is preflight[0]
    assert async_primitives["connections"] == [async_engine, async_engine]
    await async_engine.dispose()


@pytest.mark.parametrize("mixed_component", ["resolver", "lock", "ledger", "reader"])
async def test_prepare_async_rejects_mixed_mode_before_external_reads(
    mixed_component: str,
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    backend = _Backend()

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    selected_resolver: Any = resolver
    lock: Any = _AsyncLock()
    ledger: Any = _AsyncLedger()
    reader: Any = _ReadableLedger()
    if mixed_component == "resolver":

        def sync_resolver(_config: PostgresCDCConfig) -> AsyncEngine:
            return async_engine

        selected_resolver = sync_resolver
    elif mixed_component == "lock":
        lock = object()
    elif mixed_component == "ledger":
        ledger = object()
    else:
        reader = object()

    with pytest.raises(TypeError, match=r"async|Async"):
        await _pipeline().prepare_async(
            backend,  # type: ignore[arg-type]
            lock,
            ledger,
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=selected_resolver,
            readable_ledger=reader,
            cursor_signing_key=_CURSOR_KEY,
            deployment_identity_key=_DEPLOYMENT_KEY,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_plan_async_rejects_async_resolver_returning_sync_engine(
    async_primitives: dict[str, list[Any]],
) -> None:
    backend = _Backend()
    sync_engine = sa.create_engine("postgresql+psycopg://u:p@invalid.invalid/test")

    async def resolver(_config: PostgresCDCConfig) -> Any:
        return sync_engine

    with pytest.raises(TypeError, match="synchronous or unsupported"):
        await _pipeline().plan_async(
            backend,  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    sync_engine.dispose()


async def test_prepare_async_rejects_nonidentical_source_connection_from_control_pool(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    @dataclass
    class EngineLock(_AsyncLock):
        connectable: AsyncEngine

    source_connection = MagicMock(spec=AsyncConnection)
    source_connection.engine = async_engine

    async def resolver(_config: PostgresCDCConfig) -> AsyncConnection:
        return source_connection

    with pytest.raises(TypeError, match="share an AsyncEngine"):
        await _pipeline().prepare_async(
            _Backend(),  # type: ignore[arg-type]
            EngineLock(async_engine),
            _AsyncLedger(),
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            readable_ledger=_ReadableLedger(),
            cursor_signing_key=_CURSOR_KEY,
            deployment_identity_key=_DEPLOYMENT_KEY,
        )
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_prepare_async_wires_one_runner_and_async_service_callbacks(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _Backend()

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    prepared = await _pipeline().prepare_async(
        backend,  # type: ignore[arg-type]
        _AsyncLock(),
        _AsyncLedger(),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(),
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
        max_backend_concurrency=3,
    )

    assert isinstance(prepared, AsyncPreparedNativePostgresPipeline)
    assert "never-print" not in repr(prepared)
    assert prepared._controller._runner is prepared._inspector._runner
    assert prepared._controller._runner.max_concurrency == 3
    assert prepared.service._deployment_verifier is None
    assert prepared.service._deployment_executor is None
    assert prepared.service._async_deployment_verifier is not None
    assert prepared.service._async_deployment_executor is not None

    status = PipelineStatus(
        pipeline_name="orders_pipeline",
        state=PipelineState.RUNNING,
    )
    verifier = AsyncMock(return_value=status)
    executor = AsyncMock(return_value="bounded-result")
    monkeypatch.setattr(
        prepared.controller,
        "status_for_manifest",
        verifier,
    )
    monkeypatch.setattr(
        prepared.controller,
        "execute_for_manifest",
        executor,
    )

    assert await prepared.service.status() == status

    def operation() -> str:
        return "value"

    assert await prepared.service._async_deployment_executor(operation) == "bounded-result"
    assert verifier.await_args.args == (prepared._manifest,)
    assert executor.await_args.args == (prepared._manifest, operation)
    await async_engine.dispose()


async def test_prepare_async_builds_default_reader_from_async_postgres_ledger(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    ledger = AsyncPostgresDeploymentLedger(
        async_engine,
        schema="custom_control",
        table="custom_deployments",
        ownership_table="custom_ownership",
    )
    prepared = await _pipeline().prepare_async(
        _Backend(),  # type: ignore[arg-type]
        AsyncPostgresAdvisoryLock(async_engine),
        ledger,
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
    )

    reader = prepared._inspector._ledger
    assert isinstance(reader, AsyncPostgresDeploymentLedgerReader)
    assert reader.connectable is async_engine
    assert reader.schema == "custom_control"
    assert reader.table == "custom_deployments"
    assert reader.ownership_table == "custom_ownership"
    await async_engine.dispose()


async def test_prepare_async_validates_keys_before_planning(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    backend = _Backend()

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    with pytest.raises(ValueError, match="cursor_signing_key"):
        await _pipeline().prepare_async(
            backend,  # type: ignore[arg-type]
            _AsyncLock(),
            _AsyncLedger(),
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            readable_ledger=_ReadableLedger(),
            cursor_signing_key=b"short",
            deployment_identity_key=_DEPLOYMENT_KEY,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_schema_callback_reuses_control_connection_for_same_connectable(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    backend = _Backend()

    @dataclass
    class SameConnectableLock(_AsyncLock):
        connectable: AsyncEngine

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    prepared = await _pipeline().prepare_async(
        backend,  # type: ignore[arg-type]
        SameConnectableLock(async_engine),
        _AsyncLedger(),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(),
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
    )
    control_connection = MagicMock(spec=AsyncConnection)
    control_connection.closed = False
    control_connection.in_transaction.return_value = False

    fingerprint = await prepared.controller._source_schema_inspector(
        prepared._manifest,
        control_connection,
    )

    assert fingerprint == prepared._manifest.program.source_schema_fingerprint
    assert async_primitives["connections"][-1] is control_connection
    assert async_primitives["reflections"][-1][0] is control_connection
    await async_engine.dispose()


async def test_source_connection_restores_idle_borrowed_connection() -> None:
    connection = MagicMock(spec=AsyncConnection)
    connection.closed = False
    connection.in_transaction.side_effect = [False, True]
    connection.rollback = AsyncMock()
    connection.invalidate = AsyncMock()

    async with async_pipeline_module._source_connection(connection):
        pass

    connection.rollback.assert_awaited_once_with()
    connection.invalidate.assert_not_awaited()


async def test_source_connection_finishes_cleanup_before_delivering_cancellation() -> None:
    rollback_started = asyncio.Event()
    allow_rollback = asyncio.Event()
    rollback_finished = False

    async def rollback() -> None:
        nonlocal rollback_finished
        rollback_started.set()
        await allow_rollback.wait()
        rollback_finished = True

    connection = MagicMock(spec=AsyncConnection)
    connection.closed = False
    connection.in_transaction.side_effect = [False, True]
    connection.rollback = AsyncMock(side_effect=rollback)
    connection.invalidate = AsyncMock()

    async def use_connection() -> None:
        async with async_pipeline_module._source_connection(connection):
            pass

    task = asyncio.create_task(use_connection())
    await rollback_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    allow_rollback.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert rollback_finished is True
    connection.invalidate.assert_awaited_once_with()


async def test_async_prepared_facade_awaits_every_control_operation(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    prepared = await _pipeline().prepare_async(
        _Backend(),  # type: ignore[arg-type]
        _AsyncLock(),
        _AsyncLedger(),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(),
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
    )
    status_result = SimpleNamespace(state=PipelineState.RUNNING)
    lifecycle_result = SimpleNamespace(state=PipelineState.RUNNING)
    inspection_result = SimpleNamespace(
        disposition=DeploymentDisposition.APPLY,
        reason_codes=(),
    )
    controller = prepared.controller
    methods = {
        "apply": AsyncMock(return_value="apply"),
        "reset_for_resnapshot": AsyncMock(return_value="reset"),
        "status_for_manifest": AsyncMock(return_value=status_result),
        "start": AsyncMock(return_value=lifecycle_result),
        "pause": AsyncMock(return_value=lifecycle_result),
        "resume": AsyncMock(return_value=lifecycle_result),
        "shutdown": AsyncMock(return_value=lifecycle_result),
        "decommission": AsyncMock(return_value="decommission"),
    }
    for name, method in methods.items():
        monkeypatch.setattr(controller, name, method)
    inspect = AsyncMock(return_value=inspection_result)
    monkeypatch.setattr(prepared._inspector, "inspect", inspect)

    assert await prepared.inspect() is inspection_result
    assert await prepared.apply() == "apply"
    assert (
        await prepared.reset_for_resnapshot(
            destructive_acknowledged=True,
        )
        == "reset"
    )
    assert await prepared.status() is status_result
    assert await prepared.start(resnapshot_acknowledged=True) is lifecycle_result
    assert await prepared.pause() is lifecycle_result
    assert await prepared.resume() is lifecycle_result
    assert await prepared.shutdown(force=True) is lifecycle_result
    assert await prepared.decommission(destructive_acknowledged=True) == "decommission"

    manifest = prepared._manifest
    inspect.assert_awaited_once_with(manifest)
    methods["apply"].assert_awaited_once_with(
        manifest,
        resnapshot_token=None,
    )
    methods["reset_for_resnapshot"].assert_awaited_once_with(
        manifest,
        target_manifest=manifest,
        destructive_acknowledged=True,
    )
    methods["status_for_manifest"].assert_awaited_once_with(manifest)
    methods["start"].assert_awaited_once_with(
        manifest,
        resnapshot_acknowledged=True,
        resnapshot_token=None,
        paused=False,
        wait=True,
        timeout_s=None,
    )
    methods["pause"].assert_awaited_once_with(
        manifest,
        wait=True,
        timeout_s=None,
    )
    methods["resume"].assert_awaited_once_with(
        manifest,
        wait=True,
        timeout_s=None,
    )
    methods["shutdown"].assert_awaited_once_with(
        manifest,
        force=True,
        wait=True,
        timeout_s=None,
    )
    methods["decommission"].assert_awaited_once_with(
        manifest,
        destructive_acknowledged=True,
    )
    await async_engine.dispose()


async def test_async_prepared_reset_rejects_sync_prior(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    prepared = await _pipeline().prepare_async(
        _Backend(),  # type: ignore[arg-type]
        _AsyncLock(),
        _AsyncLedger(),
        generation=1,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        readable_ledger=_ReadableLedger(),
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
    )

    with pytest.raises(TypeError, match="AsyncPrepared"):
        await prepared.reset_for_resnapshot(
            prior=object(),  # type: ignore[arg-type]
            destructive_acknowledged=True,
        )
    await async_engine.dispose()
