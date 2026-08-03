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
from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionPool,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
)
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
    RuntimeQualificationReason,
)
from pgviewkit.controller import PostgresResnapshotToken
from pgviewkit.inspection import (
    DeploymentDisposition,
    DeploymentLedgerObservation,
    LedgerObservationState,
)
from pgviewkit.models import MaterializedView, PipelineState, PipelineStatus
from pgviewkit.pipeline import (
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    PreparationBlocker,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    validate_logical_replication,
)
from pgviewkit.schema import (
    FelderaField,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
    ViewKey,
)
from pgviewkit.service import PGViewServiceState, StreamingWorkerOwnership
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
    image_digest=f"sha256:{'c' * 64}",
)

pytestmark = pytest.mark.usefixtures("synthetic_qualified_runtime_registry")
_BACKEND_IDENTITY = BackendPipelineIdentity(
    pipeline_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
    pipeline_version=1,
)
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
        "source_relfilenode": 16_387,
        "source_reltablespace": 0,
        "source_relpersistence": "p",
        "publication_oid": 16_386,
        "publication_membership_oid": 16_388,
        "truncate_guard_source_owner_oid": 10_001,
        "truncate_guard_trigger_oid": 16_389,
        "truncate_guard_trigger_relid": 16_385,
        "truncate_guard_trigger_name": "pgviewkit_no_truncate_86a1f739f809",
        "truncate_guard_trigger_function_oid": 16_390,
        "truncate_guard_trigger_type": 34,
        "truncate_guard_trigger_enabled": "A",
        "truncate_guard_trigger_is_internal": False,
        "truncate_guard_trigger_argument_count": 0,
        "truncate_guard_trigger_qualifier": None,
        "truncate_guard_trigger_definition": "CREATE TRIGGER exact_guard",
        "truncate_guard_trigger_exact_shape": True,
        "truncate_guard_trigger_function_dependency_count": 1,
        "truncate_guard_function_oid": 16_390,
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
                key=ViewKey(("id",)),
                output_schema=_ORDER_TOTALS_OUTPUT_SCHEMA,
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
    async def inspect_transition(self, *_args: Any, **_kwargs: Any) -> Any:
        return None

    async def inspect_transition_on_connection(self, *_args: Any, **_kwargs: Any) -> Any:
        return None

    async def inspect_completion(self, *_args: Any, **_kwargs: Any) -> Any:
        return None

    async def inspect_completion_on_connection(self, *_args: Any, **_kwargs: Any) -> Any:
        return None

    async def begin_transition(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

    async def advance_transition(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

    async def poison_transition(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

    async def begin_transition_on_connection(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

    async def advance_transition_on_connection(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

    async def poison_transition_on_connection(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("transition journal is not used while preparing")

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
async def execution_pool() -> AsyncIterator[AsyncExecutionPool]:
    pool = AsyncExecutionPool()
    try:
        yield pool
    finally:
        await pool.aclose(timeout_s=1)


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
        timeout_s: float = 30.0,
    ):
        state["preflights"].append((connection, config, raise_on_error, timeout_s))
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
    execution_pool: AsyncExecutionPool,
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
        execution_pool=execution_pool,
    )
    second = await _pipeline().plan_async(
        backend,  # type: ignore[arg-type]
        generation=2,
        runtime_identity=_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
        execution_pool=execution_pool,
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


async def test_plan_async_rejects_verified_but_unqualified_runtime(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del async_primitives
    backend = _Backend()
    unqualified_identity = _IDENTITY.model_copy(update={"image_digest": f"sha256:{'e' * 64}"})

    def unqualified() -> RuntimeCapabilityReport:
        return RuntimeCapabilityReport(
            identity=unqualified_identity,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="probe succeeded but runtime is not qualified",
        )

    monkeypatch.setattr(backend, "capabilities", unqualified)

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    plan = await _pipeline().plan_async(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=unqualified_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        execution_pool=execution_pool,
    )

    assert plan.report.ready is False
    assert plan.report.blockers == (PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED,)
    assert plan.report.qualification_reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME
    await async_engine.dispose()


@pytest.mark.parametrize("mixed_component", ["resolver", "lock", "ledger", "reader"])
async def test_prepare_async_rejects_mixed_mode_before_external_reads(
    mixed_component: str,
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
            execution_pool=execution_pool,
            readable_ledger=reader,
            cursor_signing_key=_CURSOR_KEY,
            deployment_identity_key=_DEPLOYMENT_KEY,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


@pytest.mark.parametrize(
    "method_name",
    [
        "inspect_transition",
        "inspect_transition_on_connection",
        "inspect_completion",
        "inspect_completion_on_connection",
        "begin_transition",
        "begin_transition_on_connection",
        "advance_transition",
        "advance_transition_on_connection",
        "poison_transition",
        "poison_transition_on_connection",
    ],
)
async def test_prepare_async_rejects_sync_recovery_ledger_methods_before_io(
    method_name: str,
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
) -> None:
    backend = _Backend()
    ledger = _AsyncLedger()
    setattr(ledger, method_name, lambda *_args, **_kwargs: None)

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    with pytest.raises(TypeError, match=rf"ledger\.{method_name} must be an async method"):
        await _pipeline().prepare_async(
            backend,  # type: ignore[arg-type]
            _AsyncLock(),
            ledger,
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            execution_pool=execution_pool,
            readable_ledger=_ReadableLedger(),
            cursor_signing_key=_CURSOR_KEY,
            deployment_identity_key=_DEPLOYMENT_KEY,
        )

    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_plan_async_rejects_async_resolver_returning_sync_engine(
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
            execution_pool=execution_pool,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    sync_engine.dispose()


async def test_prepare_async_rejects_nonidentical_source_connection_from_control_pool(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
            execution_pool=execution_pool,
            readable_ledger=_ReadableLedger(),
            cursor_signing_key=_CURSOR_KEY,
            deployment_identity_key=_DEPLOYMENT_KEY,
        )
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_prepare_async_wires_separate_runner_budgets_and_async_service_callbacks(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _Backend()
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=3,
        max_observation_concurrency=1,
    )

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    streaming_ownership = StreamingWorkerOwnership.unary_only("async-api-worker")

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
        execution_pool=execution_pool,
        backend_observation_timeout_s=0.25,
        streaming_worker_ownership=streaming_ownership,
    )

    assert isinstance(prepared, AsyncPreparedNativePostgresPipeline)
    assert "never-print" not in repr(prepared)
    assert prepared._controller._runner is prepared._mutation_runner
    assert prepared._controller._observation_runner is prepared._observation_runner
    assert prepared._controller._backend_observation_timeout_s == 0.25
    assert prepared._controller._database_timeout_s == 30.0
    assert prepared._inspector._runner is prepared._observation_runner
    assert prepared._mutation_runner is not prepared._observation_runner
    assert prepared._mutation_runner.max_concurrency == 3
    assert prepared._observation_runner.max_concurrency == 1
    assert prepared.service.streaming_worker_ownership is streaming_ownership
    assert prepared.service._observation_timeout_s == 0.25
    assert prepared._inspector._backend_timeout_s == 0.25
    assert prepared.service._deployment_verifier is None
    assert prepared.service._deployment_executor is None
    assert prepared.service._async_deployment_verifier is not None
    assert prepared.service._async_deployment_executor is None

    status = PipelineStatus(
        pipeline_name="orders_pipeline",
        state=PipelineState.RUNNING,
    )
    verifier = AsyncMock(return_value=status)
    executor = AsyncMock(return_value="bounded-result")
    monkeypatch.setattr(
        prepared._controller,
        "status_for_manifest",
        verifier,
    )

    assert await prepared.service.status() == status
    assert verifier.await_args.args == (prepared._manifest,)
    executor.assert_not_awaited()
    async with prepared as entered:
        assert entered is prepared
        assert prepared.state is AsyncExecutionState.OPEN
    assert prepared.state is AsyncExecutionState.CLOSED
    assert prepared.service.state is PGViewServiceState.CLOSED
    await prepared.aclose()
    assert execution_pool.state is AsyncExecutionState.OPEN
    assert execution_pool.active_leases == 0
    await execution_pool.aclose()
    await async_engine.dispose()


async def test_prepared_context_manager_preserves_body_error_when_close_fails(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    execution_pool: AsyncExecutionPool,
) -> None:
    del async_primitives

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
        execution_pool=execution_pool,
    )
    close_calls = 0

    async def failing_close(
        selected: AsyncPreparedNativePostgresPipeline,
        *,
        timeout_s: float = 30.0,
    ) -> None:
        del timeout_s
        nonlocal close_calls
        assert selected is prepared
        close_calls += 1
        raise RuntimeError("synthetic close failure")

    body_error = ValueError("synthetic body failure")
    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncPreparedNativePostgresPipeline, "aclose", failing_close)

            with pytest.raises(ValueError, match="synthetic body failure") as raised:
                async with prepared:
                    raise body_error
            assert raised.value is body_error

            with pytest.raises(RuntimeError, match="synthetic close failure"):
                async with prepared:
                    pass
        assert close_calls == 2
    finally:
        await prepared.aclose()
        await async_engine.dispose()


async def test_plan_async_bounds_blackholed_runtime_capability_observation(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    execution_pool: AsyncExecutionPool,
) -> None:
    backend = _Backend()
    started = threading.Event()
    release = threading.Event()

    def blackhole() -> RuntimeCapabilityReport:
        started.set()
        assert release.wait(timeout=5)
        return RuntimeCapabilityReport(
            identity=_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="released",
        )

    monkeypatch.setattr(backend, "capabilities", blackhole)

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    try:
        plan = await _pipeline().plan_async(
            backend,  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            execution_pool=execution_pool,
            backend_timeout_s=0.02,
        )
        assert started.is_set()
        assert plan.report.ready is False
        assert PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED in plan.report.blockers
    finally:
        release.set()
        await async_engine.dispose()


async def test_failed_plan_leaves_timed_out_worker_reachable_from_application_pool(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del async_primitives
    backend = _Backend()
    execution_pool = AsyncExecutionPool(max_observation_concurrency=1)
    started = threading.Event()
    release = threading.Event()
    observed_lease_counts: list[int] = []

    def blackhole() -> RuntimeCapabilityReport:
        observed_lease_counts.append(execution_pool.active_leases)
        started.set()
        assert release.wait(timeout=5)
        return RuntimeCapabilityReport(
            identity=_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="released",
        )

    def fail_report(**_kwargs: Any) -> Any:
        raise RuntimeError("report construction failed")

    monkeypatch.setattr(backend, "capabilities", blackhole)
    monkeypatch.setattr(async_pipeline_module, "NativePostgresPreparationReport", fail_report)

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    try:
        with pytest.raises(RuntimeError, match="report construction failed"):
            await _pipeline().plan_async(
                backend,  # type: ignore[arg-type]
                generation=1,
                runtime_identity=_IDENTITY,
                sdk_version="0.324.0",
                alpha_accepted=True,
                postgres_connection_resolver=resolver,
                execution_pool=execution_pool,
                backend_timeout_s=0.02,
            )
        assert started.is_set()
        assert observed_lease_counts == [1]
        assert execution_pool.active_leases == 0
        assert execution_pool.active_workers == 1
        with pytest.raises(AsyncExecutionTimeoutError):
            await execution_pool.aclose(timeout_s=0.02)
    finally:
        release.set()
        for _ in range(100):
            if execution_pool.active_workers == 0:
                break
            await asyncio.sleep(0.001)
        await execution_pool.aclose(timeout_s=0.5)
        await async_engine.dispose()


@pytest.mark.parametrize("backend_timeout_s", [0, -1, float("inf"), float("nan"), True])
async def test_plan_async_rejects_invalid_backend_deadline_before_source_io(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    backend_timeout_s: float,
    execution_pool: AsyncExecutionPool,
) -> None:
    resolver_calls = 0

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        nonlocal resolver_calls
        resolver_calls += 1
        return async_engine

    with pytest.raises(ValueError, match="positive finite"):
        await _pipeline().plan_async(
            _Backend(),  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            execution_pool=execution_pool,
            backend_timeout_s=backend_timeout_s,
        )
    assert resolver_calls == 0
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_plan_async_bounds_blackholed_source_resolver(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
) -> None:
    backend = _Backend()
    resolver_started = asyncio.Event()

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        resolver_started.set()
        await asyncio.Event().wait()
        return async_engine  # pragma: no cover - cancelled blackhole

    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await _pipeline().plan_async(
            backend,  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            execution_pool=execution_pool,
            database_timeout_s=0.02,
        )
    assert resolver_started.is_set()
    assert raised.value.operation == "PostgreSQL source preparation"
    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


@pytest.mark.parametrize("database_timeout_s", [0, -1, float("inf"), float("nan"), True])
async def test_plan_async_rejects_invalid_database_deadline_before_source_io(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    database_timeout_s: float,
    execution_pool: AsyncExecutionPool,
) -> None:
    resolver_calls = 0

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        nonlocal resolver_calls
        resolver_calls += 1
        return async_engine

    with pytest.raises(ValueError, match="positive finite"):
        await _pipeline().plan_async(
            _Backend(),  # type: ignore[arg-type]
            generation=1,
            runtime_identity=_IDENTITY,
            sdk_version="0.324.0",
            alpha_accepted=True,
            postgres_connection_resolver=resolver,
            execution_pool=execution_pool,
            database_timeout_s=database_timeout_s,
        )
    assert resolver_calls == 0
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_hung_inspection_worker_cannot_starve_controller_budget(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _Backend()
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=1,
        max_observation_concurrency=1,
    )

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
        execution_pool=execution_pool,
        backend_observation_timeout_s=0.02,
    )
    started = threading.Event()
    release = threading.Event()
    mutation_ran = threading.Event()

    def blackhole() -> RuntimeCapabilityReport:
        started.set()
        assert release.wait(timeout=5)
        return RuntimeCapabilityReport(
            identity=_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="released",
        )

    monkeypatch.setattr(backend, "capabilities", blackhole)
    try:
        await prepared.inspect()
        assert started.is_set()
        assert prepared._observation_runner.active_workers == 1

        async def status_for_manifest(_manifest: object) -> PipelineStatus:
            await prepared._mutation_runner.run(mutation_ran.set)
            return PipelineStatus(
                pipeline_name="orders_pipeline",
                state=PipelineState.RUNNING,
            )

        monkeypatch.setattr(prepared._controller, "status_for_manifest", status_for_manifest)
        assert (await prepared.status()).state is PipelineState.RUNNING
        assert mutation_ran.is_set()
        assert prepared._mutation_runner.active_workers == 0

        await prepared.aclose(timeout_s=0.1)
        assert prepared.state is AsyncExecutionState.CLOSED
        assert execution_pool.state is AsyncExecutionState.OPEN
        assert execution_pool.active_workers == 1
        with pytest.raises(AsyncExecutionTimeoutError) as raised:
            await execution_pool.aclose(timeout_s=0.02)
        assert raised.value.active_workers == 1
        assert execution_pool.state is AsyncExecutionState.DRAINING
    finally:
        release.set()

    for _ in range(100):
        if prepared._observation_runner.active_workers == 0:
            break
        await asyncio.sleep(0.001)
    await execution_pool.aclose(timeout_s=0.5)
    assert execution_pool.state is AsyncExecutionState.CLOSED
    await async_engine.dispose()


async def test_prepared_close_waits_for_multistep_mutation_and_is_cancellation_safe(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _Backend()
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=1,
        max_observation_concurrency=1,
    )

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
        execution_pool=execution_pool,
    )
    first_started = threading.Event()
    first_release = threading.Event()
    steps: list[str] = []
    result = object()

    def first_step() -> None:
        steps.append("first-started")
        first_started.set()
        assert first_release.wait(timeout=5)
        steps.append("first-finished")

    async def multistep_apply(*_args: object, **_kwargs: object) -> object:
        await prepared._mutation_runner.run(first_step)
        await prepared._mutation_runner.run(steps.append, "second")
        return result

    monkeypatch.setattr(prepared._controller, "apply", multistep_apply)
    apply_task = asyncio.create_task(prepared.apply())
    await asyncio.wait_for(asyncio.to_thread(first_started.wait), timeout=1)

    close_task = asyncio.create_task(prepared.aclose(timeout_s=1))
    for _ in range(100):
        if prepared.state is AsyncExecutionState.DRAINING:
            break
        await asyncio.sleep(0.001)
    assert prepared.state is AsyncExecutionState.DRAINING
    assert close_task.done() is False
    with pytest.raises(AsyncExecutionClosedError):
        await prepared.status()

    close_task.cancel()
    await asyncio.sleep(0.01)
    assert close_task.done() is False
    first_release.set()
    assert await apply_task is result
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert steps == ["first-started", "first-finished", "second"]
    assert prepared.state is AsyncExecutionState.CLOSED
    assert prepared._mutation_runner.state is AsyncExecutionState.OPEN
    assert prepared._observation_runner.state is AsyncExecutionState.OPEN
    assert prepared.service.state is PGViewServiceState.CLOSED
    await prepared.aclose()
    await execution_pool.aclose()
    assert prepared._mutation_runner.state is AsyncExecutionState.CLOSED
    assert prepared._observation_runner.state is AsyncExecutionState.CLOSED
    await async_engine.dispose()


async def test_two_prepared_facades_share_pool_without_cross_closing(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del async_primitives
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=2,
    )

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine:
        return async_engine

    first = await _pipeline().prepare_async(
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
        execution_pool=execution_pool,
    )
    second = await _pipeline().prepare_async(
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
        execution_pool=execution_pool,
    )
    inspection = SimpleNamespace(
        disposition=DeploymentDisposition.NOOP,
        reason_codes=(),
    )
    monkeypatch.setattr(second._inspector, "inspect", AsyncMock(return_value=inspection))
    try:
        assert execution_pool.active_leases == 2
        assert first._mutation_runner is second._mutation_runner
        assert first._observation_runner is second._observation_runner
        await first.aclose()
        assert execution_pool.state is AsyncExecutionState.OPEN
        assert execution_pool.active_leases == 1
        assert first.state is AsyncExecutionState.CLOSED
        assert second.state is AsyncExecutionState.OPEN
        assert await second.inspect() is inspection
    finally:
        await first.aclose()
        await second.aclose()
        await execution_pool.aclose()
        await async_engine.dispose()


async def test_pool_close_waits_for_prepared_lifetime_lease(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
) -> None:
    del async_primitives
    execution_pool = AsyncExecutionPool()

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
        execution_pool=execution_pool,
    )
    close_task = asyncio.create_task(execution_pool.aclose(timeout_s=1))
    for _ in range(100):
        if execution_pool.state is AsyncExecutionState.DRAINING:
            break
        await asyncio.sleep(0.001)
    assert execution_pool.state is AsyncExecutionState.DRAINING
    assert execution_pool.active_leases == 1
    assert close_task.done() is False

    await prepared.aclose()
    await close_task
    assert prepared.state is AsyncExecutionState.CLOSED
    assert execution_pool.state is AsyncExecutionState.CLOSED
    await async_engine.dispose()


async def test_prepared_close_race_allows_admitted_service_verifier_to_finish(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del async_primitives
    execution_pool = AsyncExecutionPool()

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
        execution_pool=execution_pool,
    )
    verifier_started = asyncio.Event()
    allow_verifier = asyncio.Event()
    status = PipelineStatus(
        pipeline_name="orders_pipeline",
        state=PipelineState.RUNNING,
    )

    async def status_for_manifest(_manifest: object) -> PipelineStatus:
        verifier_started.set()
        await allow_verifier.wait()
        return status

    monkeypatch.setattr(prepared._controller, "status_for_manifest", status_for_manifest)
    status_task = asyncio.create_task(prepared.service.status())
    await verifier_started.wait()
    assert prepared._operation_gate.active_operations == 0

    first_close = asyncio.create_task(prepared.aclose(timeout_s=1))
    second_close = asyncio.create_task(prepared.aclose(timeout_s=1))
    for _ in range(100):
        if prepared.state is AsyncExecutionState.DRAINING:
            break
        await asyncio.sleep(0.001)
    assert prepared.state is AsyncExecutionState.DRAINING
    assert first_close.done() is False
    assert second_close.done() is False

    allow_verifier.set()
    assert await status_task is status
    await asyncio.gather(first_close, second_close)
    assert prepared.state is AsyncExecutionState.CLOSED
    assert execution_pool.active_leases == 0
    assert execution_pool.state is AsyncExecutionState.OPEN
    await execution_pool.aclose()
    await async_engine.dispose()


async def test_prepare_async_builds_default_reader_from_async_postgres_ledger(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
        execution_pool=execution_pool,
    )

    reader = prepared._inspector._ledger
    assert isinstance(reader, AsyncPostgresDeploymentLedgerReader)
    assert reader.connectable is async_engine
    assert reader.schema == "custom_control"
    assert reader.table == "custom_deployments"
    assert reader.ownership_table == "custom_ownership"
    await prepared.aclose()
    await async_engine.dispose()


async def test_prepare_async_validates_keys_before_planning(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
            execution_pool=execution_pool,
        )
    assert backend.reads == []
    assert async_primitives["connections"] == []
    await async_engine.dispose()


async def test_schema_callback_reuses_control_connection_for_same_connectable(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
        execution_pool=execution_pool,
    )
    control_connection = MagicMock(spec=AsyncConnection)
    control_connection.closed = False
    control_connection.in_transaction.return_value = False

    fingerprint = await prepared._controller._source_schema_inspector(
        prepared._manifest,
        control_connection,
    )

    assert fingerprint == prepared._manifest.program.source_schema_fingerprint
    assert async_primitives["connections"][-1] is control_connection
    assert async_primitives["reflections"][-1][0] is control_connection
    await prepared.aclose()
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


async def test_source_connection_finishes_successful_rollback_before_cancellation() -> None:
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
    connection.invalidate.assert_not_awaited()


async def test_async_prepared_facade_awaits_every_control_operation(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    execution_pool: AsyncExecutionPool,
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
        execution_pool=execution_pool,
    )
    status_result = SimpleNamespace(state=PipelineState.RUNNING)
    lifecycle_result = SimpleNamespace(state=PipelineState.RUNNING)
    inspection_result = SimpleNamespace(
        disposition=DeploymentDisposition.APPLY,
        reason_codes=(),
    )
    transition_result = SimpleNamespace(operation_id="recovery-operation")
    controller = prepared._controller
    methods = {
        "inspect_transition": AsyncMock(return_value=transition_result),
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
    assert await prepared.inspect_transition() is transition_result
    resnapshot_token = MagicMock(spec=PostgresResnapshotToken)
    assert (
        await prepared.apply(
            resnapshot_token=resnapshot_token,
            resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
            expected_owner_epoch=7,
            expected_state_epoch=11,
        )
        == "apply"
    )
    assert (
        await prepared.reset_for_resnapshot(
            destructive_acknowledged=True,
            resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
            expected_owner_epoch=7,
            expected_state_epoch=11,
        )
        == "reset"
    )
    assert await prepared.status() is status_result
    assert await prepared.start(resnapshot_acknowledged=True) is lifecycle_result
    assert await prepared.pause() is lifecycle_result
    assert await prepared.resume() is lifecycle_result
    assert await prepared.shutdown(force=True) is lifecycle_result
    assert (
        await prepared.decommission(
            destructive_acknowledged=True,
            resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
            expected_owner_epoch=7,
            expected_state_epoch=11,
        )
        == "decommission"
    )

    manifest = prepared._manifest
    inspect.assert_awaited_once_with(manifest)
    methods["inspect_transition"].assert_awaited_once_with(manifest.program.name)
    methods["apply"].assert_awaited_once_with(
        manifest,
        resnapshot_token=resnapshot_token,
        operation_id=None,
        resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
        expected_owner_epoch=7,
        expected_state_epoch=11,
    )
    methods["reset_for_resnapshot"].assert_awaited_once_with(
        manifest,
        target_manifest=manifest,
        destructive_acknowledged=True,
        operation_id=None,
        resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
        expected_owner_epoch=7,
        expected_state_epoch=11,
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
        operation_id=None,
        resume_operation_id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
        expected_owner_epoch=7,
        expected_state_epoch=11,
    )
    await prepared.aclose()
    await async_engine.dispose()


async def test_async_prepared_reset_rejects_sync_prior(
    async_engine: AsyncEngine,
    async_primitives: dict[str, list[Any]],
    execution_pool: AsyncExecutionPool,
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
        execution_pool=execution_pool,
    )

    with pytest.raises(TypeError, match="AsyncPrepared"):
        await prepared.reset_for_resnapshot(
            prior=object(),  # type: ignore[arg-type]
            destructive_acknowledged=True,
        )
    await prepared.aclose()
    await async_engine.dispose()
