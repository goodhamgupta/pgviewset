from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import anyio
import asyncpg
import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from pgviewkit import (
    AsyncExecutionPool,
    AsyncExecutionState,
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
    BackendPipelineIdentity,
    ControllerOwnershipError,
    DeletionResult,
    DeploymentDisposition,
    DeploymentResult,
    FelderaField,
    FelderaSqlType,
    FelderaType,
    LifecycleAction,
    LifecycleResult,
    MaterializedView,
    NativePostgresCdcCapability,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    OutputSchema,
    PipelineNotFoundError,
    PipelineState,
    PipelineStatus,
    PostgresCDCConfig,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    ViewKey,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    postgres_cdc_pipeline_id,
    postgres_cdc_state_is_reset_async,
    quote_postgres_identifier,
    validate_logical_replication_async,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.usefixtures("synthetic_qualified_runtime_registry"),
]

_CURSOR_KEY = b"live-async-surface-cursor-signing-key-v1"
_DEPLOYMENT_KEY = b"live-async-surface-deployment-key-v1"
_BACKEND_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
_RUNTIME_IDENTITY = RuntimeIdentity(
    version="0.324.0",
    revision="live-async-surface",
    build_id="live-async-surface-build",
    platform="linux/amd64",
    image_digest=f"sha256:{'d' * 64}",
)
_STATE_RELATIONS = (
    "etl.replication_state",
    "etl.table_schemas",
    "etl.destination_tables_metadata",
    "etl.replication_progress",
)
_ORDER_TOTALS_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="id",
            data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
        ),
        FelderaField(
            name="amount",
            data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
        ),
    )
)
_DOUBLED_ORDERS_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="id",
            data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
        ),
        FelderaField(
            name="doubled_amount",
            data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
        ),
    )
)


@dataclass
class _CheckoutEvidence:
    active: int = 0
    maximum: int = 0
    checkouts: int = 0
    checkins: int = 0


@dataclass
class _LiveAsyncEnvironment:
    engine: AsyncEngine
    pipeline: NativePostgresPipeline
    schema: str
    control_schema: str
    publication: str
    evidence: _CheckoutEvidence


@dataclass
class _Backend:
    sdk_version: str = "0.324.0"
    hashes: dict[str, str] = field(default_factory=dict)
    state: PipelineState = PipelineState.NOT_FOUND
    version: int = 1
    deploy_calls: int = 0
    status_calls: int = 0
    delete_calls: int = 0
    worker_threads: set[int] = field(default_factory=set)
    deploy_started: threading.Event | None = None
    deploy_release: threading.Event | None = None

    def _worker(self) -> None:
        self.worker_threads.add(threading.get_ident())

    def capabilities(self) -> RuntimeCapabilityReport:
        self._worker()
        return RuntimeCapabilityReport(
            identity=_RUNTIME_IDENTITY,
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="verified by live async integration",
        )

    def runtime_identity(self) -> RuntimeIdentity:
        self._worker()
        return _RUNTIME_IDENTITY

    def status(self, pipeline_name: str) -> PipelineStatus:
        self._worker()
        self.status_calls += 1
        if pipeline_name not in self.hashes:
            raise PipelineNotFoundError(
                "not found",
                operation="status",
                pipeline_name=pipeline_name,
            )
        return PipelineStatus(pipeline_name=pipeline_name, state=self.state)

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        self._worker()
        return self.hashes.get(pipeline_name)

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: Any,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        self._worker()
        if program.name != pipeline_name or self.hashes.get(pipeline_name) != deployment_identity:
            return None
        return BackendPipelineIdentity(_BACKEND_PIPELINE_ID, self.version)

    def deployed_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        self._worker()
        if pipeline_name not in self.hashes:
            return None
        return BackendPipelineIdentity(_BACKEND_PIPELINE_ID, self.version)

    def deploy(
        self,
        program: Any,
        *,
        deployment_identity: str,
        replace: bool,
        wait: bool,
    ) -> DeploymentResult:
        self._worker()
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
            backend_pipeline_id=_BACKEND_PIPELINE_ID,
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
        self._worker()
        previous = self.state
        self.state = target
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
        return self._lifecycle(pipeline_name, LifecycleAction.PAUSE, PipelineState.PAUSED)

    def resume(
        self,
        pipeline_name: str,
        *,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del wait, timeout_s
        return self._lifecycle(pipeline_name, LifecycleAction.RESUME, PipelineState.RUNNING)

    def shutdown(
        self,
        pipeline_name: str,
        *,
        force: bool,
        wait: bool,
        timeout_s: float | None,
    ) -> LifecycleResult:
        del force, wait, timeout_s
        return self._lifecycle(pipeline_name, LifecycleAction.STOP, PipelineState.STOPPED)

    def delete(
        self,
        pipeline_name: str,
        *,
        clear_storage: bool,
        missing_ok: bool,
    ) -> DeletionResult:
        self._worker()
        assert clear_storage is True
        assert missing_ok is False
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
            _BACKEND_PIPELINE_ID,
            self.version,
        )
        return self.delete(
            pipeline_name,
            clear_storage=clear_storage,
            missing_ok=False,
        )


def _connector_uri(database_url: str) -> str:
    return (
        sa.make_url(database_url).set(drivername="postgresql").render_as_string(hide_password=False)
    )


@pytest.fixture
async def live_async_environment(
    postgres_database_url: str,
) -> AsyncIterator[_LiveAsyncEnvironment]:
    engine = create_async_engine(
        postgres_database_url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.25,
        pool_pre_ping=True,
    )
    evidence = _CheckoutEvidence()

    @event.listens_for(engine.sync_engine, "checkout")
    def checkout(*_args: object) -> None:
        evidence.active += 1
        evidence.checkouts += 1
        evidence.maximum = max(evidence.maximum, evidence.active)

    @event.listens_for(engine.sync_engine, "checkin")
    def checkin(*_args: object) -> None:
        evidence.active -= 1
        evidence.checkins += 1

    suffix = uuid.uuid4().hex[:12]
    schema = f"pgviewkit_async_src_{suffix}"
    control_schema = f"pgviewkit_async_ctl_{suffix}"
    publication = f"pgviewkit_async_pub_{suffix}"
    pipeline_name = f"pgviewkit_async_pipeline_{suffix}"
    source_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier('orders')}"
    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_database_url),
        publication=publication,
        source_table=source_table,
    )
    pipeline = NativePostgresPipeline(
        name=pipeline_name,
        sources=(
            NativePostgresSourceBinding.reflected(
                config,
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
    ledger = AsyncPostgresDeploymentLedger(engine, schema=control_schema)
    created_etl = False
    try:
        async with engine.begin() as connection:
            created_etl = (
                await connection.exec_driver_sql("SELECT pg_catalog.to_regnamespace('etl') IS NULL")
            ).scalar_one()
            await connection.exec_driver_sql(f"CREATE SCHEMA {quote_postgres_identifier(schema)}")
            await connection.exec_driver_sql(
                f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL)"
            )
            await connection.exec_driver_sql(f"INSERT INTO {source_table} VALUES (1, 10), (2, 20)")
            for statement in generate_postgres_state_store_setup().statements:
                await connection.exec_driver_sql(statement)
            for relation in _STATE_RELATIONS:
                await connection.exec_driver_sql(
                    f"CREATE TABLE IF NOT EXISTS {relation} "
                    "(pipeline_id BIGINT NOT NULL, payload TEXT)"
                )
            for statement in generate_postgres_setup(config).statements:
                await connection.exec_driver_sql(statement)
            for statement in ledger.setup_statements:
                await connection.exec_driver_sql(statement)
        yield _LiveAsyncEnvironment(
            engine=engine,
            pipeline=pipeline,
            schema=schema,
            control_schema=control_schema,
            publication=publication,
            evidence=evidence,
        )
    finally:
        async with engine.begin() as connection:
            await connection.exec_driver_sql(
                f"DROP PUBLICATION IF EXISTS {quote_postgres_identifier(publication)}"
            )
            await connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(control_schema)} CASCADE"
            )
            await connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )
            if created_etl:
                await connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")
        await engine.dispose()
        assert evidence.active == 0
        assert evidence.checkouts == evidence.checkins


async def _exercise_async_surface(
    environment: _LiveAsyncEnvironment,
    connectable: AsyncEngine | AsyncConnection,
) -> None:
    backend = _Backend()
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=2,
    )
    ledger = AsyncPostgresDeploymentLedger(
        connectable,
        schema=environment.control_schema,
    )
    lock = AsyncPostgresAdvisoryLock(connectable)

    async def resolver(_config: PostgresCDCConfig) -> AsyncEngine | AsyncConnection:
        return connectable

    plan = await environment.pipeline.plan_async(
        backend,  # type: ignore[arg-type]
        generation=1,
        runtime_identity=_RUNTIME_IDENTITY,
        sdk_version=backend.sdk_version,
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        execution_pool=execution_pool,
    )
    assert plan.report.ready is True
    assert plan.report.mutation_free is True
    assert len(plan.report.sources) == 1
    assert len(plan.report.preflight) == 1
    assert plan.report.preflight[0].ok is True

    prepared = await environment.pipeline.prepare_async(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=1,
        runtime_identity=_RUNTIME_IDENTITY,
        sdk_version=backend.sdk_version,
        alpha_accepted=True,
        postgres_connection_resolver=resolver,
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
        execution_pool=execution_pool,
    )
    assert prepared.report.ready is True
    assert (await prepared.inspect()).disposition is DeploymentDisposition.APPLY

    deploy_started = threading.Event()
    deploy_release = threading.Event()
    backend.deploy_started = deploy_started
    backend.deploy_release = deploy_release
    apply_task = asyncio.create_task(prepared.apply())
    assert await anyio.to_thread.run_sync(deploy_started.wait, 2)
    apply_task.cancel()
    await anyio.lowlevel.checkpoint()
    assert not apply_task.done()
    deploy_release.set()
    with pytest.raises(asyncio.CancelledError):
        await apply_task

    retry = await prepared.apply()
    assert retry.applied is False
    assert retry.generation == 1
    assert backend.deploy_calls == 1
    idempotent_operation_id = str(uuid.uuid4())
    caller_keyed = await prepared.apply(operation_id=idempotent_operation_id)
    assert caller_keyed.applied is False
    assert caller_keyed.operation_id == idempotent_operation_id
    receipt = await ledger.inspect_completion(idempotent_operation_id)
    assert receipt is not None
    assert receipt.deployment_result == caller_keyed
    backend_observations = (backend.deploy_calls, backend.status_calls)
    replayed = await prepared.apply(operation_id=idempotent_operation_id)
    assert replayed == caller_keyed
    assert (backend.deploy_calls, backend.status_calls) == backend_observations
    assert (await prepared.inspect()).disposition is DeploymentDisposition.NOOP
    assert (await prepared.status()).state is PipelineState.STOPPED
    assert (
        await prepared.start(
            resnapshot_acknowledged=True,
            wait=True,
            timeout_s=2,
        )
    ).state is PipelineState.RUNNING
    assert (await prepared.pause(timeout_s=2)).state is PipelineState.PAUSED
    assert (await prepared.resume(timeout_s=2)).state is PipelineState.RUNNING
    assert (
        await prepared.shutdown(
            force=True,
            wait=True,
            timeout_s=2,
        )
    ).state is PipelineState.STOPPED

    config = environment.pipeline.sources[0].config
    pipeline_id = postgres_cdc_pipeline_id(config)
    signed_pipeline_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)

    async def seed_nonempty_connector_state(connection: AsyncConnection) -> None:
        for relation in _STATE_RELATIONS:
            await connection.execute(
                sa.text(
                    f"INSERT INTO {relation} (pipeline_id, payload) "
                    "VALUES (:pipeline_id, 'generation-one-state')"
                ),
                {"pipeline_id": signed_pipeline_id},
            )

    if isinstance(connectable, AsyncConnection):
        async with connectable.begin():
            await seed_nonempty_connector_state(connectable)
        assert connectable.in_transaction() is False
    else:
        async with connectable.begin() as state_connection:
            await seed_nonempty_connector_state(state_connection)
    assert not await postgres_cdc_state_is_reset_async(connectable, (config,))

    upgraded_pipeline = NativePostgresPipeline(
        name=environment.pipeline.name,
        sources=environment.pipeline.sources,
        views=(
            *environment.pipeline.views,
            MaterializedView(
                name="doubled_orders",
                query="SELECT id, amount * 2 AS doubled_amount FROM orders_input",
                key=ViewKey(("id",)),
                output_schema=_DOUBLED_ORDERS_OUTPUT_SCHEMA,
            ),
        ),
    )
    generation_two = await upgraded_pipeline.prepare_async(
        backend,  # type: ignore[arg-type]
        lock,
        ledger,
        generation=2,
        runtime_identity=_RUNTIME_IDENTITY,
        sdk_version=backend.sdk_version,
        alpha_accepted=True,
        resnapshot_acknowledged=True,
        postgres_connection_resolver=resolver,
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
        execution_pool=execution_pool,
    )
    transition = await generation_two.reset_for_resnapshot(
        prior=prepared,
        destructive_acknowledged=True,
    )
    assert await postgres_cdc_state_is_reset_async(connectable, (config,))
    if isinstance(connectable, AsyncConnection):
        assert connectable.closed is False
        assert connectable.in_transaction() is False

    advanced = await generation_two.apply(resnapshot_token=transition)
    assert advanced.applied is True
    assert advanced.generation == 2
    assert (
        await generation_two.start(
            resnapshot_acknowledged=True,
            resnapshot_token=transition,
            timeout_s=2,
        )
    ).state is PipelineState.RUNNING
    assert (
        await generation_two.shutdown(
            force=True,
            timeout_s=2,
        )
    ).state is PipelineState.STOPPED
    deleted = await generation_two.decommission(destructive_acknowledged=True)
    assert deleted.existed is True
    if isinstance(connectable, AsyncConnection):
        assert connectable.closed is False
        assert connectable.in_transaction() is False
        assert (await connectable.execute(sa.text("SELECT 1"))).scalar_one() == 1
        await connectable.rollback()
        assert connectable.in_transaction() is False
    repeated = await generation_two.decommission(destructive_acknowledged=True)
    assert repeated.existed is False
    assert backend.delete_calls == 1
    assert backend.deploy_calls == 2
    assert backend.worker_threads
    assert threading.get_ident() not in backend.worker_threads
    await prepared.aclose(timeout_s=2)
    await generation_two.aclose(timeout_s=2)
    assert prepared.state is AsyncExecutionState.CLOSED
    assert generation_two.state is AsyncExecutionState.CLOSED
    await execution_pool.aclose(timeout_s=2)
    assert execution_pool.state is AsyncExecutionState.CLOSED


@pytest.mark.parametrize("borrowed", [False, True], ids=["engine", "borrowed-connection"])
async def test_async_facade_pool_size_one_never_second_checkouts(
    live_async_environment: _LiveAsyncEnvironment,
    borrowed: bool,
) -> None:
    engine = live_async_environment.engine
    before = live_async_environment.evidence.checkouts
    if borrowed:
        async with engine.connect() as connection:
            await _exercise_async_surface(live_async_environment, connection)
            assert connection.closed is False
            assert connection.in_transaction() is False
            assert live_async_environment.evidence.active == 1
    else:
        await _exercise_async_surface(live_async_environment, engine)
        assert live_async_environment.evidence.active == 0

    assert live_async_environment.evidence.maximum == 1
    assert live_async_environment.evidence.checkouts > before


async def test_asyncpg_validation_decodes_replica_identity_as_text(
    live_async_environment: _LiveAsyncEnvironment,
    postgres_database_url: str,
) -> None:
    uri = _connector_uri(postgres_database_url)
    config = PostgresCDCConfig(
        uri=uri,
        publication=live_async_environment.publication,
        source_table=(
            f"{quote_postgres_identifier(live_async_environment.schema)}."
            f"{quote_postgres_identifier('orders')}"
        ),
    )
    connection = await asyncpg.connect(uri)
    try:
        report = await validate_logical_replication_async(connection, config)
        replica_identity = next(
            check for check in report.checks if check.code == "replica_identity_full"
        )
        assert replica_identity.passed is True
        assert connection.is_in_transaction() is False
    finally:
        await connection.close()


async def test_live_async_advisory_contention_uses_distinct_sessions(
    postgres_database_url: str,
) -> None:
    first_engine = create_async_engine(
        postgres_database_url,
        pool_size=1,
        max_overflow=0,
    )
    second_engine = create_async_engine(
        postgres_database_url,
        pool_size=1,
        max_overflow=0,
    )
    pipeline_name = f"pgviewkit_async_contention_{uuid.uuid4().hex}"
    try:
        first = AsyncPostgresAdvisoryLock(first_engine)
        second = AsyncPostgresAdvisoryLock(second_engine)
        async with first.acquire(pipeline_name):
            with pytest.raises(ControllerOwnershipError, match="another controller"):
                async with second.acquire(pipeline_name):
                    pytest.fail("a distinct PostgreSQL session bypassed the async advisory lock")
        async with second.acquire(pipeline_name):
            pass
    finally:
        await first_engine.dispose()
        await second_engine.dispose()
