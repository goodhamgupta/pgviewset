from __future__ import annotations

import asyncio
import contextvars
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from uuid import UUID

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import pgviewkit.async_postgres as async_postgres
from pgviewkit._async import BoundedSyncRunner, complete_async_call
from pgviewkit.async_postgres import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
)
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.controller import (
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    StaleDeploymentGenerationError,
)
from tests.integration.conftest import (
    postgres_database_url as _postgres_database_url,
)

postgres_database_url = _postgres_database_url

PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
OTHER_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ac"
MANIFEST = "a" * 64
OTHER_MANIFEST = "b" * 64


async def test_completion_helper_preserves_cancellation_over_late_child_failure() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def fail_late() -> None:
        started.set()
        await release.wait()
        raise RuntimeError("late cleanup failure")

    task = asyncio.create_task(complete_async_call(fail_late))
    await started.wait()
    task.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task


class _Result:
    def __init__(
        self,
        *,
        scalar: object = None,
        one: Mapping[str, object] | None = None,
        many: tuple[Mapping[str, object], ...] = (),
        rowcount: int = -1,
    ) -> None:
        self._scalar = scalar
        self._one = one
        self._many = many
        self.rowcount = rowcount

    def scalar_one(self) -> object:
        return self._scalar

    def mappings(self) -> _Result:
        return self

    def one_or_none(self) -> Mapping[str, object] | None:
        return self._one

    def all(self) -> tuple[Mapping[str, object], ...]:
        return self._many


@dataclass
class _Store:
    deployments: dict[str, dict[str, object]] = field(default_factory=dict)
    ownership: dict[int, dict[str, object]] = field(default_factory=dict)
    locks: dict[int, int] = field(default_factory=dict)
    next_pid: int = 4100


class _Transaction:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.is_active = True
        self._deployments = deepcopy(connection.store.deployments)
        self._ownership = deepcopy(connection.store.ownership)

    async def commit(self) -> None:
        await self.connection._finish_transaction(commit=True)
        self.is_active = False

    async def rollback(self) -> None:
        await self.connection._finish_transaction(commit=False)
        self.is_active = False
        self.connection.store.deployments = self._deployments
        self.connection.store.ownership = self._ownership


class _Connection:
    def __init__(self, store: _Store) -> None:
        self.store = store
        self.pid = store.next_pid
        store.next_pid += 1
        self.closed = False
        self.close_count = 0
        self.invalidate_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.executions: list[tuple[str, dict[str, object], int]] = []
        self.transaction: _Transaction | None = None
        self.fail_sql: str | None = None
        self.fail_commit_at: int | None = None
        self.fail_rollback = False
        self.fail_close = False
        self.unlock_false = False
        self.block_sql: str | None = None
        self.block_started = asyncio.Event()
        self.block_release = asyncio.Event()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.close_release.set()

    def in_transaction(self) -> bool:
        return self.transaction is not None and self.transaction.is_active

    async def begin(self) -> _Transaction:
        if self.in_transaction():
            raise RuntimeError("already in transaction")
        self.transaction = _Transaction(self)
        return self.transaction

    async def _finish_transaction(self, *, commit: bool) -> None:
        if commit:
            self.commit_count += 1
            if self.fail_commit_at == self.commit_count:
                raise RuntimeError("secret commit failure")
        else:
            self.rollback_count += 1
            if self.fail_rollback:
                raise RuntimeError("secret rollback failure")
        if self.transaction is not None:
            self.transaction.is_active = False
        self.transaction = None

    async def commit(self) -> None:
        await self._finish_transaction(commit=True)

    async def rollback(self) -> None:
        transaction = self.transaction
        if transaction is None:
            return
        await transaction.rollback()

    async def invalidate(self) -> None:
        self.invalidate_count += 1
        for key, pid in tuple(self.store.locks.items()):
            if pid == self.pid:
                del self.store.locks[key]
        self.transaction = None

    async def close(self) -> None:
        self.close_started.set()
        await self.close_release.wait()
        self.close_count += 1
        self.closed = True
        for key, pid in tuple(self.store.locks.items()):
            if pid == self.pid:
                del self.store.locks[key]
        if self.fail_close:
            raise RuntimeError("secret close failure")

    async def execute(
        self,
        statement: object,
        parameters: Mapping[str, object] | None = None,
    ) -> _Result:
        if not self.in_transaction():
            self.transaction = _Transaction(self)
        sql = str(statement)
        bound = dict(parameters or {})
        self.executions.append((sql, bound, self.pid))
        if self.block_sql and self.block_sql in sql:
            self.block_started.set()
            await self.block_release.wait()
        if self.fail_sql and self.fail_sql in sql:
            raise RuntimeError("postgresql://admin:secret@example.invalid/private")

        if "pg_try_advisory_lock" in sql:
            key = int(bound["key"])
            owner = self.store.locks.get(key)
            acquired = owner in (None, self.pid)
            if acquired:
                self.store.locks[key] = self.pid
            return _Result(scalar=acquired)
        if "pg_advisory_unlock" in sql:
            key = int(bound["key"])
            released = not self.unlock_false and self.store.locks.get(key) == self.pid
            if released:
                del self.store.locks[key]
            return _Result(scalar=released)
        if "pg_advisory_xact_lock" in sql:
            return _Result(scalar=None)

        pipeline_name = str(bound.get("pipeline_name", ""))
        if sql.startswith("SELECT generation"):
            return _Result(one=deepcopy(self.store.deployments.get(pipeline_name)))
        if sql.startswith("SELECT pipeline_id"):
            rows = tuple(
                {"pipeline_id": pipeline_id, **deepcopy(row)}
                for pipeline_id, row in self.store.ownership.items()
                if row["pipeline_name"] == pipeline_name
            )
            return _Result(many=rows)
        if sql.startswith("SELECT pipeline_name"):
            row = self.store.ownership.get(int(bound["pipeline_id"]))
            return _Result(one=deepcopy(row))
        if sql.startswith("INSERT INTO") and "deployment_ledger" in sql:
            self.store.deployments[pipeline_name] = {
                "generation": int(bound["generation"]),
                "manifest_hash": str(bound["manifest_hash"]),
                "backend_pipeline_id": str(bound["backend_pipeline_id"]),
                "backend_pipeline_version": int(bound["backend_pipeline_version"]),
                "decommissioned": False,
            }
            return _Result(rowcount=1)
        if sql.startswith("INSERT INTO") and "cdc_source_ownership" in sql:
            self.store.ownership[int(bound["pipeline_id"])] = {
                "pipeline_name": pipeline_name,
                "generation": int(bound["generation"]),
                "manifest_hash": str(bound["manifest_hash"]),
            }
            return _Result(rowcount=1)
        if sql.startswith("DELETE FROM") and "cdc_source_ownership" in sql:
            if "pipeline_id" in bound:
                pipeline_id = int(bound["pipeline_id"])
                if self.store.ownership.get(pipeline_id, {}).get("pipeline_name") == pipeline_name:
                    self.store.ownership.pop(pipeline_id)
            else:
                for pipeline_id, row in tuple(self.store.ownership.items()):
                    if row["pipeline_name"] == pipeline_name:
                        del self.store.ownership[pipeline_id]
            return _Result(rowcount=1)
        if sql.startswith("UPDATE") and "deployment_ledger" in sql:
            row = self.store.deployments.get(pipeline_name)
            matched = bool(
                row
                and row["generation"] == int(bound["generation"])
                and row["manifest_hash"] == str(bound["manifest_hash"])
                and not row["decommissioned"]
            )
            if matched:
                row["decommissioned"] = True
            return _Result(rowcount=int(matched))
        raise AssertionError(f"unexpected SQL: {sql}")


class _Engine:
    def __init__(self, store: _Store | None = None) -> None:
        self.store = store or _Store()
        self.connections: list[_Connection] = []
        self.connect_count = 0

    async def connect(self) -> _Connection:
        self.connect_count += 1
        connection = _Connection(self.store)
        self.connections.append(connection)
        return connection


@pytest.fixture(autouse=True)
def _strict_async_types(
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> Iterator[None]:
    if request.node.get_closest_marker("integration") is not None:
        yield
        return
    monkeypatch.setattr(async_postgres, "AsyncConnection", _Connection)
    monkeypatch.setattr(async_postgres, "AsyncEngine", _Engine)
    yield


def _identity(value: str = PIPELINE_ID, version: int = 1) -> BackendPipelineIdentity:
    UUID(value)
    return BackendPipelineIdentity(pipeline_id=value, pipeline_version=version)


async def _admit(
    ledger: AsyncPostgresDeploymentLedger,
    *,
    pipeline_name: str = "orders",
    generation: int = 1,
    manifest_hash: str = MANIFEST,
    pipeline_ids: tuple[int, ...] = (7,),
    identity: BackendPipelineIdentity | None = None,
) -> None:
    async with ledger.admit(
        pipeline_name,
        generation,
        manifest_hash,
        postgres_pipeline_ids=pipeline_ids,
    ) as admission:
        if admission.apply_required:
            admission.record_backend_identity(identity or _identity())


def test_async_primitives_reject_sync_connectables_before_io() -> None:
    class SyncConnectable:
        calls = 0

        def connect(self) -> None:
            self.calls += 1

    connectable = SyncConnectable()
    with pytest.raises(TypeError, match="does not accept synchronous"):
        AsyncPostgresAdvisoryLock(connectable)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="does not accept synchronous"):
        AsyncPostgresDeploymentLedger(connectable)  # type: ignore[arg-type]
    assert connectable.calls == 0


async def test_borrowed_connection_is_never_closed_and_engine_child_is_closed() -> None:
    borrowed = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(borrowed)  # type: ignore[arg-type]
    async with lock.acquire("orders"):
        pass
    assert borrowed.close_count == 0

    engine = _Engine()
    async with AsyncPostgresAdvisoryLock(engine).acquire("orders"):  # type: ignore[arg-type]
        pass
    assert engine.connect_count == 1
    assert engine.connections[0].close_count == 1


async def test_engine_child_close_finishes_before_direct_task_cancellation() -> None:
    engine = _Engine()
    entered = asyncio.Event()

    async def use_connection() -> None:
        async with async_postgres._connection(engine):  # type: ignore[arg-type]
            entered.set()

    task = asyncio.create_task(use_connection())
    await entered.wait()
    connection = engine.connections[0]
    connection.close_release.clear()
    await connection.close_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.close_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert connection.close_count == 1


async def test_advisory_lock_uses_one_session_key_and_rejects_contention() -> None:
    store = _Store()
    engine = _Engine(store)
    lock = AsyncPostgresAdvisoryLock(engine)  # type: ignore[arg-type]
    key = lock._key("orders")
    seen_pid = 0
    async with lock.acquire_connection("orders") as connection:
        seen_pid = connection.pid
        assert store.locks[key] == seen_pid
        contender = AsyncPostgresAdvisoryLock(_Connection(store))  # type: ignore[arg-type]
        with pytest.raises(ControllerOwnershipError, match="another controller"):
            async with contender.acquire("orders"):
                pytest.fail("contended lock entered")
    assert key not in store.locks
    sql_calls = engine.connections[0].executions
    assert {pid for _, _, pid in sql_calls} == {seen_pid}
    assert [bound["key"] for sql, bound, _ in sql_calls if "advisory_" in sql] == [key, key]


@pytest.mark.parametrize("failure", ["pg_advisory_unlock", "commit"])
async def test_advisory_release_failures_invalidate_and_are_redacted(failure: str) -> None:
    connection = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    if failure == "pg_advisory_unlock":
        connection.fail_sql = failure
    else:
        connection.fail_commit_at = 2
    with pytest.raises(ControllerOwnershipError, match="details redacted") as raised:
        async with lock.acquire("orders"):
            pass
    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert connection.invalidate_count >= 1


async def test_body_exception_wins_over_unlock_failure_and_connection_is_invalidated() -> None:
    connection = _Connection(_Store())
    connection.unlock_false = True
    expected = LookupError("body failure")
    with pytest.raises(LookupError, match="body failure") as raised:
        async with AsyncPostgresAdvisoryLock(connection).acquire("orders"):  # type: ignore[arg-type]
            raise expected
    assert raised.value is expected
    assert connection.invalidate_count >= 1


async def test_lock_cancellation_waits_for_unlock_cleanup() -> None:
    connection = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    body_started = asyncio.Event()

    async def mutate() -> None:
        async with lock.acquire("orders"):
            body_started.set()
            await asyncio.sleep(3600)

    task = asyncio.create_task(mutate())
    await body_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not connection.store.locks
    assert any("pg_advisory_unlock" in sql for sql, _, _ in connection.executions)


async def test_ledger_generation_conflict_stale_idempotence_and_identity() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity()

    async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) as idempotent:
        assert idempotent.apply_required is False
        assert idempotent.current_backend_identity == _identity()
        with pytest.raises(DeploymentLedgerError, match="idempotent"):
            idempotent.record_backend_identity(_identity(OTHER_PIPELINE_ID))

    with pytest.raises(DeploymentGenerationConflictError):
        async with ledger.admit("orders", 1, OTHER_MANIFEST, postgres_pipeline_ids=(7,)):
            pass
    await _admit(ledger, generation=2, manifest_hash=OTHER_MANIFEST, pipeline_ids=(7, 8))
    with pytest.raises(StaleDeploymentGenerationError):
        async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)):
            pass


async def test_ledger_source_ownership_conflict_and_fused_connection_no_pool_hop() -> None:
    store = _Store()
    engine = _Engine(store)
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger, pipeline_name="first", pipeline_ids=(99,))
    with pytest.raises(ControllerOwnershipError, match="owned by another"):
        await _admit(ledger, pipeline_name="second", pipeline_ids=(99,))

    connection = _Connection(store)
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    fused = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    before = connection.pid
    async with lock.acquire_connection("third") as locked:
        assert locked is connection
        async with fused.admit_on_connection(
            locked,
            "third",
            1,
            MANIFEST,
            postgres_pipeline_ids=(100,),
        ) as admission:
            admission.record_backend_identity(_identity(OTHER_PIPELINE_ID))
    assert connection.pid == before
    assert {pid for _, _, pid in connection.executions} == {before}
    assert connection.close_count == 0


async def test_ledger_requires_backend_identity_and_rolls_back_body_error() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    with pytest.raises(DeploymentLedgerError, match="retry the same manifest"):
        async with ledger.admit("orders", 1, MANIFEST):
            pass
    assert connection.store.deployments == {}

    expected = RuntimeError("backend failed")
    with pytest.raises(RuntimeError, match="backend failed") as raised:
        async with ledger.admit("orders", 1, MANIFEST) as admission:
            admission.record_backend_identity(_identity())
            raise expected
    assert raised.value is expected
    assert connection.store.deployments == {}


async def test_ledger_body_error_invalidates_when_borrowed_rollback_fails() -> None:
    connection = _Connection(_Store())
    connection.fail_rollback = True
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    expected = LookupError("primary deployment body failure")

    with pytest.raises(LookupError, match="primary deployment body failure") as raised:
        async with ledger.admit("orders", 1, MANIFEST) as admission:
            admission.record_backend_identity(_identity())
            raise expected

    assert raised.value is expected
    assert connection.invalidate_count >= 1
    assert connection.in_transaction() is False
    assert connection.close_count == 0


async def test_ledger_verify_decommission_tombstone_and_reject_reuse() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger, pipeline_ids=(7, 8))
    assert not await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    async with ledger.release("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8)):
        pass
    assert await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    assert engine.store.ownership == {}
    with pytest.raises(ControllerDriftError):
        await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    with pytest.raises(StaleDeploymentGenerationError, match="permanently decommissioned"):
        async with ledger.admit("orders", 2, OTHER_MANIFEST):
            pass


async def test_borrowed_ledger_reads_leave_connection_idle_and_open() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity()
    assert not connection.in_transaction()
    assert connection.close_count == 0
    assert not await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7,))
    assert not connection.in_transaction()
    assert connection.close_count == 0
    assert (
        await ledger.verify_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
        )
        == _identity()
    )
    assert not connection.in_transaction()
    assert not await ledger.is_decommissioned_on_connection(
        connection,  # type: ignore[arg-type]
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
    )
    assert not connection.in_transaction()
    assert connection.close_count == 0


async def test_ledger_query_and_commit_failures_redact_and_invalidate() -> None:
    query_connection = _Connection(_Store())
    query_connection.fail_sql = "SELECT generation"
    query_ledger = AsyncPostgresDeploymentLedger(query_connection)  # type: ignore[arg-type]
    with pytest.raises(DeploymentLedgerError, match="details redacted") as query_error:
        async with query_ledger.admit("orders", 1, MANIFEST):
            pass
    assert "secret" not in str(query_error.value)
    assert query_connection.invalidate_count >= 1

    commit_connection = _Connection(_Store())
    commit_connection.fail_commit_at = 1
    commit_ledger = AsyncPostgresDeploymentLedger(commit_connection)  # type: ignore[arg-type]
    with pytest.raises(DeploymentLedgerError, match="retry the same manifest"):
        async with commit_ledger.admit("orders", 1, MANIFEST) as admission:
            admission.record_backend_identity(_identity())
    assert commit_connection.invalidate_count >= 1


async def test_ledger_cancellation_waits_for_dispatched_commit_and_leaves_retryable_state() -> None:
    connection = _Connection(_Store())
    connection.block_sql = 'INSERT INTO "pgviewkit_control"."deployment_ledger"'
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]

    async def deploy() -> None:
        async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) as admission:
            admission.record_backend_identity(_identity())

    task = asyncio.create_task(deploy())
    await connection.block_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.block_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert connection.store.deployments["orders"]["backend_pipeline_id"] == PIPELINE_ID
    assert connection.store.ownership[7]["pipeline_name"] == "orders"
    assert connection.invalidate_count >= 1


async def test_ledger_release_body_error_preserves_active_admission() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    expected = ValueError("cleanup failed")
    with pytest.raises(ValueError, match="cleanup failed") as raised:
        async with ledger.release("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)):
            raise expected
    assert raised.value is expected
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity()


async def test_bounded_runner_keeps_event_loop_alive_and_propagates_context() -> None:
    runner = BoundedSyncRunner(1)
    marker = contextvars.ContextVar("marker", default="missing")
    marker.set("copied")
    started = threading.Event()

    def blocking() -> str:
        started.set()
        time.sleep(0.08)
        return marker.get()

    task = asyncio.create_task(runner.run(blocking))
    await asyncio.to_thread(started.wait)
    ticks = 0
    while not task.done():
        ticks += 1
        await asyncio.sleep(0.005)
    assert await task == "copied"
    assert ticks >= 3


async def test_bounded_runner_enforces_limit_and_waits_after_dispatch_cancellation() -> None:
    runner = BoundedSyncRunner(2)
    lock = threading.Lock()
    release = threading.Event()
    two_started = threading.Event()
    running = 0
    maximum = 0
    completed = 0

    def blocking() -> None:
        nonlocal running, maximum, completed
        with lock:
            running += 1
            maximum = max(maximum, running)
            if running == 2:
                two_started.set()
        release.wait()
        with lock:
            running -= 1
            completed += 1

    tasks = [asyncio.create_task(runner.run(blocking)) for _ in range(4)]
    await asyncio.to_thread(two_started.wait)
    tasks[0].cancel()
    await asyncio.sleep(0.02)
    assert not tasks[0].done()
    assert maximum == 2
    release.set()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert isinstance(results[0], asyncio.CancelledError)
    assert completed == 4
    assert maximum == 2


async def test_bounded_runner_rejects_and_closes_awaitable_results() -> None:
    runner = BoundedSyncRunner(1)

    async def accidental() -> None:
        pass

    coroutine = accidental()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: coroutine)
    assert coroutine.cr_frame is None

    class CustomAwaitable:
        closed = False

        def __await__(self) -> Iterator[None]:
            yield

        def close(self) -> None:
            self.closed = True

    custom = CustomAwaitable()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: custom)
    assert custom.closed


@pytest.mark.parametrize("limit", [0, -1])
def test_bounded_runner_rejects_nonpositive_limits(limit: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        BoundedSyncRunner(limit)


@pytest.fixture
async def real_async_engine(postgres_database_url: str) -> Iterator[AsyncEngine]:
    engine = create_async_engine(postgres_database_url, pool_size=2, max_overflow=0)
    try:
        async with engine.connect() as connection:
            assert (await connection.execute(sa.text("SELECT 1"))).scalar_one() == 1
        yield engine
    finally:
        await engine.dispose()


@pytest.mark.integration
async def test_live_async_lock_and_ledger_keep_session_affinity(
    real_async_engine: AsyncEngine,
) -> None:
    schema = f"pgviewkit_async_{uuid.uuid4().hex[:12]}"
    pipeline_name = f"pipeline-{uuid.uuid4()}"
    ledger = AsyncPostgresDeploymentLedger(real_async_engine, schema=schema)
    try:
        async with real_async_engine.begin() as connection:
            for statement in ledger.setup_statements:
                await connection.execute(sa.text(statement))

        lock = AsyncPostgresAdvisoryLock(real_async_engine)
        async with lock.acquire_connection(pipeline_name) as connection:
            before_pid = int(
                (await connection.execute(sa.text("SELECT pg_backend_pid()"))).scalar_one()
            )
            await connection.commit()
            with pytest.raises(ControllerOwnershipError):
                async with lock.acquire(pipeline_name):
                    pytest.fail("a second PostgreSQL session acquired the exclusive lock")
            async with ledger.admit_on_connection(
                connection,
                pipeline_name,
                1,
                MANIFEST,
                postgres_pipeline_ids=(7, 1 << 63),
            ) as admission:
                admission.record_backend_identity(_identity())
            after_pid = int(
                (await connection.execute(sa.text("SELECT pg_backend_pid()"))).scalar_one()
            )
            await connection.rollback()
            assert after_pid == before_pid

        assert (
            await ledger.verify(
                pipeline_name,
                1,
                MANIFEST,
                postgres_pipeline_ids=(7, 1 << 63),
            )
            == _identity()
        )
        async with ledger.admit(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
        ) as idempotent:
            assert idempotent.apply_required is False
        async with ledger.release(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
        ):
            pass
        assert await ledger.is_decommissioned(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
        )
    finally:
        async with real_async_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
