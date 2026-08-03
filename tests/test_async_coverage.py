from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anyio
import pytest
from sqlalchemy.ext.asyncio import AsyncConnection

import pgviewkit._async as async_runtime
import pgviewkit.async_controller as async_controller
import pgviewkit.async_inspection as async_inspection
import pgviewkit.async_pipeline as async_pipeline
import pgviewkit.async_postgres as async_postgres
from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionPool,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
    AsyncOperationGate,
    BoundedSyncRunner,
)
from pgviewkit.async_controller import AsyncDeploymentController
from pgviewkit.async_inspection import (
    AsyncDeploymentInspector,
    AsyncPostgresDeploymentLedgerReader,
)
from pgviewkit.async_postgres import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
)
from pgviewkit.controller import (
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentCheckpoint,
    DeploymentLedgerError,
    DeploymentPhase,
)
from pgviewkit.inspection import LedgerObservationState


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["trio"])
async def test_completion_safe_call_on_trio_preserves_results_errors_and_cleanup(
    anyio_backend: str,
) -> None:
    async def succeed() -> int:
        await anyio.lowlevel.checkpoint()
        return 42

    assert await async_runtime.complete_async_call(succeed) == 42

    expected_failure = LookupError("operation failed")

    async def fail() -> None:
        raise expected_failure

    with pytest.raises(LookupError) as raised:
        await async_runtime.complete_async_call(fail)
    assert raised.value is expected_failure

    operation_started = anyio.Event()
    allow_cleanup = anyio.Event()
    operation_cleaned = anyio.Event()
    caller_finished = anyio.Event()
    caller_scope = anyio.CancelScope()

    async def cancellation_safe_operation() -> None:
        operation_started.set()
        try:
            await allow_cleanup.wait()
        finally:
            operation_cleaned.set()

    async def caller() -> None:
        with caller_scope:
            await async_runtime.complete_async_call(cancellation_safe_operation)
        caller_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(caller)
        await operation_started.wait()
        caller_scope.cancel()
        await anyio.lowlevel.checkpoint()
        assert not caller_finished.is_set()
        allow_cleanup.set()
        await caller_finished.wait()

    assert operation_cleaned.is_set()


async def test_async_runtime_validation_and_gate_lifecycle_are_truthful() -> None:
    class UnconvertibleTimeout:
        def __float__(self) -> float:
            raise OverflowError("too large")

    with pytest.raises(ValueError, match="deadline must be a positive finite number") as raised:
        async_runtime._positive_finite_timeout(
            UnconvertibleTimeout(),
            label="deadline",
        )
    assert raised.value.__cause__ is None

    async def result() -> int:
        return 1

    with pytest.raises(ValueError, match="operation must be a non-empty string"):
        await async_runtime.run_async_call_with_deadline(
            result,
            timeout_s=1,
            operation="  ",
        )

    gate = AsyncOperationGate()
    async with gate.admit():
        assert gate.active_operations == 1
        with pytest.raises(RuntimeError, match="active protocols"):
            gate.mark_closed()
        active, idle = gate.begin_draining()
        assert active == 1
        assert idle is not None
        with pytest.raises(AsyncExecutionClosedError):
            gate.ensure_open()
        with pytest.raises(AsyncExecutionClosedError):
            async with gate.admit():
                pytest.fail("a draining gate admitted work")

    assert idle.is_set()
    gate.mark_closed()
    assert gate.state is AsyncExecutionState.CLOSED
    assert gate.begin_draining() == (0, None)


async def test_execution_pool_close_timeout_retains_and_then_releases_lease() -> None:
    pool = AsyncExecutionPool(
        max_mutation_concurrency=1,
        max_observation_concurrency=1,
    )

    with pool.borrow():
        with pytest.raises(AsyncExecutionTimeoutError) as raised:
            await pool.aclose(timeout_s=0.01)
        assert raised.value.active_operations == 1
        assert pool.state is AsyncExecutionState.DRAINING

    with pytest.raises(AsyncExecutionClosedError), pool.borrow():
        pytest.fail("a draining pool issued a new lease")

    await pool.aclose(timeout_s=1)
    assert pool.state is AsyncExecutionState.CLOSED
    assert pool.active_leases == 0
    await pool.aclose(timeout_s=1)


async def test_controller_context_cleanup_and_adapter_results_are_validated() -> None:
    class SuppressingManager:
        entered = False
        exits: list[type[BaseException] | None]

        def __init__(self) -> None:
            self.exits = []

        async def __aenter__(self) -> str:
            self.entered = True
            return "lease"

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            _exc: BaseException | None,
            _traceback: Any,
        ) -> bool:
            self.exits.append(exc_type)
            return True

    invalid_manager = SuppressingManager()
    with pytest.raises(ValueError, match="operation must be a non-empty string"):
        async with async_controller._shield_after_acquire(
            invalid_manager,
            timeout_s=1,
            operation="",
        ):
            pytest.fail("invalid operation entered its manager")
    assert invalid_manager.entered is False

    manager = SuppressingManager()
    async with async_controller._shield_after_acquire(
        manager,
        timeout_s=1,
        operation="test lease",
    ) as value:
        assert value == "lease"
        raise LookupError("suppressed body failure")
    assert manager.exits == [LookupError]
    assert await async_controller._await_if_needed("direct") == "direct"

    class BadLedger:
        async def begin_transition(self, *_args: Any, **_kwargs: Any) -> object:
            return object()

        async def inspect_completion(self, *_args: Any, **_kwargs: Any) -> object:
            return object()

        async def advance_transition(self, *_args: Any, **_kwargs: Any) -> object:
            return object()

        async def poison_transition(self, *_args: Any, **_kwargs: Any) -> object:
            return object()

    controller = object.__new__(AsyncDeploymentController)
    controller._ledger = BadLedger()  # type: ignore[assignment]

    with pytest.raises(ControllerDriftError, match="invalid transition authority"):
        await controller._ledger_begin_transition(
            None,
            "orders",
            DeploymentPhase.APPLYING,
            1,
            "a" * 64,
        )
    with pytest.raises(DeploymentLedgerError, match="unsupported type"):
        await controller._ledger_inspect_completion(None, "operation-1")
    with pytest.raises(ControllerDriftError, match="invalid checkpoint"):
        await controller._ledger_advance_transition(
            None,
            "orders",
            "operation-1",
            DeploymentCheckpoint.INTENT_RECORDED,
        )
    with pytest.raises(ControllerDriftError, match="invalid poison state"):
        await controller._ledger_poison_transition(
            None,
            "orders",
            "operation-1",
        )

    controller._backend = object()  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match=r"does not expose status\(\)"):
        await controller._backend_call("status")
    with pytest.raises(RuntimeError, match=r"does not expose status\(\)"):
        await controller._backend_observation_call("status")


def test_controller_protocol_shape_helpers_reject_ambiguous_wrappers() -> None:
    class AsyncCallable:
        async def __call__(self) -> None:
            return None

    class WrapperLoop:
        @property
        def __wrapped__(self) -> WrapperLoop:
            return self

        def __call__(self) -> None:
            return None

    assert async_controller._is_native_async_callable(AsyncCallable())
    assert not async_controller._is_native_async_context_factory(WrapperLoop())
    assert async_controller._async_connectable_topology(object()) == (None, None)

    with pytest.raises(TypeError, match=r"Protocol\.missing"):
        async_controller._require_native_async_method(
            object(),
            "missing",
            protocol_name="Protocol",
        )
    with pytest.raises(TypeError, match=r"Protocol\.missing"):
        async_controller._require_async_context_factory(
            object(),
            "missing",
            protocol_name="Protocol",
        )


async def test_pipeline_mode_guards_and_borrowed_source_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(TypeError, match="execution_pool must be"):
        async_pipeline._require_execution_pool(object())
    with pytest.raises(TypeError, match="postgres_connection_resolver must be an async"):
        async_pipeline._require_async_resolver(lambda _config: object())
    with pytest.raises(TypeError, match="expected SQLAlchemy AsyncEngine"):
        async_pipeline._require_async_connectable(object())

    class SyncReadableLedger:
        def read(self, _pipeline_name: str) -> object:
            return object()

    with pytest.raises(TypeError, match=r"readable_ledger\.read must be an async"):
        async_pipeline._require_async_readable_ledger(SyncReadableLedger())

    closed = MagicMock(spec=AsyncConnection)
    closed.closed = True
    with pytest.raises(RuntimeError, match="caller-owned AsyncConnection is closed"):
        async with async_pipeline._source_connection(closed):
            pytest.fail("a closed source connection was yielded")

    borrowed = MagicMock(spec=AsyncConnection)
    borrowed.closed = False
    borrowed.in_transaction.side_effect = [False, True]
    borrowed.rollback = AsyncMock(side_effect=RuntimeError("rollback failed"))
    borrowed.invalidate = AsyncMock()
    expected = LookupError("source body failed")

    with pytest.raises(LookupError) as raised:
        async with async_pipeline._source_connection(borrowed):
            raise expected
    assert raised.value is expected
    borrowed.rollback.assert_awaited_once_with()
    borrowed.invalidate.assert_awaited_once_with()

    class OwnedConnection:
        closes = 0
        invalidations = 0

        async def close(self) -> None:
            self.closes += 1
            raise RuntimeError("close failed")

        async def invalidate(self) -> None:
            self.invalidations += 1

    class Engine:
        def __init__(self, connection: OwnedConnection) -> None:
            self.connection = connection

        async def connect(self) -> OwnedConnection:
            return self.connection

    owned = OwnedConnection()
    with pytest.raises(RuntimeError, match="close failed"):
        async with async_pipeline._source_connection(Engine(owned)):  # type: ignore[arg-type]
            pass
    assert owned.closes == 1
    assert owned.invalidations == 1

    # Exercise the unwrap-failure fallback without invoking the wrapper.
    def looping_wrapper() -> None:
        return None

    looping_wrapper.__wrapped__ = looping_wrapper  # type: ignore[attr-defined]
    assert not async_pipeline._is_async_context_factory(looping_wrapper)


async def test_inspection_reader_ownership_and_missing_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Result:
        def __init__(self, *, row: dict[str, object] | None = None) -> None:
            self.row = row

        def mappings(self) -> Result:
            return self

        def one_or_none(self) -> dict[str, object] | None:
            return self.row

        def all(self) -> list[dict[str, object]]:
            return []

    class Connection:
        def __init__(
            self,
            *,
            row: dict[str, object] | None = None,
            closed: bool = False,
            close_error: bool = False,
        ) -> None:
            self.row = row
            self.closed = closed
            self.close_error = close_error
            self.transaction = False
            self.executions = 0
            self.rollbacks = 0
            self.closes = 0
            self.invalidations = 0

        def in_transaction(self) -> bool:
            return self.transaction

        async def execute(self, _statement: object, _parameters: object) -> Result:
            self.transaction = True
            self.executions += 1
            return Result(row=self.row if self.executions == 1 else None)

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.transaction = False

        async def close(self) -> None:
            self.closes += 1
            if self.close_error:
                raise RuntimeError("reader close failed")
            self.closed = True

        async def invalidate(self) -> None:
            self.invalidations += 1

    class Engine:
        def __init__(self, connection: Connection) -> None:
            self.connection = connection

        async def connect(self) -> Connection:
            return self.connection

    monkeypatch.setattr(async_inspection, "AsyncConnection", Connection)
    monkeypatch.setattr(async_inspection, "AsyncEngine", Engine)

    with pytest.raises(RuntimeError, match="caller-owned AsyncConnection is closed"):
        async with async_inspection._reader_connection(Connection(closed=True)):
            pytest.fail("a closed reader connection was yielded")

    close_failing = Connection(close_error=True)
    expected = LookupError("reader body failed")
    with pytest.raises(LookupError) as raised:
        async with async_inspection._reader_connection(Engine(close_failing)):
            raise expected
    assert raised.value is expected
    assert close_failing.closes == 1
    assert close_failing.invalidations == 1

    missing_identity = Connection(
        row={
            "generation": 3,
            "manifest_hash": "a" * 64,
            "backend_pipeline_id": None,
            "backend_pipeline_version": 7,
        }
    )
    observation = await AsyncPostgresDeploymentLedgerReader(missing_identity).read("orders")
    assert observation.state is LedgerObservationState.UNAVAILABLE
    assert observation.reason_code == "LEDGER_BACKEND_IDENTITY_MISSING"
    assert missing_identity.rollbacks == 1
    assert missing_identity.closes == 0


async def test_inspector_constructor_validates_owned_runner_and_native_ledger() -> None:
    async def inspect_schema(_manifest: object) -> str:
        return "a" * 64

    async def resolve(_config: object) -> object:
        return object()

    with pytest.raises(TypeError, match="runner must be a BoundedSyncRunner"):
        AsyncDeploymentInspector(
            object(),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            runner=object(),  # type: ignore[arg-type]
            deployment_identity_key=b"d" * 32,
            source_schema_inspector=inspect_schema,  # type: ignore[arg-type]
            postgres_preflight_connection_resolver=resolve,  # type: ignore[arg-type]
        )

    runner = BoundedSyncRunner(1)
    try:
        with pytest.raises(TypeError, match="ledger must implement"):
            AsyncDeploymentInspector(
                object(),  # type: ignore[arg-type]
                object(),  # type: ignore[arg-type]
                runner=runner,
                deployment_identity_key=b"d" * 32,
                source_schema_inspector=inspect_schema,  # type: ignore[arg-type]
                postgres_preflight_connection_resolver=resolve,  # type: ignore[arg-type]
            )

        class SyncLedger:
            def read(self, _pipeline_name: str) -> object:
                return object()

        with pytest.raises(TypeError, match=r"ledger\.read must be an async callable"):
            AsyncDeploymentInspector(
                object(),  # type: ignore[arg-type]
                SyncLedger(),  # type: ignore[arg-type]
                runner=runner,
                deployment_identity_key=b"d" * 32,
                source_schema_inspector=inspect_schema,  # type: ignore[arg-type]
                postgres_preflight_connection_resolver=resolve,  # type: ignore[arg-type]
            )
    finally:
        await runner.aclose(timeout_s=1)


async def test_postgres_cleanup_normalizes_uncertain_connection_state() -> None:
    class BrokenStateConnection:
        invalidations = 0

        def in_transaction(self) -> bool:
            raise RuntimeError("driver state unavailable")

        async def invalidate(self) -> None:
            self.invalidations += 1

    broken = BrokenStateConnection()
    await async_postgres._restore_idle_connection(broken, invalidate=False)  # type: ignore[arg-type]
    assert broken.invalidations == 1

    with pytest.raises(DeploymentLedgerError, match="details redacted") as raised:
        await async_postgres._require_idle_after_mutation(  # type: ignore[arg-type]
            broken,
            failure_message="mutation failed (details redacted)",
        )
    assert broken.invalidations == 2
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None

    class ActiveConnection:
        active = True
        rollbacks = 0
        invalidations = 0

        def in_transaction(self) -> bool:
            return self.active

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.active = False

        async def invalidate(self) -> None:
            self.invalidations += 1

    active = ActiveConnection()
    with pytest.raises(DeploymentLedgerError, match="nominal mutation failed"):
        await async_postgres._require_idle_after_mutation(  # type: ignore[arg-type]
            active,
            failure_message="nominal mutation failed",
        )
    assert active.rollbacks == 1
    assert active.invalidations == 1

    class ReadCleanupConnection:
        checks = 0
        invalidations = 0

        def in_transaction(self) -> bool:
            self.checks += 1
            return self.checks > 1

        async def rollback(self) -> None:
            raise RuntimeError("rollback failed")

        async def invalidate(self) -> None:
            self.invalidations += 1

    read_connection = ReadCleanupConnection()
    body_error = LookupError("read body failed")
    with pytest.raises(LookupError) as body_raised:
        async with async_postgres._idle_read(read_connection):  # type: ignore[arg-type]
            raise body_error
    assert body_raised.value is body_error
    assert read_connection.invalidations == 1


async def test_postgres_advisory_acquisition_failure_is_redacted_and_shared_wrappers_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ScalarResult:
        def scalar_one(self) -> bool:
            return True

    class Connection:
        def __init__(self, *, fail_execute: bool = False) -> None:
            self.closed = False
            self.fail_execute = fail_execute
            self.commits = 0
            self.rollbacks = 0
            self.invalidations = 0
            self.executions = 0

        def in_transaction(self) -> bool:
            return False

        async def execute(self, _statement: object, _parameters: object) -> ScalarResult:
            self.executions += 1
            if self.fail_execute:
                raise RuntimeError("postgresql://admin:secret@example.invalid/private")
            return ScalarResult()

        async def commit(self) -> None:
            self.commits += 1

        async def rollback(self) -> None:
            self.rollbacks += 1

        async def invalidate(self) -> None:
            self.invalidations += 1

    class Engine:
        async def connect(self) -> Connection:
            return Connection()

    monkeypatch.setattr(async_postgres, "AsyncConnection", Connection)
    monkeypatch.setattr(async_postgres, "AsyncEngine", Engine)

    failing = Connection(fail_execute=True)
    with pytest.raises(ControllerOwnershipError, match="details redacted") as raised:
        async with AsyncPostgresAdvisoryLock(failing).acquire("orders"):
            pytest.fail("failed advisory acquisition entered its body")
    assert "secret" not in str(raised.value)
    assert failing.invalidations >= 1

    shared = Connection()
    lock = AsyncPostgresAdvisoryLock(shared)
    async with lock.acquire_shared("orders"):
        pass
    async with lock.acquire_shared_connection("orders") as borrowed:
        assert borrowed is shared
    assert shared.executions == 4
    assert shared.commits == 4


def test_postgres_backend_identity_rejects_partial_and_malformed_rows() -> None:
    with pytest.raises(DeploymentLedgerError, match="incomplete backend"):
        AsyncPostgresDeploymentLedger._backend_identity("pipeline-id", None)
    with pytest.raises(DeploymentLedgerError, match="invalid backend"):
        AsyncPostgresDeploymentLedger._backend_identity("pipeline-id", True)
    assert AsyncPostgresDeploymentLedger._backend_identity(None, None) is None
