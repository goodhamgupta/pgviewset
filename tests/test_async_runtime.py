from __future__ import annotations

import asyncio
import threading
from collections.abc import Generator

import pytest

from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionPool,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
    BoundedSyncRunner,
)


async def test_awaitable_result_is_disposed_on_the_event_loop_thread() -> None:
    event_loop_thread = threading.get_ident()
    runner = BoundedSyncRunner(1)

    class LoopAffineAwaitable:
        cancelled = False

        def __await__(self) -> Generator[None, None, None]:
            yield

        def cancel(self) -> None:
            assert threading.get_ident() == event_loop_thread
            self.cancelled = True

    awaitable = LoopAffineAwaitable()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: awaitable)
    assert awaitable.cancelled is True

    future = asyncio.get_running_loop().create_future()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: future)
    assert future.cancelled() is True

    await runner.aclose(timeout_s=1)


async def test_execution_pool_is_explicitly_owned_and_closes_both_budgets() -> None:
    pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=3,
    )
    assert pool.state is AsyncExecutionState.OPEN
    assert pool.max_mutation_concurrency == 2
    assert pool.max_observation_concurrency == 3

    async with pool as entered:
        assert entered is pool
        assert await pool._mutation_runner.run(lambda: "mutation") == "mutation"
        assert (
            await pool._observation_runner.run_observation(
                lambda: "observation",
                timeout_s=1,
            )
            == "observation"
        )

    assert pool.state is AsyncExecutionState.CLOSED
    with pytest.raises(AsyncExecutionClosedError):
        pool.ensure_open()
    await pool.aclose(timeout_s=1)


async def test_execution_pool_close_reports_and_retains_blackholed_capacity() -> None:
    pool = AsyncExecutionPool(
        max_mutation_concurrency=1,
        max_observation_concurrency=1,
    )
    started = threading.Event()
    release = threading.Event()

    def blackhole() -> None:
        started.set()
        assert release.wait(timeout=5)

    try:
        with pytest.raises(AsyncExecutionTimeoutError):
            await pool._observation_runner.run_observation(
                blackhole,
                timeout_s=0.02,
            )
        assert started.is_set()
        assert pool.active_workers == 1
        with pytest.raises(AsyncExecutionTimeoutError) as raised:
            await pool.aclose(timeout_s=0.02)
        assert raised.value.operation == "execution pool close"
        assert raised.value.active_workers == 1
        assert pool.state is AsyncExecutionState.DRAINING
    finally:
        release.set()

    for _ in range(100):
        if pool.active_workers == 0:
            break
        await asyncio.sleep(0.001)
    await pool.aclose(timeout_s=1)
    assert pool.state is AsyncExecutionState.CLOSED


async def test_execution_pool_close_waits_for_borrowers_before_draining_runners() -> None:
    pool = AsyncExecutionPool(
        max_mutation_concurrency=1,
        max_observation_concurrency=1,
    )
    lease = pool.borrow()
    lease.__enter__()
    assert pool.active_leases == 1

    close = asyncio.create_task(pool.aclose(timeout_s=1))
    for _ in range(100):
        if pool.state is AsyncExecutionState.DRAINING:
            break
        await asyncio.sleep(0)
    assert pool.state is AsyncExecutionState.DRAINING
    assert close.done() is False
    with pytest.raises(AsyncExecutionClosedError), pool.borrow():
        pass

    lease.__exit__(None, None, None)
    await close
    assert pool.active_leases == 0
    assert pool.state is AsyncExecutionState.CLOSED
