"""Internal async execution primitives.

Only synchronous third-party work may cross this boundary.  In particular,
SQLAlchemy ``AsyncEngine`` and ``AsyncConnection`` operations must be awaited
directly by their owning task and must never be hidden in a worker thread.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from enum import StrEnum
from math import inf
from threading import Lock
from types import TracebackType
from typing import Any, TypeVar, cast

import anyio

T = TypeVar("T")
_UNSET = object()


class AsyncExecutionState(StrEnum):
    """Monotonic lifecycle for a bounded synchronous execution budget."""

    OPEN = "open"
    DRAINING = "draining"
    CLOSED = "closed"


class AsyncExecutionClosedError(RuntimeError):
    """A draining or closed execution budget rejected new work."""

    def __init__(self, state: AsyncExecutionState) -> None:
        super().__init__(f"async execution resource is {state.value}")
        self.state = state


class AsyncExecutionTimeoutError(TimeoutError):
    """An observation or runner close exceeded its finite deadline."""

    def __init__(
        self,
        *,
        operation: str,
        timeout_s: float,
        active_workers: int,
        active_operations: int = 0,
    ) -> None:
        super().__init__(
            f"{operation} exceeded its {timeout_s:g}s deadline "
            f"with {active_workers} live worker(s) and "
            f"{active_operations} admitted operation(s)"
        )
        self.operation = operation
        self.timeout_s = timeout_s
        self.active_workers = active_workers
        self.active_operations = active_operations


def _positive_finite_timeout(value: Any, *, label: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a positive finite number")
    try:
        normalized = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{label} must be a positive finite number") from None
    if not 0 < normalized < inf:
        raise ValueError(f"{label} must be a positive finite number")
    return normalized


class _RunnerWorkerLease:
    """Atomically transfer one runner admission to a worker thread."""

    __slots__ = ("_lock", "_state")

    def __init__(self) -> None:
        self._lock = Lock()
        self._state = "admitted"

    def start(self) -> bool:
        """Return false when cancellation released the admission first."""

        with self._lock:
            if self._state == "released":
                return False
            if self._state != "admitted":  # pragma: no cover - internal invariant
                raise RuntimeError("bounded runner worker started more than once")
            self._state = "active"
            return True

    def release_before_start(self) -> bool:
        """Claim release ownership only while no worker has started."""

        with self._lock:
            if self._state != "admitted":
                return False
            self._state = "released"
            return True

    def finish(self) -> bool:
        """Claim release ownership after a worker finishes."""

        with self._lock:
            if self._state == "released":
                return False
            if self._state != "active":  # pragma: no cover - internal invariant
                raise RuntimeError("bounded runner worker finished before starting")
            self._state = "released"
            return True


class AsyncOperationGate:
    """Prevent close from interrupting an admitted multi-step async protocol."""

    __slots__ = ("_active_operations", "_idle_event", "_state", "_state_lock")

    def __init__(self) -> None:
        self._state = AsyncExecutionState.OPEN
        self._state_lock = Lock()
        self._active_operations = 0
        self._idle_event: anyio.Event | None = None

    @property
    def state(self) -> AsyncExecutionState:
        with self._state_lock:
            return self._state

    @property
    def active_operations(self) -> int:
        with self._state_lock:
            return self._active_operations

    def ensure_open(self) -> None:
        with self._state_lock:
            state = self._state
        if state is not AsyncExecutionState.OPEN:
            raise AsyncExecutionClosedError(state)

    def _enter(self) -> None:
        with self._state_lock:
            if self._state is not AsyncExecutionState.OPEN:
                raise AsyncExecutionClosedError(self._state)
            if self._active_operations == 0:
                self._idle_event = anyio.Event()
            self._active_operations += 1

    def _leave(self) -> None:
        idle_event: anyio.Event | None = None
        with self._state_lock:
            if self._active_operations < 1:  # pragma: no cover - internal invariant
                raise RuntimeError("async operation gate accounting underflow")
            self._active_operations -= 1
            if self._active_operations == 0:
                idle_event = self._idle_event
        if idle_event is not None:
            idle_event.set()

    @asynccontextmanager
    async def admit(self) -> AsyncIterator[None]:
        """Admit one whole public protocol, or reject after close starts."""

        self._enter()
        try:
            yield
        finally:
            self._leave()

    def begin_draining(self) -> tuple[int, anyio.Event | None]:
        """Reject new protocols and return the current idle generation."""

        with self._state_lock:
            if self._state is AsyncExecutionState.CLOSED:
                return 0, None
            self._state = AsyncExecutionState.DRAINING
            return self._active_operations, self._idle_event

    def mark_closed(self) -> None:
        with self._state_lock:
            if self._active_operations:
                raise RuntimeError("cannot close an async operation gate with active protocols")
            self._state = AsyncExecutionState.CLOSED


async def complete_async_call(function: Callable[[], Awaitable[T]]) -> T:
    """Complete an async protocol step before surfacing cancellation.

    An AnyIO shield handles level cancellation, but a raw
    :meth:`asyncio.Task.cancel` can still interrupt the task that owns that
    shield.  On asyncio a child task therefore owns the protocol step while the
    caller absorbs any number of direct cancellation requests until the child
    has finished.  Trio has no equivalent out-of-band task cancellation, so an
    AnyIO child and shield provide the same contract there.
    """

    try:
        asyncio.get_running_loop()
    except RuntimeError:  # pragma: no cover - exercised by downstream Trio users
        completed = anyio.Event()
        outcome: list[tuple[bool, Any, TracebackType | None]] = []

        async def invoke_anyio() -> None:
            try:
                with anyio.CancelScope(shield=True):
                    value = await function()
            except BaseException as exc:
                outcome.append((False, exc, exc.__traceback__))
            else:
                outcome.append((True, value, None))
            finally:
                completed.set()

        async with anyio.create_task_group() as task_group:
            task_group.start_soon(invoke_anyio)
            try:
                await completed.wait()
            except BaseException:
                with anyio.CancelScope(shield=True):
                    await completed.wait()
                raise

        succeeded, value, traceback = outcome[0]
        if not succeeded:
            error = cast(BaseException, value)
            raise error.with_traceback(traceback) from None
        return cast(T, value)

    async def invoke_asyncio() -> T:
        with anyio.CancelScope(shield=True):
            return await function()
        raise RuntimeError("completion-shielded operation exited without a result")

    task = asyncio.create_task(invoke_asyncio())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as caller_cancel:
        while not task.done():
            try:
                # The AnyIO shield prevents level cancellation from spinning;
                # raw repeated Task.cancel() still pierces it and is absorbed
                # by the loop until the child owns no resources.
                with anyio.CancelScope(shield=True):
                    await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except BaseException:
                # The child may finish with an error while caller cancellation
                # is pending. Retrieve it below, but keep cancellation primary.
                break
        if not task.cancelled():
            # Retrieve any child failure so asyncio does not emit an unhandled
            # task warning. Caller cancellation remains the primary outcome.
            task.exception()
        raise caller_cancel


async def run_async_call_with_deadline(
    function: Callable[[], Awaitable[T]],
    *,
    timeout_s: float,
    operation: str,
) -> T:
    """Cancel a native-async observation at a finite cleanup-first deadline.

    The observed coroutine owns its database/session cleanup. A deadline sends
    cooperative cancellation through that coroutine and raises the typed error
    only after its cancellation-safe cleanup has returned. Unlike a synchronous
    worker observation, no task is abandoned in the background.
    """

    deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
    if not isinstance(operation, str) or not operation.strip():
        raise ValueError("operation must be a non-empty string")
    scope = anyio.move_on_after(deadline)
    result: T | object = _UNSET
    with scope:
        result = await function()
    if scope.cancel_called:
        raise AsyncExecutionTimeoutError(
            operation=operation.strip(),
            timeout_s=deadline,
            active_workers=0,
        ) from None
    if result is _UNSET:  # pragma: no cover - defensive AnyIO invariant
        raise RuntimeError("native-async observation exited without a result or deadline")
    return cast(T, result)


def _dispose_awaitable(value: Any) -> None:
    """Dispose an accidental awaitable on its owning event-loop thread."""

    close = getattr(value, "close", None)
    cancel = getattr(value, "cancel", None)
    if callable(close):
        close()
    elif callable(cancel):
        cancel()


class BoundedSyncRunner:
    """Run synchronous calls without abandoning live worker threads.

    AnyIO copies the caller's context variables into the worker.  Cancellation
    may remove a call while it is waiting for capacity; once dispatched, the
    caller waits for the worker to return so capacity and resource ownership
    remain truthful.  Mutation callers still need to shield their subsequent
    async database verification and cleanup.
    """

    __slots__ = (
        "_active_workers",
        "_idle_event",
        "_limiter",
        "_max_concurrency",
        "_state",
        "_state_lock",
        "_thread_limiter",
    )

    def __init__(self, max_concurrency: int) -> None:
        if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int):
            raise TypeError("max_concurrency must be an integer")
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be positive")
        self._max_concurrency = max_concurrency
        # Semaphore permits are deliberately not task-owned. An observation
        # waiter may time out or be cancelled while its worker continues; the
        # worker releases the permit on the event-loop thread only when it has
        # actually stopped touching caller-owned resources.
        self._limiter = anyio.Semaphore(max_concurrency)
        self._thread_limiter = anyio.CapacityLimiter(inf)
        self._state = AsyncExecutionState.OPEN
        self._state_lock = Lock()
        self._active_workers = 0
        self._idle_event: anyio.Event | None = None

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    @property
    def state(self) -> AsyncExecutionState:
        with self._state_lock:
            return self._state

    @property
    def active_workers(self) -> int:
        with self._state_lock:
            return self._active_workers

    async def _admit(self) -> _RunnerWorkerLease:
        with self._state_lock:
            state = self._state
        if state is not AsyncExecutionState.OPEN:
            raise AsyncExecutionClosedError(state)

        await self._limiter.acquire()
        with self._state_lock:
            if self._state is not AsyncExecutionState.OPEN:
                state = self._state
                self._limiter.release()
                raise AsyncExecutionClosedError(state)
            if self._active_workers == 0:
                # AnyIO events are one-shot. Allocate a new idle generation
                # when the first worker of a new generation is admitted.
                self._idle_event = anyio.Event()
            self._active_workers += 1
        return _RunnerWorkerLease()

    def _worker_finished(self) -> None:
        """Release one live-worker permit on the event-loop thread."""

        idle_event: anyio.Event | None = None
        with self._state_lock:
            if self._active_workers < 1:
                raise RuntimeError("bounded runner worker accounting underflow")
            self._active_workers -= 1
            if self._active_workers == 0:
                idle_event = self._idle_event
        self._limiter.release()
        if idle_event is not None:
            idle_event.set()

    def _begin_draining(self) -> tuple[int, anyio.Event | None]:
        """Reject new calls and return the current idle generation."""

        with self._state_lock:
            if self._state is AsyncExecutionState.CLOSED:
                return 0, None
            self._state = AsyncExecutionState.DRAINING
            return self._active_workers, self._idle_event

    def _invoke_worker(
        self,
        lease: _RunnerWorkerLease,
        function: Callable[..., T],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> T:
        if not lease.start():
            # The waiter was cancelled before the worker began. Do not execute
            # caller code after its bounded admission was released.
            raise AsyncExecutionClosedError(AsyncExecutionState.DRAINING)
        try:
            result = function(*args, **kwargs)
            if inspect.isawaitable(result):
                # Futures, tasks, and custom awaitables may be bound to the
                # caller's event loop. Dispose them there rather than invoking
                # close()/cancel() from this AnyIO worker thread.
                anyio.from_thread.run_sync(_dispose_awaitable, result)
                raise TypeError("a bounded synchronous call returned an awaitable")
            return result
        finally:
            # This callback is synchronous and therefore cannot be interrupted
            # halfway through releasing capacity and notifying close waiters.
            if lease.finish():
                anyio.from_thread.run_sync(self._worker_finished)

    async def run(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> T:
        # Waiting for bounded capacity remains cancellable. Once dispatched, a
        # child owns the worker call across AnyIO and repeated direct asyncio
        # cancellation. This is the mutation-safe execution mode.
        lease = await self._admit()

        async def invoke() -> T:
            try:
                return await anyio.to_thread.run_sync(
                    self._invoke_worker,
                    lease,
                    function,
                    args,
                    kwargs,
                    limiter=self._thread_limiter,
                    abandon_on_cancel=False,
                )
            finally:
                if lease.release_before_start():
                    self._worker_finished()

        try:
            return await complete_async_call(invoke)
        finally:
            # Covers cancellation before ``complete_async_call`` starts its
            # child. The lease arbitration prevents double release if the
            # worker won the handoff concurrently.
            if lease.release_before_start():
                self._worker_finished()

    async def run_observation(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        timeout_s: float,
        operation: str = "observation",
        **kwargs: Any,
    ) -> T:
        """Run a read-only call with a finite caller deadline.

        Deadline or caller cancellation abandons only the awaiter. The worker
        keeps its permit until ``function`` really returns, so a blackholed
        transport cannot create unbounded background work or consume a mutation
        runner's independent capacity budget.
        """

        deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
        if not isinstance(operation, str) or not operation.strip():
            raise ValueError("operation must be a non-empty string")

        scope = anyio.move_on_after(deadline)
        lease: _RunnerWorkerLease | None = None
        result: T | object = _UNSET
        with scope:
            lease = await self._admit()
            try:
                result = await anyio.to_thread.run_sync(
                    self._invoke_worker,
                    lease,
                    function,
                    args,
                    kwargs,
                    limiter=self._thread_limiter,
                    abandon_on_cancel=True,
                )
            finally:
                if lease.release_before_start():
                    self._worker_finished()
        if scope.cancel_called:
            raise AsyncExecutionTimeoutError(
                operation=operation.strip(),
                timeout_s=deadline,
                active_workers=self.active_workers,
            ) from None
        if result is _UNSET:  # pragma: no cover - defensive AnyIO invariant
            raise RuntimeError("observation exited without a result or deadline")
        return cast(T, result)

    async def aclose(self, *, timeout_s: float = 30.0) -> None:
        """Reject new calls and close only after every live worker exits.

        A timeout leaves the runner in ``DRAINING``. It does not release live
        permits, cancel threads, or report a false ``CLOSED`` state. Calling
        ``aclose`` again after the worker returns completes the transition.
        """

        deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
        active, idle_event = self._begin_draining()
        with self._state_lock:
            if self._state is AsyncExecutionState.CLOSED:
                return
            if active == 0:
                self._state = AsyncExecutionState.CLOSED
                return
        if idle_event is None:  # pragma: no cover - guarded by active accounting
            raise RuntimeError("bounded runner has active workers without an idle event")

        scope = anyio.move_on_after(deadline)
        with scope:
            await idle_event.wait()
        if scope.cancel_called:
            raise AsyncExecutionTimeoutError(
                operation="close",
                timeout_s=deadline,
                active_workers=self.active_workers,
            ) from None
        with self._state_lock:
            if self._active_workers:
                raise RuntimeError("bounded runner close lost its idle invariant")
            self._state = AsyncExecutionState.CLOSED


class AsyncExecutionPool:
    """Application-owned mutation and observation worker budgets.

    One pool is intended to live for the application's async lifespan and be
    reused across planning attempts and prepared pipelines. This makes every
    abandonable observation worker reachable and drainable even when planning
    fails before it can return a prepared facade.
    """

    __slots__ = (
        "_active_leases",
        "_idle_event",
        "_mutation_runner",
        "_observation_runner",
        "_state",
        "_state_lock",
    )

    def __init__(
        self,
        *,
        max_mutation_concurrency: int = 4,
        max_observation_concurrency: int = 4,
    ) -> None:
        self._mutation_runner = BoundedSyncRunner(max_mutation_concurrency)
        self._observation_runner = BoundedSyncRunner(max_observation_concurrency)
        self._state = AsyncExecutionState.OPEN
        self._state_lock = Lock()
        self._active_leases = 0
        self._idle_event: anyio.Event | None = None

    @property
    def state(self) -> AsyncExecutionState:
        with self._state_lock:
            return self._state

    @property
    def active_workers(self) -> int:
        return self._mutation_runner.active_workers + self._observation_runner.active_workers

    @property
    def active_leases(self) -> int:
        with self._state_lock:
            return self._active_leases

    @property
    def max_mutation_concurrency(self) -> int:
        return self._mutation_runner.max_concurrency

    @property
    def max_observation_concurrency(self) -> int:
        return self._observation_runner.max_concurrency

    def ensure_open(self) -> None:
        with self._state_lock:
            if self._state is not AsyncExecutionState.OPEN:
                raise AsyncExecutionClosedError(self._state)

    def _acquire_lease(self) -> None:
        with self._state_lock:
            if self._state is not AsyncExecutionState.OPEN:
                raise AsyncExecutionClosedError(self._state)
            if self._active_leases == 0:
                self._idle_event = anyio.Event()
            self._active_leases += 1

    def _release_lease(self) -> None:
        idle_event: anyio.Event | None = None
        with self._state_lock:
            if self._active_leases < 1:  # pragma: no cover - internal invariant
                raise RuntimeError("async execution pool lease accounting underflow")
            self._active_leases -= 1
            if self._active_leases == 0:
                idle_event = self._idle_event
        if idle_event is not None:
            idle_event.set()

    @contextmanager
    def borrow(self) -> Iterator[None]:
        """Hold the pool open for one plan or prepared-facade lifetime."""

        self._acquire_lease()
        try:
            yield
        finally:
            self._release_lease()

    def _begin_draining(self) -> tuple[int, anyio.Event | None]:
        with self._state_lock:
            if self._state is AsyncExecutionState.CLOSED:
                return 0, None
            self._state = AsyncExecutionState.DRAINING
            return self._active_leases, self._idle_event

    async def __aenter__(self) -> AsyncExecutionPool:
        self.ensure_open()
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        try:
            await self.aclose()
        except BaseException:
            if _exc is None:
                raise

    async def _aclose_impl(self, *, timeout_s: float) -> None:
        if self.state is AsyncExecutionState.CLOSED:
            return
        started_at = anyio.current_time()
        active_leases, idle_event = self._begin_draining()
        if active_leases:
            if idle_event is None:  # pragma: no cover - guarded by lease accounting
                raise RuntimeError("execution pool has active leases without an idle event")
            remaining = timeout_s - (anyio.current_time() - started_at)
            scope = anyio.move_on_after(max(0, remaining))
            with scope:
                await idle_event.wait()
            if scope.cancel_called:
                raise AsyncExecutionTimeoutError(
                    operation="execution pool close",
                    timeout_s=timeout_s,
                    active_workers=self.active_workers,
                    active_operations=self.active_leases,
                ) from None
        failures: list[BaseException] = []

        async def close_runner(runner: BoundedSyncRunner) -> None:
            remaining = timeout_s - (anyio.current_time() - started_at)
            if remaining <= 0:
                failures.append(
                    AsyncExecutionTimeoutError(
                        operation="execution pool close",
                        timeout_s=timeout_s,
                        active_workers=self.active_workers,
                    )
                )
                return
            try:
                await runner.aclose(timeout_s=remaining)
            except BaseException as exc:
                failures.append(exc)

        async with anyio.create_task_group() as task_group:
            task_group.start_soon(close_runner, self._mutation_runner)
            task_group.start_soon(close_runner, self._observation_runner)

        if failures:
            non_timeout = next(
                (
                    failure
                    for failure in failures
                    if not isinstance(failure, AsyncExecutionTimeoutError)
                ),
                None,
            )
            if non_timeout is not None:
                raise non_timeout
            raise AsyncExecutionTimeoutError(
                operation="execution pool close",
                timeout_s=timeout_s,
                active_workers=self.active_workers,
            ) from None
        final_states = {
            self._mutation_runner.state,
            self._observation_runner.state,
        }
        if final_states != {AsyncExecutionState.CLOSED}:  # pragma: no cover - invariant
            raise RuntimeError("execution pool close lost its runner lifecycle invariant")
        with self._state_lock:
            if self._active_leases:  # pragma: no cover - lease wait invariant
                raise RuntimeError("execution pool closed with active leases")
            self._state = AsyncExecutionState.CLOSED

    async def aclose(self, *, timeout_s: float = 30.0) -> None:
        """Drain both budgets under one finite, cancellation-safe deadline."""

        deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
        await complete_async_call(lambda: self._aclose_impl(timeout_s=deadline))


__all__ = [
    "AsyncExecutionClosedError",
    "AsyncExecutionPool",
    "AsyncExecutionState",
    "AsyncExecutionTimeoutError",
    "AsyncOperationGate",
    "BoundedSyncRunner",
    "complete_async_call",
    "run_async_call_with_deadline",
]
