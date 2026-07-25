"""Internal async execution primitives.

Only synchronous third-party work may cross this boundary.  In particular,
SQLAlchemy ``AsyncEngine`` and ``AsyncConnection`` operations must be awaited
directly by their owning task and must never be hidden in a worker thread.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from functools import partial
from math import inf
from types import TracebackType
from typing import Any, TypeVar, cast

import anyio

T = TypeVar("T")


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


class BoundedSyncRunner:
    """Run synchronous calls without abandoning live worker threads.

    AnyIO copies the caller's context variables into the worker.  Cancellation
    may remove a call while it is waiting for capacity; once dispatched, the
    caller waits for the worker to return so capacity and resource ownership
    remain truthful.  Mutation callers still need to shield their subsequent
    async database verification and cleanup.
    """

    __slots__ = ("_limiter", "_thread_limiter")

    def __init__(self, max_concurrency: int) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be positive")
        self._limiter = anyio.CapacityLimiter(max_concurrency)
        # Capacity is acquired by the calling task before dispatch.  The
        # worker-owning child task therefore needs a non-contending limiter
        # instead of trying to acquire the same token a second time.
        self._thread_limiter = anyio.CapacityLimiter(inf)

    @property
    def max_concurrency(self) -> int:
        return int(self._limiter.total_tokens)

    async def run(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> T:
        # Waiting for bounded capacity remains cancellable. Once dispatched, a
        # child owns the worker call across AnyIO and repeated direct asyncio
        # cancellation.
        await self._limiter.acquire()

        async def invoke() -> T:
            return await anyio.to_thread.run_sync(
                partial(function, *args, **kwargs),
                limiter=self._thread_limiter,
                abandon_on_cancel=False,
            )

        try:
            result = await complete_async_call(invoke)
        finally:
            self._limiter.release()

        if inspect.isawaitable(result):
            close = getattr(result, "close", None)
            cancel = getattr(result, "cancel", None)
            if callable(close):
                close()
            elif callable(cancel):
                cancel()
            raise TypeError("a bounded synchronous call returned an awaitable")
        return result


__all__ = ["BoundedSyncRunner", "complete_async_call"]
