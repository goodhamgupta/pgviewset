"""Internal async execution primitives.

Only synchronous third-party work may cross this boundary.  In particular,
SQLAlchemy ``AsyncEngine`` and ``AsyncConnection`` operations must be awaited
directly by their owning task and must never be hidden in a worker thread.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from functools import partial
from math import inf
from types import TracebackType
from typing import Any, TypeVar, cast

import anyio

T = TypeVar("T")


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
        # Waiting for bounded capacity remains cancellable.  Once dispatched,
        # a shielded child owns the worker call and publishes its outcome.
        # This extra task boundary is necessary for direct ``asyncio.Task``
        # cancellation as well as AnyIO cancellation scopes: cancelling the
        # awaiting host task must not orphan a still-running mutation.
        await self._limiter.acquire()
        completed = anyio.Event()
        outcome: list[tuple[bool, Any, TracebackType | None]] = []

        async def invoke() -> None:
            try:
                with anyio.CancelScope(shield=True):
                    value = await anyio.to_thread.run_sync(
                        partial(function, *args, **kwargs),
                        limiter=self._thread_limiter,
                        abandon_on_cancel=False,
                    )
            except BaseException as exc:
                outcome.append((False, exc, exc.__traceback__))
            else:
                outcome.append((True, value, None))
            finally:
                completed.set()

        try:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(invoke)
                try:
                    await completed.wait()
                except BaseException:
                    # Preserve cancellation, but only deliver it after the
                    # dispatched worker has really stopped touching resources.
                    with anyio.CancelScope(shield=True):
                        await completed.wait()
                    raise
        finally:
            self._limiter.release()

        succeeded, value, traceback = outcome[0]
        if not succeeded:
            exception = cast(BaseException, value)
            raise exception.with_traceback(traceback)
        result = cast(T, value)
        if inspect.isawaitable(result):
            close = getattr(result, "close", None)
            cancel = getattr(result, "cancel", None)
            if callable(close):
                close()
            elif callable(cancel):
                cancel()
            raise TypeError("a bounded synchronous call returned an awaitable")
        return result


__all__ = ["BoundedSyncRunner"]
