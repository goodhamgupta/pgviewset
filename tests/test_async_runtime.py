from __future__ import annotations

import asyncio
import threading
from collections.abc import Generator

import pytest

from pgviewkit._async import BoundedSyncRunner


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
