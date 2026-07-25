"""Dependency-free, bounded operation observation.

Observer callbacks may collect metrics or structured events, and their failure
can never alter an operation's result. Callbacks execute synchronously and must
return promptly; implementations that perform I/O must enqueue or otherwise
offload it. Event fields exclude SQL, connector configuration, rows, cursors,
and raw exception text.
"""

from __future__ import annotations

import re
from asyncio import CancelledError
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from enum import StrEnum
from time import monotonic_ns
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field


class OperationAction(StrEnum):
    PREPARE = "prepare"
    INSPECT = "inspect"
    APPLY = "apply"
    RESET_RESNAPSHOT = "reset_resnapshot"
    DECOMMISSION = "decommission"
    STATUS = "status"
    START = "start"
    PAUSE = "pause"
    RESUME = "resume"
    SHUTDOWN = "shutdown"
    QUERY = "query"
    SUBSCRIBE = "subscribe"


class OperationOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class OperationEvent(BaseModel):
    """One bounded, cardinality-controlled event."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pipeline_name: str = Field(
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$",
    )
    generation: int | None = Field(default=None, ge=1)
    action: OperationAction
    outcome: OperationOutcome
    duration_ms: int = Field(ge=0, le=86_400_000)
    state: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[a-z][a-z0-9_]*$",
    )
    disposition: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[a-z][a-z0-9_]*$",
    )
    reason_code: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Z][A-Z0-9_]*$",
    )
    runtime_identity_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )


@runtime_checkable
class OperationObserver(Protocol):
    def observe(self, event: OperationEvent) -> None:
        """Consume a completed bounded event without blocking the caller."""

        ...


class NullOperationObserver:
    """Default observer with zero external dependencies and no side effects."""

    __slots__ = ()

    def observe(self, event: OperationEvent) -> None:
        del event


ObserverCallback = Callable[[OperationEvent], None] | OperationObserver


def emit_operation_event(
    observer: ObserverCallback | None,
    event: OperationEvent,
) -> None:
    """Deliver an event while isolating failures from a prompt callback."""

    if observer is None:
        return
    try:
        callback = observer.observe if isinstance(observer, OperationObserver) else observer
        callback(event)
    except BaseException:
        # Instrumentation must not change application control flow, including
        # cancellation/termination-like exceptions raised by user callbacks.
        return


class OperationSpan:
    """Mutable local timing state that emits one immutable completion event."""

    __slots__ = (
        "_action",
        "_disposition",
        "_finished",
        "_generation",
        "_observer",
        "_pipeline_name",
        "_reason_code",
        "_runtime_identity_fingerprint",
        "_start_ns",
        "_state",
    )

    def __init__(
        self,
        observer: ObserverCallback | None,
        *,
        pipeline_name: str,
        action: OperationAction,
        generation: int | None = None,
        runtime_identity_fingerprint: str | None = None,
    ) -> None:
        self._observer = observer
        self._pipeline_name = (
            pipeline_name
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", pipeline_name)
            else "redacted"
        )
        self._action = action
        self._generation = generation if generation is None or generation >= 1 else None
        self._runtime_identity_fingerprint = (
            runtime_identity_fingerprint
            if runtime_identity_fingerprint is None
            or re.fullmatch(r"[0-9a-f]{64}", runtime_identity_fingerprint)
            else None
        )
        self._state: str | None = None
        self._disposition: str | None = None
        self._reason_code: str | None = None
        self._start_ns = monotonic_ns()
        self._finished = False

    def annotate(
        self,
        *,
        state: str | None = None,
        disposition: str | None = None,
        reason_code: str | None = None,
    ) -> None:
        if state is not None:
            self._state = state if re.fullmatch(r"[a-z][a-z0-9_]{0,63}", state) else "redacted"
        if disposition is not None:
            self._disposition = (
                disposition if re.fullmatch(r"[a-z][a-z0-9_]{0,63}", disposition) else "redacted"
            )
        if reason_code is not None:
            self._reason_code = (
                reason_code
                if re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", reason_code)
                else "OBSERVATION_REDACTED"
            )

    def finish(self, outcome: OperationOutcome) -> None:
        if self._finished:
            return
        self._finished = True
        elapsed_ms = max(0, (monotonic_ns() - self._start_ns) // 1_000_000)
        try:
            event = OperationEvent(
                pipeline_name=self._pipeline_name,
                generation=self._generation,
                action=self._action,
                outcome=outcome,
                duration_ms=min(elapsed_ms, 86_400_000),
                state=self._state,
                disposition=self._disposition,
                reason_code=self._reason_code,
                runtime_identity_fingerprint=self._runtime_identity_fingerprint,
            )
        except Exception:
            return
        emit_operation_event(self._observer, event)


@contextmanager
def observe_operation(
    observer: ObserverCallback | None,
    *,
    pipeline_name: str,
    action: OperationAction,
    generation: int | None = None,
    runtime_identity_fingerprint: str | None = None,
) -> Iterator[OperationSpan]:
    """Time an operation and emit exactly one success/failure event."""

    span = OperationSpan(
        observer,
        pipeline_name=pipeline_name,
        action=action,
        generation=generation,
        runtime_identity_fingerprint=runtime_identity_fingerprint,
    )
    try:
        yield span
    except (CancelledError, GeneratorExit):
        span.finish(OperationOutcome.CANCELLED)
        raise
    except BaseException:
        span.finish(OperationOutcome.FAILED)
        raise
    else:
        span.finish(OperationOutcome.SUCCEEDED)


__all__ = [
    "NullOperationObserver",
    "ObserverCallback",
    "OperationAction",
    "OperationEvent",
    "OperationObserver",
    "OperationOutcome",
    "OperationSpan",
    "emit_operation_event",
    "observe_operation",
]
