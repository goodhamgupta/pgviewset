"""Async, stateless application service over the synchronous backend SDK."""

from __future__ import annotations

import asyncio
import base64
import binascii
import copy
import hashlib
import hmac
import importlib
import inspect
import json
import math
import os
import secrets
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from functools import partial
from threading import Event as ThreadEvent
from typing import Any, TypeVar, cast
from uuid import UUID

import anyio

from ._async import (
    AsyncExecutionTimeoutError,
    BoundedSyncRunner,
    complete_async_call,
    run_async_call_with_deadline,
)
from .backend import Backend
from .compiler import quote_identifier, quote_sql_string
from .errors import (
    BackendTimeoutError,
    InvalidPipelineStateError,
    ServiceLifecycleError,
    StreamingWorkerOwnershipError,
    SubscriptionOverflowError,
)
from .models import (
    CompiledProgram,
    PipelineState,
    PipelineStatus,
    QueryResult,
    SubscriptionBatch,
    SubscriptionMessageKind,
)
from .observer import ObserverCallback, OperationAction, observe_operation
from .sql import AdHocSql

T = TypeVar("T")
_END = object()
_CURSOR_VERSION = 1
_MAX_CURSOR_LENGTH = 4_096


@dataclass(frozen=True, slots=True)
class StreamingWorkerOwnership:
    """Declare this process's dedicated streaming-worker role.

    The registry and fan-out queues are process-local. Applications running more
    than one process MUST route every streaming request for a pipeline to one
    dedicated owner process. Unary-only workers must use :meth:`unary_only`.
    This declaration is intentionally not a distributed lease and does not make
    arbitrary multi-worker streaming safe.
    """

    worker_id: str
    owns_upstream_listeners: bool = True

    def __post_init__(self) -> None:
        if (
            not isinstance(self.worker_id, str)
            or not self.worker_id
            or len(self.worker_id) > 255
            or "\x00" in self.worker_id
        ):
            raise ValueError(
                "streaming worker_id must be a non-empty string of at most 255 characters"
            )
        if not isinstance(self.owns_upstream_listeners, bool):
            raise TypeError("owns_upstream_listeners must be a boolean")

    @classmethod
    def dedicated_process(
        cls,
        worker_id: str | None = None,
    ) -> StreamingWorkerOwnership:
        """Declare this process the sole routed streaming owner."""

        resolved = worker_id or f"pid-{os.getpid()}"
        return cls(worker_id=resolved, owns_upstream_listeners=True)

    @classmethod
    def unary_only(cls, worker_id: str | None = None) -> StreamingWorkerOwnership:
        """Declare a worker that must reject every streaming operation."""

        resolved = worker_id or f"pid-{os.getpid()}"
        return cls(worker_id=resolved, owns_upstream_listeners=False)


@dataclass(slots=True, eq=False)
class _FanoutSubscriber:
    include_snapshot: bool
    reliable: bool
    queue_capacity: int
    max_batches: int | None
    stop_signal: ThreadEvent
    queue: deque[SubscriptionBatch] = field(default_factory=deque)
    next_sequence: int = 0
    delivered_data_batches: int = 0
    accepting: bool = True
    terminal: bool = False
    continuity_lost: bool = False
    failure: Exception | None = None


@dataclass(slots=True, eq=False)
class _ViewUpstream:
    view_name: str
    include_snapshot: bool
    timeout_s: float | None
    subscribers: set[_FanoutSubscriber] = field(default_factory=set)
    iterator: Iterator[SubscriptionBatch] | None = None
    producer_task: asyncio.Task[None] | None = None
    producer_cancel_scope: anyio.CancelScope | None = None
    closed: anyio.Event = field(default_factory=anyio.Event)
    stop_requested: bool = False
    done: bool = False
    read_started: bool = False
    last_kind: SubscriptionMessageKind | None = None
    failure: Exception | None = None


def _is_async_callable(function: Callable[..., Any]) -> bool:
    """Return whether ``function`` has a native async call boundary."""

    if inspect.iscoroutinefunction(function):
        return True
    return inspect.iscoroutinefunction(type(function).__call__)


def _require_sync_result(value: T, *, operation: str) -> T:
    """Reject and dispose of awaitables returned through a synchronous API."""

    if not inspect.isawaitable(value):
        return value
    close = getattr(value, "close", None)
    cancel = getattr(value, "cancel", None)
    if callable(close):
        close()
    elif callable(cancel):
        cancel()
    raise TypeError(f"{operation} returned an awaitable through a synchronous callback")


def _invoke_sync(
    function: Callable[..., T],
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
) -> T:
    # BoundedSyncRunner owns the worker boundary and disposes an accidental
    # awaitable on the event-loop thread before raising the mode error.
    return function(*args, **kwargs)


def _positive_finite_timeout(value: Any, *, label: str) -> float:
    """Normalize a public timeout without accepting booleans or infinities."""

    if isinstance(value, bool):
        raise ValueError(f"{label} must be a positive finite number")
    try:
        normalized = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{label} must be a positive finite number") from None
    if not math.isfinite(normalized) or normalized <= 0:
        raise ValueError(f"{label} must be a positive finite number")
    return normalized


def _optional_positive_finite_timeout(
    value: Any | None,
    *,
    label: str,
) -> float | None:
    if value is None:
        return None
    return _positive_finite_timeout(value, label=label)


class PGViewServiceState(StrEnum):
    OPEN = "open"
    DRAINING = "draining"
    CLOSED = "closed"


class _PaginationInvariantError(RuntimeError):
    """Backend query data could not satisfy the keyset pagination contract."""


def _next_or_end(iterator: Iterator[T]) -> T | object:
    try:
        return next(iterator)
    except StopIteration:
        return _END


def _detached_exception(exception: Exception) -> Exception:
    """Copy an exception so concurrent subscribers never share traceback state."""

    try:
        detached = copy.copy(exception).with_traceback(None)
    except Exception:
        # Exception subclasses can implement hostile or non-copyable reduce
        # protocols. Failure fan-out must still terminate every waiter without
        # retaining or disclosing the original message.
        detached = RuntimeError("pgviewkit upstream subscription failed")
    detached.__cause__ = None
    detached.__context__ = None
    detached.__suppress_context__ = True
    return detached


def _encode_cursor_atom(value: Any) -> tuple[str, str]:
    if value is None:
        raise ValueError("primary-key cursor values must not be null")
    if isinstance(value, bool):
        return ("b", "1" if value else "0")
    if isinstance(value, int):
        return ("i", str(value))
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("primary-key cursor values must be finite")
        return ("f", repr(value))
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("primary-key cursor values must be finite")
        return ("d", str(value))
    if isinstance(value, (bytes, bytearray, memoryview)):
        encoded = base64.urlsafe_b64encode(bytes(value)).rstrip(b"=").decode("ascii")
        return ("bin", encoded)
    if isinstance(value, str):
        return ("s", value)
    if isinstance(value, datetime):
        return ("dt", value.isoformat())
    if isinstance(value, date):
        return ("date", value.isoformat())
    if isinstance(value, time):
        return ("time", value.isoformat())
    if isinstance(value, UUID):
        return ("u", str(value))
    raise ValueError(f"unsupported primary-key cursor value type {type(value).__name__!r}")


def _decode_cursor_atom(atom: Any) -> Any:
    if (
        not isinstance(atom, list)
        or len(atom) != 2
        or not isinstance(atom[0], str)
        or not isinstance(atom[1], str)
    ):
        raise ValueError("invalid cursor value")
    kind, encoded = atom
    try:
        if kind == "b":
            if encoded not in {"0", "1"}:
                raise ValueError("invalid boolean cursor value")
            return encoded == "1"
        if kind == "i":
            integer_value = int(encoded)
            if str(integer_value) != encoded:
                raise ValueError("non-canonical integer cursor value")
            return integer_value
        if kind == "f":
            float_value = float(encoded)
            if not math.isfinite(float_value) or repr(float_value) != encoded:
                raise ValueError("invalid floating-point cursor value")
            return float_value
        if kind == "d":
            decimal_value = Decimal(encoded)
            if not decimal_value.is_finite() or str(decimal_value) != encoded:
                raise ValueError("invalid decimal cursor value")
            return decimal_value
        if kind == "bin":
            if "=" in encoded:
                raise ValueError("invalid binary cursor value")
            binary_encoded = encoded.encode("ascii")
            padding = b"=" * ((4 - len(binary_encoded) % 4) % 4)
            binary_value = base64.b64decode(
                binary_encoded + padding,
                altchars=b"-_",
                validate=True,
            )
            canonical = base64.urlsafe_b64encode(binary_value).rstrip(b"=").decode("ascii")
            if canonical != encoded:
                raise ValueError("non-canonical binary cursor value")
            return binary_value
        if kind == "s":
            if "\x00" in encoded:
                raise ValueError("invalid string cursor value")
            return encoded
        if kind == "dt":
            datetime_value = datetime.fromisoformat(encoded)
            if datetime_value.isoformat() != encoded:
                raise ValueError("non-canonical datetime cursor value")
            return datetime_value
        if kind == "date":
            date_value = date.fromisoformat(encoded)
            if date_value.isoformat() != encoded:
                raise ValueError("non-canonical date cursor value")
            return date_value
        if kind == "time":
            time_value = time.fromisoformat(encoded)
            if time_value.isoformat() != encoded:
                raise ValueError("non-canonical time cursor value")
            return time_value
        if kind == "u":
            uuid_value = UUID(encoded)
            if str(uuid_value) != encoded:
                raise ValueError("non-canonical UUID cursor value")
            return uuid_value
    except (InvalidOperation, OverflowError, ValueError) as exc:
        raise ValueError("invalid cursor value") from exc
    raise ValueError("unsupported cursor value type")


def _encode_cursor(
    *,
    cursor_key: bytes,
    cursor_namespace: str,
    view_name: str,
    keys: tuple[str, ...],
    row: Mapping[str, Any],
) -> str:
    values = _cursor_atoms(row, keys=keys)
    payload = [
        _CURSOR_VERSION,
        cursor_namespace,
        view_name,
        list(keys),
        [list(atom) for atom in values],
    ]
    payload_raw = json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    signature = (
        base64.urlsafe_b64encode(hmac.new(cursor_key, payload_raw, hashlib.sha256).digest())
        .rstrip(b"=")
        .decode("ascii")
    )
    envelope = [payload, signature]
    raw = json.dumps(
        envelope,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    cursor = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    if len(cursor) > _MAX_CURSOR_LENGTH:
        raise _PaginationInvariantError("primary-key values are too large for a cursor")
    return cursor


def _cursor_atoms(
    row: Mapping[str, Any],
    *,
    keys: tuple[str, ...],
) -> tuple[tuple[str, str], ...]:
    """Return a hashable canonical key or reject malformed backend data."""

    try:
        values = tuple(_encode_cursor_atom(row[key]) for key in keys)
    except KeyError as exc:
        raise _PaginationInvariantError(
            f"query result is missing cursor key column {exc.args[0]!r}"
        ) from exc
    except (TypeError, ValueError) as exc:
        raise _PaginationInvariantError(
            "query result contains an invalid primary-key cursor value"
        ) from exc
    return values


def _validate_page_keys(
    rows: tuple[dict[str, Any], ...],
    *,
    keys: tuple[str, ...],
    maximum_rows: int,
) -> None:
    """Fail closed if one key can make this page's cursor ambiguous.

    The query asks for one look-ahead row. Therefore a duplicate split across
    the visible page boundary is present in this validation window. A later
    duplicate is checked when its own page is read. This gives keyset traversal
    an executable uniqueness guard even though Feldera view indexes themselves
    do not enforce uniqueness.
    """

    if len(rows) > maximum_rows:
        raise _PaginationInvariantError("query result exceeded the requested pagination window")
    seen: set[tuple[tuple[str, str], ...]] = set()
    for row in rows:
        encoded = _cursor_atoms(row, keys=keys)
        if encoded in seen:
            raise _PaginationInvariantError(
                "query result contains duplicate declared view-key values"
            )
        seen.add(encoded)


def _decode_cursor(
    cursor: str,
    *,
    cursor_key: bytes,
    cursor_namespace: str,
    view_name: str,
    keys: tuple[str, ...],
) -> tuple[Any, ...]:
    if not cursor or len(cursor) > _MAX_CURSOR_LENGTH or "=" in cursor:
        raise ValueError("invalid cursor")
    try:
        encoded = cursor.encode("ascii")
        padding = b"=" * ((4 - len(encoded) % 4) % 4)
        raw = base64.b64decode(encoded + padding, altchars=b"-_", validate=True)
        envelope = json.loads(raw.decode("utf-8"))
        canonical_raw = json.dumps(
            envelope,
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        canonical_cursor = base64.urlsafe_b64encode(canonical_raw).rstrip(b"=").decode("ascii")
    except (UnicodeError, binascii.Error, json.JSONDecodeError, ValueError) as exc:
        raise ValueError("invalid cursor") from exc
    if raw != canonical_raw or cursor != canonical_cursor:
        raise ValueError("non-canonical cursor")
    if not isinstance(envelope, list) or len(envelope) != 2 or not isinstance(envelope[1], str):
        raise ValueError("invalid cursor")
    payload, encoded_signature = envelope
    payload_raw = json.dumps(
        payload,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    expected_signature = (
        base64.urlsafe_b64encode(hmac.new(cursor_key, payload_raw, hashlib.sha256).digest())
        .rstrip(b"=")
        .decode("ascii")
    )
    if not hmac.compare_digest(encoded_signature, expected_signature):
        raise ValueError("invalid cursor signature")
    if not isinstance(payload, list) or len(payload) != 5:
        raise ValueError("invalid cursor")
    version, encoded_program, encoded_view, encoded_keys, encoded_values = payload
    if not isinstance(version, int) or isinstance(version, bool) or version != _CURSOR_VERSION:
        raise ValueError("unsupported cursor version")
    if (
        not isinstance(encoded_program, str)
        or not isinstance(encoded_view, str)
        or not isinstance(encoded_keys, list)
        or not all(isinstance(key, str) for key in encoded_keys)
    ):
        raise ValueError("invalid cursor")
    if (
        encoded_program != cursor_namespace
        or encoded_view != view_name
        or tuple(encoded_keys) != keys
    ):
        raise ValueError("cursor does not match the requested program view")
    if not isinstance(encoded_values, list) or len(encoded_values) != len(keys):
        raise ValueError("invalid cursor")
    return tuple(_decode_cursor_atom(atom) for atom in encoded_values)


def _sql_literal(value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):  # pragma: no cover - guarded by cursor decoding
            raise ValueError("cursor values must be finite")
        return repr(value)
    if isinstance(value, Decimal):
        if not value.is_finite():  # pragma: no cover - guarded by cursor decoding
            raise ValueError("cursor values must be finite")
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"x'{bytes(value).hex()}'"
    if isinstance(value, str):
        return quote_sql_string(value)
    if isinstance(value, (datetime, date, time)):
        return quote_sql_string(value.isoformat())
    if isinstance(value, UUID):
        return quote_sql_string(str(value))
    raise ValueError("unsupported cursor value")


def _keyset_predicate(keys: tuple[str, ...], values: tuple[Any, ...]) -> str:
    disjuncts: list[str] = []
    for index, key in enumerate(keys):
        terms = [
            f"{quote_identifier(keys[prior])} = {_sql_literal(values[prior])}"
            for prior in range(index)
        ]
        terms.append(f"{quote_identifier(key)} > {_sql_literal(values[index])}")
        disjuncts.append("(" + " AND ".join(terms) + ")")
    return "(" + " OR ".join(disjuncts) + ")"


class PGViewService:
    """Read/query/stream facade suitable for sharing by FastAPI request workers.

    It never deploys, replaces, starts, pauses, or deletes a pipeline. Those
    operations belong to :class:`pgviewkit.controller.DeploymentController`.
    """

    def __init__(
        self,
        backend: Backend,
        program: CompiledProgram,
        *,
        view_names: set[str] | frozenset[str] | tuple[str, ...],
        max_concurrency: int = 16,
        max_subscription_concurrency: int = 16,
        observation_timeout_s: float = 30.0,
        subscription_queue_capacity: int = 64,
        subscription_backpressure_timeout_s: float | None = 30.0,
        streaming_worker_ownership: StreamingWorkerOwnership | None = None,
        observer: ObserverCallback | None = None,
        deployment_verifier: Callable[[], PipelineStatus] | None = None,
        deployment_executor: Callable[[Callable[[], Any]], Any] | None = None,
        async_deployment_verifier: Callable[[], Awaitable[PipelineStatus]] | None = None,
        async_deployment_executor: (Callable[[Callable[[], Any]], Awaitable[Any]] | None) = None,
        cursor_signing_key: bytes | None = None,
        cursor_namespace: str | None = None,
    ) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be positive")
        if max_subscription_concurrency < 1:
            raise ValueError("max_subscription_concurrency must be positive")
        if subscription_queue_capacity < 2:
            raise ValueError("subscription_queue_capacity must be at least 2")
        observation_timeout_s = _positive_finite_timeout(
            observation_timeout_s,
            label="observation_timeout_s",
        )
        subscription_backpressure_timeout_s = _optional_positive_finite_timeout(
            subscription_backpressure_timeout_s,
            label="subscription_backpressure_timeout_s",
        )
        if streaming_worker_ownership is not None and not isinstance(
            streaming_worker_ownership, StreamingWorkerOwnership
        ):
            raise TypeError("streaming_worker_ownership must be StreamingWorkerOwnership")
        if deployment_verifier is not None and async_deployment_verifier is not None:
            raise ValueError("sync and async deployment verifiers are mutually exclusive")
        if deployment_executor is not None and async_deployment_executor is not None:
            raise ValueError("sync and async deployment executors are mutually exclusive")
        if async_deployment_executor is not None and deployment_verifier is not None:
            raise ValueError("an async executor cannot use a synchronous verifier")
        if deployment_executor is not None and async_deployment_verifier is not None:
            raise ValueError("a synchronous executor cannot use an async verifier")
        if deployment_verifier is not None and _is_async_callable(deployment_verifier):
            raise TypeError(
                "deployment_verifier must be synchronous; "
                "use async_deployment_verifier for an async callback"
            )
        if deployment_executor is not None and _is_async_callable(deployment_executor):
            raise TypeError(
                "deployment_executor must be synchronous; "
                "use async_deployment_executor for an async callback"
            )
        if async_deployment_verifier is not None and not _is_async_callable(
            async_deployment_verifier
        ):
            raise TypeError("async_deployment_verifier must be an async callable")
        if async_deployment_executor is not None and not _is_async_callable(
            async_deployment_executor
        ):
            raise TypeError("async_deployment_executor must be an async callable")
        normalized = frozenset(view_names)
        if not normalized:
            raise ValueError("at least one exposed view name is required")
        compiled_views = {view.name: view.primary_key for view in program.views}
        unknown = sorted(normalized.difference(compiled_views))
        if unknown:
            raise ValueError(f"exposed views are not present in the compiled program: {unknown!r}")
        unkeyed = sorted(name for name in normalized if not compiled_views[name])
        if unkeyed:
            raise ValueError(f"exposed views require non-empty primary keys: {unkeyed!r}")
        self.backend = backend
        self.program = program
        self.view_names = normalized
        self._view_keys = {name: compiled_views[name] for name in normalized}
        if cursor_signing_key is not None and len(cursor_signing_key) < 32:
            raise ValueError("cursor_signing_key must contain at least 32 bytes")
        # Direct service construction defaults to a process-local key. Prepared
        # multi-worker services always inject an application-owned shared key.
        # Neither path derives cursor material from secret-bearing program SQL.
        self._cursor_key = (
            secrets.token_bytes(32) if cursor_signing_key is None else bytes(cursor_signing_key)
        )
        self._cursor_namespace = program.name if cursor_namespace is None else cursor_namespace
        self._observer = observer
        self._deployment_verifier = deployment_verifier
        self._deployment_executor = deployment_executor
        self._async_deployment_verifier = async_deployment_verifier
        self._async_deployment_executor = async_deployment_executor
        self._runner = BoundedSyncRunner(max_concurrency)
        self._observation_timeout_s = observation_timeout_s
        # A subscription permit spans the complete iterator lifetime, including
        # backend construction and close. A semaphore is deliberately used
        # here because an async generator may be resumed or closed by a task
        # other than the one that first advanced it; CapacityLimiter tokens are
        # task-owned and cannot safely span that hand-off.
        self._subscription_limiter = anyio.Semaphore(max_subscription_concurrency)
        # Subscription SDK calls use their own worker pool so a blocked stream
        # cannot consume capacity reserved for unary status/query operations.
        self._subscription_runner = BoundedSyncRunner(max_subscription_concurrency)
        self._subscription_queue_capacity = subscription_queue_capacity
        self._subscription_backpressure_timeout_s = subscription_backpressure_timeout_s
        self._streaming_worker_ownership = streaming_worker_ownership
        self._stream_condition = anyio.Condition()
        self._view_upstreams: dict[str, _ViewUpstream] = {}
        self._lifecycle = PGViewServiceState.OPEN
        self._lifecycle_condition = anyio.Condition()
        self._active_unary = 0
        self._active_subscriptions = 0
        self._subscription_stop_signals: set[ThreadEvent] = set()

    @property
    def state(self) -> PGViewServiceState:
        return self._lifecycle

    @property
    def active_operations(self) -> int:
        return self._active_unary + self._active_subscriptions

    @property
    def streaming_worker_ownership(self) -> StreamingWorkerOwnership | None:
        """Return the explicit dedicated-worker declaration, when configured."""

        return self._streaming_worker_ownership

    @property
    def active_upstream_listeners(self) -> int:
        """Return the number of process-local view producers currently registered."""

        return len(self._view_upstreams)

    @asynccontextmanager
    async def _admit(
        self,
        *,
        subscription_stop_signal: ThreadEvent | None = None,
    ) -> AsyncIterator[None]:
        async with self._lifecycle_condition:
            if self._lifecycle is not PGViewServiceState.OPEN:
                raise ServiceLifecycleError(
                    f"pgviewkit service is {self._lifecycle.value} and rejects new work"
                )
            if subscription_stop_signal is None:
                self._active_unary += 1
            else:
                self._active_subscriptions += 1
                self._subscription_stop_signals.add(subscription_stop_signal)
        try:
            yield
        finally:

            async def release_admission() -> None:
                async with self._lifecycle_condition:
                    if subscription_stop_signal is None:
                        self._active_unary -= 1
                    else:
                        self._active_subscriptions -= 1
                        self._subscription_stop_signals.discard(subscription_stop_signal)
                    self._lifecycle_condition.notify_all()

            await complete_async_call(release_admission)

    @asynccontextmanager
    async def unary_operation(self) -> AsyncIterator[None]:
        """Admit router-owned unary work into the service lifecycle.

        Service methods already hold this admission around their complete
        operation. Integrations use this context for unary work implemented
        outside those methods, such as static route metadata or an optional
        deployment-inspection provider.
        """

        async with self._admit():
            yield

    async def _wait_until_idle(self) -> None:
        async with self._lifecycle_condition:
            while self.active_operations:
                await self._lifecycle_condition.wait()

    async def drain(self, *, timeout_s: float | None = None) -> None:
        """Reject new work, signal streams, and await admitted operations."""

        timeout_s = _optional_positive_finite_timeout(timeout_s, label="timeout_s")
        async with self._lifecycle_condition:
            if self._lifecycle is PGViewServiceState.CLOSED:
                return
            self._lifecycle = PGViewServiceState.DRAINING
            stop_signals = tuple(self._subscription_stop_signals)
            self._lifecycle_condition.notify_all()
        for stop_signal in stop_signals:
            stop_signal.set()

        async def finish_drain() -> None:
            await self._stop_all_upstreams()
            await self._wait_until_idle()

        if timeout_s is None:
            await finish_drain()
        else:
            with anyio.fail_after(timeout_s):
                await finish_drain()

    async def aclose(self, *, timeout_s: float | None = None) -> None:
        """Drain unary work, cancel streams, and close only after workers exit.

        A timeout leaves the service in ``DRAINING``.  Caller-owned backend and
        database resources are never closed by this service.
        """

        timeout_s = _optional_positive_finite_timeout(timeout_s, label="timeout_s")
        started_at = anyio.current_time()
        async with self._lifecycle_condition:
            if self._lifecycle is PGViewServiceState.CLOSED:
                return
            self._lifecycle = PGViewServiceState.DRAINING
            stop_signals = tuple(self._subscription_stop_signals)
            self._lifecycle_condition.notify_all()
        for stop_signal in stop_signals:
            stop_signal.set()

        async def finish_drain() -> None:
            await self._stop_all_upstreams()
            await self._wait_until_idle()

        if timeout_s is None:
            await finish_drain()
        else:
            with anyio.fail_after(timeout_s):
                await finish_drain()

        if timeout_s is None:
            runner_timeout_s = 30.0
        else:
            runner_timeout_s = timeout_s - (anyio.current_time() - started_at)
            if runner_timeout_s <= 0:
                raise TimeoutError("pgviewkit service close exceeded its deadline")

        runner_failures: list[BaseException] = []

        async def close_runner(runner: BoundedSyncRunner) -> None:
            try:
                await runner.aclose(timeout_s=runner_timeout_s)
            except BaseException as exc:
                runner_failures.append(exc)

        # No admitted operation can dispatch more SDK work after
        # ``finish_drain``. Close both independent budgets concurrently so the
        # caller's timeout remains one total service deadline.
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(close_runner, self._runner)
            task_group.start_soon(close_runner, self._subscription_runner)
        if runner_failures:
            raise runner_failures[0]

        async def finish_close() -> None:
            async with self._lifecycle_condition:
                if self.active_operations:
                    raise RuntimeError("service close lost its drain invariant")
                self._lifecycle = PGViewServiceState.CLOSED
                self._lifecycle_condition.notify_all()

        await complete_async_call(finish_close)

    async def _call(self, function: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        """Run a resource-owning synchronous call through cleanup-safe cancellation."""

        operation = partial(_invoke_sync, function, args, kwargs)
        return await self._runner.run(operation)

    def _observation_timeout_error(self, *, operation: str) -> BackendTimeoutError:
        """Return a stable timeout without retaining SDK or callback details."""

        error = BackendTimeoutError(
            "backend observation exceeded its deadline (details redacted)",
            operation=operation,
            pipeline_name=self.program.name,
            retryable=True,
        )
        error.__cause__ = None
        error.__context__ = None
        error.__suppress_context__ = True
        return error

    async def _observation_call_with_runner(
        self,
        runner: BoundedSyncRunner,
        function: Callable[..., T],
        /,
        *args: Any,
        operation: str,
        **kwargs: Any,
    ) -> T:
        """Run one abandonable read while retaining live-worker capacity."""

        timed_out = False
        try:
            return await runner.run_observation(
                function,
                *args,
                timeout_s=self._observation_timeout_s,
                operation=operation,
                **kwargs,
            )
        except AsyncExecutionTimeoutError:
            timed_out = True
        if not timed_out:  # pragma: no cover - exception control-flow invariant
            raise RuntimeError("observation timeout normalization lost its failure")
        raise self._observation_timeout_error(operation=operation) from None

    async def _observation_call(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        operation: str,
        **kwargs: Any,
    ) -> T:
        return await self._observation_call_with_runner(
            self._runner,
            function,
            *args,
            operation=operation,
            **kwargs,
        )

    async def _async_observation_call(
        self,
        function: Callable[[], Awaitable[T]],
        *,
        operation: str,
    ) -> T:
        """Bound a native-async read, allowing its cancellation cleanup to finish."""

        timed_out = False
        try:
            return await run_async_call_with_deadline(
                function,
                timeout_s=self._observation_timeout_s,
                operation=operation,
            )
        except AsyncExecutionTimeoutError:
            timed_out = True
        if not timed_out:  # pragma: no cover - exception control-flow invariant
            raise RuntimeError("async observation timeout normalization lost its failure")
        raise self._observation_timeout_error(operation=operation) from None

    async def _subscription_call(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> T:
        operation = partial(_invoke_sync, function, args, kwargs)
        return await self._subscription_runner.run(operation)

    def _guarded_sync_call(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> T:
        operation = partial(function, *args, **kwargs)
        if self._deployment_executor is not None:
            return cast(T, self._deployment_executor(operation))
        if self._deployment_verifier is not None:
            verification = self._deployment_verifier()
            if inspect.isawaitable(verification):
                # Return the loop-affine object to BoundedSyncRunner; it owns
                # rejection and disposal on the event-loop thread.
                return cast(T, verification)
        return operation()

    async def _guarded_call(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        observation_operation: str | None = None,
        **kwargs: Any,
    ) -> T:
        operation = partial(function, *args, **kwargs)
        async_executor = self._async_deployment_executor
        if async_executor is not None:

            async def execute() -> T:
                return _require_sync_result(
                    cast(T, await async_executor(operation)),
                    operation="async_deployment_executor",
                )

            if observation_operation is not None:
                return await self._async_observation_call(
                    execute,
                    operation=observation_operation,
                )
            return await execute()
        if observation_operation is not None:
            return await self._observation_call_with_runner(
                self._runner,
                self._guarded_sync_call,
                function,
                *args,
                operation=observation_operation,
                **kwargs,
            )
        return await self._call(self._guarded_sync_call, function, *args, **kwargs)

    async def _guarded_subscription_probe(self) -> PipelineStatus:
        """Linearize one subscription boundary against the exact deployment."""

        return await self._guarded_read_probe(
            operation="subscribe",
            allowed_states=frozenset({PipelineState.RUNNING}),
        )

    async def _guarded_read_probe(
        self,
        *,
        operation: str,
        allowed_states: frozenset[PipelineState],
    ) -> PipelineStatus:
        """Verify one short read boundary without spanning external I/O."""

        # Prepared services supply a verifier that already performs the exact
        # ledger/physical/content/state observation. Calling backend.status in
        # addition would both weaken that single-observation contract and can
        # recursively enter the controller's execution budget. Keep the
        # executor-only branch for directly constructed legacy integrations.
        async_verifier = self._async_deployment_verifier
        if async_verifier is not None:

            async def verify() -> PipelineStatus:
                return _require_sync_result(
                    await async_verifier(),
                    operation="async_deployment_verifier",
                )

            status = await self._async_observation_call(
                verify,
                operation=operation,
            )
        elif self._deployment_verifier is not None:
            status = await self._observation_call_with_runner(
                self._runner,
                self._deployment_verifier,
                operation=operation,
            )
        else:
            status = await self._guarded_call(
                self.backend.status,
                self.program.name,
                observation_operation=operation,
            )
        if status.state not in allowed_states:
            raise InvalidPipelineStateError(
                f"pipeline state does not permit {operation}",
                operation=operation,
                pipeline_name=self.program.name,
                details={"state": status.state.value},
            )
        return status

    def _view(self, view_name: str) -> str:
        if view_name not in self.view_names:
            raise KeyError(f"view {view_name!r} is not exposed by this service")
        return view_name

    def _require_streaming_worker_owner(self) -> None:
        ownership = self._streaming_worker_ownership
        if ownership is None:
            raise StreamingWorkerOwnershipError(
                "streaming is disabled until a dedicated worker ownership strategy is configured"
            )
        if not ownership.owns_upstream_listeners:
            raise StreamingWorkerOwnershipError(
                "this pgviewkit service is not the designated streaming worker "
                f"({ownership.worker_id!r})"
            )

    @staticmethod
    def _subscriber_message(
        subscriber: _FanoutSubscriber,
        batch: SubscriptionBatch,
    ) -> SubscriptionBatch:
        lossless = batch.lossless and subscriber.reliable and not subscriber.continuity_lost
        message = batch.model_copy(
            update={
                "sequence": subscriber.next_sequence,
                "lossless": lossless,
            }
        )
        subscriber.next_sequence += 1
        return message

    def _subscriber_control(
        self,
        subscriber: _FanoutSubscriber,
        upstream: _ViewUpstream,
        kind: SubscriptionMessageKind,
        *,
        dropped_batches: int = 0,
    ) -> SubscriptionBatch:
        message = SubscriptionBatch(
            pipeline_name=self.program.name,
            relation_name=upstream.view_name,
            sequence=subscriber.next_sequence,
            kind=kind,
            snapshot=False,
            lossless=False,
            dropped_batches=dropped_batches,
        )
        subscriber.next_sequence += 1
        return message

    def _mark_subscriber_resync(
        self,
        subscriber: _FanoutSubscriber,
        upstream: _ViewUpstream,
        *,
        terminal: bool = False,
    ) -> None:
        if subscriber.continuity_lost:
            return
        subscriber.continuity_lost = True
        subscriber.queue.append(
            self._subscriber_control(
                subscriber,
                upstream,
                SubscriptionMessageKind.RESYNC_REQUIRED,
            )
        )
        if terminal:
            subscriber.accepting = False
            subscriber.terminal = True

    async def _register_fanout_subscriber(
        self,
        *,
        view: str,
        include_snapshot: bool,
        reliable: bool,
        timeout_s: float | None,
        max_batches: int | None,
        stop_signal: ThreadEvent,
    ) -> tuple[_ViewUpstream, _FanoutSubscriber] | None:
        created = False
        while True:
            async with self._stream_condition:
                if stop_signal.is_set():
                    return None
                upstream = self._view_upstreams.get(view)
                if upstream is not None and (upstream.done or upstream.stop_requested):
                    await self._stream_condition.wait()
                    continue
                if upstream is None:
                    upstream = _ViewUpstream(
                        view_name=view,
                        include_snapshot=include_snapshot,
                        timeout_s=timeout_s,
                    )
                    self._view_upstreams[view] = upstream
                    created = True

                subscriber = _FanoutSubscriber(
                    include_snapshot=include_snapshot,
                    reliable=reliable,
                    queue_capacity=self._subscription_queue_capacity,
                    max_batches=max_batches,
                    stop_signal=stop_signal,
                )
                # Public/lossy transports can never claim continuity. A late or
                # differently configured internal joiner likewise cannot share
                # the upstream's already-started snapshot boundary silently.
                late_or_mismatched = (
                    upstream.read_started or include_snapshot != upstream.include_snapshot
                )
                if late_or_mismatched:
                    self._mark_subscriber_resync(
                        subscriber,
                        upstream,
                        terminal=True,
                    )
                elif not reliable:
                    self._mark_subscriber_resync(subscriber, upstream)
                upstream.subscribers.add(subscriber)
                self._stream_condition.notify_all()
                break

        if created:
            self._spawn_upstream_producer(upstream)
        return upstream, subscriber

    def _spawn_upstream_producer(self, upstream: _ViewUpstream) -> None:
        async def producer() -> None:
            with anyio.CancelScope() as cancel_scope:
                upstream.producer_cancel_scope = cancel_scope
                if upstream.stop_requested:
                    cancel_scope.cancel()
                await self._run_upstream_producer(upstream)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - exercised by downstream Trio users
            trio_lowlevel = importlib.import_module("trio.lowlevel")
            trio_lowlevel.spawn_system_task(producer)
        else:
            upstream.producer_task = loop.create_task(
                producer(),
                name=f"pgviewkit:{self.program.name}:{upstream.view_name}",
            )

    @staticmethod
    def _upstream_should_stop(upstream: _ViewUpstream) -> bool:
        """Read cross-task stop state without relying on local type narrowing."""

        return upstream.stop_requested

    async def _publish_upstream_failure(
        self,
        upstream: _ViewUpstream,
        failure: Exception,
    ) -> None:
        async with self._stream_condition:
            upstream.failure = _detached_exception(failure)
            for subscriber in upstream.subscribers:
                if subscriber.accepting:
                    subscriber.accepting = False
                    subscriber.failure = _detached_exception(failure)
            self._stream_condition.notify_all()

    @staticmethod
    def _subscriber_receives(
        subscriber: _FanoutSubscriber,
        batch: SubscriptionBatch,
    ) -> bool:
        return not (batch.snapshot is True and not subscriber.include_snapshot)

    async def _construct_upstream_iterator(
        self,
        upstream: _ViewUpstream,
    ) -> Iterator[SubscriptionBatch] | None:
        """Construct one iterator between exact probes on the owning runner.

        Deployment executors can own mutation serialization and must never own
        an iterator-producing SDK call. The service's subscription runner keeps
        the returned resource reachable across cancellation and independently
        bounded from unary/controller capacity. If the post-construction probe
        fails, close the unpublished iterator before exposing that failure.
        """

        await self._guarded_subscription_probe()
        if self._upstream_should_stop(upstream):
            return None

        iterator = await self._subscription_call(
            self.backend.subscribe,
            self.program.name,
            upstream.view_name,
            include_snapshot=upstream.include_snapshot,
            backpressure=True,
            timeout_s=upstream.timeout_s,
            max_batches=None,
        )
        try:
            await self._guarded_subscription_probe()
        except BaseException:
            close = getattr(iterator, "close", None)
            if callable(close):
                # The exact post-probe failure is primary. The iterator is no
                # longer published or reachable by a consumer, and its close
                # attempt completes before that failure escapes.
                with suppress(BaseException):
                    await complete_async_call(lambda: self._subscription_call(close))
            raise
        return iterator

    async def _fanout_batch(
        self,
        upstream: _ViewUpstream,
        batch: SubscriptionBatch,
    ) -> None:
        deadline = (
            None
            if self._subscription_backpressure_timeout_s is None
            else anyio.current_time() + self._subscription_backpressure_timeout_s
        )
        async with self._stream_condition:
            while True:
                blockers = [
                    subscriber
                    for subscriber in upstream.subscribers
                    if subscriber.accepting
                    and subscriber.reliable
                    and self._subscriber_receives(subscriber, batch)
                    and len(subscriber.queue) >= subscriber.queue_capacity
                ]
                if not blockers or upstream.stop_requested:
                    break
                if deadline is None:
                    await self._stream_condition.wait()
                    continue
                remaining = deadline - anyio.current_time()
                if remaining > 0:
                    with anyio.move_on_after(remaining) as wait_scope:
                        await self._stream_condition.wait()
                    if not wait_scope.cancel_called:
                        continue
                for subscriber in blockers:
                    subscriber.accepting = False
                    subscriber.failure = SubscriptionOverflowError(
                        "reliable subscriber did not drain its bounded fan-out queue",
                        operation="subscribe",
                        pipeline_name=self.program.name,
                        details={"queue_capacity": subscriber.queue_capacity},
                        retryable=True,
                    )
                self._stream_condition.notify_all()

            if self._upstream_should_stop(upstream):
                return

            for subscriber in tuple(upstream.subscribers):
                if not subscriber.accepting or not self._subscriber_receives(subscriber, batch):
                    continue
                if len(subscriber.queue) >= subscriber.queue_capacity:
                    # Reliable queues were handled above. A lossy queue discards
                    # all ambiguous buffered state, reports the loss, requires a
                    # fresh snapshot, and then terminates this subscriber.
                    dropped = sum(
                        item.kind is SubscriptionMessageKind.DATA for item in subscriber.queue
                    ) + int(batch.kind is SubscriptionMessageKind.DATA)
                    subscriber.queue.clear()
                    subscriber.accepting = False
                    subscriber.terminal = True
                    subscriber.continuity_lost = True
                    subscriber.queue.append(
                        self._subscriber_control(
                            subscriber,
                            upstream,
                            SubscriptionMessageKind.OVERFLOW,
                            dropped_batches=max(1, dropped),
                        )
                    )
                    subscriber.queue.append(
                        self._subscriber_control(
                            subscriber,
                            upstream,
                            SubscriptionMessageKind.RESYNC_REQUIRED,
                        )
                    )
                    continue
                subscriber.queue.append(self._subscriber_message(subscriber, batch))
            upstream.last_kind = batch.kind
            if not any(subscriber.accepting for subscriber in upstream.subscribers):
                upstream.stop_requested = True
            self._stream_condition.notify_all()

    async def _run_upstream_producer(self, upstream: _ViewUpstream) -> None:
        iterator: Iterator[SubscriptionBatch] | None = None
        permit_acquired = False
        body_failure: Exception | None = None
        cancelled_class = anyio.get_cancelled_exc_class()
        try:
            await self._subscription_limiter.acquire()
            permit_acquired = True
            if self._upstream_should_stop(upstream):
                return
            # Once backend construction starts, retain its returned resource
            # even if the last client disconnects concurrently. Otherwise the
            # completion-safe worker can return an iterator after cancellation
            # while this task has lost the only reference capable of closing it.
            with anyio.CancelScope(shield=True):
                iterator = await self._construct_upstream_iterator(upstream)
                if iterator is None:
                    return
                upstream.iterator = iterator
            if self._upstream_should_stop(upstream):
                return
            while not self._upstream_should_stop(upstream):
                await self._guarded_subscription_probe()
                if self._upstream_should_stop(upstream):
                    return
                async with self._stream_condition:
                    upstream.read_started = True
                    self._stream_condition.notify_all()
                item = await self._subscription_call(_next_or_end, iterator)
                if self._upstream_should_stop(upstream):
                    return
                if item is _END:
                    if upstream.last_kind is not SubscriptionMessageKind.RESYNC_REQUIRED:
                        await self._fanout_batch(
                            upstream,
                            SubscriptionBatch(
                                pipeline_name=self.program.name,
                                relation_name=upstream.view_name,
                                sequence=0,
                                kind=SubscriptionMessageKind.RESYNC_REQUIRED,
                                snapshot=False,
                                lossless=False,
                            ),
                        )
                    return
                if not isinstance(item, SubscriptionBatch):
                    raise TypeError("backend subscription yielded an invalid batch")
                await self._guarded_subscription_probe()
                if self._upstream_should_stop(upstream):
                    return
                await self._fanout_batch(upstream, item)
                if item.kind in {
                    SubscriptionMessageKind.END,
                    SubscriptionMessageKind.RESYNC_REQUIRED,
                }:
                    return
        except BaseException as exc:
            if isinstance(exc, cancelled_class):
                pass
            elif isinstance(exc, Exception):
                body_failure = exc
                await self._publish_upstream_failure(upstream, exc)
            else:  # pragma: no cover - process-level exceptions remain process-level
                raise
        finally:
            # Cancellation may already be active in the producer scope. The
            # SDK close, permit release, registry removal, and waiter signal
            # form one cleanup transaction; shielding only the SDK close can
            # strand subscribers forever on ``upstream.closed``.
            with anyio.CancelScope(shield=True):
                if iterator is not None:
                    close = getattr(iterator, "close", None)
                    if callable(close):
                        try:
                            await self._subscription_call(close)
                        except Exception as exc:
                            if body_failure is None:
                                await self._publish_upstream_failure(upstream, exc)
                if permit_acquired:
                    self._subscription_limiter.release()
                async with self._stream_condition:
                    upstream.done = True
                    upstream.stop_requested = True
                    if self._view_upstreams.get(upstream.view_name) is upstream:
                        del self._view_upstreams[upstream.view_name]
                    upstream.closed.set()
                    self._stream_condition.notify_all()

    async def _request_upstream_stop(self, upstream: _ViewUpstream) -> None:
        async with self._stream_condition:
            if upstream.done:
                return
            upstream.stop_requested = True
            cancel_scope = upstream.producer_cancel_scope
            self._stream_condition.notify_all()
        if cancel_scope is not None:
            cancel_scope.cancel()
        # Do not call ``asyncio.Task.cancel()`` here. Direct task cancellation
        # can pierce AnyIO cleanup shields between SDK close and the registry
        # notification. A producer that has not installed its scope yet sees
        # ``stop_requested`` immediately on startup and cancels that scope.
        await complete_async_call(upstream.closed.wait)

    async def _stop_all_upstreams(self) -> None:
        async with self._stream_condition:
            upstreams = tuple(self._view_upstreams.values())
        for upstream in upstreams:
            await self._request_upstream_stop(upstream)

    async def _unregister_fanout_subscriber(
        self,
        upstream: _ViewUpstream,
        subscriber: _FanoutSubscriber,
    ) -> None:
        async with self._stream_condition:
            upstream.subscribers.discard(subscriber)
            should_stop = not upstream.subscribers and not upstream.done
            self._stream_condition.notify_all()
        if should_stop:
            await self._request_upstream_stop(upstream)
        if upstream.failure is not None:
            raise _detached_exception(upstream.failure)

    async def _next_fanout_batch(
        self,
        upstream: _ViewUpstream,
        subscriber: _FanoutSubscriber,
    ) -> SubscriptionBatch | object:
        async with self._stream_condition:
            while True:
                if subscriber.stop_signal.is_set():
                    return _END
                if subscriber.queue:
                    batch = subscriber.queue.popleft()
                    if batch.kind is SubscriptionMessageKind.DATA:
                        subscriber.delivered_data_batches += 1
                        if (
                            subscriber.max_batches is not None
                            and subscriber.delivered_data_batches >= subscriber.max_batches
                        ):
                            subscriber.accepting = False
                            subscriber.terminal = True
                            subscriber.queue.clear()
                    self._stream_condition.notify_all()
                    return batch
                if subscriber.failure is not None:
                    raise subscriber.failure
                if subscriber.terminal or upstream.done:
                    return _END
                await self._stream_condition.wait()

    async def status(self) -> PipelineStatus:
        async with self.unary_operation():
            with observe_operation(
                self._observer,
                pipeline_name=self.program.name,
                action=OperationAction.STATUS,
            ) as span:
                result: PipelineStatus
                async_verifier = self._async_deployment_verifier
                if async_verifier is not None:

                    async def verify() -> PipelineStatus:
                        return _require_sync_result(
                            await async_verifier(),
                            operation="async_deployment_verifier",
                        )

                    result = await self._async_observation_call(
                        verify,
                        operation="status",
                    )
                elif self._deployment_verifier is not None:
                    result = await self._observation_call(
                        self._deployment_verifier,
                        operation="status",
                    )
                else:
                    result = await self._observation_call(
                        self.backend.status,
                        self.program.name,
                        operation="status",
                    )
                span.annotate(state=result.state.value)
                return result

    async def ready(self) -> bool:
        status = await self.status()
        return status.state in {PipelineState.RUNNING, PipelineState.PAUSED}

    async def preflight_subscription(self) -> None:
        """Probe the exact deployment before streaming response headers are sent.

        This is advisory against races. Subscription construction and the
        boundaries before and after every blocking ``next()`` are fenced; the
        network read itself is deliberately outside the PostgreSQL lease.
        """

        self._require_streaming_worker_owner()
        async with self.unary_operation():
            await self._guarded_subscription_probe()

    async def snapshot(
        self,
        view_name: str,
        *,
        limit: int = 1_000,
        cursor: str | None = None,
    ) -> QueryResult:
        """Read a deterministic keyset page from an allowlisted materialized view.

        A cursor defines ordering, not a transaction spanning HTTP requests. Each
        page observes the engine independently, so concurrent inserts, updates,
        and deletes can appear, disappear, or move between pages.
        """

        async with self.unary_operation():
            with observe_operation(
                self._observer,
                pipeline_name=self.program.name,
                action=OperationAction.QUERY,
            ) as span:
                view = self._view(view_name)
                if not 1 <= limit <= 10_000:
                    raise ValueError("limit must be between 1 and 10000")
                keys = self._view_keys[view]
                values = (
                    ()
                    if cursor is None
                    else _decode_cursor(
                        cursor,
                        cursor_key=self._cursor_key,
                        cursor_namespace=self._cursor_namespace,
                        view_name=view,
                        keys=keys,
                    )
                )
                where = "" if not values else f" WHERE {_keyset_predicate(keys, values)}"
                order_by = ", ".join(f"{quote_identifier(key)} ASC" for key in keys)
                sql = AdHocSql(
                    f"SELECT * FROM {quote_identifier(view)}{where} "
                    f"ORDER BY {order_by} LIMIT {int(limit) + 1}"
                )
                allowed_states = frozenset({PipelineState.RUNNING, PipelineState.PAUSED})
                await self._guarded_read_probe(
                    operation="query",
                    allowed_states=allowed_states,
                )
                result = cast(
                    QueryResult,
                    await self._observation_call(
                        self.backend.query,
                        self.program.name,
                        sql,
                        operation="query",
                    ),
                )
                await self._guarded_read_probe(
                    operation="query",
                    allowed_states=allowed_states,
                )
                if result.observed_state is not None:
                    span.annotate(state=result.observed_state.value)
                _validate_page_keys(
                    result.rows,
                    keys=keys,
                    maximum_rows=limit + 1,
                )
                visible_rows = result.rows[:limit]
                next_cursor = None
                if len(result.rows) > limit:
                    next_cursor = _encode_cursor(
                        cursor_key=self._cursor_key,
                        cursor_namespace=self._cursor_namespace,
                        view_name=view,
                        keys=keys,
                        row=visible_rows[-1],
                    )
                return result.model_copy(
                    update={
                        "rows": visible_rows,
                        "row_count": len(visible_rows),
                        "next_cursor": next_cursor,
                    }
                )

    async def subscribe(
        self,
        view_name: str,
        *,
        include_snapshot: bool = True,
        reliable: bool = True,
        timeout_s: float | None = 30.0,
        max_batches: int | None = None,
    ) -> AsyncIterator[SubscriptionBatch]:
        """Yield one bounded process-local fan-out of a view's upstream stream.

        Exactly one backend iterator is opened for a view in this service
        process. The first attached subscriber selects the upstream snapshot and
        transport timeout options; later subscribers share that iterator. A
        late join receives ``resync_required`` because a process-local transport
        sequence is not a durable connector cursor.

        Reliable internal subscribers backpressure the single producer while
        their bounded queue is full. Public/lossy subscribers never block the
        producer: overflow replaces ambiguous buffered state with explicit
        ``overflow`` and ``resync_required`` records and terminates that client.
        """

        timeout_s = _optional_positive_finite_timeout(timeout_s, label="timeout_s")
        if max_batches is not None and max_batches <= 0:
            raise ValueError("max_batches must be positive")
        self._require_streaming_worker_owner()

        stop_signal = ThreadEvent()
        async with self._admit(subscription_stop_signal=stop_signal):
            with observe_operation(
                self._observer,
                pipeline_name=self.program.name,
                action=OperationAction.SUBSCRIBE,
            ):
                view = self._view(view_name)
                registration = await self._register_fanout_subscriber(
                    view=view,
                    include_snapshot=include_snapshot,
                    reliable=reliable,
                    timeout_s=timeout_s,
                    max_batches=max_batches,
                    stop_signal=stop_signal,
                )
                if registration is None:
                    return
                upstream, subscriber = registration
                primary_failure = False
                try:
                    while True:
                        item = await self._next_fanout_batch(upstream, subscriber)
                        if item is _END or stop_signal.is_set():
                            return
                        assert isinstance(item, SubscriptionBatch)
                        yield item
                except BaseException:
                    primary_failure = True
                    raise
                finally:
                    try:
                        await complete_async_call(
                            lambda: self._unregister_fanout_subscriber(upstream, subscriber)
                        )
                    except BaseException:
                        if not primary_failure:
                            raise


__all__ = ["PGViewService", "PGViewServiceState", "StreamingWorkerOwnership"]
