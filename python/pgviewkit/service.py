"""Async, stateless application service over the synchronous backend SDK."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import inspect
import json
import math
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from functools import partial
from threading import Event as ThreadEvent
from typing import Any, TypeVar, cast
from uuid import UUID

import anyio

from ._async import BoundedSyncRunner, complete_async_call
from .backend import Backend
from .compiler import quote_identifier, quote_sql_string
from .errors import InvalidPipelineStateError, ServiceLifecycleError
from .models import (
    CompiledProgram,
    PipelineState,
    PipelineStatus,
    QueryResult,
    SubscriptionBatch,
)
from .observer import ObserverCallback, OperationAction, observe_operation

T = TypeVar("T")
_END = object()
_CURSOR_VERSION = 1
_MAX_CURSOR_LENGTH = 4_096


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
    return _require_sync_result(
        function(*args, **kwargs),
        operation="synchronous service operation",
    )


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


def _encode_cursor_atom(value: Any) -> list[str]:
    if value is None:
        raise ValueError("primary-key cursor values must not be null")
    if isinstance(value, bool):
        return ["b", "1" if value else "0"]
    if isinstance(value, int):
        return ["i", str(value)]
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("primary-key cursor values must be finite")
        return ["f", repr(value)]
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("primary-key cursor values must be finite")
        return ["d", str(value)]
    if isinstance(value, (bytes, bytearray, memoryview)):
        encoded = base64.urlsafe_b64encode(bytes(value)).rstrip(b"=").decode("ascii")
        return ["bin", encoded]
    if isinstance(value, str):
        return ["s", value]
    if isinstance(value, datetime):
        return ["dt", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, time):
        return ["time", value.isoformat()]
    if isinstance(value, UUID):
        return ["u", str(value)]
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
    try:
        values = [_encode_cursor_atom(row[key]) for key in keys]
    except KeyError as exc:
        raise _PaginationInvariantError(
            f"query result is missing cursor key column {exc.args[0]!r}"
        ) from exc
    except (TypeError, ValueError) as exc:
        raise _PaginationInvariantError(
            "query result contains an invalid primary-key cursor value"
        ) from exc
    payload = [
        _CURSOR_VERSION,
        cursor_namespace,
        view_name,
        list(keys),
        values,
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
        # A subscription permit spans the complete iterator lifetime, including
        # backend construction and close. A semaphore is deliberately used
        # here because an async generator may be resumed or closed by a task
        # other than the one that first advanced it; CapacityLimiter tokens are
        # task-owned and cannot safely span that hand-off.
        self._subscription_limiter = anyio.Semaphore(max_subscription_concurrency)
        # Subscription SDK calls use their own worker pool so a blocked stream
        # cannot consume capacity reserved for unary status/query operations.
        self._subscription_runner = BoundedSyncRunner(max_subscription_concurrency)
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

        if timeout_s is not None and timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        async with self._lifecycle_condition:
            if self._lifecycle is PGViewServiceState.CLOSED:
                return
            self._lifecycle = PGViewServiceState.DRAINING
            stop_signals = tuple(self._subscription_stop_signals)
            self._lifecycle_condition.notify_all()
        for stop_signal in stop_signals:
            stop_signal.set()
        if timeout_s is None:
            await self._wait_until_idle()
        else:
            with anyio.fail_after(timeout_s):
                await self._wait_until_idle()

    async def aclose(self, *, timeout_s: float | None = None) -> None:
        """Drain unary work, cancel streams, and close only after workers exit.

        A timeout leaves the service in ``DRAINING``.  Caller-owned backend and
        database resources are never closed by this service.
        """

        if timeout_s is not None and timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        async with self._lifecycle_condition:
            if self._lifecycle is PGViewServiceState.CLOSED:
                return
            self._lifecycle = PGViewServiceState.DRAINING
            stop_signals = tuple(self._subscription_stop_signals)
            self._lifecycle_condition.notify_all()
        for stop_signal in stop_signals:
            stop_signal.set()
        if timeout_s is None:
            await self._wait_until_idle()
        else:
            with anyio.fail_after(timeout_s):
                await self._wait_until_idle()

        async def finish_close() -> None:
            async with self._lifecycle_condition:
                if self.active_operations:
                    raise RuntimeError("service close lost its drain invariant")
                self._lifecycle = PGViewServiceState.CLOSED
                self._lifecycle_condition.notify_all()

        await complete_async_call(finish_close)

    async def _call(self, function: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        operation = partial(_invoke_sync, function, args, kwargs)
        return await self._runner.run(operation)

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
            return _require_sync_result(
                cast(T, self._deployment_executor(operation)),
                operation="deployment_executor",
            )
        if self._deployment_verifier is not None:
            _require_sync_result(
                self._deployment_verifier(),
                operation="deployment_verifier",
            )
        return _require_sync_result(operation(), operation="backend operation")

    async def _guarded_call(
        self,
        function: Callable[..., T],
        /,
        *args: Any,
        subscription: bool = False,
        **kwargs: Any,
    ) -> T:
        operation = partial(function, *args, **kwargs)
        if self._async_deployment_executor is not None:
            return _require_sync_result(
                cast(T, await self._async_deployment_executor(operation)),
                operation="async_deployment_executor",
            )
        runner = self._subscription_call if subscription else self._call
        return await runner(self._guarded_sync_call, function, *args, **kwargs)

    async def _guarded_subscription_probe(self) -> PipelineStatus:
        """Linearize one subscription boundary against the exact deployment."""

        status = await self._guarded_call(
            self.backend.status,
            self.program.name,
            subscription=True,
        )
        if status.state is not PipelineState.RUNNING:
            raise InvalidPipelineStateError(
                "pipeline must be running to open or continue a subscription",
                operation="subscribe",
                pipeline_name=self.program.name,
                details={"state": status.state.value},
            )
        return status

    def _view(self, view_name: str) -> str:
        if view_name not in self.view_names:
            raise KeyError(f"view {view_name!r} is not exposed by this service")
        return view_name

    async def status(self) -> PipelineStatus:
        async with self.unary_operation():
            with observe_operation(
                self._observer,
                pipeline_name=self.program.name,
                action=OperationAction.STATUS,
            ) as span:
                if self._async_deployment_verifier is not None:
                    result = _require_sync_result(
                        await self._async_deployment_verifier(),
                        operation="async_deployment_verifier",
                    )
                elif self._deployment_verifier is not None:
                    result = await self._call(self._deployment_verifier)
                else:
                    result = await self._call(self.backend.status, self.program.name)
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
                sql = (
                    f"SELECT * FROM {quote_identifier(view)}{where} "
                    f"ORDER BY {order_by} LIMIT {int(limit) + 1}"
                )
                result = cast(
                    QueryResult,
                    await self._guarded_call(
                        self.backend.query,
                        self.program.name,
                        sql,
                    ),
                )
                if result.observed_state is not None:
                    span.annotate(state=result.observed_state.value)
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
        """Yield normalized change batches without blocking the event loop."""

        stop_signal = ThreadEvent()
        async with self._admit(subscription_stop_signal=stop_signal):
            with observe_operation(
                self._observer,
                pipeline_name=self.program.name,
                action=OperationAction.SUBSCRIBE,
            ):
                view = self._view(view_name)
                async with self._subscription_limiter:
                    if stop_signal.is_set():
                        return
                    iterator = await self._guarded_call(
                        self.backend.subscribe,
                        self.program.name,
                        view,
                        include_snapshot=include_snapshot,
                        backpressure=reliable,
                        timeout_s=timeout_s,
                        max_batches=max_batches,
                        subscription=True,
                    )
                    primary_failure = False
                    try:
                        while True:
                            if stop_signal.is_set():
                                return
                            # Never retain a shared PostgreSQL lease while the
                            # SDK blocks on an HTTP socket. The pre/post probes
                            # discard a batch when lifecycle or drain wins.
                            await self._guarded_subscription_probe()
                            if stop_signal.is_set():
                                return
                            item = await self._subscription_call(
                                _next_or_end,
                                iterator,
                            )
                            if item is _END or stop_signal.is_set():
                                return
                            if not isinstance(item, SubscriptionBatch):
                                raise TypeError("backend subscription yielded an invalid batch")
                            await self._guarded_subscription_probe()
                            if stop_signal.is_set():
                                return
                            yield item
                    except BaseException:
                        primary_failure = True
                        raise
                    finally:
                        close = getattr(iterator, "close", None)
                        if callable(close):
                            # Client disconnect/cancellation must release the
                            # public SDK stream before its lifetime permit
                            # becomes available.
                            try:
                                with anyio.CancelScope(shield=True):
                                    await self._subscription_call(close)
                            except BaseException:
                                if not primary_failure:
                                    raise


__all__ = ["PGViewService", "PGViewServiceState"]
