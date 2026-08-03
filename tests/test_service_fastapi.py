from __future__ import annotations

import asyncio
import base64
import gc
import hashlib
import hmac
import json
import threading
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import anyio
import httpx
import pytest
from fastapi import Depends, FastAPI, HTTPException, WebSocketException
from fastapi.testclient import TestClient
from starlette.requests import HTTPConnection
from starlette.websockets import WebSocketDisconnect

from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionState,
    BoundedSyncRunner,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    ControllerCompatibilityError,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentLedgerError,
)
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendTimeoutError,
    BackendUnavailableError,
    InvalidPipelineStateError,
    PipelineConflictError,
    PipelineNotFoundError,
    ServiceLifecycleError,
    StreamingWorkerOwnershipError,
    SubscriptionOverflowError,
)
from pgviewkit.fastapi import _raise_service_error, create_lifespan, create_router
from pgviewkit.inspection import (
    DeploymentDisposition,
    DeploymentInspection,
    DeploymentLedgerObservation,
    InspectionReason,
    LedgerObservationState,
)
from pgviewkit.models import (
    ChangeEvent,
    ChangeOperation,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    QueryResult,
    SubscriptionBatch,
    SubscriptionMessageKind,
)
from pgviewkit.observer import (
    ObserverCallback,
    OperationAction,
    OperationEvent,
    OperationOutcome,
)
from pgviewkit.service import (
    PGViewService,
    PGViewServiceState,
    StreamingWorkerOwnership,
    _PaginationInvariantError,
)

_CURSOR_SIGNING_KEY = b"pgviewkit-service-test-signing-key-v1"
_ROTATED_CURSOR_SIGNING_KEY = b"pgviewkit-service-test-signing-key-v2"
_STREAM_OWNER = StreamingWorkerOwnership.dedicated_process("test-stream-worker")


def _program():
    return compile_pipeline(
        PipelineSpec(
            name="chinook",
            views=(
                MaterializedView(
                    name="artist_sales",
                    query="SELECT 1 AS artist_id, 'APAC' AS region",
                    primary_key=("artist_id", "region"),
                ),
                MaterializedView(
                    name='odd"name',
                    query="SELECT 2 AS value",
                    primary_key=("value",),
                ),
            ),
        )
    )


def _batch(
    *,
    sequence: int = 0,
    snapshot: bool | None = None,
    row: dict[str, Any] | None = None,
) -> SubscriptionBatch:
    return SubscriptionBatch(
        pipeline_name="chinook",
        relation_name="artist_sales",
        sequence=sequence,
        events=(
            ChangeEvent(
                operation=ChangeOperation.INSERT,
                row={"artist_id": 1, "total": "12.34"} if row is None else row,
            ),
        ),
        snapshot=snapshot,
    )


class _CloseTrackingIterator(Iterator[SubscriptionBatch]):
    def __init__(
        self,
        iterator: Iterator[SubscriptionBatch],
        on_close: Callable[[], None],
    ) -> None:
        self._iterator = iterator
        self._on_close = on_close

    def __next__(self) -> SubscriptionBatch:
        return next(self._iterator)

    def close(self) -> None:
        try:
            close = getattr(self._iterator, "close", None)
            if callable(close):
                close()
        finally:
            self._on_close()


@dataclass
class _Backend:
    state: PipelineState = PipelineState.RUNNING
    rows: tuple[dict[str, Any], ...] = (
        {"artist_id": 1, "region": "APAC", "total": "12.34", "value": 2},
    )
    batches: tuple[SubscriptionBatch, ...] = field(default_factory=lambda: (_batch(),))
    query_error: Exception | None = None
    status_error: Exception | None = None
    stream_error: Exception | None = None
    stream_closed: bool = False
    query_calls: list[tuple[str, str]] = field(default_factory=list)
    subscription_calls: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)
    worker_threads: list[int] = field(default_factory=list)

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.worker_threads.append(threading.get_ident())
        if self.status_error is not None:
            raise self.status_error
        return PipelineStatus(pipeline_name=pipeline_name, state=self.state)

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
        self.worker_threads.append(threading.get_ident())
        self.query_calls.append((pipeline_name, sql))
        if self.query_error is not None:
            raise self.query_error
        return QueryResult(
            pipeline_name=pipeline_name,
            sql=sql,
            rows=self.rows,
            observed_state=self.state,
        )

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        **kwargs: Any,
    ) -> Iterator[SubscriptionBatch]:
        self.worker_threads.append(threading.get_ident())
        self.subscription_calls.append((pipeline_name, relation_name, kwargs))

        def stream() -> Iterator[SubscriptionBatch]:
            try:
                yield from self.batches
                if self.stream_error is not None:
                    raise self.stream_error
            finally:
                self.stream_closed = True

        return _CloseTrackingIterator(
            stream(),
            lambda: setattr(self, "stream_closed", True),
        )


@dataclass
class _BlockingSubscriptionBackend(_Backend):
    next_entered: threading.Event = field(default_factory=threading.Event)
    next_release: threading.Event = field(default_factory=threading.Event)

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        **kwargs: Any,
    ) -> Iterator[SubscriptionBatch]:
        self.worker_threads.append(threading.get_ident())
        self.subscription_calls.append((pipeline_name, relation_name, kwargs))

        def stream() -> Iterator[SubscriptionBatch]:
            try:
                self.next_entered.set()
                if not self.next_release.wait(timeout=5):
                    raise RuntimeError("test subscription was not released")
                yield _batch()
            finally:
                self.stream_closed = True

        return stream()


@dataclass
class _BlockingConstructorBackend(_Backend):
    constructor_entered: threading.Event = field(default_factory=threading.Event)
    constructor_release: threading.Event = field(default_factory=threading.Event)
    constructor_calls: int = 0

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        **kwargs: Any,
    ) -> Iterator[SubscriptionBatch]:
        self.constructor_calls += 1
        self.constructor_entered.set()
        if not self.constructor_release.wait(timeout=5):
            raise RuntimeError("test subscription constructor was not released")
        return super().subscribe(pipeline_name, relation_name, **kwargs)


class _CloseFailingIterator(Iterator[SubscriptionBatch]):
    def __init__(
        self,
        *,
        batches: tuple[SubscriptionBatch, ...] = (),
        stream_error: Exception | None = None,
    ) -> None:
        self._batches = iter(batches)
        self._stream_error = stream_error

    def __next__(self) -> SubscriptionBatch:
        if self._stream_error is not None:
            error = self._stream_error
            self._stream_error = None
            raise error
        return next(self._batches)

    def close(self) -> None:
        raise RuntimeError("close failure")


@dataclass
class _CloseFailingBackend(_Backend):
    iterator: _CloseFailingIterator = field(default_factory=_CloseFailingIterator)

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        **kwargs: Any,
    ) -> Iterator[SubscriptionBatch]:
        self.subscription_calls.append((pipeline_name, relation_name, kwargs))
        return self.iterator


@dataclass
class _BlockingStatusBackend(_Backend):
    status_entered: threading.Event = field(default_factory=threading.Event)
    status_release: threading.Event = field(default_factory=threading.Event)
    status_calls: int = 0
    active_status_calls: int = 0
    max_active_status_calls: int = 0
    _status_lock: Any = field(default_factory=threading.Lock)

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.worker_threads.append(threading.get_ident())
        with self._status_lock:
            self.status_calls += 1
            self.active_status_calls += 1
            self.max_active_status_calls = max(
                self.max_active_status_calls,
                self.active_status_calls,
            )
            self.status_entered.set()
        try:
            if not self.status_release.wait(timeout=5):
                raise RuntimeError("test status call was not released")
            return PipelineStatus(pipeline_name=pipeline_name, state=self.state)
        finally:
            with self._status_lock:
                self.active_status_calls -= 1


@dataclass
class _BlockingQueryObservationBackend(_Backend):
    query_entered: threading.Event = field(default_factory=threading.Event)
    query_release: threading.Event = field(default_factory=threading.Event)
    query_invocations: int = 0

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
        self.query_invocations += 1
        self.query_entered.set()
        if not self.query_release.wait(timeout=5):
            raise RuntimeError("test query observation was not released")
        return super().query(pipeline_name, sql)


@dataclass
class _BlockingProbeBackend(_Backend):
    block_status_call: int = 1
    status_entered: threading.Event = field(default_factory=threading.Event)
    status_release: threading.Event = field(default_factory=threading.Event)
    status_calls: int = 0

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.status_calls += 1
        if self.status_calls == self.block_status_call:
            self.status_entered.set()
            if not self.status_release.wait(timeout=5):
                raise RuntimeError("test guarded probe was not released")
        return super().status(pipeline_name)


class _BlockingCloseIterator(Iterator[SubscriptionBatch]):
    def __init__(self) -> None:
        self._remaining = 1
        self.close_entered = threading.Event()
        self.close_release = threading.Event()
        self.closed = False

    def __next__(self) -> SubscriptionBatch:
        if self._remaining == 0:
            raise StopIteration
        self._remaining -= 1
        return _batch()

    def close(self) -> None:
        self.close_entered.set()
        if not self.close_release.wait(timeout=5):
            raise RuntimeError("test close was not released")
        self.closed = True


@dataclass
class _BlockingCloseBackend(_Backend):
    iterator: _BlockingCloseIterator = field(default_factory=_BlockingCloseIterator)

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        **kwargs: Any,
    ) -> Iterator[SubscriptionBatch]:
        self.subscription_calls.append((pipeline_name, relation_name, kwargs))
        return self.iterator


@dataclass
class _CallerOwnedBackend(_Backend):
    close_calls: int = 0

    def close(self) -> None:
        self.close_calls += 1
        raise AssertionError("the service must not close a caller-owned backend")


@dataclass
class _FailingWebSocket:
    send_failure: Exception
    accepted: bool = False
    close_calls: list[tuple[int, str]] = field(default_factory=list)

    async def accept(self) -> None:
        self.accepted = True

    async def send_json(self, _message: Any) -> None:
        raise self.send_failure

    async def close(self, *, code: int, reason: str) -> None:
        self.close_calls.append((code, reason))


@dataclass
class _RecordingWebSocket:
    accepted: bool = False
    sent: list[dict[str, Any]] = field(default_factory=list)
    close_calls: list[tuple[int, str]] = field(default_factory=list)

    async def accept(self) -> None:
        self.accepted = True

    async def send_json(self, message: dict[str, Any]) -> None:
        self.sent.append(message)

    async def close(self, *, code: int, reason: str) -> None:
        self.close_calls.append((code, reason))


def _service(
    backend: _Backend | None = None,
    *,
    observer: ObserverCallback | None = None,
    cursor_signing_key: bytes = _CURSOR_SIGNING_KEY,
    deployment_verifier: Callable[[], PipelineStatus] | None = None,
    deployment_executor: Callable[[Callable[[], Any]], Any] | None = None,
    async_deployment_verifier: Callable[[], Awaitable[PipelineStatus]] | None = None,
    async_deployment_executor: (Callable[[Callable[[], Any]], Awaitable[Any]] | None) = None,
    observation_timeout_s: float = 30.0,
    subscription_queue_capacity: int = 64,
    subscription_backpressure_timeout_s: float | None = 30.0,
    streaming_worker_ownership: StreamingWorkerOwnership | None = _STREAM_OWNER,
) -> PGViewService:
    return PGViewService(
        backend or _Backend(),  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales", 'odd"name'},
        max_concurrency=2,
        max_subscription_concurrency=2,
        observation_timeout_s=observation_timeout_s,
        subscription_queue_capacity=subscription_queue_capacity,
        subscription_backpressure_timeout_s=subscription_backpressure_timeout_s,
        streaming_worker_ownership=streaming_worker_ownership,
        observer=observer,
        cursor_signing_key=cursor_signing_key,
        deployment_verifier=deployment_verifier,
        deployment_executor=deployment_executor,
        async_deployment_verifier=async_deployment_verifier,
        async_deployment_executor=async_deployment_executor,
    )


def _app(
    service: PGViewService,
    *,
    inspection_provider: Callable[[], DeploymentInspection] | None = None,
    async_inspection_provider: (Callable[[], Awaitable[DeploymentInspection]] | None) = None,
) -> FastAPI:
    app = FastAPI()
    app.include_router(
        create_router(
            service,
            inspection_provider=inspection_provider,
            async_inspection_provider=async_inspection_provider,
            allow_unauthenticated=True,
        )
    )
    return app


def _client(
    service: PGViewService,
    *,
    inspection_provider: Callable[[], DeploymentInspection] | None = None,
    async_inspection_provider: (Callable[[], Awaitable[DeploymentInspection]] | None) = None,
) -> TestClient:
    app = _app(
        service,
        inspection_provider=inspection_provider,
        async_inspection_provider=async_inspection_provider,
    )
    return TestClient(app)


def _route_endpoint(app: FastAPI, path: str) -> Callable[..., Any]:
    candidates = list(app.routes)
    while candidates:
        route = candidates.pop()
        if getattr(route, "path", None) == path:
            return route.endpoint
        nested_router = getattr(route, "original_router", None)
        if nested_router is not None:
            candidates.extend(nested_router.routes)
    raise AssertionError(f"route {path!r} was not registered")


def _inspection() -> DeploymentInspection:
    digest = "a" * 64
    return DeploymentInspection(
        pipeline_name="chinook",
        desired_generation=2,
        desired_manifest_hash=digest,
        desired_program_hash=digest,
        desired_source_schema_fingerprint=digest,
        disposition=DeploymentDisposition.APPLY,
        reason_codes=(InspectionReason.APPLY_ABSENT,),
        ledger=DeploymentLedgerObservation(state=LedgerObservationState.ABSENT),
    )


def test_optional_deployment_route_is_read_only_bounded_and_non_authoritative() -> None:
    caller_thread = threading.get_ident()
    provider_threads: list[int] = []

    def provider() -> DeploymentInspection:
        provider_threads.append(threading.get_ident())
        return _inspection()

    response = _client(
        _service(),
        inspection_provider=provider,
    ).get("/pgviewkit/deployment")

    assert response.status_code == 200
    assert response.json()["disposition"] == "apply"
    assert response.json()["authoritative"] is False
    assert "desired_manifest_hash" not in response.json()
    assert "desired_program_hash" not in response.json()
    assert provider_threads and provider_threads[0] != caller_thread
    assert _client(_service()).get("/pgviewkit/deployment").status_code == 404


@pytest.mark.asyncio
async def test_sync_deployment_provider_uses_service_owned_bounded_observation() -> None:
    entered = threading.Event()
    release = threading.Event()

    def provider() -> DeploymentInspection:
        entered.set()
        release.wait()
        return _inspection()

    service = _service(observation_timeout_s=0.01)
    transport = httpx.ASGITransport(app=_app(service, inspection_provider=provider))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/pgviewkit/deployment")

    assert entered.is_set()
    assert response.status_code == 504
    assert response.json()["detail"]["code"] == "PGVK_BACKEND_TIMEOUT"
    assert service.active_operations == 0

    close_task = asyncio.create_task(service.aclose(timeout_s=1))
    await anyio.lowlevel.checkpoint()
    assert close_task.done() is False
    release.set()
    with anyio.fail_after(1):
        await close_task
    assert service.state is PGViewServiceState.CLOSED


def test_async_deployment_route_awaits_native_provider() -> None:
    provider_calls = 0

    async def provider() -> DeploymentInspection:
        nonlocal provider_calls
        provider_calls += 1
        await anyio.lowlevel.checkpoint()
        return _inspection()

    response = _client(
        _service(),
        async_inspection_provider=provider,
    ).get("/pgviewkit/deployment")

    assert response.status_code == 200
    assert response.json()["disposition"] == "apply"
    assert provider_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_async_deployment_provider_has_cleanup_first_finite_observation(
    anyio_backend: str,
) -> None:
    provider_entered = anyio.Event()
    provider_cleaned = anyio.Event()
    active_providers = 0

    async def provider() -> DeploymentInspection:
        nonlocal active_providers
        active_providers += 1
        provider_entered.set()
        try:
            await anyio.sleep_forever()
        finally:
            # Prove that the timeout waits for cooperative async cleanup instead
            # of abandoning provider work behind the completed HTTP request.
            with anyio.CancelScope(shield=True):
                await anyio.lowlevel.checkpoint()
                active_providers -= 1
                provider_cleaned.set()

    service = _service(observation_timeout_s=0.02)
    transport = httpx.ASGITransport(app=_app(service, async_inspection_provider=provider))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/pgviewkit/deployment")

    assert provider_entered.is_set()
    assert provider_cleaned.is_set()
    assert active_providers == 0
    assert response.status_code == 504
    assert response.json()["detail"]["code"] == "PGVK_BACKEND_TIMEOUT"
    assert service.active_operations == 0
    assert service._runner.active_workers == 0
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("provider_mode", ["sync", "async"])
@pytest.mark.parametrize("terminal_state", ["draining", "closed"])
async def test_router_only_unary_routes_reject_after_open_without_provider_invocation(
    provider_mode: str,
    terminal_state: str,
) -> None:
    service = _service()
    provider_calls = 0

    def sync_provider() -> DeploymentInspection:
        nonlocal provider_calls
        provider_calls += 1
        return _inspection()

    async def async_provider() -> DeploymentInspection:
        nonlocal provider_calls
        provider_calls += 1
        return _inspection()

    app = (
        _app(service, inspection_provider=sync_provider)
        if provider_mode == "sync"
        else _app(service, async_inspection_provider=async_provider)
    )
    if terminal_state == "closed":
        await service.aclose()
    else:
        await service.drain()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        views_response = await client.get("/pgviewkit/views")
        deployment_response = await client.get("/pgviewkit/deployment")

    expected = {
        "detail": {
            "code": "PGVK_SERVICE_DRAINING",
            "message": "pgviewkit service is shutting down",
        }
    }
    assert views_response.status_code == 503
    assert views_response.json() == expected
    assert deployment_response.status_code == 503
    assert deployment_response.json() == expected
    assert provider_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("provider_mode", ["sync", "async"])
async def test_drain_waits_for_admitted_inspection_provider(provider_mode: str) -> None:
    service = _service()
    sync_entered = threading.Event()
    sync_release = threading.Event()
    async_entered = anyio.Event()
    async_release = anyio.Event()

    def sync_provider() -> DeploymentInspection:
        sync_entered.set()
        if not sync_release.wait(timeout=2):
            raise RuntimeError("test inspection provider was not released")
        return _inspection()

    async def async_provider() -> DeploymentInspection:
        async_entered.set()
        await async_release.wait()
        return _inspection()

    app = (
        _app(service, inspection_provider=sync_provider)
        if provider_mode == "sync"
        else _app(service, async_inspection_provider=async_provider)
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        with anyio.fail_after(3):
            request_task = asyncio.create_task(client.get("/pgviewkit/deployment"))
            if provider_mode == "sync":
                assert await anyio.to_thread.run_sync(sync_entered.wait, 2)
            else:
                await async_entered.wait()

            drain_task = asyncio.create_task(service.drain())
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()

            assert service.state is PGViewServiceState.DRAINING
            assert service.active_operations == 1
            assert drain_task.done() is False

            if provider_mode == "sync":
                sync_release.set()
            else:
                async_release.set()

            response = await request_task
            await drain_task

    assert response.status_code == 200
    assert service.state is PGViewServiceState.DRAINING
    assert service.active_operations == 0
    await service.aclose()


def test_deployment_provider_modes_are_exclusive_and_explicit() -> None:
    calls = 0

    def sync_provider() -> DeploymentInspection:
        nonlocal calls
        calls += 1
        return _inspection()

    async def async_provider() -> DeploymentInspection:
        nonlocal calls
        calls += 1
        return _inspection()

    service = _service()
    with pytest.raises(ValueError, match="providers are mutually exclusive"):
        create_router(
            service,
            inspection_provider=sync_provider,
            async_inspection_provider=async_provider,
        )
    with pytest.raises(TypeError, match="inspection_provider must be synchronous"):
        create_router(service, inspection_provider=async_provider)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="async_inspection_provider must be an async"):
        create_router(
            service,
            async_inspection_provider=sync_provider,  # type: ignore[arg-type]
        )
    assert calls == 0


def test_router_requires_explicit_authorization_or_unauthenticated_opt_out() -> None:
    service = _service()

    with pytest.raises(
        ValueError,
        match="authorization_dependencies are required",
    ):
        create_router(service)
    with pytest.raises(TypeError, match="must contain FastAPI Depends"):
        create_router(
            service,
            authorization_dependencies=(object(),),  # type: ignore[arg-type]
        )

    router = create_router(service, allow_unauthenticated=True)
    assert router.routes


def test_router_authorization_dependencies_guard_http_sse_and_websocket() -> None:
    backend = _Backend()
    service = _service(backend)
    authorized_scopes: list[str] = []

    async def authorize(connection: HTTPConnection) -> None:
        if connection.headers.get("authorization") != "Bearer test-token":
            if connection.scope["type"] == "websocket":
                raise WebSocketException(code=4401, reason="unauthorized")
            raise HTTPException(status_code=401, detail="unauthorized")
        authorized_scopes.append(connection.scope["type"])

    app = FastAPI()
    app.include_router(
        create_router(
            service,
            authorization_dependencies=(Depends(authorize),),
        )
    )
    client = TestClient(app)

    assert client.get("/pgviewkit/views").status_code == 401
    assert client.get("/pgviewkit/views/artist_sales").status_code == 401
    assert client.get("/pgviewkit/views/private/events").status_code == 401
    assert backend.query_calls == []
    assert backend.subscription_calls == []
    with (
        pytest.raises(WebSocketDisconnect) as unauthorized,
        client.websocket_connect("/pgviewkit/views/artist_sales/ws"),
    ):
        pytest.fail("the authorization dependency must reject the WebSocket")
    assert unauthorized.value.code == 4401
    assert backend.worker_threads == []

    headers = {"Authorization": "Bearer test-token"}
    assert client.get("/pgviewkit/views/artist_sales", headers=headers).status_code == 200
    events = client.get(
        "/pgviewkit/views/artist_sales/events",
        params={"max_batches": 1},
        headers=headers,
    )
    assert events.status_code == 200
    assert "event: resync_required" in events.text
    assert "event: data" in events.text
    with client.websocket_connect(
        "/pgviewkit/views/artist_sales/ws",
        headers=headers,
    ) as websocket:
        assert websocket.receive_json()["kind"] == "resync_required"

    assert authorized_scopes.count("http") >= 2
    assert "websocket" in authorized_scopes


def test_dynamic_sync_inspection_provider_closes_returned_coroutine(
    recwarn: pytest.WarningsRecorder,
) -> None:
    returned_coroutines: list[Any] = []

    async def accidental_async_result() -> DeploymentInspection:
        return _inspection()

    def disguised_provider() -> Any:
        result = accidental_async_result()
        returned_coroutines.append(result)
        return result

    response = _client(
        _service(),
        inspection_provider=disguised_provider,
    ).get("/pgviewkit/deployment")

    async def nested_async_provider() -> Any:
        result = accidental_async_result()
        returned_coroutines.append(result)
        return result

    async_response = _client(
        _service(),
        async_inspection_provider=nested_async_provider,
    ).get("/pgviewkit/deployment")

    gc.collect()
    assert response.status_code == 500
    assert async_response.status_code == 500
    assert returned_coroutines
    assert all(coroutine.cr_frame is None for coroutine in returned_coroutines)
    assert not [
        warning
        for warning in recwarn
        if warning.category is RuntimeWarning and "was never awaited" in str(warning.message)
    ]


def test_deployment_route_redacts_provider_failures() -> None:
    def provider() -> DeploymentInspection:
        raise RuntimeError("postgresql://user:secret@example.invalid/database")

    response = _client(
        _service(),
        inspection_provider=provider,
    ).get("/pgviewkit/deployment")

    assert response.status_code == 500
    assert response.json()["detail"]["code"] == "PGVK_INTERNAL_ERROR"
    assert "secret" not in response.text


@pytest.mark.parametrize(
    "error",
    [
        ControllerCompatibilityError("secret compatibility detail"),
        ControllerDriftError("secret drift detail"),
        ControllerOwnershipError("secret ownership detail"),
        DeploymentLedgerError("secret ledger detail"),
    ],
)
def test_public_http_error_chain_is_detached_from_internal_failures(
    error: Exception,
) -> None:
    try:
        raise RuntimeError("postgresql://role:secret@source.internal/database")
    except RuntimeError:
        with pytest.raises(HTTPException) as raised:
            _raise_service_error(error)

    public_error = raised.value
    assert public_error.status_code == 503
    assert public_error.detail["code"] == "PGVK_DEPLOYMENT_UNAVAILABLE"
    assert public_error.__cause__ is None
    assert public_error.__context__ is None
    assert public_error.__suppress_context__ is True
    assert "secret" not in str(public_error.detail)


def test_service_construction_validates_bounded_worker_and_allowlist() -> None:
    backend = _Backend()
    with pytest.raises(ValueError, match="max_concurrency"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            _program(),
            view_names={"artist_sales"},
            max_concurrency=0,
        )
    with pytest.raises(ValueError, match="max_subscription_concurrency"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            _program(),
            view_names={"artist_sales"},
            max_subscription_concurrency=0,
        )
    with pytest.raises(ValueError, match="at least one"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            _program(),
            view_names=set(),
        )
    with pytest.raises(ValueError, match="not present"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            _program(),
            view_names={"not_compiled"},
        )
    with pytest.raises(ValueError, match="at least 32 bytes"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            _program(),
            view_names={"artist_sales"},
            cursor_signing_key=b"too-short",
        )
    unkeyed = compile_pipeline(
        PipelineSpec(
            name="unkeyed",
            views=(MaterializedView(name="view", query="SELECT 1 AS id"),),
        )
    )
    with pytest.raises(ValueError, match="non-empty primary keys"):
        PGViewService(
            backend,  # type: ignore[arg-type]
            unkeyed,
            view_names={"view"},
        )
    service = _service(backend)
    assert not hasattr(service, "deploy")
    assert not hasattr(service, "start")
    assert not hasattr(service, "delete")


@pytest.mark.parametrize("timeout_s", [0, -1, float("inf"), float("nan"), True])
def test_service_rejects_invalid_default_observation_deadline(timeout_s: float) -> None:
    with pytest.raises(ValueError, match=r"observation_timeout_s.*positive finite"):
        _service(observation_timeout_s=timeout_s)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
@pytest.mark.parametrize("timeout_s", [0, -1, float("inf"), float("nan"), True])
async def test_drain_and_close_reject_invalid_deadlines_before_state_change(
    anyio_backend: str,
    timeout_s: float,
) -> None:
    service = _service()

    with pytest.raises(ValueError, match=r"timeout_s.*positive finite"):
        await service.drain(timeout_s=timeout_s)
    with pytest.raises(ValueError, match=r"timeout_s.*positive finite"):
        await service.aclose(timeout_s=timeout_s)

    assert service.state is PGViewServiceState.OPEN
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ownership",
    [
        None,
        StreamingWorkerOwnership.unary_only("unary-worker"),
    ],
)
async def test_streaming_fails_closed_without_dedicated_worker_ownership(
    ownership: StreamingWorkerOwnership | None,
) -> None:
    backend = _Backend()
    service = _service(backend, streaming_worker_ownership=ownership)

    assert (await service.snapshot("artist_sales")).row_count == 1
    with pytest.raises(StreamingWorkerOwnershipError):
        await service.preflight_subscription()
    subscription = service.subscribe("artist_sales")
    with pytest.raises(StreamingWorkerOwnershipError):
        await anext(subscription)
    assert backend.subscription_calls == []

    response = _client(service).get("/pgviewkit/views/artist_sales/events")
    assert response.status_code == 503
    assert response.json() == {
        "detail": {
            "code": "PGVK_STREAMING_WORKER_UNAVAILABLE",
            "message": "this worker does not serve pgviewkit streams",
        }
    }


def test_service_rejects_sync_async_callback_mode_mixes_at_construction() -> None:
    def sync_verifier() -> PipelineStatus:
        raise AssertionError("constructor validation must not call callbacks")

    def sync_executor(_operation: Callable[[], Any]) -> Any:
        raise AssertionError("constructor validation must not call callbacks")

    async def async_verifier() -> PipelineStatus:
        raise AssertionError("constructor validation must not call callbacks")

    async def async_executor(_operation: Callable[[], Any]) -> Any:
        raise AssertionError("constructor validation must not call callbacks")

    with pytest.raises(TypeError, match="deployment_verifier must be synchronous"):
        _service(deployment_verifier=async_verifier)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="deployment_executor must be synchronous"):
        _service(deployment_executor=async_executor)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="async_deployment_verifier must be an async"):
        _service(async_deployment_verifier=sync_verifier)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="async_deployment_executor must be an async"):
        _service(async_deployment_executor=sync_executor)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="verifiers are mutually exclusive"):
        _service(
            deployment_verifier=sync_verifier,
            async_deployment_verifier=async_verifier,
        )
    with pytest.raises(ValueError, match="executors are mutually exclusive"):
        _service(
            deployment_executor=sync_executor,
            async_deployment_executor=async_executor,
        )
    with pytest.raises(ValueError, match="async executor cannot use a synchronous verifier"):
        _service(
            deployment_verifier=sync_verifier,
            async_deployment_executor=async_executor,
        )
    with pytest.raises(ValueError, match="synchronous executor cannot use an async verifier"):
        _service(
            deployment_executor=sync_executor,
            async_deployment_verifier=async_verifier,
        )


@pytest.mark.asyncio
async def test_dynamic_sync_callback_mode_errors_close_returned_coroutines(
    recwarn: pytest.WarningsRecorder,
) -> None:
    backend = _Backend()
    returned_coroutines: list[Any] = []

    async def accidental_async_result() -> PipelineStatus:
        return PipelineStatus(pipeline_name="chinook", state=PipelineState.RUNNING)

    def disguised_verifier() -> Any:
        result = accidental_async_result()
        returned_coroutines.append(result)
        return result

    with pytest.raises(TypeError, match="returned an awaitable"):
        await _service(backend, deployment_verifier=disguised_verifier).status()

    async def nested_async_verifier() -> Any:
        result = accidental_async_result()
        returned_coroutines.append(result)
        return result

    with pytest.raises(TypeError, match="returned an awaitable"):
        await _service(
            backend,
            async_deployment_verifier=nested_async_verifier,
        ).status()

    def disguised_executor(_operation: Callable[[], Any]) -> Any:
        result = accidental_async_result()
        returned_coroutines.append(result)
        return result

    with pytest.raises(TypeError, match="returned an awaitable"):
        await _service(backend, deployment_executor=disguised_executor).snapshot("artist_sales")

    gc.collect()
    assert returned_coroutines
    assert all(coroutine.cr_frame is None for coroutine in returned_coroutines)
    assert not [
        warning
        for warning in recwarn
        if warning.category is RuntimeWarning and "was never awaited" in str(warning.message)
    ]
    assert backend.query_calls == []


@pytest.mark.asyncio
async def test_sync_callback_awaitable_is_disposed_on_the_event_loop_thread() -> None:
    loop_thread = threading.get_ident()

    class LoopAffineAwaitable:
        cancel_thread: int | None = None

        def __await__(self):
            if False:  # pragma: no cover - makes this an awaitable iterator
                yield None
            return PipelineStatus(
                pipeline_name="chinook",
                state=PipelineState.RUNNING,
            )

        def cancel(self) -> None:
            self.cancel_thread = threading.get_ident()

    value = LoopAffineAwaitable()

    def disguised_verifier() -> Any:
        return value

    service = _service(deployment_verifier=disguised_verifier)
    with pytest.raises(TypeError, match="returned an awaitable"):
        await service.status()

    assert value.cancel_thread == loop_thread
    await service.aclose()


@pytest.mark.asyncio
async def test_async_deployment_callbacks_are_awaited_on_loop_and_sdk_stays_off_loop() -> None:
    loop_thread = threading.get_ident()
    backend = _Backend()
    verifier_threads: list[int] = []
    executor_threads: list[int] = []

    async def verifier() -> PipelineStatus:
        verifier_threads.append(threading.get_ident())
        await anyio.lowlevel.checkpoint()
        return PipelineStatus(pipeline_name="chinook", state=PipelineState.RUNNING)

    async def executor(operation: Callable[[], Any]) -> Any:
        executor_threads.append(threading.get_ident())
        await anyio.lowlevel.checkpoint()
        return await anyio.to_thread.run_sync(operation)

    service = _service(
        backend,
        async_deployment_verifier=verifier,
        async_deployment_executor=executor,
    )

    assert (await service.status()).state is PipelineState.RUNNING
    assert (await service.snapshot("artist_sales")).row_count == 1

    # The exact verifier is the complete prepared read fence. Snapshot probes
    # call it directly instead of nesting backend.status in the legacy
    # deployment executor.
    assert verifier_threads == [loop_thread, loop_thread, loop_thread]
    assert executor_threads == []
    assert backend.worker_threads
    assert all(thread != loop_thread for thread in backend.worker_threads)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_native_async_status_callback_has_cleanup_first_finite_deadline(
    anyio_backend: str,
) -> None:
    verifier_entered = anyio.Event()
    verifier_cleaned = anyio.Event()

    async def verifier() -> PipelineStatus:
        try:
            verifier_entered.set()
            await anyio.sleep_forever()
        finally:
            verifier_cleaned.set()

    service = _service(
        async_deployment_verifier=verifier,
        observation_timeout_s=0.02,
    )

    with pytest.raises(BackendTimeoutError) as raised:
        await service.status()

    assert verifier_entered.is_set()
    assert verifier_cleaned.is_set()
    assert raised.value.operation == "status"
    assert service.active_operations == 0
    assert service._runner.active_workers == 0
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_native_async_guarded_probe_has_query_deadline_before_sdk_query(
    anyio_backend: str,
) -> None:
    backend = _Backend()
    executor_entered = anyio.Event()
    executor_cleaned = anyio.Event()

    async def executor(_operation: Callable[[], Any]) -> Any:
        try:
            executor_entered.set()
            await anyio.sleep_forever()
        finally:
            executor_cleaned.set()

    service = _service(
        backend,
        async_deployment_executor=executor,
        observation_timeout_s=0.02,
    )

    with pytest.raises(BackendTimeoutError) as raised:
        await service.snapshot("artist_sales")

    assert executor_entered.is_set()
    assert executor_cleaned.is_set()
    assert raised.value.operation == "query"
    assert backend.query_calls == []
    assert service.active_operations == 0
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_outer_async_deadline_cannot_abandon_inner_mutation_safe_sdk_cleanup(
    anyio_backend: str,
) -> None:
    """Document the prepared-controller wiring requirement for finite reads.

    A callback that deliberately routes a read through mutation-safe ``run``
    cannot be forcibly detached by the service's cooperative native-async
    deadline. Prepared controllers must use observation mode for SDK reads.
    """

    backend = _BlockingStatusBackend()
    inner_runner = BoundedSyncRunner(1)

    async def mutation_safe_verifier() -> PipelineStatus:
        return await inner_runner.run(backend.status, "chinook")

    service = _service(
        backend,
        async_deployment_verifier=mutation_safe_verifier,
        observation_timeout_s=0.02,
    )
    finished = anyio.Event()
    failures: list[BackendTimeoutError] = []

    async def observe() -> None:
        try:
            await service.status()
        except BackendTimeoutError as exc:
            failures.append(exc)
        finally:
            finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(observe)
        assert await anyio.to_thread.run_sync(backend.status_entered.wait, 1)
        await anyio.sleep(0.05)
        assert finished.is_set() is False
        assert inner_runner.active_workers == 1
        backend.status_release.set()
        with anyio.fail_after(1):
            await finished.wait()

    assert len(failures) == 1
    assert failures[0].operation == "status"
    await inner_runner.aclose(timeout_s=1)
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
async def test_service_runs_sdk_calls_off_loop_and_quotes_only_allowlisted_views() -> None:
    main_thread = threading.get_ident()
    backend = _Backend()
    service = _service(backend)

    assert await service.ready() is True
    result = await service.snapshot('odd"name', limit=25)

    assert result.row_count == 1
    assert result.next_cursor is None
    assert backend.query_calls == [
        ("chinook", 'SELECT * FROM "odd""name" ORDER BY "value" ASC LIMIT 26')
    ]
    assert backend.worker_threads
    assert all(thread != main_thread for thread in backend.worker_threads)


@pytest.mark.asyncio
async def test_legacy_deployment_executor_fences_probes_not_subscription_resources() -> None:
    fence = {"active": False, "calls": 0}
    observed: list[str] = []

    class FencedIterator(Iterator[SubscriptionBatch]):
        def __init__(self) -> None:
            self.remaining = 1

        def __next__(self) -> SubscriptionBatch:
            assert fence["active"] is False
            observed.append("next")
            if self.remaining == 0:
                raise StopIteration
            self.remaining -= 1
            return _batch()

        def close(self) -> None:
            observed.append("close")

    class FencedBackend(_Backend):
        def query(self, pipeline_name: str, sql: str) -> QueryResult:
            assert fence["active"] is False
            observed.append("query")
            return super().query(pipeline_name, sql)

        def subscribe(
            self,
            pipeline_name: str,
            relation_name: str,
            **kwargs: Any,
        ) -> Iterator[SubscriptionBatch]:
            assert fence["active"] is False
            observed.append("subscribe")
            self.subscription_calls.append((pipeline_name, relation_name, kwargs))
            return FencedIterator()

        def status(self, pipeline_name: str) -> PipelineStatus:
            assert fence["active"] is True
            observed.append("probe")
            return super().status(pipeline_name)

    def execute(operation: Callable[[], Any]) -> Any:
        assert fence["active"] is False
        fence["active"] = True
        fence["calls"] += 1
        try:
            return operation()
        finally:
            fence["active"] = False

    service = _service(
        FencedBackend(),
        deployment_executor=execute,
    )
    await service.snapshot("artist_sales")
    batches = [batch async for batch in service.subscribe("artist_sales")]

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert observed == [
        "probe",
        "query",
        "probe",
        "probe",
        "subscribe",
        "probe",
        "probe",
        "next",
        "probe",
        "probe",
        "next",
        "close",
    ]
    assert fence == {"active": False, "calls": 7}


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_blackholed_subscription_constructor_uses_only_subscription_capacity(
    anyio_backend: str,
) -> None:
    backend = _BlockingConstructorBackend()
    executor_active = 0
    executor_operations: list[str] = []
    received: list[SubscriptionBatch] = []

    async def execute(operation: Callable[[], Any]) -> Any:
        nonlocal executor_active
        function = getattr(operation, "func", None)
        operation_name = getattr(function, "__name__", "unknown")
        executor_operations.append(operation_name)
        executor_active += 1
        try:
            if operation_name == "subscribe":
                await anyio.sleep_forever()
            return await anyio.to_thread.run_sync(operation)
        finally:
            executor_active -= 1

    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        max_subscription_concurrency=1,
        async_deployment_executor=execute,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    consumed = anyio.Event()

    async def consume() -> None:
        received.extend(
            [
                batch
                async for batch in service.subscribe(
                    "artist_sales",
                    max_batches=1,
                )
            ]
        )
        consumed.set()

    try:
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(consume)
            assert await anyio.to_thread.run_sync(backend.constructor_entered.wait, 1)

            assert backend.constructor_calls == 1
            assert executor_active == 0
            assert "subscribe" not in executor_operations
            assert service._runner.active_workers == 0
            assert service._subscription_runner.active_workers == 1

            # Unary serving retains its independent capacity while iterator
            # construction owns the dedicated resource runner.
            assert (await service.status()).state is PipelineState.RUNNING
            assert service._runner.active_workers == 0

            backend.constructor_release.set()
            with anyio.fail_after(1):
                await consumed.wait()
    finally:
        backend.constructor_release.set()

    assert received == [_batch()]
    assert "subscribe" not in executor_operations
    assert backend.stream_closed is True
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
@pytest.mark.parametrize("verifier_mode", ["sync", "async"])
async def test_subscription_post_construction_probe_closes_unpublished_iterator(
    anyio_backend: str,
    verifier_mode: str,
) -> None:
    backend = _Backend(status_error=AssertionError("backend.status must not be called"))
    verifier_calls = 0

    def result() -> PipelineStatus:
        nonlocal verifier_calls
        verifier_calls += 1
        if verifier_calls == 2:
            raise ControllerDriftError("deployment changed during construction")
        return PipelineStatus(pipeline_name="chinook", state=PipelineState.RUNNING)

    if verifier_mode == "sync":
        service = _service(backend, deployment_verifier=result)
    else:

        async def async_result() -> PipelineStatus:
            await anyio.lowlevel.checkpoint()
            return result()

        service = _service(backend, async_deployment_verifier=async_result)

    subscription = service.subscribe("artist_sales")
    with pytest.raises(ControllerDriftError, match="deployment changed"):
        await anext(subscription)

    assert verifier_calls == 2
    assert len(backend.subscription_calls) == 1
    assert backend.stream_closed is True
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
async def test_unpublished_iterator_close_failure_never_masks_post_probe_failure() -> None:
    backend = _CloseFailingBackend()
    verifier_calls = 0

    async def verifier() -> PipelineStatus:
        nonlocal verifier_calls
        verifier_calls += 1
        if verifier_calls == 2:
            raise ControllerDriftError("deployment changed during construction")
        return PipelineStatus(pipeline_name="chinook", state=PipelineState.RUNNING)

    service = _service(backend, async_deployment_verifier=verifier)
    subscription = service.subscribe("artist_sales")

    with pytest.raises(ControllerDriftError, match="deployment changed"):
        await anext(subscription)

    assert verifier_calls == 2
    assert len(backend.subscription_calls) == 1
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
async def test_blocked_subscription_read_does_not_retain_deployment_fence() -> None:
    backend = _BlockingSubscriptionBackend()
    lifecycle_fence = threading.Lock()

    def execute(operation: Callable[[], Any]) -> Any:
        with lifecycle_fence:
            return operation()

    service = _service(backend, deployment_executor=execute)
    received: list[SubscriptionBatch] = []

    async def consume_one() -> None:
        subscription = service.subscribe("artist_sales")
        try:
            received.append(await anext(subscription))
        finally:
            await subscription.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_one)
        entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        assert entered is True

        def lifecycle_can_enter() -> bool:
            acquired = lifecycle_fence.acquire(timeout=1)
            if acquired:
                lifecycle_fence.release()
            return acquired

        assert await anyio.to_thread.run_sync(lifecycle_can_enter) is True
        backend.next_release.set()

    assert received == [_batch()]
    assert backend.stream_closed is True


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_blackholed_snapshot_query_has_finite_abandonable_deadline(
    anyio_backend: str,
) -> None:
    backend = _BlockingQueryObservationBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        observation_timeout_s=0.02,
    )

    try:
        with pytest.raises(BackendTimeoutError) as raised:
            await service.snapshot("artist_sales")
        assert backend.query_entered.is_set()
        assert raised.value.operation == "query"
        assert backend.query_invocations == 1
        assert backend.query_calls == []
        assert service.active_operations == 0
        assert service._runner.active_workers == 1
    finally:
        backend.query_release.set()

    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
@pytest.mark.parametrize("block_status_call", [1, 2])
async def test_snapshot_pre_and_post_probes_share_the_query_observation_deadline(
    anyio_backend: str,
    block_status_call: int,
) -> None:
    backend = _BlockingProbeBackend(block_status_call=block_status_call)
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        observation_timeout_s=0.02,
    )

    try:
        with pytest.raises(BackendTimeoutError) as raised:
            await service.snapshot("artist_sales")
        assert backend.status_entered.is_set()
        assert raised.value.operation == "query"
        assert backend.status_calls == block_status_call
        assert len(backend.query_calls) == block_status_call - 1
        assert service.active_operations == 0
        assert service._runner.active_workers == 1
    finally:
        backend.status_release.set()

    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
async def test_snapshot_postcheck_discards_result_after_concurrent_mutation() -> None:
    @dataclass
    class BlockingQueryBackend(_Backend):
        query_entered: threading.Event = field(default_factory=threading.Event)
        query_release: threading.Event = field(default_factory=threading.Event)

        def query(self, pipeline_name: str, sql: str) -> QueryResult:
            self.query_entered.set()
            if not self.query_release.wait(timeout=5):
                raise RuntimeError("test query was not released")
            return super().query(pipeline_name, sql)

    backend = BlockingQueryBackend()
    deployment_current = True
    lifecycle_fence = threading.Lock()

    def execute(operation: Callable[[], Any]) -> Any:
        with lifecycle_fence:
            if not deployment_current:
                raise ControllerDriftError("deployment changed during snapshot query")
            return operation()

    service = _service(backend, deployment_executor=execute)
    snapshot_task = asyncio.create_task(service.snapshot("artist_sales"))
    assert await anyio.to_thread.run_sync(backend.query_entered.wait, 2)

    with lifecycle_fence:
        deployment_current = False
    backend.query_release.set()

    with pytest.raises(ControllerDriftError):
        await snapshot_task
    assert len(backend.query_calls) == 1
    assert service.active_operations == 0


@pytest.mark.asyncio
async def test_post_read_probe_discards_batch_after_deployment_mutation() -> None:
    backend = _BlockingSubscriptionBackend()
    lifecycle_fence = threading.Lock()
    deployment_current = True

    def execute(operation: Callable[[], Any]) -> Any:
        with lifecycle_fence:
            if not deployment_current:
                raise ControllerDriftError("deployment changed while the upstream read was blocked")
            return operation()

    service = _service(backend, deployment_executor=execute)
    received: list[SubscriptionBatch] = []
    failures: list[ControllerDriftError] = []

    async def consume_one() -> None:
        subscription = service.subscribe("artist_sales")
        try:
            received.append(await anext(subscription))
        except ControllerDriftError as exc:
            failures.append(exc)
        finally:
            await subscription.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_one)
        entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        assert entered is True
        with lifecycle_fence:
            deployment_current = False
        backend.next_release.set()

    assert received == []
    assert len(failures) == 1
    assert backend.stream_closed is True


@pytest.mark.asyncio
async def test_service_observes_status_query_and_complete_subscription_lifetimes() -> None:
    events: list[OperationEvent] = []
    service = _service(observer=events.append)

    status = await service.status()
    snapshot = await service.snapshot("artist_sales")
    batches = [batch async for batch in service.subscribe("artist_sales", max_batches=1)]

    assert status.state is PipelineState.RUNNING
    assert snapshot.observed_state is PipelineState.RUNNING
    assert len(batches) == 1
    assert [event.action for event in events] == [
        OperationAction.STATUS,
        OperationAction.QUERY,
        OperationAction.SUBSCRIBE,
    ]
    assert all(event.outcome is OperationOutcome.SUCCEEDED for event in events)
    assert [event.state for event in events] == ["running", "running", None]


@pytest.mark.asyncio
async def test_service_observes_validation_failure_without_sensitive_inputs() -> None:
    events: list[OperationEvent] = []
    service = _service(observer=events.append)

    with pytest.raises(ValueError, match="invalid cursor"):
        await service.snapshot("artist_sales", cursor="secret-not-base64!")

    assert len(events) == 1
    assert events[0].action is OperationAction.QUERY
    assert events[0].outcome is OperationOutcome.FAILED
    assert "secret-not-base64" not in events[0].model_dump_json()


@pytest.mark.asyncio
async def test_service_rejects_unknown_views_and_invalid_pagination_before_query() -> None:
    backend = _Backend()
    service = _service(backend)

    with pytest.raises(KeyError, match="not exposed"):
        await service.snapshot("private_view")
    with pytest.raises(ValueError, match="between 1 and 10000"):
        await service.snapshot("artist_sales", limit=0)
    with pytest.raises(ValueError, match="invalid cursor"):
        await service.snapshot("artist_sales", cursor="not-base64!")

    assert backend.query_calls == []


@pytest.mark.asyncio
async def test_service_uses_opaque_composite_keyset_cursors_and_escaped_literals() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 1, "region": "O'Reilly --"},
            {"artist_id": 2, "region": "EU"},
        )
    )
    service = _service(backend)

    first = await service.snapshot("artist_sales", limit=2)

    assert first.rows == (
        {"artist_id": 1, "region": "APAC"},
        {"artist_id": 1, "region": "O'Reilly --"},
    )
    assert first.row_count == 2
    assert first.next_cursor is not None
    assert "O'Reilly" not in first.next_cursor
    assert backend.query_calls[-1][1] == (
        'SELECT * FROM "artist_sales" ORDER BY "artist_id" ASC, "region" ASC LIMIT 3'
    )

    backend.rows = ({"artist_id": 2, "region": "EU"},)
    second = await service.snapshot(
        "artist_sales",
        limit=2,
        cursor=first.next_cursor,
    )

    assert second.rows == ({"artist_id": 2, "region": "EU"},)
    assert second.next_cursor is None
    assert backend.query_calls[-1][1] == (
        'SELECT * FROM "artist_sales" WHERE '
        '(("artist_id" > 1) OR '
        "(\"artist_id\" = 1 AND \"region\" > 'O''Reilly --')) "
        'ORDER BY "artist_id" ASC, "region" ASC LIMIT 3'
    )


@pytest.mark.asyncio
async def test_service_rejects_structurally_invalid_and_mismatched_cursors() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
        )
    )
    service = _service(backend)
    cursor = (await service.snapshot("artist_sales", limit=1)).next_cursor
    assert cursor is not None
    calls_after_first_page = list(backend.query_calls)

    with pytest.raises(ValueError, match="does not match"):
        await service.snapshot('odd"name', cursor=cursor)
    with pytest.raises(ValueError, match="invalid cursor"):
        await service.snapshot("artist_sales", cursor="e30")

    changed_program = compile_pipeline(
        PipelineSpec(
            name="chinook",
            views=(
                MaterializedView(
                    name="artist_sales",
                    query="SELECT 2 AS artist_id, 'APAC' AS region",
                    primary_key=("artist_id", "region"),
                ),
            ),
        )
    )
    changed_service = PGViewService(
        backend,  # type: ignore[arg-type]
        changed_program,
        view_names={"artist_sales"},
        cursor_signing_key=_CURSOR_SIGNING_KEY,
        cursor_namespace="chinook-generation-2",
    )
    with pytest.raises(ValueError, match="does not match"):
        await changed_service.snapshot("artist_sales", cursor=cursor)

    assert backend.query_calls == calls_after_first_page


@pytest.mark.asyncio
async def test_hmac_cursor_is_shared_by_key_and_rejects_rotation_and_tampering() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
        )
    )
    issuer = _service(backend)
    cursor = (await issuer.snapshot("artist_sales", limit=1)).next_cursor
    assert cursor is not None
    backend.rows = ({"artist_id": 2, "region": "EU"},)

    peer = _service(backend)
    page = await peer.snapshot("artist_sales", limit=1, cursor=cursor)
    assert page.rows == ({"artist_id": 2, "region": "EU"},)

    rotated = _service(
        backend,
        cursor_signing_key=_ROTATED_CURSOR_SIGNING_KEY,
    )
    with pytest.raises(ValueError, match="invalid cursor signature"):
        await rotated.snapshot("artist_sales", limit=1, cursor=cursor)

    padding = "=" * ((4 - len(cursor) % 4) % 4)
    envelope = json.loads(base64.urlsafe_b64decode(cursor + padding))
    envelope[0][-1][0] = ["i", "999"]
    tampered_raw = json.dumps(
        envelope,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    tampered = base64.urlsafe_b64encode(tampered_raw).rstrip(b"=").decode()
    with pytest.raises(ValueError, match="invalid cursor signature"):
        await peer.snapshot("artist_sales", limit=1, cursor=tampered)


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        (True, "TRUE"),
        (42, "42"),
        (1.25, "1.25"),
        (Decimal("12.340"), "12.340"),
        ("x' OR TRUE --", "'x'' OR TRUE --'"),
        (datetime(2026, 7, 25, 12, 30, 45), "'2026-07-25T12:30:45'"),
        (UUID("12345678-1234-5678-1234-567812345678"), "'12345678-1234-5678-1234-567812345678'"),
    ],
)
@pytest.mark.asyncio
async def test_cursor_round_trips_supported_scalar_key_values_safely(
    value: Any,
    literal: str,
) -> None:
    program = compile_pipeline(
        PipelineSpec(
            name="scalar_cursor",
            views=(
                MaterializedView(
                    name="keyed",
                    query="SELECT 1 AS cursor_key",
                    primary_key=("cursor_key",),
                ),
            ),
        )
    )
    backend = _Backend(rows=({"cursor_key": value}, {"cursor_key": 999}))
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        program,
        view_names={"keyed"},
        cursor_signing_key=_CURSOR_SIGNING_KEY,
    )

    cursor = (await service.snapshot("keyed", limit=1)).next_cursor
    assert cursor is not None
    backend.rows = ()
    await service.snapshot("keyed", limit=1, cursor=cursor)

    assert backend.query_calls[-1][1] == (
        f'SELECT * FROM "keyed" WHERE (("cursor_key" > {literal})) '
        'ORDER BY "cursor_key" ASC LIMIT 2'
    )


@pytest.mark.asyncio
async def test_binary_cursor_atoms_are_typed_canonical_and_deterministic() -> None:
    program = compile_pipeline(
        PipelineSpec(
            name="binary_cursor",
            views=(
                MaterializedView(
                    name="keyed",
                    query="SELECT x'FBFF00' AS cursor_key",
                    primary_key=("cursor_key",),
                ),
            ),
        )
    )
    cursors: set[str] = set()

    for value in (b"\xfb\xff\x00", bytearray(b"\xfb\xff\x00"), memoryview(b"\xfb\xff\x00")):
        backend = _Backend(rows=({"cursor_key": value}, {"cursor_key": b"\xfc"}))
        service = PGViewService(
            backend,  # type: ignore[arg-type]
            program,
            view_names={"keyed"},
            cursor_signing_key=_CURSOR_SIGNING_KEY,
        )

        cursor = (await service.snapshot("keyed", limit=1)).next_cursor
        assert cursor is not None
        cursors.add(cursor)
        padding = "=" * ((4 - len(cursor) % 4) % 4)
        envelope = json.loads(base64.urlsafe_b64decode(cursor + padding))
        assert envelope[0][-1] == [["bin", "-_8A"]]

        backend.rows = ()
        await service.snapshot("keyed", limit=1, cursor=cursor)
        assert backend.query_calls[-1][1] == (
            'SELECT * FROM "keyed" WHERE (("cursor_key" > x\'fbff00\')) '
            'ORDER BY "cursor_key" ASC LIMIT 2'
        )

    assert len(cursors) == 1


@pytest.mark.asyncio
async def test_snapshot_rejects_duplicate_view_keys_across_the_page_boundary() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
            {"artist_id": 2, "region": "EU"},
        )
    )
    service = _service(backend)

    with pytest.raises(_PaginationInvariantError, match="duplicate declared view-key"):
        await service.snapshot("artist_sales", limit=2)


@pytest.mark.asyncio
async def test_snapshot_validates_every_lookahead_key_before_issuing_a_cursor() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": None},
        )
    )
    service = _service(backend)

    with pytest.raises(_PaginationInvariantError, match="invalid primary-key cursor value"):
        await service.snapshot("artist_sales", limit=1)


@pytest.mark.asyncio
async def test_snapshot_rejects_backend_rows_beyond_the_requested_window() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
            {"artist_id": 3, "region": "NA"},
        )
    )
    service = _service(backend)

    with pytest.raises(_PaginationInvariantError, match="exceeded"):
        await service.snapshot("artist_sales", limit=1)


@pytest.mark.asyncio
async def test_service_retains_reliable_subscription_for_trusted_internal_callers() -> None:
    backend = _Backend(batches=(_batch(sequence=0, snapshot=None), _batch(sequence=1)))
    service = _service(backend)

    observed = [
        batch
        async for batch in service.subscribe(
            "artist_sales",
            include_snapshot=True,
            reliable=True,
            timeout_s=4.5,
            max_batches=2,
        )
    ]

    assert [batch.sequence for batch in observed] == [0, 1]
    assert observed[0].snapshot is None
    assert backend.subscription_calls == [
        (
            "chinook",
            "artist_sales",
            {
                "include_snapshot": True,
                "backpressure": True,
                "timeout_s": 4.5,
                "max_batches": None,
            },
        )
    ]


@pytest.mark.asyncio
async def test_service_closes_backend_subscription_when_consumer_stops_early() -> None:
    backend = _Backend(batches=(_batch(sequence=0), _batch(sequence=1)))
    subscription = _service(backend).subscribe("artist_sales")

    assert (await anext(subscription)).sequence == 0
    await subscription.aclose()

    assert backend.stream_closed is True


@pytest.mark.asyncio
async def test_subscription_close_failure_does_not_mask_primary_stream_failure() -> None:
    backend = _CloseFailingBackend(
        iterator=_CloseFailingIterator(stream_error=RuntimeError("stream failure"))
    )

    with pytest.raises(RuntimeError, match="stream failure"):
        async for _batch_value in _service(backend).subscribe("artist_sales"):
            pytest.fail("the failing iterator must not yield")


@pytest.mark.asyncio
async def test_subscription_close_failure_surfaces_without_a_primary_failure() -> None:
    backend = _CloseFailingBackend(iterator=_CloseFailingIterator(batches=(_batch(sequence=0),)))

    with pytest.raises(RuntimeError, match="close failure"):
        _ = [batch async for batch in _service(backend).subscribe("artist_sales")]


@pytest.mark.asyncio
async def test_subscription_concurrency_bounds_complete_open_stream_lifetime() -> None:
    @dataclass
    class GatedSharedBackend(_BlockingSubscriptionBackend):
        first_probe_entered: threading.Event = field(default_factory=threading.Event)
        first_probe_release: threading.Event = field(default_factory=threading.Event)
        probe_calls: int = 0

        def status(self, pipeline_name: str) -> PipelineStatus:
            self.probe_calls += 1
            if self.probe_calls == 1:
                self.first_probe_entered.set()
                if not self.first_probe_release.wait(timeout=5):
                    raise RuntimeError("test probe was not released")
            return super().status(pipeline_name)

    backend = GatedSharedBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    first = service.subscribe("artist_sales")
    second = service.subscribe("artist_sales")
    observed: dict[str, SubscriptionBatch] = {}

    async def consume(name: str, subscription: Any) -> None:
        try:
            observed[name] = await anext(subscription)
        finally:
            await subscription.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume, "first", first)
        assert await anyio.to_thread.run_sync(backend.first_probe_entered.wait, 2)
        task_group.start_soon(consume, "second", second)
        with anyio.fail_after(1):
            while service.active_operations != 2:
                await anyio.lowlevel.checkpoint()
        # Construction cannot begin until its exact pre-probe completes.
        assert backend.subscription_calls == []
        backend.first_probe_release.set()
        assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        backend.next_release.set()

    assert set(observed) == {"first", "second"}
    assert all(batch.kind is SubscriptionMessageKind.DATA for batch in observed.values())
    assert len(backend.subscription_calls) == 1
    assert backend.stream_closed is True
    assert service.active_upstream_listeners == 0


@pytest.mark.asyncio
async def test_lossy_slow_subscriber_gets_terminal_overflow_and_resync() -> None:
    backend = _Backend(batches=tuple(_batch(sequence=index) for index in range(10)))
    service = _service(backend, subscription_queue_capacity=2)
    subscription = service.subscribe("artist_sales", reliable=False)

    initial = await anext(subscription)
    assert initial.kind is SubscriptionMessageKind.RESYNC_REQUIRED
    with anyio.fail_after(1):
        while not backend.stream_closed:
            await anyio.lowlevel.checkpoint()
    terminal = [batch async for batch in subscription]

    assert [batch.kind for batch in terminal] == [
        SubscriptionMessageKind.OVERFLOW,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert terminal[0].dropped_batches >= 1
    assert all(batch.lossless is False for batch in (initial, *terminal))
    sequences = [initial.sequence, *(batch.sequence for batch in terminal)]
    assert sequences == sorted(set(sequences))
    assert len(backend.subscription_calls) == 1
    assert service.active_upstream_listeners == 0


@pytest.mark.asyncio
async def test_reliable_slow_subscriber_backpressures_then_times_out_without_dropping() -> None:
    backend = _Backend(batches=tuple(_batch(sequence=index) for index in range(10)))
    service = _service(
        backend,
        subscription_queue_capacity=2,
        subscription_backpressure_timeout_s=0.05,
    )
    subscription = service.subscribe("artist_sales", reliable=True)
    observed = [await anext(subscription)]

    with anyio.fail_after(1):
        while not backend.stream_closed:
            await anyio.lowlevel.checkpoint()
    with pytest.raises(SubscriptionOverflowError) as raised:
        while True:
            observed.append(await anext(subscription))

    assert [batch.sequence for batch in observed] == [0, 1, 2]
    assert all(batch.kind is SubscriptionMessageKind.DATA for batch in observed)
    assert all(batch.lossless is True for batch in observed)
    assert raised.value.details == {"queue_capacity": 2}
    assert len(backend.subscription_calls) == 1
    assert service.active_upstream_listeners == 0


@pytest.mark.asyncio
async def test_shared_upstream_failure_is_copied_per_subscriber() -> None:
    @dataclass
    class GatedFailureBackend(_Backend):
        first_probe_entered: threading.Event = field(default_factory=threading.Event)
        first_probe_release: threading.Event = field(default_factory=threading.Event)
        probe_calls: int = 0

        def status(self, pipeline_name: str) -> PipelineStatus:
            self.probe_calls += 1
            if self.probe_calls == 1:
                self.first_probe_entered.set()
                if not self.first_probe_release.wait(timeout=5):
                    raise RuntimeError("test probe was not released")
            return super().status(pipeline_name)

    backend = GatedFailureBackend(
        batches=(),
        stream_error=RuntimeError("shared upstream failed"),
    )
    service = _service(backend)
    failures: list[RuntimeError] = []

    async def consume() -> None:
        subscription = service.subscribe("artist_sales")
        try:
            await anext(subscription)
        except RuntimeError as exc:
            failures.append(exc)
        finally:
            await subscription.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume)
        assert await anyio.to_thread.run_sync(backend.first_probe_entered.wait, 2)
        task_group.start_soon(consume)
        with anyio.fail_after(1):
            while service.active_operations != 2:
                await anyio.lowlevel.checkpoint()
        backend.first_probe_release.set()

    assert len(failures) == 2
    assert failures[0] is not failures[1]
    assert all(failure.__cause__ is None for failure in failures)
    assert all(failure.__context__ is None for failure in failures)
    assert len(backend.subscription_calls) == 1
    assert backend.stream_closed is True
    assert service.active_upstream_listeners == 0


@pytest.mark.asyncio
async def test_blocked_subscription_worker_does_not_starve_unary_calls() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )

    async def consume_one() -> None:
        subscription = service.subscribe("artist_sales")
        try:
            await anext(subscription)
        finally:
            await subscription.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_one)
        try:
            entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
            assert entered is True
            with anyio.fail_after(1):
                status = await service.status()
            assert status.state is PipelineState.RUNNING
        finally:
            backend.next_release.set()


@pytest.mark.asyncio
async def test_cancelling_blocked_subscription_waits_before_closing_iterator() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    cancel_scope = anyio.CancelScope()
    finished = anyio.Event()

    async def consume_one() -> None:
        subscription = service.subscribe("artist_sales")
        try:
            with cancel_scope:
                await anext(subscription)
        finally:
            with anyio.CancelScope(shield=True):
                await subscription.aclose()
            finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_one)
        try:
            entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
            assert entered is True
            cancel_scope.cancel()
            await anyio.sleep(0.02)
            assert finished.is_set() is False
            assert backend.stream_closed is False
        finally:
            backend.next_release.set()
        with anyio.fail_after(1):
            await finished.wait()

    assert backend.stream_closed is True


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_listener_cancellation_leaks_no_background_task_on_anyio_backend(
    anyio_backend: str,
) -> None:
    backend = _BlockingSubscriptionBackend()
    service = _service(backend)
    subscription = service.subscribe("artist_sales")
    cancel_scope = anyio.CancelScope()
    finished = anyio.Event()

    async def consume() -> None:
        try:
            with cancel_scope:
                await anext(subscription)
        finally:
            with anyio.CancelScope(shield=True):
                await subscription.aclose()
            finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume)
        assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        cancel_scope.cancel()
        await anyio.sleep(0.02)
        assert finished.is_set() is False
        backend.next_release.set()
        with anyio.fail_after(1):
            await finished.wait()

    await service.aclose(timeout_s=1)
    assert backend.stream_closed is True
    assert service.active_operations == 0
    assert service.active_upstream_listeners == 0
    assert service._runner.state is AsyncExecutionState.CLOSED
    assert service._subscription_runner.state is AsyncExecutionState.CLOSED
    if anyio_backend == "asyncio":
        await anyio.lowlevel.checkpoint()
        assert not [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task()
            and task.get_name().startswith("pgviewkit:chinook:")
        ]


@pytest.mark.asyncio
async def test_repeated_cancellation_does_not_abandon_unary_worker_capacity() -> None:
    backend = _BlockingStatusBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
    )
    cancel_scopes: list[anyio.CancelScope] = []

    async def cancelled_status(cancel_scope: anyio.CancelScope) -> None:
        with cancel_scope:
            await service.status()

    async with anyio.create_task_group() as task_group:
        first_scope = anyio.CancelScope()
        cancel_scopes.append(first_scope)
        task_group.start_soon(cancelled_status, first_scope)
        entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
        assert entered is True
        first_scope.cancel()

        for _ in range(5):
            cancel_scope = anyio.CancelScope()
            cancel_scopes.append(cancel_scope)
            task_group.start_soon(cancelled_status, cancel_scope)
            await anyio.sleep(0.02)
            cancel_scope.cancel()
            await anyio.sleep(0.02)

        with backend._status_lock:
            assert backend.status_calls == 1
            assert backend.active_status_calls == 1
            assert backend.max_active_status_calls == 1

        backend.status_release.set()

    # Cancelling an observation abandons only its awaiter.  The worker keeps
    # the runner lease until the synchronous backend call really returns, so
    # task-group exit can legitimately win the race with the worker thread's
    # final accounting on a slower scheduler.
    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()

    with backend._status_lock:
        assert backend.active_status_calls == 0
        assert backend.status_calls == 1
        assert backend.max_active_status_calls == 1
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_blackholed_status_deadline_retains_capacity_and_bounds_starvation(
    anyio_backend: str,
) -> None:
    backend = _BlockingStatusBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        observation_timeout_s=0.02,
    )

    try:
        with pytest.raises(BackendTimeoutError) as first:
            await service.status()
        assert backend.status_entered.is_set()
        assert first.value.operation == "status"
        assert first.value.pipeline_name == "chinook"
        assert first.value.retryable is True
        assert "secret" not in str(first.value)
        assert first.value.__cause__ is None
        assert first.value.__context__ is None
        assert service.active_operations == 0
        assert service._runner.active_workers == 1

        # The second caller's same finite deadline includes waiting for bounded
        # capacity. It must not dispatch a second thread behind the blackhole.
        with pytest.raises(BackendTimeoutError) as second:
            await service.status()
        assert second.value.operation == "status"
        assert backend.status_calls == 1
        assert backend.max_active_status_calls == 1
        assert service._runner.active_workers == 1
    finally:
        backend.status_release.set()

    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()
    await service.aclose(timeout_s=1)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_cancelling_blackholed_status_releases_waiter_not_worker_capacity(
    anyio_backend: str,
) -> None:
    backend = _BlockingStatusBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        observation_timeout_s=0.02,
    )
    cancel_scope = anyio.CancelScope()
    waiter_finished = anyio.Event()

    async def read_status() -> None:
        with cancel_scope:
            await service.status()
        waiter_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read_status)
        assert await anyio.to_thread.run_sync(backend.status_entered.wait, 1)
        cancel_scope.cancel()
        with anyio.fail_after(1):
            await waiter_finished.wait()

        assert service.active_operations == 0
        assert service._runner.active_workers == 1
        with backend._status_lock:
            assert backend.status_calls == 1
            assert backend.active_status_calls == 1
        backend.status_release.set()

    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()
    await service.aclose(timeout_s=1)


@pytest.mark.asyncio
async def test_direct_task_cancellation_abandons_read_waiter_but_close_tracks_worker() -> None:
    backend = _BlockingStatusBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        observation_timeout_s=1,
    )
    status_task = asyncio.create_task(service.status())

    entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
    assert entered is True
    status_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await status_task

    assert service.active_operations == 0
    assert service._runner.active_workers == 1
    with pytest.raises(TimeoutError):
        await service.aclose(timeout_s=0.02)
    assert service.state is PGViewServiceState.DRAINING

    backend.status_release.set()
    with anyio.fail_after(1):
        while service._runner.active_workers:
            await anyio.lowlevel.checkpoint()
    await service.aclose(timeout_s=1)

    assert backend.active_status_calls == 0
    assert service.active_operations == 0
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_repeated_direct_cancellation_cannot_leak_unary_admission() -> None:
    backend = _BlockingStatusBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
    )
    status_task = asyncio.create_task(service.status())

    assert await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
    status_task.cancel()
    await anyio.lowlevel.checkpoint()

    # Keep the lifecycle condition unavailable after the worker returns. This
    # forces admission cleanup to wait, where a second raw Task.cancel() used
    # to abort the finally block and leak _active_unary permanently.
    async with service._lifecycle_condition:
        backend.status_release.set()
        with anyio.fail_after(1):
            while backend.active_status_calls:
                await anyio.lowlevel.checkpoint()
        await anyio.sleep(0.02)
        status_task.cancel()
        await anyio.lowlevel.checkpoint()
        assert service.active_operations == 1
        assert status_task.done() is False

    with pytest.raises(asyncio.CancelledError):
        await status_task
    assert service.active_operations == 0
    await service.aclose(timeout_s=1)
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_direct_task_cancellation_waits_before_closing_subscription() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    subscription = service.subscribe("artist_sales")
    next_task = asyncio.create_task(anext(subscription))

    entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
    assert entered is True
    next_task.cancel()
    await anyio.sleep(0.02)

    assert next_task.done() is False
    assert backend.stream_closed is False
    assert service.active_operations == 1

    backend.next_release.set()
    with pytest.raises(asyncio.CancelledError):
        await next_task

    assert backend.stream_closed is True
    assert service.active_operations == 0
    await service.aclose()


@pytest.mark.asyncio
async def test_drain_is_monotonic_rejects_new_work_and_waits_admitted_unary() -> None:
    backend = _BlockingStatusBackend()
    service = _service(backend)
    drained = anyio.Event()
    statuses: list[PipelineStatus] = []

    async def read_status() -> None:
        statuses.append(await service.status())

    async def drain() -> None:
        await service.drain()
        drained.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read_status)
        entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
        assert entered is True
        task_group.start_soon(drain)
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()

        assert service.state is PGViewServiceState.DRAINING
        assert service.active_operations == 1
        assert drained.is_set() is False
        with pytest.raises(ServiceLifecycleError, match="draining"):
            await service.status()
        with pytest.raises(ServiceLifecycleError, match="draining"):
            await service.snapshot("artist_sales")
        rejected_subscription = service.subscribe("artist_sales")
        with pytest.raises(ServiceLifecycleError, match="draining"):
            await anext(rejected_subscription)

        backend.status_release.set()
        with anyio.fail_after(1):
            await drained.wait()

    assert statuses[0].state is PipelineState.RUNNING
    assert service.state is PGViewServiceState.DRAINING
    assert service.active_operations == 0
    await service.drain()
    assert service.state is PGViewServiceState.DRAINING
    await service.aclose()
    assert service.state is PGViewServiceState.CLOSED
    await service.drain()
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_aclose_signals_blocked_stream_discards_batch_and_retains_permit() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    received: list[SubscriptionBatch] = []
    close_finished = anyio.Event()
    heartbeat_stop = anyio.Event()
    heartbeats = 0

    async def consume() -> None:
        received.extend([batch async for batch in service.subscribe("artist_sales")])

    async def close() -> None:
        await service.aclose()
        close_finished.set()

    async def heartbeat() -> None:
        nonlocal heartbeats
        while not heartbeat_stop.is_set():
            heartbeats += 1
            await anyio.lowlevel.checkpoint()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume)
        entered = await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        assert entered is True
        task_group.start_soon(heartbeat)
        task_group.start_soon(close)
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN or heartbeats < 10:
                await anyio.lowlevel.checkpoint()

        assert service.state is PGViewServiceState.DRAINING
        assert service.active_operations == 1
        assert close_finished.is_set() is False
        with pytest.raises(anyio.WouldBlock):
            service._subscription_limiter.acquire_nowait()

        backend.next_release.set()
        with anyio.fail_after(1):
            await close_finished.wait()
        heartbeat_stop.set()

    assert heartbeats >= 10
    assert received == []
    assert backend.stream_closed is True
    assert service.active_operations == 0
    assert service.state is PGViewServiceState.CLOSED
    service._subscription_limiter.acquire_nowait()
    service._subscription_limiter.release()


@pytest.mark.asyncio
async def test_drain_signals_blocked_stream_and_remains_draining() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    received: list[SubscriptionBatch] = []
    drain_finished = anyio.Event()

    async def consume() -> None:
        received.extend([batch async for batch in service.subscribe("artist_sales")])

    async def drain() -> None:
        await service.drain()
        drain_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume)
        assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        task_group.start_soon(drain)
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()

        assert service.active_operations == 1
        assert drain_finished.is_set() is False
        backend.next_release.set()
        with anyio.fail_after(1):
            await drain_finished.wait()

    assert received == []
    assert backend.stream_closed is True
    assert service.active_operations == 0
    assert service.state is PGViewServiceState.DRAINING
    await service.aclose()


@pytest.mark.asyncio
async def test_aclose_race_keeps_one_listener_and_terminates_late_joiner() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    first = service.subscribe("artist_sales")
    second = service.subscribe("artist_sales")
    first_finished = anyio.Event()
    second_finished = anyio.Event()
    second_observed: list[SubscriptionBatch] = []

    async def consume_first() -> None:
        with pytest.raises(StopAsyncIteration):
            await anext(first)
        first_finished.set()

    async def consume_second() -> None:
        second_observed.extend([batch async for batch in second])
        second_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_first)
        assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
        task_group.start_soon(consume_second)
        with anyio.fail_after(1):
            await second_finished.wait()
        close_task = asyncio.create_task(service.aclose())
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()

        assert backend.subscription_calls == [
            (
                "chinook",
                "artist_sales",
                {
                    "include_snapshot": True,
                    "backpressure": True,
                    "timeout_s": 30.0,
                    "max_batches": None,
                },
            )
        ]
        assert close_task.done() is False
        backend.next_release.set()
        with anyio.fail_after(1):
            await first_finished.wait()
            await close_task

    assert [batch.kind for batch in second_observed] == [SubscriptionMessageKind.RESYNC_REQUIRED]
    assert len(backend.subscription_calls) == 1
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_aclose_after_subscription_probe_never_enters_blocking_next() -> None:
    backend = _BlockingSubscriptionBackend()
    probe_entered = anyio.Event()
    probe_release = anyio.Event()

    async def execute(operation: Callable[[], Any]) -> Any:
        function = getattr(operation, "func", None)
        if getattr(function, "__name__", None) == "status":
            probe_entered.set()
            await probe_release.wait()
        return operation()

    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        async_deployment_executor=execute,
        streaming_worker_ownership=_STREAM_OWNER,
    )
    subscription = service.subscribe("artist_sales")
    consume_finished = anyio.Event()

    async def consume() -> None:
        with pytest.raises(StopAsyncIteration):
            await anext(subscription)
        consume_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume)
        await probe_entered.wait()
        task_group.start_soon(service.aclose)
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()
        probe_release.set()
        with anyio.fail_after(1):
            await consume_finished.wait()

    assert backend.next_entered.is_set() is False
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio", "trio"])
async def test_aclose_race_finishes_admitted_constructor_post_probe_and_cleanup(
    anyio_backend: str,
) -> None:
    backend = _BlockingConstructorBackend()
    verifier_calls = 0
    close_finished = anyio.Event()
    consume_finished = anyio.Event()
    received: list[SubscriptionBatch] = []

    async def verifier() -> PipelineStatus:
        nonlocal verifier_calls
        verifier_calls += 1
        await anyio.lowlevel.checkpoint()
        return PipelineStatus(pipeline_name="chinook", state=PipelineState.RUNNING)

    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
        async_deployment_verifier=verifier,
        streaming_worker_ownership=_STREAM_OWNER,
    )

    async def consume() -> None:
        received.extend([batch async for batch in service.subscribe("artist_sales")])
        consume_finished.set()

    async def close() -> None:
        await service.aclose(timeout_s=1)
        close_finished.set()

    try:
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(consume)
            assert await anyio.to_thread.run_sync(backend.constructor_entered.wait, 1)
            assert verifier_calls == 1

            task_group.start_soon(close)
            with anyio.fail_after(1):
                while service.state is PGViewServiceState.OPEN:
                    await anyio.lowlevel.checkpoint()

            assert service.state is PGViewServiceState.DRAINING
            assert close_finished.is_set() is False
            assert service.active_operations == 1
            assert service._runner.active_workers == 0
            assert service._subscription_runner.active_workers == 1

            backend.constructor_release.set()
            with anyio.fail_after(1):
                await consume_finished.wait()
                await close_finished.wait()
    finally:
        backend.constructor_release.set()

    # Draining rejects new admissions, but it does not invalidate the exact
    # postcondition probe or cleanup of work admitted while the service was
    # open.
    assert verifier_calls == 2
    assert received == []
    assert backend.stream_closed is True
    assert service.active_operations == 0
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_subscription_close_is_shielded_until_blocking_sdk_close_returns() -> None:
    backend = _BlockingCloseBackend()
    service = _service(backend)
    subscription = service.subscribe("artist_sales")
    assert await anext(subscription) == _batch()
    cancel_scope = anyio.CancelScope()
    close_finished = anyio.Event()

    async def close_subscription() -> None:
        with cancel_scope:
            await subscription.aclose()
        close_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(close_subscription)
        entered = await anyio.to_thread.run_sync(backend.iterator.close_entered.wait, 2)
        assert entered is True
        cancel_scope.cancel()
        await anyio.sleep(0.02)
        assert close_finished.is_set() is False
        assert backend.iterator.closed is False
        assert service.active_operations == 1

        backend.iterator.close_release.set()
        with anyio.fail_after(1):
            await close_finished.wait()

    assert backend.iterator.closed is True
    assert service.active_operations == 0


@pytest.mark.asyncio
async def test_subscription_can_resume_and_close_from_different_tasks() -> None:
    backend = _Backend(batches=(_batch(sequence=1), _batch(sequence=2)))
    service = _service(backend)
    subscription = service.subscribe("artist_sales")
    observed: list[int] = []
    first_finished = anyio.Event()
    close_finished = anyio.Event()

    async def consume_first() -> None:
        observed.append((await anext(subscription)).sequence)
        first_finished.set()

    async def close_from_third_task() -> None:
        await subscription.aclose()
        close_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_first)
        await first_finished.wait()
        observed.append((await anext(subscription)).sequence)
        task_group.start_soon(close_from_third_task)
        await close_finished.wait()

    assert observed == [0, 1]
    assert backend.stream_closed is True
    assert service.active_operations == 0


@pytest.mark.asyncio
async def test_aclose_timeout_leaves_draining_and_can_be_completed_later() -> None:
    backend = _BlockingStatusBackend()
    service = _service(backend)
    status_finished = anyio.Event()

    async def read_status() -> None:
        await service.status()
        status_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read_status)
        entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
        assert entered is True

        with pytest.raises(TimeoutError):
            await service.aclose(timeout_s=0.01)
        assert service.state is PGViewServiceState.DRAINING
        assert service.active_operations == 1
        assert status_finished.is_set() is False
        with pytest.raises(ServiceLifecycleError):
            await service.status()

        backend.status_release.set()
        with anyio.fail_after(1):
            await status_finished.wait()

    assert service.state is PGViewServiceState.DRAINING
    await service.aclose(timeout_s=1)
    assert service.state is PGViewServiceState.CLOSED
    assert service._runner.state is AsyncExecutionState.CLOSED
    assert service._subscription_runner.state is AsyncExecutionState.CLOSED


@pytest.mark.asyncio
async def test_concurrent_aclose_is_idempotent_and_never_closes_caller_backend() -> None:
    backend = _BlockingStatusBackend()
    service = _service(backend)
    closed_callers = 0
    status_finished = anyio.Event()

    async def read_status() -> None:
        await service.status()
        status_finished.set()

    async def close() -> None:
        nonlocal closed_callers
        await service.aclose()
        closed_callers += 1

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read_status)
        entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
        assert entered is True
        for _ in range(8):
            task_group.start_soon(close)
        with anyio.fail_after(1):
            while service.state is PGViewServiceState.OPEN:
                await anyio.lowlevel.checkpoint()
        assert service.active_operations == 1
        backend.status_release.set()
        await status_finished.wait()

    assert closed_callers == 8
    assert service.state is PGViewServiceState.CLOSED
    assert service._runner.state is AsyncExecutionState.CLOSED
    assert service._subscription_runner.state is AsyncExecutionState.CLOSED
    await service.aclose()

    caller_owned_backend = _CallerOwnedBackend()
    caller_owned_service = _service(caller_owned_backend)
    await caller_owned_service.aclose()
    assert caller_owned_backend.close_calls == 0


def test_http_health_readiness_views_and_snapshot_routes() -> None:
    backend = _Backend()
    client = _client(_service(backend))

    health = client.get("/pgviewkit/health")
    ready = client.get("/pgviewkit/ready")
    views = client.get("/pgviewkit/views")
    snapshot = client.get("/pgviewkit/views/artist_sales?limit=5")

    assert health.status_code == 200
    assert health.json()["ok"] is True
    assert health.json()["ready"] is True
    assert health.json()["pipeline"]["state"] == "running"
    assert "program_hash" not in health.json()
    assert ready.status_code == 200
    assert views.json() == {
        "pipeline_name": "chinook",
        "views": ["artist_sales", 'odd"name'],
    }
    assert snapshot.status_code == 200
    assert snapshot.json()["row_count"] == 1
    assert snapshot.json()["next_cursor"] is None
    assert backend.query_calls[-1] == (
        "chinook",
        'SELECT * FROM "artist_sales" ORDER BY "artist_id" ASC, "region" ASC LIMIT 6',
    )
    parameters = client.get("/openapi.json").json()["paths"]["/pgviewkit/views/{view_name}"]["get"][
        "parameters"
    ]
    parameter_names = {parameter["name"] for parameter in parameters}
    assert "cursor" in parameter_names
    assert "offset" not in parameter_names


def test_http_snapshot_returns_and_accepts_cursor() -> None:
    backend = _Backend(
        rows=(
            {"artist_id": 1, "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
        )
    )
    client = _client(_service(backend))

    first = client.get("/pgviewkit/views/artist_sales?limit=1")

    assert first.status_code == 200
    cursor = first.json()["next_cursor"]
    assert isinstance(cursor, str)
    backend.rows = ()
    second = client.get(
        "/pgviewkit/views/artist_sales",
        params={"limit": 1, "cursor": cursor},
    )
    malformed = client.get(
        "/pgviewkit/views/artist_sales",
        params={"cursor": "not-a-cursor!"},
    )

    assert second.status_code == 200
    assert second.json()["next_cursor"] is None
    assert 'WHERE (("artist_id" > 1)' in backend.query_calls[-1][1]
    assert malformed.status_code == 422
    assert malformed.json() == {
        "detail": {
            "code": "PGVK_INVALID_REQUEST",
            "message": "request validation failed",
        }
    }


@pytest.mark.parametrize(
    "rows",
    [
        ({"region": "APAC"}, {"artist_id": 2, "region": "EU"}),
        (
            {"artist_id": ["not", "a", "scalar"], "region": "APAC"},
            {"artist_id": 2, "region": "EU"},
        ),
    ],
)
def test_http_snapshot_maps_backend_pagination_invariants_to_redacted_502(
    rows: tuple[dict[str, Any], ...],
) -> None:
    response = _client(_service(_Backend(rows=rows))).get("/pgviewkit/views/artist_sales?limit=1")

    assert response.status_code == 502
    assert response.json() == {
        "detail": {
            "code": "PGVK_BACKEND_DATA_INVALID",
            "message": "backend returned data outside the pagination contract",
        }
    }
    assert "cursor key" not in response.text
    assert "not-a-scalar" not in response.text


@pytest.mark.parametrize("binary_atom", ["_w==", "/w", "_x"])
def test_http_snapshot_rejects_noncanonical_binary_cursor_atoms(
    binary_atom: str,
) -> None:
    backend = _Backend(
        rows=(
            {"artist_id": b"\xff", "region": "APAC"},
            {"artist_id": b"\xff", "region": "EU"},
        )
    )
    client = _client(_service(backend))
    valid = client.get("/pgviewkit/views/artist_sales?limit=1")
    assert valid.status_code == 200
    cursor = valid.json()["next_cursor"]
    padding = "=" * ((4 - len(cursor) % 4) % 4)
    envelope = json.loads(base64.urlsafe_b64decode(cursor + padding))
    envelope[0][-1][0] = ["bin", binary_atom]
    payload_raw = json.dumps(
        envelope[0],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    envelope[1] = (
        base64.urlsafe_b64encode(
            hmac.new(
                _CURSOR_SIGNING_KEY,
                payload_raw,
                hashlib.sha256,
            ).digest()
        )
        .rstrip(b"=")
        .decode()
    )
    raw = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode()
    malformed_cursor = base64.urlsafe_b64encode(raw).rstrip(b"=").decode()
    calls_before = len(backend.query_calls)

    response = client.get(
        "/pgviewkit/views/artist_sales",
        params={"limit": 1, "cursor": malformed_cursor},
    )

    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "PGVK_INVALID_REQUEST"
    assert len(backend.query_calls) == calls_before


def test_http_snapshot_encodes_non_utf8_binary_values_with_stable_tag() -> None:
    backend = _Backend(
        rows=(
            {
                "artist_id": 1,
                "region": "APAC",
                "payload": b"\x00\xff",
                "nested": [memoryview(b"\x01\xfe")],
            },
        )
    )
    client = _client(_service(backend))
    response = client.get("/pgviewkit/views/artist_sales")
    row_schema = client.get("/openapi.json").json()["components"]["schemas"]["QueryResult"][
        "properties"
    ]["rows"]

    assert response.status_code == 200
    assert response.json()["rows"] == [
        {
            "artist_id": 1,
            "region": "APAC",
            "payload": {"$pgviewkit.binary.v1": "AP8="},
            "nested": [{"$pgviewkit.binary.v1": "Af4="}],
        }
    ]
    assert "$pgviewkit.binary.v1" in row_schema["description"]
    assert "reserved at every object depth" in row_schema["description"]


def test_http_snapshot_rejects_jsonb_that_collides_with_reserved_binary_tag() -> None:
    backend = _Backend(
        rows=(
            {
                "artist_id": 1,
                "region": "APAC",
                "jsonb": {"$pgviewkit.binary.v1": "AP8="},
            },
        )
    )
    response = _client(_service(backend)).get("/pgviewkit/views/artist_sales")

    assert response.status_code == 502
    assert response.json() == {
        "detail": {
            "code": "PGVK_BACKEND_DATA_INVALID",
            "message": "backend returned data outside the public wire contract",
        }
    }
    assert "AP8=" not in response.text


def test_http_snapshot_fails_closed_instead_of_coercing_non_finite_numbers() -> None:
    backend = _Backend(
        rows=(
            {
                "artist_id": 1,
                "region": "APAC",
                "unsafe": float("nan"),
            },
        )
    )
    response = _client(_service(backend)).get("/pgviewkit/views/artist_sales")

    assert response.status_code == 502
    assert response.json() == {
        "detail": {
            "code": "PGVK_BACKEND_DATA_INVALID",
            "message": "backend returned data outside the public wire contract",
        }
    }
    assert '"unsafe":null' not in response.text


@pytest.mark.parametrize(
    ("state", "health_code", "ready_code"),
    [
        (PipelineState.PAUSED, 200, 200),
        (PipelineState.STOPPED, 200, 503),
        (PipelineState.FAILED, 503, 503),
        (PipelineState.NOT_FOUND, 503, 503),
    ],
)
def test_http_health_and_ready_distinguish_alive_from_ready(
    state: PipelineState,
    health_code: int,
    ready_code: int,
) -> None:
    client = _client(_service(_Backend(state=state)))

    assert client.get("/pgviewkit/health").status_code == health_code
    assert client.get("/pgviewkit/ready").status_code == ready_code


def test_http_maps_allowlist_validation_and_backend_failures() -> None:
    backend = _Backend(
        query_error=BackendUnavailableError(
            "backend down",
            operation="query",
            pipeline_name="chinook",
        )
    )
    client = _client(_service(backend))

    assert client.get("/pgviewkit/views/private").status_code == 404
    assert client.get("/pgviewkit/views/artist_sales?limit=0").status_code == 422
    failed = client.get("/pgviewkit/views/artist_sales")
    assert failed.status_code == 503
    assert failed.json() == {
        "detail": {
            "code": "PGVK_BACKEND_UNAVAILABLE",
            "message": "backend is unavailable",
        }
    }

    missing = _Backend(
        status_error=PipelineNotFoundError(
            "missing",
            operation="status",
            pipeline_name="chinook",
        )
    )
    assert _client(_service(missing)).get("/pgviewkit/health").status_code == 503


@pytest.mark.parametrize(
    ("error", "status_code", "stable_code"),
    [
        (
            BackendTimeoutError("secret", operation="query"),
            504,
            "PGVK_BACKEND_TIMEOUT",
        ),
        (
            BackendAuthenticationError("secret", operation="query"),
            502,
            "PGVK_BACKEND_AUTHENTICATION",
        ),
        (
            PipelineConflictError("secret", operation="query"),
            409,
            "PGVK_PIPELINE_CONFLICT",
        ),
        (
            InvalidPipelineStateError("secret", operation="query"),
            409,
            "PGVK_INVALID_PIPELINE_STATE",
        ),
    ],
)
def test_http_backend_failures_have_distinct_redacted_stable_codes(
    error: Exception,
    status_code: int,
    stable_code: str,
) -> None:
    response = _client(_service(_Backend(query_error=error))).get("/pgviewkit/views/artist_sales")

    assert response.status_code == status_code
    assert response.json()["detail"]["code"] == stable_code
    assert "secret" not in response.text


def test_sse_encodes_batches_and_surfaces_terminal_stream_errors() -> None:
    backend = _Backend(
        batches=(
            _batch(
                sequence=7,
                snapshot=None,
                row={"artist_id": 1, "payload": b"\x00\xff"},
            ),
        ),
        stream_error=RuntimeError("upstream\nclosed"),
    )
    client = _client(_service(backend))
    response = client.get("/pgviewkit/views/artist_sales/events?max_batches=2&reliable=true")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "id: 0\nevent: resync_required\ndata: " in response.text
    assert "id: 1\nevent: data\ndata: " in response.text
    assert '"snapshot":null' in response.text
    assert '"payload":{"$pgviewkit.binary.v1":"AP8="}' in response.text
    assert "event: error\ndata: pgviewkit stream failed\n\n" in response.text
    assert "upstream" not in response.text
    assert '"lossless":false' in response.text
    assert backend.subscription_calls[0][2]["backpressure"] is True
    parameters = client.get("/openapi.json").json()["paths"]["/pgviewkit/views/{view_name}/events"][
        "get"
    ]["parameters"]
    assert "reliable" not in {parameter["name"] for parameter in parameters}


@pytest.mark.asyncio
async def test_early_sse_body_close_closes_subscription_before_body_completion() -> None:
    backend = _BlockingSubscriptionBackend()
    service = _service(backend)
    endpoint = _route_endpoint(
        _app(service),
        "/pgviewkit/views/{view_name}/events",
    )

    response = await endpoint(
        view_name="artist_sales",
        include_snapshot=True,
        timeout_s=30.0,
        max_batches=None,
    )
    body = response.body_iterator
    first = await anext(body)

    assert first.startswith(b"id: 0\nevent: resync_required\n")
    assert service.active_operations == 1
    assert backend.stream_closed is False
    assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)

    close_task = asyncio.create_task(body.aclose())
    await anyio.sleep(0.02)
    assert close_task.done() is False
    backend.next_release.set()
    await close_task

    assert backend.stream_closed is True
    assert service.active_operations == 0
    await service.aclose()


@pytest.mark.asyncio
async def test_sse_discards_batch_when_deployment_changes_during_upstream_read() -> None:
    backend = _BlockingSubscriptionBackend()
    deployment_current = True
    lifecycle_fence = threading.Lock()

    def execute(operation: Callable[[], Any]) -> Any:
        with lifecycle_fence:
            if not deployment_current:
                raise ControllerDriftError("deployment changed during SSE read")
            return operation()

    service = _service(backend, deployment_executor=execute)
    endpoint = _route_endpoint(
        _app(service),
        "/pgviewkit/views/{view_name}/events",
    )
    response = await endpoint(
        view_name="artist_sales",
        include_snapshot=True,
        timeout_s=30.0,
        max_batches=None,
    )
    body = response.body_iterator

    assert b"event: resync_required" in await anext(body)
    data_task = asyncio.create_task(anext(body))
    assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
    with lifecycle_fence:
        deployment_current = False
    backend.next_release.set()

    terminal = await data_task
    assert terminal == b"event: error\ndata: pgviewkit stream failed\n\n"
    with pytest.raises(StopAsyncIteration):
        await anext(body)
    assert b"event: data" not in terminal
    assert backend.stream_closed is True
    assert service.active_operations == 0


def test_sse_rejects_unknown_view_before_sending_stream_headers() -> None:
    response = _client(_service()).get("/pgviewkit/views/private/events")
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown view 'private'"}


@pytest.mark.parametrize(
    "error",
    [
        ControllerDriftError("postgresql://reader:secret@source.internal/app"),
        ControllerOwnershipError("postgresql://reader:secret@source.internal/app"),
        DeploymentLedgerError("postgresql://reader:secret@source.internal/app"),
    ],
)
def test_sse_reports_deployment_preflight_failures_before_stream_headers(
    error: Exception,
) -> None:
    backend = _Backend()

    def execute(_operation: Callable[[], Any]) -> Any:
        raise error

    response = _client(
        _service(backend, deployment_executor=execute),
    ).get("/pgviewkit/views/artist_sales/events")

    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "PGVK_DEPLOYMENT_UNAVAILABLE"
    assert not response.headers["content-type"].startswith("text/event-stream")
    assert backend.subscription_calls == []
    assert "secret" not in response.text


def test_sse_requires_running_pipeline_before_stream_headers() -> None:
    backend = _Backend(state=PipelineState.STOPPED)

    def execute(operation: Callable[[], Any]) -> Any:
        return operation()

    response = _client(
        _service(backend, deployment_executor=execute),
    ).get("/pgviewkit/views/artist_sales/events")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "PGVK_INVALID_PIPELINE_STATE"
    assert not response.headers["content-type"].startswith("text/event-stream")
    assert backend.subscription_calls == []


def test_websocket_streams_best_effort_snapshot_batches() -> None:
    backend = _Backend(
        batches=(
            _batch(
                sequence=3,
                snapshot=None,
                row={"artist_id": 1, "payload": b"\x80\x00"},
            ),
        )
    )
    client = _client(_service(backend))

    with client.websocket_connect("/pgviewkit/views/artist_sales/ws") as websocket:
        initial = websocket.receive_json()
        message = websocket.receive_json()

    assert initial["sequence"] == 0
    assert initial["kind"] == "resync_required"
    assert initial["lossless"] is False
    assert message["sequence"] == 1
    assert message["snapshot"] is None
    assert message["lossless"] is False
    assert message["events"][0]["row"]["payload"] == {"$pgviewkit.binary.v1": "gAA="}
    assert backend.subscription_calls == [
        (
            "chinook",
            "artist_sales",
            {
                "include_snapshot": True,
                "backpressure": True,
                "timeout_s": 30.0,
                "max_batches": None,
            },
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["send", "disconnect"])
async def test_websocket_send_exit_cleans_subscription_before_handler_completion(
    failure_kind: str,
) -> None:
    backend = _Backend(batches=(_batch(sequence=1), _batch(sequence=2)))
    service = _service(backend)
    endpoint = _route_endpoint(
        _app(service),
        "/pgviewkit/views/{view_name}/ws",
    )
    failure: Exception = (
        RuntimeError("socket send failed")
        if failure_kind == "send"
        else WebSocketDisconnect(code=1001, reason="client disconnected")
    )
    websocket = _FailingWebSocket(failure)

    await endpoint(websocket=websocket, view_name="artist_sales")

    assert websocket.accepted is True
    # A lossy subscriber can fail on its immediate resync envelope before the
    # fenced upstream constructor runs. If construction won that race, its
    # iterator is closed before the handler returns; otherwise no iterator was
    # created.
    assert backend.stream_closed is bool(backend.subscription_calls)
    assert service.active_upstream_listeners == 0
    assert service.active_operations == 0
    if failure_kind == "send":
        assert websocket.close_calls == [(1011, "subscription failed")]
    else:
        assert websocket.close_calls == []
    await service.aclose()


@pytest.mark.asyncio
async def test_websocket_discards_batch_when_deployment_changes_during_read() -> None:
    backend = _BlockingSubscriptionBackend()
    deployment_current = True
    lifecycle_fence = threading.Lock()

    def execute(operation: Callable[[], Any]) -> Any:
        with lifecycle_fence:
            if not deployment_current:
                raise ControllerDriftError("deployment changed during WebSocket read")
            return operation()

    service = _service(backend, deployment_executor=execute)
    endpoint = _route_endpoint(
        _app(service),
        "/pgviewkit/views/{view_name}/ws",
    )
    websocket = _RecordingWebSocket()
    handler = asyncio.create_task(endpoint(websocket=websocket, view_name="artist_sales"))
    assert await anyio.to_thread.run_sync(backend.next_entered.wait, 2)
    assert [message["kind"] for message in websocket.sent] == ["resync_required"]

    with lifecycle_fence:
        deployment_current = False
    backend.next_release.set()
    await handler

    assert [message["kind"] for message in websocket.sent] == ["resync_required"]
    assert websocket.close_calls == [(1011, "subscription failed")]
    assert backend.stream_closed is True
    assert service.active_operations == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["non_owner", "not_running"])
async def test_websocket_preflight_rejects_before_accept(
    failure_kind: str,
) -> None:
    backend = _Backend(
        state=(PipelineState.STOPPED if failure_kind == "not_running" else PipelineState.RUNNING)
    )
    ownership = (
        StreamingWorkerOwnership.unary_only("unary-worker")
        if failure_kind == "non_owner"
        else _STREAM_OWNER
    )
    service = _service(backend, streaming_worker_ownership=ownership)
    endpoint = _route_endpoint(
        _app(service),
        "/pgviewkit/views/{view_name}/ws",
    )
    websocket = _RecordingWebSocket()

    await endpoint(websocket=websocket, view_name="artist_sales")

    assert websocket.accepted is False
    assert websocket.sent == []
    assert websocket.close_calls == [(1013, "stream unavailable")]
    assert backend.subscription_calls == []


def test_websocket_rejects_unknown_views_with_application_close_code() -> None:
    client = _client(_service())

    with (
        pytest.raises(WebSocketDisconnect) as raised,
        client.websocket_connect("/pgviewkit/views/private/ws"),
    ):
        pytest.fail("unknown view should never be accepted")

    assert raised.value.code == 4404


def test_read_only_lifespan_can_gate_startup_without_mutating_pipeline() -> None:
    ready_service = _service(_Backend(state=PipelineState.PAUSED))
    ready_app = FastAPI(lifespan=create_lifespan(ready_service, require_ready=True))
    with TestClient(ready_app) as client:
        assert client.app.state.pgviewkit is ready_service
        assert ready_service.state is PGViewServiceState.OPEN
    assert ready_service.state is PGViewServiceState.CLOSED

    stopped_service = _service(_Backend(state=PipelineState.STOPPED))
    stopped_app = FastAPI(lifespan=create_lifespan(stopped_service, require_ready=True))
    with pytest.raises(RuntimeError, match="not running or paused"), TestClient(stopped_app):
        pytest.fail("startup should have failed")
    assert stopped_service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_lifespan_closes_after_body_failure_without_masking_primary_error() -> None:
    service = _service()
    app = FastAPI()

    with pytest.raises(RuntimeError, match="application failure"):
        async with create_lifespan(service)(app):
            raise RuntimeError("application failure")

    assert app.state.pgviewkit is service
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.asyncio
async def test_lifespan_cleanup_failure_does_not_mask_primary_application_error() -> None:
    service = _service()
    app = FastAPI()

    async def fail_close(*, timeout_s: float | None = None) -> None:
        del timeout_s
        raise RuntimeError("shutdown cleanup failed")

    service.aclose = fail_close  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="application failure") as raised:
        async with create_lifespan(service)(app):
            raise RuntimeError("application failure")

    assert str(raised.value) == "application failure"
    assert raised.value.__context__ is None


@pytest.mark.asyncio
async def test_lifespan_surfaces_shutdown_timeout_and_leaves_service_draining() -> None:
    backend = _BlockingStatusBackend()
    service = _service(backend)
    status_finished = anyio.Event()

    async def read_status() -> None:
        await service.status()
        status_finished.set()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(read_status)
        entered = await anyio.to_thread.run_sync(backend.status_entered.wait, 2)
        assert entered is True

        with pytest.raises(TimeoutError):
            async with create_lifespan(service, shutdown_timeout_s=0.01)(FastAPI()):
                pass

        assert service.state is PGViewServiceState.DRAINING
        assert service.active_operations == 1
        backend.status_release.set()
        with anyio.fail_after(1):
            await status_finished.wait()

    await service.aclose()
    assert service.state is PGViewServiceState.CLOSED


@pytest.mark.parametrize("timeout", [0, -1, True, None, float("nan"), float("inf")])
def test_lifespan_requires_a_positive_finite_shutdown_timeout(timeout: object) -> None:
    with pytest.raises(ValueError, match="shutdown_timeout_s"):
        create_lifespan(_service(), shutdown_timeout_s=timeout)  # type: ignore[arg-type]


def test_closed_async_execution_maps_to_the_service_draining_contract() -> None:
    with pytest.raises(HTTPException) as raised:
        _raise_service_error(AsyncExecutionClosedError(AsyncExecutionState.DRAINING))

    assert raised.value.status_code == 503
    assert raised.value.detail["code"] == "PGVK_SERVICE_DRAINING"
