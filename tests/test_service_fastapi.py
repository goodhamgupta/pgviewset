from __future__ import annotations

import base64
import json
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import anyio
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from pgviewkit.compiler import compile_pipeline
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendTimeoutError,
    BackendUnavailableError,
    InvalidPipelineStateError,
    PipelineConflictError,
    PipelineNotFoundError,
)
from pgviewkit.fastapi import create_lifespan, create_router
from pgviewkit.models import (
    ChangeEvent,
    ChangeOperation,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    QueryResult,
    SubscriptionBatch,
)
from pgviewkit.service import PGViewService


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

        return stream()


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


def _service(backend: _Backend | None = None) -> PGViewService:
    return PGViewService(
        backend or _Backend(),  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales", 'odd"name'},
        max_concurrency=2,
        max_subscription_concurrency=2,
    )


def _client(service: PGViewService) -> TestClient:
    app = FastAPI()
    app.include_router(create_router(service))
    return TestClient(app)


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
    )
    with pytest.raises(ValueError, match="does not match"):
        await changed_service.snapshot("artist_sales", cursor=cursor)

    assert backend.query_calls == calls_after_first_page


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
    backend = _Backend(rows=({"cursor_key": value}, {"cursor_key": value}))
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        program,
        view_names={"keyed"},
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
        backend = _Backend(rows=({"cursor_key": value}, {"cursor_key": value}))
        service = PGViewService(
            backend,  # type: ignore[arg-type]
            program,
            view_names={"keyed"},
        )

        cursor = (await service.snapshot("keyed", limit=1)).next_cursor
        assert cursor is not None
        cursors.add(cursor)
        padding = "=" * ((4 - len(cursor) % 4) % 4)
        payload = json.loads(base64.urlsafe_b64decode(cursor + padding))
        assert payload[-1] == [["bin", "-_8A"]]

        backend.rows = ()
        await service.snapshot("keyed", limit=1, cursor=cursor)
        assert backend.query_calls[-1][1] == (
            'SELECT * FROM "keyed" WHERE (("cursor_key" > x\'fbff00\')) '
            'ORDER BY "cursor_key" ASC LIMIT 2'
        )

    assert len(cursors) == 1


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
                "max_batches": 2,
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
    backend = _Backend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_subscription_concurrency=1,
    )
    first = service.subscribe("artist_sales")
    second_observed = anyio.Event()

    assert (await anext(first)).sequence == 0

    async def consume_second() -> None:
        second = service.subscribe("artist_sales")
        try:
            assert (await anext(second)).sequence == 0
            second_observed.set()
        finally:
            await second.aclose()

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(consume_second)
        await anyio.sleep(0.05)
        assert len(backend.subscription_calls) == 1
        assert second_observed.is_set() is False

        await first.aclose()
        with anyio.fail_after(1):
            await second_observed.wait()

    assert len(backend.subscription_calls) == 2


@pytest.mark.asyncio
async def test_blocked_subscription_worker_does_not_starve_unary_calls() -> None:
    backend = _BlockingSubscriptionBackend()
    service = PGViewService(
        backend,  # type: ignore[arg-type]
        _program(),
        view_names={"artist_sales"},
        max_concurrency=1,
        max_subscription_concurrency=1,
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

    assert backend.active_status_calls == 0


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
    assert len(health.json()["program_hash"]) == 64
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
            {"artist_id": b"\xff", "region": "APAC"},
        )
    )
    client = _client(_service(backend))
    valid = client.get("/pgviewkit/views/artist_sales?limit=1")
    assert valid.status_code == 200
    cursor = valid.json()["next_cursor"]
    padding = "=" * ((4 - len(cursor) % 4) % 4)
    payload = json.loads(base64.urlsafe_b64decode(cursor + padding))
    payload[-1][0] = ["bin", binary_atom]
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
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
    assert "id: 7\nevent: data\ndata: " in response.text
    assert '"snapshot":null' in response.text
    assert '"payload":{"$pgviewkit.binary.v1":"AP8="}' in response.text
    assert "event: error\ndata: pgviewkit stream failed\n\n" in response.text
    assert "upstream" not in response.text
    assert backend.subscription_calls[0][2]["backpressure"] is False
    parameters = client.get("/openapi.json").json()["paths"]["/pgviewkit/views/{view_name}/events"][
        "get"
    ]["parameters"]
    assert "reliable" not in {parameter["name"] for parameter in parameters}


def test_sse_rejects_unknown_view_before_sending_stream_headers() -> None:
    response = _client(_service()).get("/pgviewkit/views/private/events")
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown view 'private'"}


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
        message = websocket.receive_json()

    assert message["sequence"] == 3
    assert message["snapshot"] is None
    assert message["events"][0]["row"]["payload"] == {"$pgviewkit.binary.v1": "gAA="}
    assert backend.subscription_calls == [
        (
            "chinook",
            "artist_sales",
            {
                "include_snapshot": True,
                "backpressure": False,
                "timeout_s": 30.0,
                "max_batches": None,
            },
        )
    ]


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

    stopped_service = _service(_Backend(state=PipelineState.STOPPED))
    stopped_app = FastAPI(lifespan=create_lifespan(stopped_service, require_ready=True))
    with pytest.raises(RuntimeError, match="not running or paused"), TestClient(stopped_app):
        pytest.fail("startup should have failed")
