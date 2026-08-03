"""Stateless FastAPI routes for status, snapshots, SSE, and WebSockets."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any, NoReturn

from fastapi import APIRouter, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.params import Depends as DependsParameter
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, ValidationError

from ._async import (
    AsyncExecutionClosedError,
    _positive_finite_timeout,
    complete_async_call,
)
from .controller import (
    ControllerCompatibilityError,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentLedgerError,
)
from .errors import (
    BackendAuthenticationError,
    BackendError,
    BackendTimeoutError,
    BackendUnavailableError,
    InvalidPipelineStateError,
    PipelineConflictError,
    PipelineNotFoundError,
    QueryExecutionError,
    ServiceLifecycleError,
    StreamingWorkerOwnershipError,
)
from .inspection import DeploymentInspection
from .models import PipelineState, PipelineStatus, QueryResult, SubscriptionBatch
from .service import (
    PGViewService,
    _is_async_callable,
    _PaginationInvariantError,
    _require_sync_result,
)


class HealthResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    ok: bool
    ready: bool
    pipeline: PipelineStatus


class ViewsResponse(BaseModel):
    model_config = ConfigDict(frozen=True)

    pipeline_name: str
    views: tuple[str, ...]


def _service_error(exc: Exception) -> HTTPException:
    if isinstance(exc, KeyError):
        return HTTPException(
            status_code=404,
            detail={"code": "PGVK_VIEW_NOT_FOUND", "message": "view is not exposed"},
        )
    if isinstance(exc, BackendTimeoutError):
        return HTTPException(
            status_code=504,
            detail={"code": "PGVK_BACKEND_TIMEOUT", "message": "backend operation timed out"},
        )
    if isinstance(exc, PipelineNotFoundError):
        return HTTPException(
            status_code=503,
            detail={
                "code": "PGVK_PIPELINE_UNAVAILABLE",
                "message": "pgviewkit pipeline is unavailable",
            },
        )
    if isinstance(
        exc,
        (
            ControllerCompatibilityError,
            ControllerDriftError,
            ControllerOwnershipError,
            DeploymentLedgerError,
        ),
    ):
        return HTTPException(
            status_code=503,
            detail={
                "code": "PGVK_DEPLOYMENT_UNAVAILABLE",
                "message": "the exact pgviewkit deployment is unavailable",
            },
        )
    if isinstance(exc, BackendUnavailableError):
        return HTTPException(
            status_code=503,
            detail={"code": "PGVK_BACKEND_UNAVAILABLE", "message": "backend is unavailable"},
        )
    if isinstance(exc, StreamingWorkerOwnershipError):
        return HTTPException(
            status_code=503,
            detail={
                "code": "PGVK_STREAMING_WORKER_UNAVAILABLE",
                "message": "this worker does not serve pgviewkit streams",
            },
        )
    if isinstance(exc, (AsyncExecutionClosedError, ServiceLifecycleError)):
        return HTTPException(
            status_code=503,
            detail={
                "code": "PGVK_SERVICE_DRAINING",
                "message": "pgviewkit service is shutting down",
            },
        )
    if isinstance(exc, BackendAuthenticationError):
        return HTTPException(
            status_code=502,
            detail={
                "code": "PGVK_BACKEND_AUTHENTICATION",
                "message": "backend authentication failed",
            },
        )
    if isinstance(exc, PipelineConflictError):
        return HTTPException(
            status_code=409,
            detail={"code": "PGVK_PIPELINE_CONFLICT", "message": "pipeline operation conflicted"},
        )
    if isinstance(exc, InvalidPipelineStateError):
        return HTTPException(
            status_code=409,
            detail={
                "code": "PGVK_INVALID_PIPELINE_STATE",
                "message": "pipeline state does not permit this operation",
            },
        )
    if isinstance(exc, QueryExecutionError):
        return HTTPException(
            status_code=502,
            detail={"code": "PGVK_QUERY_FAILED", "message": "backend query failed"},
        )
    if isinstance(exc, BackendError):
        return HTTPException(
            status_code=502,
            detail={"code": "PGVK_BACKEND_FAILURE", "message": "backend operation failed"},
        )
    if isinstance(exc, ValidationError):
        return HTTPException(
            status_code=502,
            detail={
                "code": "PGVK_BACKEND_DATA_INVALID",
                "message": "backend returned data outside the public wire contract",
            },
        )
    if isinstance(exc, _PaginationInvariantError):
        return HTTPException(
            status_code=502,
            detail={
                "code": "PGVK_BACKEND_DATA_INVALID",
                "message": "backend returned data outside the pagination contract",
            },
        )
    if isinstance(exc, ValueError):
        return HTTPException(
            status_code=422,
            detail={"code": "PGVK_INVALID_REQUEST", "message": "request validation failed"},
        )
    return HTTPException(
        status_code=500,
        detail={"code": "PGVK_INTERNAL_ERROR", "message": "pgviewkit operation failed"},
    )


def _raise_service_error(exc: Exception) -> NoReturn:
    """Raise a public HTTP error without retaining a secret-bearing cause."""

    error = _service_error(exc).with_traceback(None)
    try:
        raise error from None
    except HTTPException as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


def _health(status: PipelineStatus, service: PGViewService) -> HealthResponse:
    ready = status.state in {PipelineState.RUNNING, PipelineState.PAUSED}
    ok = status.state not in {
        PipelineState.FAILED,
        PipelineState.NOT_FOUND,
        PipelineState.UNAVAILABLE,
        PipelineState.UNKNOWN,
    }
    return HealthResponse(
        ok=ok,
        ready=ready,
        pipeline=status,
    )


def _sse(batch: SubscriptionBatch) -> bytes:
    payload = batch.model_dump_json(exclude_none=False)
    return f"id: {batch.sequence}\nevent: {batch.kind.value}\ndata: {payload}\n\n".encode()


async def _close_subscription(
    subscription: AsyncIterator[SubscriptionBatch],
    *,
    primary_failure: BaseException | None,
) -> None:
    """Completion-safely close a temporary service subscription."""

    close = getattr(subscription, "aclose", None)
    if not callable(close):
        raise RuntimeError("service subscription is not asynchronously closeable")
    try:
        await complete_async_call(close)
    except BaseException:
        if primary_failure is None:
            raise


def create_router(
    service: PGViewService,
    *,
    prefix: str = "/pgviewkit",
    inspection_provider: Callable[[], DeploymentInspection] | None = None,
    async_inspection_provider: (Callable[[], Awaitable[DeploymentInspection]] | None) = None,
    authorization_dependencies: Sequence[DependsParameter] = (),
    allow_unauthenticated: bool = False,
) -> APIRouter:
    """Create stateless routes. No route deploys or mutates a pipeline.

    A synchronous inspection provider is isolated in a bounded worker. A
    native async provider runs on the event loop with cooperative cancellation.
    Both modes use the service's finite observation budget and are exclusive.
    Authorization dependencies are mandatory unless the caller makes the
    explicit development-only ``allow_unauthenticated=True`` choice.
    """

    if inspection_provider is not None and async_inspection_provider is not None:
        raise ValueError("sync and async inspection providers are mutually exclusive")
    if inspection_provider is not None and _is_async_callable(inspection_provider):
        raise TypeError(
            "inspection_provider must be synchronous; "
            "use async_inspection_provider for an async callback"
        )
    if async_inspection_provider is not None and not _is_async_callable(async_inspection_provider):
        raise TypeError("async_inspection_provider must be an async callable")
    dependencies = tuple(authorization_dependencies)
    if any(not isinstance(dependency, DependsParameter) for dependency in dependencies):
        raise TypeError("authorization_dependencies must contain FastAPI Depends values")
    if not dependencies and not allow_unauthenticated:
        raise ValueError(
            "authorization_dependencies are required unless allow_unauthenticated=True"
        )
    unsafe_view_names = sorted(
        name for name in service.view_names if name in {".", ".."} or "/" in name or "\\" in name
    )
    if unsafe_view_names:
        raise ValueError("FastAPI-exposed view names must be unambiguous single path segments")

    router = APIRouter(
        prefix=prefix,
        tags=["pgviewkit"],
        dependencies=list(dependencies),
    )

    @router.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse | JSONResponse:
        try:
            result = _health(await service.status(), service)
        except Exception as exc:
            _raise_service_error(exc)
        if result.ok:
            return result
        return JSONResponse(status_code=503, content=result.model_dump(mode="json"))

    @router.get("/ready", response_model=HealthResponse)
    async def ready() -> HealthResponse | JSONResponse:
        try:
            result = _health(await service.status(), service)
        except Exception as exc:
            _raise_service_error(exc)
        if result.ready:
            return result
        return JSONResponse(status_code=503, content=result.model_dump(mode="json"))

    @router.get("/views", response_model=ViewsResponse)
    async def views() -> ViewsResponse:
        try:
            async with service.unary_operation():
                return ViewsResponse(
                    pipeline_name=service.program.name,
                    views=tuple(sorted(service.view_names)),
                )
        except Exception as exc:
            _raise_service_error(exc)

    if inspection_provider is not None or async_inspection_provider is not None:

        @router.get("/deployment", response_model=DeploymentInspection)
        async def deployment() -> DeploymentInspection:
            try:
                async with service.unary_operation():
                    if async_inspection_provider is not None:

                        async def inspect_async() -> DeploymentInspection:
                            return _require_sync_result(
                                await async_inspection_provider(),
                                operation="async_inspection_provider",
                            )

                        return await service._async_observation_call(
                            inspect_async,
                            operation="deployment inspection",
                        )
                    assert inspection_provider is not None
                    return await service._observation_call(
                        inspection_provider,
                        operation="deployment inspection",
                    )
            except Exception as exc:
                _raise_service_error(exc)

    @router.get("/views/{view_name}", response_model=QueryResult)
    async def snapshot(
        view_name: str,
        limit: int = Query(default=1_000, ge=1, le=10_000),
        cursor: str | None = Query(default=None, min_length=1, max_length=4_096),
    ) -> QueryResult:
        """Return one keyset page.

        The cursor does not establish snapshot isolation across requests;
        concurrent updates can change later pages.
        """

        try:
            return await service.snapshot(view_name, limit=limit, cursor=cursor)
        except Exception as exc:
            _raise_service_error(exc)

    @router.get("/views/{view_name}/events")
    async def events(
        view_name: str,
        include_snapshot: bool = True,
        timeout_s: float = Query(default=30.0, gt=0, le=300),
        max_batches: int | None = Query(default=None, ge=1, le=100_000),
    ) -> StreamingResponse:
        if view_name not in service.view_names:
            raise HTTPException(status_code=404, detail=f"unknown view {view_name!r}")
        try:
            await service.preflight_subscription()
        except Exception as exc:
            _raise_service_error(exc)

        async def body() -> AsyncIterator[bytes]:
            subscription = service.subscribe(
                view_name,
                include_snapshot=include_snapshot,
                reliable=False,
                timeout_s=timeout_s,
                max_batches=max_batches,
            )
            primary_failure: BaseException | None = None
            try:
                async for batch in subscription:
                    yield _sse(batch)
            except Exception as exc:
                primary_failure = exc
                # The HTTP status has already been sent. Report stream failure as
                # an explicit terminal SSE event instead of silently truncating.
                # Backend/driver exception strings may embed SQL or DSNs.
                try:
                    yield b"event: error\ndata: pgviewkit stream failed\n\n"
                except BaseException as send_failure:
                    primary_failure = send_failure
                    raise
            except BaseException as exc:
                primary_failure = exc
                raise
            finally:
                await _close_subscription(
                    subscription,
                    primary_failure=primary_failure,
                )

        return StreamingResponse(
            body(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    @router.websocket("/views/{view_name}/ws")
    async def websocket_events(
        websocket: WebSocket,
        view_name: str,
    ) -> None:
        if view_name not in service.view_names:
            await websocket.close(code=4404, reason="unknown view")
            return
        try:
            await service.preflight_subscription()
        except Exception:
            # Authorization dependencies have already run. Keep deployment,
            # ownership, and backend preflight details private and reject the
            # handshake before accepting a stream that cannot be served.
            await websocket.close(code=1013, reason="stream unavailable")
            return
        await websocket.accept()
        subscription = service.subscribe(
            view_name,
            include_snapshot=True,
            reliable=False,
            timeout_s=30.0,
        )
        primary_failure: BaseException | None = None
        try:
            async for batch in subscription:
                await websocket.send_json(batch.model_dump(mode="json"))
        except WebSocketDisconnect as exc:
            primary_failure = exc
            return
        except Exception as exc:
            primary_failure = exc
            await websocket.close(code=1011, reason="subscription failed")
        except BaseException as exc:
            primary_failure = exc
            raise
        finally:
            await _close_subscription(
                subscription,
                primary_failure=primary_failure,
            )

    return router


def create_lifespan(
    service: PGViewService,
    *,
    require_ready: bool = False,
    shutdown_timeout_s: float = 30.0,
) -> Any:
    """Return a read-only lifespan hook with deterministic service draining."""

    shutdown_deadline = _positive_finite_timeout(
        shutdown_timeout_s,
        label="shutdown_timeout_s",
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.pgviewkit = service
        primary_failure: BaseException | None = None
        try:
            if require_ready and not await service.ready():
                raise RuntimeError(f"pipeline {service.program.name!r} is not running or paused")
            yield
        except BaseException as exc:
            primary_failure = exc
            raise
        finally:
            try:
                await complete_async_call(lambda: service.aclose(timeout_s=shutdown_deadline))
            except BaseException:
                if primary_failure is None:
                    raise

    return lifespan


__all__ = [
    "HealthResponse",
    "ViewsResponse",
    "create_lifespan",
    "create_router",
]
