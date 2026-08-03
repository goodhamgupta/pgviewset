"""Native-async deployment orchestration.

The Feldera SDK remains synchronous, so every backend call crosses the single
bounded worker boundary in :class:`~pgviewkit._async.BoundedSyncRunner`.
PostgreSQL, lock, ledger, and caller-supplied async inspection work stays on the
event loop and is awaited directly.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from functools import partial
from typing import Any, Literal, Protocol, TypeVar, cast, runtime_checkable

import anyio

from ._async import (
    AsyncExecutionTimeoutError,
    BoundedSyncRunner,
    _positive_finite_timeout,
    complete_async_call,
    run_async_call_with_deadline,
)
from .backend import Backend, BackendPipelineIdentity
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeIdentity,
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
    runtime_identity_matches,
)
from .controller import (
    _NATIVE_CDC_PROBE_SCOPE,
    _RESNAPSHOT_TOKEN_AUTHORITY,
    ControllerCompatibilityError,
    ControllerDriftError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentCompletionReceipt,
    DeploymentController,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresPreflightEvidence,
    PostgresResnapshotToken,
    StaleDeploymentGenerationError,
    _manifest_postgres_pipeline_ids,
    _native_postgres_bindings,
    _raise_detached_controller_error,
    _validated_operation_id,
    _ValidatedResnapshotToken,
)
from .errors import (
    BackendAuthenticationError,
    BackendError,
    InvalidPipelineStateError,
    PipelineNotFoundError,
    UnsupportedRuntimeCapabilityError,
)
from .models import (
    CompiledProgram,
    DeletionResult,
    DeploymentResult,
    LifecycleAction,
    LifecycleResult,
    PipelineState,
    PipelineStatus,
    ProgramState,
)
from .postgres import (
    PostgresCDCConfig,
    postgres_cdc_pipeline_id,
    postgres_cdc_state_is_reset_async,
    reset_postgres_cdc_state_async,
    validate_logical_replication_async,
)

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class _AsyncManifestBackendFence:
    status: PipelineStatus
    backend_identity: BackendPipelineIdentity
    control_connection: Any | None = None


@dataclass(slots=True)
class _DispatchState:
    acquired: bool = False


@runtime_checkable
class AsyncControllerLock(Protocol):
    """An async cross-process exclusion mechanism for one pipeline."""

    def acquire(self, pipeline_name: str) -> AbstractAsyncContextManager[None]:
        """Return an exclusive async lease for ``pipeline_name``."""

        ...

    def acquire_shared(self, pipeline_name: str) -> AbstractAsyncContextManager[None]:
        """Return a concurrent read lease that excludes mutations."""

        ...

    def acquire_connection(
        self,
        pipeline_name: str,
    ) -> AbstractAsyncContextManager[Any]:
        """Return the exact async connection holding an exclusive session lock."""

        ...

    def acquire_shared_connection(
        self,
        pipeline_name: str,
    ) -> AbstractAsyncContextManager[Any]:
        """Return the exact async connection holding a shared session lock."""

        ...


@runtime_checkable
class AsyncDeploymentLedger(Protocol):
    """Native-async durable compare-and-set fence for deployment generations."""

    async def inspect_transition(
        self,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Return current recovery authority without claiming or advancing it."""

        ...

    async def inspect_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Inspect recovery authority on the shared-lock connection."""

        ...

    async def inspect_completion(
        self,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        """Return an immutable terminal outcome."""

        ...

    async def inspect_completion_on_connection(
        self,
        connection: Any,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        """Read an immutable terminal outcome on the lock session."""

        ...

    async def begin_transition(
        self,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        *,
        source_generation: int | None = None,
        source_manifest_hash: str | None = None,
        source_postgres_pipeline_ids: tuple[int, ...] = (),
        target_postgres_pipeline_ids: tuple[int, ...] = (),
        operation_kind: DeploymentOperationKind | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentTransition:
        """Durably record or resume an exact transition."""

        ...

    async def advance_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        target_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        """Persist one monotonic transition checkpoint."""

        ...

    async def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        """Fail closed an operation that cannot be reconciled."""

        ...

    async def begin_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        **options: Any,
    ) -> DeploymentTransition:
        """Record a transition on the exact session holding the lock."""

        ...

    async def advance_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        **options: Any,
    ) -> DeploymentTransition:
        """Checkpoint a transition on the exact session holding the lock."""

        ...

    async def poison_transition_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        operation_id: str,
        **options: Any,
    ) -> DeploymentTransition:
        """Poison a transition on the exact session holding the lock."""

        ...

    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AbstractAsyncContextManager[DeploymentAdmission]:
        """Lock, compare, claim physical CDC identities, and commit on success."""

        ...

    async def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify exact durable ownership and return the backend id/version."""

        ...

    async def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        """Return whether an exact admission is an ownership-free tombstone."""

        ...

    def release(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> AbstractAsyncContextManager[None]:
        """Hold an exact admission and tombstone it only after normal exit."""

        ...

    def admit_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AbstractAsyncContextManager[DeploymentAdmission]:
        """Admit on the exact session that holds the controller lock."""

        ...

    async def verify_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        """Verify on the exact session that holds the controller lock."""

        ...

    async def is_decommissioned_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        """Read a tombstone on the exact session that holds the controller lock."""

        ...

    def release_on_connection(
        self,
        connection: Any,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> AbstractAsyncContextManager[None]:
        """Tombstone on the exact session that holds the controller lock."""

        ...


async def _await_if_needed(value: T | Awaitable[T]) -> T:
    if inspect.isawaitable(value):
        return await value
    return value


def _is_native_async_callable(value: object) -> bool:
    if inspect.iscoroutinefunction(value):
        return True
    return any(
        inspect.iscoroutinefunction(base.__dict__.get("__call__")) for base in type(value).__mro__
    )


def _is_native_async_context_factory(value: object) -> bool:
    """Return whether ``value`` is backed by a native async generator.

    ``contextlib.asynccontextmanager`` deliberately returns a synchronous
    factory, so checking only ``iscoroutinefunction`` would reject the standard
    implementation shape.  Unwrapping it lets the controller distinguish that
    safe shape from a synchronous context manager without invoking either
    factory during validation.
    """

    call_method = type(value).__call__ if callable(value) else None
    candidates = (value, call_method)
    for candidate in candidates:
        if not callable(candidate):
            continue
        try:
            unwrapped = inspect.unwrap(candidate)
        except (TypeError, ValueError):
            continue
        if inspect.isasyncgenfunction(unwrapped):
            return True
    return False


def _require_async_context_factory(
    owner: object,
    method_name: str,
    *,
    protocol_name: str,
) -> None:
    method = getattr(owner, method_name, None)
    if not callable(method) or not _is_native_async_context_factory(method):
        raise TypeError(
            f"{protocol_name}.{method_name} must be an "
            "@asynccontextmanager-backed native async context factory"
        )


def _require_native_async_method(
    owner: object,
    method_name: str,
    *,
    protocol_name: str,
) -> None:
    method = getattr(owner, method_name, None)
    if not callable(method) or not _is_native_async_callable(method):
        raise TypeError(f"{protocol_name}.{method_name} must be a native async callable")


def _async_connectable_topology(
    connectable: object,
) -> tuple[object | None, object | None]:
    """Return best-effort async-engine and pool identities without connecting."""

    engine = getattr(connectable, "engine", None)
    if engine is None and callable(getattr(connectable, "connect", None)):
        engine = connectable
    if engine is None:
        return None, None
    sync_engine = getattr(engine, "sync_engine", None)
    pool = (
        getattr(sync_engine, "pool", None)
        if sync_engine is not None
        else getattr(engine, "pool", None)
    )
    return engine, pool


@asynccontextmanager
async def _shield_after_acquire(
    manager: AbstractAsyncContextManager[T],
    *,
    timeout_s: float,
    operation: str,
) -> AsyncIterator[T]:
    """Keep acquisition cancellable, then shield body and resource cleanup.

    The explicit checkpoint after releasing the resource makes a cancellation
    requested during a shielded mutation visible before a successful result is
    returned to its caller.
    """

    deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
    if not isinstance(operation, str) or not operation.strip():
        raise ValueError("operation must be a non-empty string")
    scope = anyio.move_on_after(deadline)
    acquired = False
    value: T | None = None
    with scope:
        value = await manager.__aenter__()
        acquired = True
    if scope.cancel_called:
        # A context manager can (incorrectly but legally) suppress acquisition
        # cancellation and return an owned resource after the deadline. Never
        # discard that late result: release it completion-safely first.
        if acquired:
            await complete_async_call(lambda: manager.__aexit__(None, None, None))
        raise AsyncExecutionTimeoutError(
            operation=operation.strip(),
            timeout_s=deadline,
            active_workers=0,
        ) from None
    if not acquired:  # pragma: no cover - defensive AnyIO invariant
        raise RuntimeError("async context acquisition exited without a result or deadline")
    with anyio.CancelScope(shield=True):
        try:
            yield cast(T, value)
        except BaseException as exc:
            suppressed = await manager.__aexit__(
                type(exc),
                exc,
                exc.__traceback__,
            )
            if not suppressed:
                raise
        else:
            await manager.__aexit__(None, None, None)
    await anyio.lowlevel.checkpoint()


@asynccontextmanager
async def _cleanup_after_acquire(
    manager: AbstractAsyncContextManager[T],
) -> AsyncIterator[T]:
    """Keep a read body cancellable while completing resource cleanup."""

    value = await manager.__aenter__()
    try:
        yield value
    except BaseException as exc:
        suppressed = await complete_async_call(
            partial(manager.__aexit__, type(exc), exc, exc.__traceback__)
        )
        if not suppressed:
            raise
    else:
        await complete_async_call(lambda: manager.__aexit__(None, None, None))


async def _run_dispatched(
    operation: Callable[[Callable[[], None]], Awaitable[T]],
) -> T:
    """Keep a dispatched operation alive across direct ``asyncio`` cancellation.

    AnyIO cancellation scopes correctly shield their own cancellation, but a
    caller can also invoke ``asyncio.Task.cancel()`` directly. On asyncio, run
    the operation in a child task: cancellation before its acquisition marker
    cancels the child cleanly, while cancellation afterwards waits for all
    reconciliation and cleanup before re-raising the caller's cancellation.
    Trio has no direct ``asyncio.Task.cancel()`` path and continues to use the
    surrounding AnyIO acquisition/cleanup shields.
    """

    try:
        asyncio.get_running_loop()
    except RuntimeError:  # pragma: no cover - exercised by downstream Trio users
        return await operation(lambda: None)

    state = _DispatchState()

    def mark_acquired() -> None:
        state.acquired = True

    async def run() -> T:
        with anyio.CancelScope(shield=True):
            return await operation(mark_acquired)
        raise RuntimeError("dispatched operation exited without a result")

    task = asyncio.create_task(run())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as caller_cancel:
        if not state.acquired:
            task.cancel()
        while not task.done():
            try:
                with anyio.CancelScope(shield=True):
                    await asyncio.shield(task)
            except asyncio.CancelledError:
                # A repeated direct cancellation of the caller must not abandon
                # a mutation that already crossed its acquisition marker.
                if not state.acquired:
                    task.cancel()
                continue
            except BaseException:
                # A late child failure is retrieved below, but the caller's
                # cancellation remains the primary result.
                break
        if not task.cancelled():
            # Retrieve a cleanup failure so asyncio never reports an unhandled
            # child exception. The caller's cancellation remains authoritative.
            task.exception()
        raise caller_cancel


class AsyncDeploymentController:
    """Apply immutable manifests without blocking an async event loop."""

    def __init__(
        self,
        backend: Backend,
        lock: AsyncControllerLock,
        ledger: AsyncDeploymentLedger,
        *,
        expected_sdk_version: str,
        deployment_identity_key: bytes,
        source_schema_inspector: Callable[
            [DeploymentManifest, Any | None],
            Awaitable[str],
        ],
        postgres_preflight_connection_resolver: (
            Callable[[PostgresCDCConfig], Awaitable[Any]] | None
        ) = None,
        runner: BoundedSyncRunner,
        observation_runner: BoundedSyncRunner,
        backend_observation_timeout_s: float = 30.0,
        database_timeout_s: float = 30.0,
    ) -> None:
        try:
            inspect.signature(source_schema_inspector).bind(object(), object())
        except (TypeError, ValueError):
            raise TypeError(
                "source_schema_inspector must accept (manifest, control_connection)"
            ) from None
        if not _is_native_async_callable(source_schema_inspector):
            raise TypeError("source_schema_inspector must be a native async callable")
        if postgres_preflight_connection_resolver is not None and not _is_native_async_callable(
            postgres_preflight_connection_resolver
        ):
            raise TypeError(
                "postgres_preflight_connection_resolver must be a native async callable"
            )
        for method_name in ("acquire", "acquire_shared"):
            _require_async_context_factory(
                lock,
                method_name,
                protocol_name="AsyncControllerLock",
            )
        for method_name in ("admit", "release"):
            _require_async_context_factory(
                ledger,
                method_name,
                protocol_name="AsyncDeploymentLedger",
            )
        for method_name in (
            "verify",
            "is_decommissioned",
            "inspect_transition",
            "inspect_completion",
            "begin_transition",
            "advance_transition",
            "poison_transition",
        ):
            _require_native_async_method(
                ledger,
                method_name,
                protocol_name="AsyncDeploymentLedger",
            )
        lock_connectable = getattr(lock, "connectable", None)
        ledger_connectable = getattr(ledger, "connectable", None)
        if lock_connectable is not None and lock_connectable is ledger_connectable:
            for method_name in ("acquire_connection", "acquire_shared_connection"):
                _require_async_context_factory(
                    lock,
                    method_name,
                    protocol_name="AsyncControllerLock",
                )
            for method_name in ("admit_on_connection", "release_on_connection"):
                _require_async_context_factory(
                    ledger,
                    method_name,
                    protocol_name="AsyncDeploymentLedger",
                )
            for method_name in (
                "verify_on_connection",
                "is_decommissioned_on_connection",
                "inspect_transition_on_connection",
                "inspect_completion_on_connection",
                "begin_transition_on_connection",
                "advance_transition_on_connection",
                "poison_transition_on_connection",
            ):
                _require_native_async_method(
                    ledger,
                    method_name,
                    protocol_name="AsyncDeploymentLedger",
                )
        if (
            lock_connectable is not None
            and ledger_connectable is not None
            and lock_connectable is not ledger_connectable
        ):
            lock_engine, lock_pool = _async_connectable_topology(lock_connectable)
            ledger_engine, ledger_pool = _async_connectable_topology(ledger_connectable)
            if lock_engine is not None and (
                lock_engine is ledger_engine or (lock_pool is not None and lock_pool is ledger_pool)
            ):
                raise ControllerCompatibilityError(
                    "async lock and ledger sharing one engine or pool must "
                    "use the identical connectable object"
                )
        self._backend = backend
        self._lock = lock
        self._ledger = ledger
        self._source_schema_inspector = source_schema_inspector
        self._postgres_preflight_connection_resolver = postgres_preflight_connection_resolver
        if not isinstance(runner, BoundedSyncRunner):
            raise TypeError("runner must be an application-owned BoundedSyncRunner")
        if not isinstance(observation_runner, BoundedSyncRunner):
            raise TypeError("observation_runner must be an application-owned BoundedSyncRunner")
        self._runner = runner
        self._observation_runner = observation_runner
        if self._observation_runner is self._runner:
            raise ValueError("mutation and observation runners must be distinct")
        self._backend_observation_timeout_s = _positive_finite_timeout(
            backend_observation_timeout_s,
            label="backend_observation_timeout_s",
        )
        self._database_timeout_s = _positive_finite_timeout(
            database_timeout_s,
            label="database_timeout_s",
        )

        # This delegate is used only for side-effect-free structural, HMAC, and
        # resnapshot-token checks. No lock, ledger, database, or backend method
        # is ever called through the synchronous controller.
        self._security_core = DeploymentController(
            backend,
            lock,  # type: ignore[arg-type]
            ledger,  # type: ignore[arg-type]
            expected_sdk_version=expected_sdk_version,
            deployment_identity_key=deployment_identity_key,
            # The synchronous delegate never invokes this placeholder; it owns
            # only the shared pure/HMAC/token validation core.
            source_schema_inspector=lambda _manifest: "",
            postgres_preflight_connection_resolver=postgres_preflight_connection_resolver,
        )

    async def _backend_call(
        self,
        method_name: str,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        method = getattr(self._backend, method_name, None)
        if not callable(method):
            raise RuntimeError(f"backend does not expose {method_name}()")
        return await self._runner.run(method, *args, **kwargs)

    async def _backend_observation_call(
        self,
        method_name: str,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run one read-only SDK call with independent bounded capacity."""

        method = getattr(self._backend, method_name, None)
        if not callable(method):
            raise RuntimeError(f"backend does not expose {method_name}()")
        return await self._observation_runner.run_observation(
            method,
            *args,
            timeout_s=self._backend_observation_timeout_s,
            operation=f"backend {method_name}",
            **kwargs,
        )

    @asynccontextmanager
    async def _exclusive_lock(
        self,
        pipeline_name: str,
    ) -> AsyncIterator[Any | None]:
        """Fuse a same-connectable advisory lock and ledger onto one session."""

        lock_connectable = getattr(self._lock, "connectable", None)
        ledger_connectable = getattr(self._ledger, "connectable", None)
        if lock_connectable is not None and lock_connectable is ledger_connectable:
            acquire_connection = getattr(self._lock, "acquire_connection", None)
            if not callable(acquire_connection) or not _is_native_async_context_factory(
                acquire_connection
            ):
                raise ControllerCompatibilityError(
                    "same-connectable async control plane requires a native-async "
                    "connection-bound exclusive lock"
                )
            async with _shield_after_acquire(
                acquire_connection(pipeline_name),
                timeout_s=self._database_timeout_s,
                operation="exclusive PostgreSQL controller lock acquisition",
            ) as connection:
                yield connection
            return
        acquire = getattr(self._lock, "acquire", None)
        if not callable(acquire) or not _is_native_async_context_factory(acquire):
            raise ControllerCompatibilityError(
                "exclusive controller lock must be a native async context factory"
            )
        async with _shield_after_acquire(
            acquire(pipeline_name),
            timeout_s=self._database_timeout_s,
            operation="exclusive controller lock acquisition",
        ):
            yield None

    def _ledger_admit(
        self,
        connection: Any | None,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...],
    ) -> AbstractAsyncContextManager[DeploymentAdmission]:
        if connection is None:
            admit = getattr(self._ledger, "admit", None)
            if not callable(admit) or not _is_native_async_context_factory(admit):
                raise ControllerCompatibilityError(
                    "deployment ledger admission must be a native async context factory"
                )
            return cast(
                AbstractAsyncContextManager[DeploymentAdmission],
                admit(
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                ),
            )
        admit_on_connection = getattr(self._ledger, "admit_on_connection", None)
        if not callable(admit_on_connection) or not _is_native_async_context_factory(
            admit_on_connection
        ):
            raise ControllerCompatibilityError(
                "same-connectable async control plane requires native-async "
                "connection-bound ledger admission"
            )
        return cast(
            AbstractAsyncContextManager[DeploymentAdmission],
            admit_on_connection(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            ),
        )

    async def _ledger_verify(
        self,
        connection: Any | None,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...],
    ) -> BackendPipelineIdentity:
        if connection is None:
            verify = getattr(self._ledger, "verify", None)
            if not callable(verify) or not _is_native_async_callable(verify):
                raise ControllerCompatibilityError(
                    "deployment ledger verification must be a native async callable"
                )
            return cast(
                BackendPipelineIdentity,
                await verify(
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                ),
            )
        verify_on_connection = getattr(self._ledger, "verify_on_connection", None)
        if not callable(verify_on_connection) or not _is_native_async_callable(
            verify_on_connection
        ):
            raise ControllerCompatibilityError(
                "same-connectable async control plane requires native-async "
                "connection-bound ledger verification"
            )
        return cast(
            BackendPipelineIdentity,
            await verify_on_connection(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            ),
        )

    async def _ledger_begin_transition(
        self,
        connection: Any | None,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        **options: Any,
    ) -> DeploymentTransition:
        method_name = "begin_transition" if connection is None else "begin_transition_on_connection"
        method = getattr(self._ledger, method_name, None)
        if not callable(method) or not _is_native_async_callable(method):
            raise ControllerCompatibilityError(
                "deployment ledger transition admission must be native async"
            )
        args = (
            (pipeline_name, phase, target_generation, target_manifest_hash)
            if connection is None
            else (connection, pipeline_name, phase, target_generation, target_manifest_hash)
        )
        result = await method(*args, **options)
        if not isinstance(result, DeploymentTransition):
            raise ControllerDriftError("deployment ledger returned an invalid transition authority")
        return result

    async def _ledger_inspect_completion(
        self,
        connection: Any | None,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        method_name = (
            "inspect_completion" if connection is None else "inspect_completion_on_connection"
        )
        method = getattr(self._ledger, method_name, None)
        if not callable(method) or not _is_native_async_callable(method):
            raise ControllerCompatibilityError("deployment receipt inspection must be native async")
        args = (operation_id,) if connection is None else (connection, operation_id)
        result = await method(*args)
        if result is not None and not isinstance(result, DeploymentCompletionReceipt):
            raise DeploymentLedgerError("deployment receipt has an unsupported type")
        return result

    async def _ledger_advance_transition(
        self,
        connection: Any | None,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        **options: Any,
    ) -> DeploymentTransition:
        method_name = (
            "advance_transition" if connection is None else "advance_transition_on_connection"
        )
        method = getattr(self._ledger, method_name, None)
        if not callable(method) or not _is_native_async_callable(method):
            raise ControllerCompatibilityError(
                "deployment ledger checkpoint update must be native async"
            )
        args = (
            (pipeline_name, operation_id, checkpoint)
            if connection is None
            else (connection, pipeline_name, operation_id, checkpoint)
        )
        result = await method(*args, **options)
        if not isinstance(result, DeploymentTransition):
            raise ControllerDriftError("deployment ledger returned an invalid checkpoint")
        return result

    async def _ledger_poison_transition(
        self,
        connection: Any | None,
        pipeline_name: str,
        operation_id: str,
        **options: Any,
    ) -> DeploymentTransition:
        method_name = (
            "poison_transition" if connection is None else "poison_transition_on_connection"
        )
        method = getattr(self._ledger, method_name, None)
        if not callable(method) or not _is_native_async_callable(method):
            raise ControllerCompatibilityError(
                "deployment ledger poison update must be native async"
            )
        args = (
            (pipeline_name, operation_id)
            if connection is None
            else (connection, pipeline_name, operation_id)
        )
        result = await method(*args, **options)
        if not isinstance(result, DeploymentTransition):
            raise ControllerDriftError("deployment ledger returned an invalid poison state")
        return result

    async def _ledger_is_decommissioned(
        self,
        connection: Any | None,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...],
        allow_in_progress: bool = False,
    ) -> bool:
        if connection is None:
            is_decommissioned = getattr(self._ledger, "is_decommissioned", None)
            if not callable(is_decommissioned) or not _is_native_async_callable(is_decommissioned):
                raise ControllerCompatibilityError(
                    "deployment ledger tombstone verification must be a native async callable"
                )
            return cast(
                bool,
                await is_decommissioned(
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                    allow_in_progress=allow_in_progress,
                ),
            )
        method = getattr(
            self._ledger,
            "is_decommissioned_on_connection",
            None,
        )
        if not callable(method) or not _is_native_async_callable(method):
            raise ControllerCompatibilityError(
                "same-connectable async control plane requires native-async "
                "connection-bound tombstone verification"
            )
        return cast(
            bool,
            await method(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
                allow_in_progress=allow_in_progress,
            ),
        )

    def _ledger_release(
        self,
        connection: Any | None,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...],
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> AbstractAsyncContextManager[None]:
        if connection is None:
            release = getattr(self._ledger, "release", None)
            if not callable(release) or not _is_native_async_context_factory(release):
                raise ControllerCompatibilityError(
                    "deployment ledger release must be a native async context factory"
                )
            return cast(
                AbstractAsyncContextManager[None],
                release(
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                    operation_id=operation_id,
                    expected_owner_epoch=expected_owner_epoch,
                    expected_state_epoch=expected_state_epoch,
                    result=result,
                ),
            )
        release_on_connection = getattr(
            self._ledger,
            "release_on_connection",
            None,
        )
        if not callable(release_on_connection) or not _is_native_async_context_factory(
            release_on_connection
        ):
            raise ControllerCompatibilityError(
                "same-connectable async control plane requires native-async "
                "connection-bound ledger release"
            )
        return cast(
            AbstractAsyncContextManager[None],
            release_on_connection(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
                operation_id=operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                result=result,
            ),
        )

    def _reuse_control_connection(
        self,
        connectable: Any,
        control_connection: Any | None,
    ) -> Any:
        if control_connection is None:
            return connectable
        if connectable is control_connection:
            return control_connection
        control_connectable = getattr(self._lock, "connectable", None)
        if connectable is control_connectable:
            return control_connection
        if control_connectable is not None:
            source_engine, source_pool = _async_connectable_topology(connectable)
            control_engine, control_pool = _async_connectable_topology(control_connectable)
            if source_engine is not None and (
                source_engine is control_engine
                or (
                    source_pool is not None
                    and control_pool is not None
                    and source_pool is control_pool
                )
            ):
                raise ControllerCompatibilityError(
                    "async source/control connectables sharing one engine or pool "
                    "must use the identical connectable object"
                )
        return connectable

    @asynccontextmanager
    async def _control_connection_read(
        self,
        control_connection: Any | None,
    ) -> AsyncIterator[None]:
        """Leave a fused SQLAlchemy connection idle after one borrowed read."""

        in_transaction = getattr(control_connection, "in_transaction", None)
        rollback = getattr(control_connection, "rollback", None)
        if not callable(in_transaction) or not callable(rollback):
            # Protocol fakes and reads on a different source connectable have
            # no SQLAlchemy implicit transaction to reconcile here.
            yield
            return
        if bool(in_transaction()):
            raise ControllerCompatibilityError(
                "connection-bound control-plane reads require an idle connection"
            )
        try:
            yield
        finally:
            if bool(in_transaction()):
                with anyio.CancelScope(shield=True):
                    await _await_if_needed(rollback())

    def _validate_manifest_structure(self, manifest: DeploymentManifest) -> None:
        self._security_core._validate_manifest_structure(manifest)

    def _validate_live_source_requirements(self, manifest: DeploymentManifest) -> None:
        self._security_core._validate_live_source_requirements(manifest)

    def _validate_resnapshot_token(
        self,
        token: PostgresResnapshotToken | None,
        **kwargs: Any,
    ) -> _ValidatedResnapshotToken:
        return self._security_core._validate_resnapshot_token(token, **kwargs)

    async def _inspect_source_schema(
        self,
        manifest: DeploymentManifest,
        message: str,
        *,
        control_connection: Any | None,
    ) -> str:
        async def inspect_source() -> str:
            async with self._control_connection_read(control_connection):
                return await self._source_schema_inspector(
                    manifest,
                    control_connection,
                )

        try:
            return await run_async_call_with_deadline(
                inspect_source,
                timeout_s=self._database_timeout_s,
                operation="PostgreSQL source schema inspection",
            )
        except AsyncExecutionTimeoutError:
            raise
        except Exception:
            _raise_detached_controller_error(ControllerCompatibilityError(message))

    async def _validate_live_runtime_identity(
        self,
        manifest: DeploymentManifest,
        *,
        observation: bool = False,
    ) -> None:
        backend_call = self._backend_observation_call if observation else self._backend_call
        if not callable(getattr(self._backend, "runtime_identity", None)):
            raise ControllerCompatibilityError(
                "backend cannot report the runtime identity required by the manifest"
            )
        observed_identity = await backend_call("runtime_identity")
        if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
            raise ControllerCompatibilityError(
                "observed Feldera runtime identity does not match the immutable manifest"
            )

    async def _validate_live_runtime(
        self,
        manifest: DeploymentManifest,
        *,
        observation: bool = False,
    ) -> None:
        backend_call = self._backend_observation_call if observation else self._backend_call
        if not manifest.requires_native_postgres_cdc:
            await self._validate_live_runtime_identity(
                manifest,
                observation=observation,
            )
            return

        observed_identity: RuntimeIdentity
        if manifest.requires_native_postgres_cdc:
            if not callable(getattr(self._backend, "capabilities", None)):
                raise UnsupportedRuntimeCapabilityError(
                    "backend cannot verify required native PostgreSQL CDC support",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={
                        "capability": _NATIVE_CDC_PROBE_SCOPE,
                        "state": "unknown",
                        "reason": RuntimeQualificationReason.UNKNOWN_RUNTIME.value,
                    },
                )
            try:
                report = await backend_call("capabilities")
            except BackendAuthenticationError:
                _raise_detached_controller_error(
                    BackendAuthenticationError(
                        "Feldera runtime capability authentication failed",
                        operation="deploy",
                        pipeline_name=manifest.program.name,
                        error_code="PGVK_RUNTIME_AUTH_FAILED",
                        details={
                            "capability": _NATIVE_CDC_PROBE_SCOPE,
                            "state": NativePostgresCdcCapability.AUTH_FAILED.value,
                        },
                        retryable=False,
                    )
                )
            except BackendError as exc:
                retryable = exc.retryable
                del exc
                _raise_detached_controller_error(
                    UnsupportedRuntimeCapabilityError(
                        "Feldera native PostgreSQL CDC capability could not be verified",
                        operation="deploy",
                        pipeline_name=manifest.program.name,
                        error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                        details={
                            "capability": _NATIVE_CDC_PROBE_SCOPE,
                            "state": NativePostgresCdcCapability.UNKNOWN.value,
                            "reason": RuntimeQualificationReason.PROBE_FAILED.value,
                        },
                        retryable=retryable,
                    )
                )
            admission = evaluate_native_postgres_cdc_admission(
                report,
                expected_identity=manifest.runtime_identity,
            )
            if not admission.deployment_eligible:
                assert admission.reason is not None
                raise UnsupportedRuntimeCapabilityError(
                    "Feldera native PostgreSQL CDC runtime is not qualified for managed "
                    f"deployment: {report.reason}",
                    operation="deploy",
                    pipeline_name=manifest.program.name,
                    error_code="PGVK_RUNTIME_CAPABILITY_MISSING",
                    details={
                        "capability": _NATIVE_CDC_PROBE_SCOPE,
                        "state": report.native_postgres_cdc.value,
                        "reason": admission.reason.value,
                        "runtime": report.identity.model_dump(mode="json"),
                    },
                )
            observed_identity = report.identity

        if not runtime_identity_matches(manifest.runtime_identity, observed_identity):
            raise ControllerCompatibilityError(
                "observed Feldera runtime identity does not match the immutable manifest"
            )

    async def validate_manifest(self, manifest: DeploymentManifest) -> None:
        """Validate structural and live runtime requirements asynchronously."""

        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)

        await self._validate_live_runtime(manifest, observation=True)

    async def _revalidate_postgres_preflight(
        self,
        manifest: DeploymentManifest,
        *,
        control_connection: Any | None = None,
    ) -> None:
        bindings = _native_postgres_bindings(manifest.program)
        if not bindings:
            return
        resolver = self._postgres_preflight_connection_resolver
        if resolver is None:  # pragma: no cover - checked before acquisition
            raise ControllerCompatibilityError(
                "native PostgreSQL CDC requires a trusted preflight connection resolver"
            )

        for binding, expected in zip(
            bindings,
            manifest.postgres_preflight_evidence,
            strict=True,
        ):

            async def observe_preflight(
                binding: Any = binding,
            ) -> PostgresPreflightEvidence:
                connectable = self._reuse_control_connection(
                    await resolver(binding.config),
                    control_connection,
                )
                async with self._control_connection_read(
                    control_connection if connectable is control_connection else None
                ):
                    report = await validate_logical_replication_async(
                        connectable,
                        binding.config,
                        raise_on_error=True,
                        timeout_s=self._database_timeout_s,
                    )
                return PostgresPreflightEvidence.from_report(
                    source_name=binding.identity.source_name,
                    connector_name=binding.identity.connector_name,
                    config=binding.config,
                    report=report,
                )

            try:
                observed = await run_async_call_with_deadline(
                    observe_preflight,
                    timeout_s=self._database_timeout_s,
                    operation="PostgreSQL preflight resolution and validation",
                )
            except AsyncExecutionTimeoutError:
                raise
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "strict PostgreSQL preflight revalidation failed (details redacted)"
                    )
                )
            if observed.strict_fingerprint != expected.strict_fingerprint:
                raise ControllerCompatibilityError(
                    "revalidated PostgreSQL preflight identity does not match "
                    "the immutable manifest"
                )

    async def status(self, pipeline_name: str) -> PipelineStatus:
        """Return bounded backend status without consuming mutation capacity."""

        return cast(
            PipelineStatus,
            await self._backend_observation_call("status", pipeline_name),
        )

    @asynccontextmanager
    async def _admit_applied_manifest(
        self,
        manifest: DeploymentManifest,
        *,
        revalidate_live_sources: bool,
        require_usable_backend: bool,
        pre_ledger: Callable[[], None] | None = None,
        mark_acquired: Callable[[], None] | None = None,
    ) -> AsyncIterator[_AsyncManifestBackendFence]:
        self._validate_manifest_structure(manifest)
        if revalidate_live_sources:
            self._validate_live_source_requirements(manifest)
        async with self._exclusive_lock(manifest.program.name) as connection:
            if mark_acquired is not None:
                mark_acquired()
            if revalidate_live_sources:
                await self._validate_live_runtime(manifest)
                observed = await self._inspect_source_schema(
                    manifest,
                    "source schema could not be re-observed before lifecycle operation",
                    control_connection=connection,
                )
                if observed != manifest.program.source_schema_fingerprint:
                    raise ControllerCompatibilityError(
                        "observed source schema does not match the immutable manifest"
                    )
                await self._revalidate_postgres_preflight(
                    manifest,
                    control_connection=connection,
                )
            if pre_ledger is not None:
                pre_ledger()
            async with self._ledger_admit(
                connection,
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            ) as admission:
                if admission.apply_required:
                    raise ControllerDriftError(
                        "lifecycle operation requires the exact manifest to be applied first"
                    )
                expected_identity = admission.current_backend_identity
                if expected_identity is None:
                    raise ControllerDriftError(
                        "deployment ledger has no trusted backend id/version"
                    )
                status = await self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=expected_identity,
                    require_usable=require_usable_backend,
                )
                yield _AsyncManifestBackendFence(
                    status=status,
                    backend_identity=expected_identity,
                    control_connection=connection,
                )
                await self._verify_backend_identity(
                    manifest,
                    expected_backend_identity=expected_identity,
                    require_usable=require_usable_backend,
                )

    async def status_for_manifest(self, manifest: DeploymentManifest) -> PipelineStatus:
        """Return authenticated status without locking across SDK I/O."""

        self._validate_manifest_structure(manifest)
        identity = await self._verify_read_ledger(manifest)
        status = await self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=False,
            observation=True,
        )
        if await self._verify_read_ledger(manifest) != identity:
            raise ControllerDriftError(
                "deployment ledger changed during backend observation (details redacted)"
            )
        return status

    async def _verify_read_ledger(
        self,
        manifest: DeploymentManifest,
    ) -> BackendPipelineIdentity:
        """Verify one exact durable identity under a short shared lease."""

        identity = await self._call_read_ledger(
            "verify",
            manifest.program.name,
            manifest.generation,
            manifest.manifest_hash,
            postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
        )
        if not isinstance(identity, BackendPipelineIdentity):
            raise ControllerDriftError("deployment ledger has no trusted backend id/version")
        return identity

    async def _call_read_ledger(
        self,
        method_name: str,
        pipeline_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run one bounded ledger read under a short native-async shared lease."""

        shared_lock = getattr(self._lock, "acquire_shared", None)
        ledger_method = getattr(self._ledger, method_name, None)
        if (
            not callable(shared_lock)
            or not _is_native_async_context_factory(shared_lock)
            or not callable(ledger_method)
            or not _is_native_async_callable(ledger_method)
        ):
            raise ControllerCompatibilityError(
                "prepared reads require native-async shared controller locks "
                "and read-only ledger verification"
            )

        shared_connection_lock = getattr(
            self._lock,
            "acquire_shared_connection",
            None,
        )
        bound_ledger_method = getattr(
            self._ledger,
            f"{method_name}_on_connection",
            None,
        )
        lock_connectable = getattr(self._lock, "connectable", None)
        ledger_connectable = getattr(self._ledger, "connectable", None)
        same_connectable = lock_connectable is not None and lock_connectable is ledger_connectable
        if same_connectable and (
            not callable(shared_connection_lock)
            or not _is_native_async_context_factory(shared_connection_lock)
            or not callable(bound_ledger_method)
            or not _is_native_async_callable(bound_ledger_method)
        ):
            raise ControllerCompatibilityError(
                "same-connectable prepared reads require native-async "
                "connection-bound locking and ledger verification"
            )

        async def read_once() -> Any:
            if same_connectable:
                assert callable(shared_connection_lock)
                assert callable(bound_ledger_method)
                async with _cleanup_after_acquire(
                    shared_connection_lock(pipeline_name)
                ) as connection:
                    return await bound_ledger_method(
                        connection,
                        pipeline_name,
                        *args,
                        **kwargs,
                    )

            async with _cleanup_after_acquire(shared_lock(pipeline_name)):
                return await ledger_method(pipeline_name, *args, **kwargs)

        return await run_async_call_with_deadline(
            read_once,
            timeout_s=self._database_timeout_s,
            operation="PostgreSQL deployment ledger read fence",
        )

    async def inspect_transition(
        self,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Return read-only recovery authority for one active durable operation."""

        if (
            not isinstance(pipeline_name, str)
            or not pipeline_name.strip()
            or len(pipeline_name) > 255
            or any(ord(character) < 32 for character in pipeline_name)
        ):
            raise ControllerCompatibilityError(
                "pipeline_name must be 1..255 characters without control characters"
            )
        transition = await self._call_read_ledger(
            "inspect_transition",
            pipeline_name,
        )
        if transition is None:
            return None
        if not isinstance(transition, DeploymentTransition) or not transition.active:
            raise ControllerDriftError("deployment ledger returned invalid recovery authority")
        return transition

    async def execute_for_manifest(
        self,
        manifest: DeploymentManifest,
        operation: Callable[[], T],
    ) -> T:
        """Execute one synchronous read callback inside exact pre/post fences."""

        if inspect.iscoroutinefunction(operation):
            raise TypeError("execute_for_manifest requires a synchronous callback")

        self._validate_manifest_structure(manifest)
        identity = await self._verify_read_ledger(manifest)
        status = await self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=True,
            observation=True,
        )
        if status.state not in {PipelineState.RUNNING, PipelineState.PAUSED}:
            raise InvalidPipelineStateError(
                "pipeline must be running or paused to execute a prepared read",
                operation="query",
                pipeline_name=manifest.program.name,
                details={"state": status.state.value},
            )
        result = await self._observation_runner.run_observation(
            operation,
            timeout_s=self._backend_observation_timeout_s,
            operation="prepared read callback",
        )
        post_status = await self._verify_backend_identity(
            manifest,
            expected_backend_identity=identity,
            require_usable=True,
            observation=True,
        )
        if post_status.state not in {
            PipelineState.RUNNING,
            PipelineState.PAUSED,
        }:
            raise ControllerDriftError(
                "backend serving state changed during a prepared read (details redacted)"
            )
        if await self._verify_read_ledger(manifest) != identity:
            raise ControllerDriftError(
                "deployment ledger changed during a prepared read (details redacted)"
            )
        return result

    async def _postgres_state_groups_for_configs(
        self,
        configs: tuple[PostgresCDCConfig, ...],
        *,
        control_connection: Any | None = None,
    ) -> tuple[tuple[Any, tuple[PostgresCDCConfig, ...]], ...]:
        if not configs:
            return ()
        resolver = self._postgres_preflight_connection_resolver
        if resolver is None:
            raise ControllerCompatibilityError(
                "native PostgreSQL CDC requires a trusted connection resolver"
            )
        grouped: dict[tuple[str, str, str], list[PostgresCDCConfig]] = {}
        for config in configs:
            key = (
                config.endpoint_fingerprint,
                config.expected_database,
                config.expected_user,
            )
            grouped.setdefault(key, []).append(config)
        resolved: list[tuple[Any, tuple[PostgresCDCConfig, ...]]] = []
        try:
            for key in sorted(grouped):
                group = tuple(grouped[key])
                connectable = await run_async_call_with_deadline(
                    partial(resolver, group[0]),
                    timeout_s=self._database_timeout_s,
                    operation="PostgreSQL connector-state connection resolution",
                )
                resolved.append(
                    (
                        self._reuse_control_connection(
                            connectable,
                            control_connection,
                        ),
                        group,
                    )
                )
        except AsyncExecutionTimeoutError:
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerCompatibilityError(
                    "PostgreSQL connector-state connection resolution failed (details redacted)"
                )
            )
        return tuple(resolved)

    async def _verify_postgres_configs_reset(
        self,
        configs: tuple[PostgresCDCConfig, ...],
        *,
        control_connection: Any | None = None,
    ) -> tuple[int, ...]:
        pipeline_ids: list[int] = []
        try:
            groups = await self._postgres_state_groups_for_configs(
                configs,
                control_connection=control_connection,
            )
            for connectable, grouped_configs in groups:
                async with self._control_connection_read(
                    control_connection if connectable is control_connection else None
                ):
                    is_reset = await postgres_cdc_state_is_reset_async(
                        connectable,
                        grouped_configs,
                        timeout_s=self._database_timeout_s,
                    )
                if not is_reset:
                    raise RuntimeError("connector state remains")
                pipeline_ids.extend(postgres_cdc_pipeline_id(config) for config in grouped_configs)
        except (AsyncExecutionTimeoutError, ControllerCompatibilityError):
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerCompatibilityError(
                    "a verified full PostgreSQL CDC resnapshot is required"
                )
            )
        return tuple(sorted(set(pipeline_ids)))

    async def _verify_postgres_state_reset(
        self,
        manifest: DeploymentManifest,
        *,
        control_connection: Any | None = None,
    ) -> tuple[int, ...]:
        return await self._verify_postgres_configs_reset(
            tuple(binding.config for binding in _native_postgres_bindings(manifest.program)),
            control_connection=control_connection,
        )

    async def reset_for_resnapshot(
        self,
        prior_manifest: DeploymentManifest,
        *,
        target_manifest: DeploymentManifest,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> PostgresResnapshotToken:
        """Reset one exact stopped native-CDC transition asynchronously."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "connector reset requires destructive_acknowledged=True"
            )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "resnapshot first-dispatch UUID cannot also be recovery authority"
            )
        if prior_manifest.program.name != target_manifest.program.name:
            raise ControllerCompatibilityError(
                "resnapshot transition manifests must name the same pipeline"
            )
        if target_manifest.generation not in {
            prior_manifest.generation,
            prior_manifest.generation + 1,
        }:
            raise ControllerCompatibilityError(
                "resnapshot target must be the current or immediately next generation"
            )
        if (
            target_manifest.generation == prior_manifest.generation
            and target_manifest.manifest_hash != prior_manifest.manifest_hash
        ):
            raise ControllerCompatibilityError(
                "same-generation resnapshot requires the identical immutable manifest"
            )
        if not (
            prior_manifest.requires_native_postgres_cdc
            or target_manifest.requires_native_postgres_cdc
        ):
            raise ControllerCompatibilityError(
                "PostgreSQL resnapshot reset requires a native PostgreSQL CDC transition"
            )
        self._validate_manifest_structure(target_manifest)
        self._validate_live_source_requirements(target_manifest)
        self._validate_manifest_structure(prior_manifest)
        self._validate_live_source_requirements(prior_manifest)
        if not all(
            callable(method) and _is_native_async_callable(method)
            for method in (
                getattr(self._ledger, "begin_transition", None),
                getattr(self._ledger, "advance_transition", None),
                getattr(self._ledger, "poison_transition", None),
            )
        ):
            raise ControllerCompatibilityError(
                "connector reset requires durable transition ledger support"
            )

        async def locked_reset(connection: Any | None) -> PostgresResnapshotToken:
            expected_prior_ids = _manifest_postgres_pipeline_ids(prior_manifest)
            expected_target_ids = _manifest_postgres_pipeline_ids(target_manifest)
            if operation_id is not None:
                receipt = await self._ledger_inspect_completion(connection, operation_id)
                if receipt is not None:
                    if (
                        not receipt.matches_intent(
                            pipeline_name=prior_manifest.program.name,
                            operation_kind=DeploymentOperationKind.RESNAPSHOT,
                            source_generation=prior_manifest.generation,
                            source_manifest_hash=prior_manifest.manifest_hash,
                            source_postgres_pipeline_ids=expected_prior_ids,
                            target_generation=target_manifest.generation,
                            target_manifest_hash=target_manifest.manifest_hash,
                            target_postgres_pipeline_ids=expected_target_ids,
                        )
                        or receipt.deployment_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "resnapshot operation UUID was reused with a conflicting intent"
                        )
                    return PostgresResnapshotToken(
                        operation_id=operation_id,
                        owner_epoch=receipt.terminal_owner_epoch,
                        state_epoch=receipt.terminal_state_epoch,
                        pipeline_name=prior_manifest.program.name,
                        prior_generation=prior_manifest.generation,
                        prior_manifest_hash=prior_manifest.manifest_hash,
                        prior_pipeline_ids=expected_prior_ids,
                        prior_program_identity=prior_manifest.program_identity,
                        prior_program=prior_manifest.program,
                        target_generation=target_manifest.generation,
                        target_manifest_hash=target_manifest.manifest_hash,
                        target_pipeline_ids=expected_target_ids,
                        target_program_identity=target_manifest.program_identity,
                        _authentication_key=self._security_core._deployment_identity_key,
                        _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
                    )
                method_name = (
                    "inspect_transition"
                    if connection is None
                    else "inspect_transition_on_connection"
                )
                inspect_transition = getattr(self._ledger, method_name, None)
                if not callable(inspect_transition) or not _is_native_async_callable(
                    inspect_transition
                ):
                    raise ControllerCompatibilityError(
                        "resnapshot retry requires native-async transition inspection"
                    )
                args = (
                    (prior_manifest.program.name,)
                    if connection is None
                    else (connection, prior_manifest.program.name)
                )
                existing = await inspect_transition(*args)
                if existing is not None and existing.operation_id == operation_id:
                    if (
                        not isinstance(existing, DeploymentTransition)
                        or existing.operation_kind is not DeploymentOperationKind.RESNAPSHOT
                        or existing.phase is not DeploymentPhase.APPLYING
                        or existing.checkpoint is not DeploymentCheckpoint.RESET_VERIFIED
                        or existing.owner_epoch is None
                        or existing.state_epoch is None
                        or existing.source_backend_identity is None
                        or existing.source_generation != prior_manifest.generation
                        or existing.source_manifest_hash != prior_manifest.manifest_hash
                        or existing.source_postgres_pipeline_ids != expected_prior_ids
                        or existing.target_generation != target_manifest.generation
                        or existing.target_manifest_hash != target_manifest.manifest_hash
                        or existing.target_postgres_pipeline_ids != expected_target_ids
                    ):
                        raise DeploymentGenerationConflictError(
                            "resnapshot operation UUID was reused with a conflicting intent"
                        )
                    return PostgresResnapshotToken(
                        operation_id=operation_id,
                        owner_epoch=existing.owner_epoch,
                        state_epoch=existing.state_epoch,
                        pipeline_name=prior_manifest.program.name,
                        prior_generation=prior_manifest.generation,
                        prior_manifest_hash=prior_manifest.manifest_hash,
                        prior_pipeline_ids=expected_prior_ids,
                        prior_program_identity=prior_manifest.program_identity,
                        prior_program=prior_manifest.program,
                        target_generation=target_manifest.generation,
                        target_manifest_hash=target_manifest.manifest_hash,
                        target_pipeline_ids=expected_target_ids,
                        target_program_identity=target_manifest.program_identity,
                        _authentication_key=self._security_core._deployment_identity_key,
                        _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
                    )
            await self._validate_live_runtime(target_manifest)
            prior_ids = _manifest_postgres_pipeline_ids(prior_manifest)
            observed_prior = await self._inspect_source_schema(
                prior_manifest,
                "prior source schema could not be re-observed before connector reset",
                control_connection=connection,
            )
            if observed_prior != prior_manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "prior source schema does not match the immutable manifest"
                )
            observed_target = await self._inspect_source_schema(
                target_manifest,
                "target source schema could not be re-observed before connector reset",
                control_connection=connection,
            )
            if observed_target != target_manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "target source schema does not match the immutable manifest"
                )
            await self._revalidate_postgres_preflight(
                prior_manifest,
                control_connection=connection,
            )
            await self._revalidate_postgres_preflight(
                target_manifest,
                control_connection=connection,
            )

            transition = await self._ledger_begin_transition(
                connection,
                prior_manifest.program.name,
                DeploymentPhase.RESETTING,
                target_manifest.generation,
                target_manifest.manifest_hash,
                source_generation=prior_manifest.generation,
                source_manifest_hash=prior_manifest.manifest_hash,
                source_postgres_pipeline_ids=prior_ids,
                target_postgres_pipeline_ids=_manifest_postgres_pipeline_ids(target_manifest),
                operation_kind=DeploymentOperationKind.RESNAPSHOT,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            if (
                transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
                or transition.source_backend_identity is None
            ):
                raise ControllerDriftError(
                    "connector reset did not acquire exact durable transition authority"
                )
            durable_identity = transition.source_backend_identity
            status, deployed_hash, observed_identity = await self._observe_backend_deployment(
                prior_manifest.program.name,
                expected_deployments={
                    prior_manifest.program_identity: prior_manifest.program,
                    target_manifest.program_identity: target_manifest.program,
                },
            )
            if status is None:
                await self._ledger_poison_transition(
                    connection,
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError("connector reset observed a missing backend deployment")
            allowed_hashes = {
                prior_manifest.program_identity,
                target_manifest.program_identity,
            }
            if status.state is not PipelineState.STOPPED or deployed_hash not in allowed_hashes:
                await self._ledger_poison_transition(
                    connection,
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerCompatibilityError(
                    "connector reset requires a stopped prior or pending target deployment"
                )
            if (
                deployed_hash == prior_manifest.program_identity
                and observed_identity != durable_identity
            ):
                await self._ledger_poison_transition(
                    connection,
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError("connector reset observed backend id/version drift")
            if deployed_hash == target_manifest.program_identity and (
                observed_identity is None
                or observed_identity.pipeline_id != durable_identity.pipeline_id
            ):
                await self._ledger_poison_transition(
                    connection,
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError(
                    "connector reset observed a different pending target object"
                )

            transition_configs = self._security_core._transition_reset_configs(
                prior_manifest,
                target_manifest,
            )
            reset_ids: list[int] = []
            try:
                groups = await self._postgres_state_groups_for_configs(
                    transition_configs,
                    control_connection=connection,
                )
                for connectable, configs in groups:
                    async with self._control_connection_read(
                        connection if connectable is connection else None
                    ):
                        is_reset = await postgres_cdc_state_is_reset_async(
                            connectable,
                            configs,
                            timeout_s=self._database_timeout_s,
                        )
                    if is_reset:
                        reset_ids.extend(postgres_cdc_pipeline_id(config) for config in configs)
                    else:
                        async with self._control_connection_read(
                            connection if connectable is connection else None
                        ):
                            reset_result = await reset_postgres_cdc_state_async(
                                connectable,
                                configs,
                                destructive_acknowledged=True,
                                timeout_s=self._database_timeout_s,
                            )
                        reset_ids.extend(reset_result)
            except (AsyncExecutionTimeoutError, ControllerCompatibilityError):
                raise
            except Exception:
                _raise_detached_controller_error(
                    ControllerCompatibilityError(
                        "PostgreSQL CDC state reset failed (details redacted)"
                    )
                )
            observed_prior_ids = await self._verify_postgres_configs_reset(
                transition_configs,
                control_connection=connection,
            )
            if observed_prior_ids != tuple(sorted(set(reset_ids))):
                await self._ledger_poison_transition(
                    connection,
                    prior_manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerCompatibilityError(
                    "PostgreSQL CDC state reset identity verification failed"
                )
            target_ids = await self._verify_postgres_state_reset(
                target_manifest,
                control_connection=connection,
            )
            transition = await self._ledger_advance_transition(
                connection,
                prior_manifest.program.name,
                transition.operation_id,
                DeploymentCheckpoint.RESET_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
            if (
                transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
            ):
                raise ControllerDriftError("reset checkpoint lost durable transition authority")
            return PostgresResnapshotToken(
                operation_id=transition.operation_id,
                owner_epoch=transition.owner_epoch,
                state_epoch=transition.state_epoch,
                pipeline_name=prior_manifest.program.name,
                prior_generation=prior_manifest.generation,
                prior_manifest_hash=prior_manifest.manifest_hash,
                prior_pipeline_ids=observed_prior_ids,
                prior_program_identity=prior_manifest.program_identity,
                prior_program=prior_manifest.program,
                target_generation=target_manifest.generation,
                target_manifest_hash=target_manifest.manifest_hash,
                target_pipeline_ids=target_ids,
                target_program_identity=target_manifest.program_identity,
                _authentication_key=self._security_core._deployment_identity_key,
                _authority=_RESNAPSHOT_TOKEN_AUTHORITY,
            )

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> PostgresResnapshotToken:
            async with self._exclusive_lock(prior_manifest.program.name) as connection:
                mark_acquired()
                return await locked_reset(connection)

        return await _run_dispatched(dispatched)

    async def start(
        self,
        manifest: DeploymentManifest,
        *,
        resnapshot_acknowledged: Literal[True],
        resnapshot_token: PostgresResnapshotToken | None = None,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Start an exact deployment after explicit snapshot-loss acknowledgement."""

        if resnapshot_acknowledged is not True:
            raise ControllerCompatibilityError("start requires resnapshot_acknowledged=True")
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        pipeline_ids = _manifest_postgres_pipeline_ids(manifest)

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> LifecycleResult:
            async with self._exclusive_lock(manifest.program.name) as connection:
                mark_acquired()
                await self._validate_live_runtime(manifest)
                observed_schema = await self._inspect_source_schema(
                    manifest,
                    "source schema could not be re-observed before lifecycle operation",
                    control_connection=connection,
                )
                if observed_schema != manifest.program.source_schema_fingerprint:
                    raise ControllerCompatibilityError(
                        "observed source schema does not match the immutable manifest"
                    )
                await self._revalidate_postgres_preflight(
                    manifest,
                    control_connection=connection,
                )
                validated_token: _ValidatedResnapshotToken | None = None
                if manifest.requires_native_postgres_cdc and manifest.generation > 1:
                    validated_token = self._validate_resnapshot_token(
                        resnapshot_token,
                        pipeline_name=manifest.program.name,
                        target_generation=manifest.generation,
                        target_manifest_hash=manifest.manifest_hash,
                        target_program_identity=manifest.program_identity,
                    )

                target_state = PipelineState.PAUSED if paused else PipelineState.RUNNING
                action = LifecycleAction.START_PAUSED if paused else LifecycleAction.START
                expected_identity: BackendPipelineIdentity
                async with self._ledger_admit(
                    connection,
                    manifest.program.name,
                    manifest.generation,
                    manifest.manifest_hash,
                    postgres_pipeline_ids=pipeline_ids,
                ) as precheck:
                    if precheck.apply_required:
                        raise ControllerDriftError(
                            "lifecycle operation requires the exact manifest to be applied first"
                        )
                    if precheck.current_backend_identity is None:
                        raise ControllerDriftError(
                            "deployment ledger has no trusted backend id/version"
                        )
                    expected_identity = precheck.current_backend_identity
                    pre_status = await self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=expected_identity,
                        require_usable=True,
                    )
                    if pre_status.state is target_state:
                        return LifecycleResult(
                            pipeline_name=manifest.program.name,
                            action=action,
                            state=target_state,
                            previous_state=target_state,
                            changed=False,
                            observed_at=pre_status.observed_at,
                        )

                # The precheck ledger transaction is now closed. Native state
                # reads can reuse the pool-size-one lock session safely.
                if manifest.requires_native_postgres_cdc:
                    observed_ids = await self._verify_postgres_state_reset(
                        manifest,
                        control_connection=connection,
                    )
                    if (
                        validated_token is not None
                        and validated_token._target_pipeline_ids != observed_ids
                    ):
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match connector state identity"
                        )

                async with self._ledger_admit(
                    connection,
                    manifest.program.name,
                    manifest.generation,
                    manifest.manifest_hash,
                    postgres_pipeline_ids=pipeline_ids,
                ) as admission:
                    if admission.apply_required:
                        raise ControllerDriftError(
                            "lifecycle operation requires the exact manifest to be applied first"
                        )
                    if admission.current_backend_identity != expected_identity:
                        raise ControllerDriftError(
                            "deployment ledger/backend drift detected (details redacted)"
                        )
                    current_status = await self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=expected_identity,
                        require_usable=True,
                    )
                    if current_status.state is target_state:
                        return LifecycleResult(
                            pipeline_name=manifest.program.name,
                            action=action,
                            state=target_state,
                            previous_state=target_state,
                            changed=False,
                            observed_at=current_status.observed_at,
                        )
                    result = cast(
                        LifecycleResult,
                        await self._backend_call(
                            "start",
                            manifest.program.name,
                            paused=paused,
                            wait=wait,
                            timeout_s=timeout_s,
                        ),
                    )
                    post_status = await self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=expected_identity,
                        require_usable=True,
                    )
                    if post_status.state is not target_state:
                        raise ControllerDriftError(
                            "backend start state verification failed (details redacted)"
                        )
                    return result

        return await _run_dispatched(dispatched)

    async def pause(
        self,
        manifest: DeploymentManifest,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Pause an exact deployment under its ownership and post-read fences."""

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> LifecycleResult:
            async with self._admit_applied_manifest(
                manifest,
                revalidate_live_sources=False,
                require_usable_backend=False,
                mark_acquired=mark_acquired,
            ):
                return cast(
                    LifecycleResult,
                    await self._backend_call(
                        "pause",
                        manifest.program.name,
                        wait=wait,
                        timeout_s=timeout_s,
                    ),
                )

        return await _run_dispatched(dispatched)

    async def resume(
        self,
        manifest: DeploymentManifest,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Resume an exact deployment under live-source and ownership fences."""

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> LifecycleResult:
            async with self._admit_applied_manifest(
                manifest,
                revalidate_live_sources=True,
                require_usable_backend=True,
                mark_acquired=mark_acquired,
            ):
                return cast(
                    LifecycleResult,
                    await self._backend_call(
                        "resume",
                        manifest.program.name,
                        wait=wait,
                        timeout_s=timeout_s,
                    ),
                )

        return await _run_dispatched(dispatched)

    async def shutdown(
        self,
        manifest: DeploymentManifest,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Stop an exact deployment under its ownership and post-read fences."""

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> LifecycleResult:
            async with self._admit_applied_manifest(
                manifest,
                revalidate_live_sources=False,
                require_usable_backend=False,
                mark_acquired=mark_acquired,
            ):
                return cast(
                    LifecycleResult,
                    await self._backend_call(
                        "shutdown",
                        manifest.program.name,
                        force=force,
                        wait=wait,
                        timeout_s=timeout_s,
                    ),
                )

        return await _run_dispatched(dispatched)

    async def decommission(
        self,
        manifest: DeploymentManifest,
        *,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeletionResult:
        """Delete an exact stopped backend and release native-CDC ownership."""

        if destructive_acknowledged is not True:
            raise ControllerCompatibilityError(
                "decommission requires destructive_acknowledged=True"
            )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "decommission first-dispatch UUID cannot also be recovery authority"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)
        if not callable(getattr(self._ledger, "release", None)):
            raise ControllerCompatibilityError(
                "decommission requires an exact atomic ledger release"
            )
        if not callable(getattr(self._ledger, "is_decommissioned", None)):
            raise ControllerCompatibilityError(
                "decommission requires exact tombstone recovery support"
            )
        pipeline_ids = _manifest_postgres_pipeline_ids(manifest)

        async def locked_decommission(connection: Any | None) -> DeletionResult:
            if operation_id is not None:
                receipt = await self._ledger_inspect_completion(connection, operation_id)
                if receipt is not None:
                    if (
                        not receipt.matches_intent(
                            pipeline_name=manifest.program.name,
                            operation_kind=DeploymentOperationKind.DECOMMISSION,
                            source_generation=manifest.generation,
                            source_manifest_hash=manifest.manifest_hash,
                            source_postgres_pipeline_ids=pipeline_ids,
                            target_generation=manifest.generation,
                            target_manifest_hash=manifest.manifest_hash,
                            target_postgres_pipeline_ids=(),
                        )
                        or receipt.deletion_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "deployment operation UUID was reused with a conflicting intent"
                        )
                    return receipt.deletion_result
            if await self._ledger_is_decommissioned(
                connection,
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
                allow_in_progress=True,
            ):
                if operation_id is not None:
                    raise StaleDeploymentGenerationError(
                        "decommission caller UUID has no immutable completion receipt"
                    )
                status, deployed_hash, _ = await self._observe_backend_deployment(
                    manifest.program.name,
                    expected_deployments={manifest.program_identity: manifest.program},
                )
                if status is not None or deployed_hash is not None:
                    raise ControllerDriftError(
                        "decommissioned ledger tombstone has a backend deployment "
                        "(details redacted)"
                    )
                return DeletionResult(
                    pipeline_name=manifest.program.name,
                    operation_id=operation_id,
                    existed=False,
                    storage_cleared=False,
                )

            await self._validate_live_runtime_identity(manifest)
            observed = await self._inspect_source_schema(
                manifest,
                "source schema could not be re-observed before decommission",
                control_connection=connection,
            )
            if observed != manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "observed source schema does not match the immutable manifest"
                )
            await self._revalidate_postgres_preflight(
                manifest,
                control_connection=connection,
            )
            transition = await self._ledger_begin_transition(
                connection,
                manifest.program.name,
                DeploymentPhase.DECOMMISSIONING,
                manifest.generation,
                manifest.manifest_hash,
                source_generation=manifest.generation,
                source_manifest_hash=manifest.manifest_hash,
                source_postgres_pipeline_ids=pipeline_ids,
                operation_kind=DeploymentOperationKind.DECOMMISSION,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            if (
                transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
                or transition.source_backend_identity is None
            ):
                raise ControllerDriftError(
                    "decommission did not acquire exact durable transition authority"
                )
            durable_identity = transition.source_backend_identity
            status, deployed_hash, observed_identity = await self._observe_backend_deployment(
                manifest.program.name,
                expected_deployments={manifest.program_identity: manifest.program},
            )
            if status is not None and (
                status.state is not PipelineState.STOPPED
                or deployed_hash != manifest.program_identity
                or observed_identity != durable_identity
            ):
                await self._ledger_poison_transition(
                    connection,
                    manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise ControllerDriftError(
                    "decommission requires the exact stopped backend deployment (details redacted)"
                )

            if manifest.requires_native_postgres_cdc:
                configs = tuple(
                    binding.config for binding in _native_postgres_bindings(manifest.program)
                )
                reset_ids: list[int] = []
                try:
                    groups = await self._postgres_state_groups_for_configs(
                        configs,
                        control_connection=connection,
                    )
                    for connectable, grouped_configs in groups:
                        async with self._control_connection_read(
                            connection if connectable is connection else None
                        ):
                            is_reset = await postgres_cdc_state_is_reset_async(
                                connectable,
                                grouped_configs,
                                timeout_s=self._database_timeout_s,
                            )
                        if is_reset:
                            reset_ids.extend(
                                postgres_cdc_pipeline_id(config) for config in grouped_configs
                            )
                        else:
                            async with self._control_connection_read(
                                connection if connectable is connection else None
                            ):
                                reset_result = await reset_postgres_cdc_state_async(
                                    connectable,
                                    grouped_configs,
                                    destructive_acknowledged=True,
                                    timeout_s=self._database_timeout_s,
                                )
                            reset_ids.extend(reset_result)
                except AsyncExecutionTimeoutError:
                    await self._ledger_poison_transition(
                        connection,
                        manifest.program.name,
                        transition.operation_id,
                        expected_owner_epoch=transition.owner_epoch,
                        expected_state_epoch=transition.state_epoch,
                    )
                    raise
                except Exception:
                    await self._ledger_poison_transition(
                        connection,
                        manifest.program.name,
                        transition.operation_id,
                        expected_owner_epoch=transition.owner_epoch,
                        expected_state_epoch=transition.state_epoch,
                    )
                    _raise_detached_controller_error(
                        ControllerCompatibilityError(
                            "decommission could not reset PostgreSQL CDC state (details redacted)"
                        )
                    )
                observed_ids = await self._verify_postgres_configs_reset(
                    configs,
                    control_connection=connection,
                )
                if observed_ids != tuple(sorted(reset_ids)):
                    await self._ledger_poison_transition(
                        connection,
                        manifest.program.name,
                        transition.operation_id,
                        expected_owner_epoch=transition.owner_epoch,
                        expected_state_epoch=transition.state_epoch,
                    )
                    raise ControllerCompatibilityError(
                        "decommission connector-state identity verification failed"
                    )

            transition = await self._ledger_advance_transition(
                connection,
                manifest.program.name,
                transition.operation_id,
                DeploymentCheckpoint.RESET_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
            if (
                transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
            ):
                raise ControllerDriftError(
                    "decommission reset checkpoint lost transition authority"
                )
            try:
                result = (
                    DeletionResult(
                        pipeline_name=manifest.program.name,
                        operation_id=transition.operation_id,
                        existed=False,
                        storage_cleared=False,
                    )
                    if status is None
                    else await self._backend_call(
                        "delete_exact",
                        manifest.program.name,
                        expected_backend_identity=durable_identity,
                        clear_storage=True,
                    )
                )
                if not isinstance(result, DeletionResult):
                    raise ControllerDriftError("backend delete returned an unsupported result")
                result = result.model_copy(update={"operation_id": transition.operation_id})
                (
                    remaining_status,
                    remaining_hash,
                    remaining_identity,
                ) = await self._observe_backend_deployment(
                    manifest.program.name,
                    expected_deployments={manifest.program_identity: manifest.program},
                )
                if (
                    remaining_status is not None
                    or remaining_hash is not None
                    or remaining_identity is not None
                ):
                    raise ControllerDriftError("decommission backend deletion postcondition failed")
            except BaseException:
                await self._ledger_poison_transition(
                    connection,
                    manifest.program.name,
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
                raise
            transition = await self._ledger_advance_transition(
                connection,
                manifest.program.name,
                transition.operation_id,
                DeploymentCheckpoint.BACKEND_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
            if (
                transition.operation_id is None
                or transition.owner_epoch is None
                or transition.state_epoch is None
            ):
                raise ControllerDriftError(
                    "decommission backend checkpoint lost transition authority"
                )
            async with self._ledger_release(
                connection,
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=pipeline_ids,
                operation_id=transition.operation_id,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
                result=result,
            ):
                pass
            return result

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> DeletionResult:
            async with self._exclusive_lock(manifest.program.name) as connection:
                mark_acquired()
                return await locked_decommission(connection)

        return await _run_dispatched(dispatched)

    async def _verify_backend_identity(
        self,
        manifest: DeploymentManifest,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        require_usable: bool,
        observation: bool = False,
    ) -> PipelineStatus:
        backend_call = self._backend_observation_call if observation else self._backend_call
        try:
            status = await backend_call("status", manifest.program.name)
            if not callable(getattr(self._backend, "deployed_program_observation", None)):
                raise RuntimeError("backend atomic content observation is unavailable")
            observed_identity = await backend_call(
                "deployed_program_observation",
                manifest.program.name,
                manifest.program,
                deployment_identity=manifest.program_identity,
            )
        except AsyncExecutionTimeoutError:
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError("deployment ledger/backend drift detected (details redacted)")
            )

        usable_states = {
            PipelineState.STOPPED,
            PipelineState.STANDBY,
            PipelineState.INITIALIZING,
            PipelineState.BOOTSTRAPPING,
            PipelineState.CONCURRENT_BOOTSTRAPPING,
            PipelineState.SYNCHRONIZING,
            PipelineState.REPLAYING,
            PipelineState.PAUSED,
            PipelineState.RUNNING,
            PipelineState.SUSPENDED,
        }
        usable_program_states = {
            None,
            ProgramState.SQL_COMPILED,
            ProgramState.SUCCESS,
        }
        if observed_identity != expected_backend_identity:
            raise ControllerDriftError(
                "deployment ledger/backend drift detected (details redacted)"
            )
        if require_usable and (
            status.state not in usable_states
            or status.program_state not in usable_program_states
            or status.error is not None
        ):
            raise ControllerDriftError(
                "deployment ledger/backend drift detected (details redacted)"
            )
        return cast(PipelineStatus, status)

    async def _verify_idempotent_backend(
        self,
        manifest: DeploymentManifest,
        expected_backend_identity: BackendPipelineIdentity,
    ) -> PipelineStatus:
        return await self._verify_backend_identity(
            manifest,
            expected_backend_identity=expected_backend_identity,
            require_usable=True,
        )

    async def _observe_backend_deployment(
        self,
        pipeline_name: str,
        *,
        expected_deployments: dict[str, CompiledProgram],
    ) -> tuple[
        PipelineStatus | None,
        str | None,
        BackendPipelineIdentity | None,
    ]:
        try:
            status = await self._backend_call("status", pipeline_name)
        except PipelineNotFoundError:
            return None, None, None
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError("backend deployment observation failed (details redacted)")
            )
        try:
            if not callable(getattr(self._backend, "deployed_program_identity", None)):
                raise RuntimeError("backend hash observation is unavailable")
            deployed_hash = await self._backend_call(
                "deployed_program_identity",
                pipeline_name,
            )
            expected_program = (
                None if deployed_hash is None else expected_deployments.get(deployed_hash)
            )
            observed_identity: BackendPipelineIdentity | None = None
            if expected_program is not None:
                if not callable(getattr(self._backend, "deployed_program_observation", None)):
                    raise RuntimeError("backend atomic content observation is unavailable")
                observed_identity = await self._backend_call(
                    "deployed_program_observation",
                    pipeline_name,
                    expected_program,
                    deployment_identity=deployed_hash,
                )
                if not isinstance(observed_identity, BackendPipelineIdentity):
                    raise ControllerDriftError(
                        "backend deployment content drift detected (details redacted)"
                    )
        except ControllerDriftError:
            raise
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError(
                    "backend deployment hash observation failed (details redacted)"
                )
            )
        if status.state is PipelineState.NOT_FOUND and deployed_hash is None:
            return None, None, None
        return status, deployed_hash, observed_identity

    async def _observe_backend_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        try:
            if not callable(getattr(self._backend, "deployed_pipeline_identity", None)):
                raise RuntimeError("backend physical identity observation is unavailable")
            observed = await self._backend_call(
                "deployed_pipeline_identity",
                pipeline_name,
            )
            if observed is not None and not isinstance(
                observed,
                BackendPipelineIdentity,
            ):
                raise RuntimeError("backend returned an invalid physical identity")
            return observed
        except Exception:
            _raise_detached_controller_error(
                ControllerDriftError(
                    "backend physical identity observation failed (details redacted)"
                )
            )

    async def _verify_first_create_or_pending(
        self,
        manifest: DeploymentManifest,
    ) -> PipelineStatus | None:
        status, deployed_hash, _ = await self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={manifest.program_identity: manifest.program},
        )
        if status is None:
            return None
        if status.state is PipelineState.STOPPED and deployed_hash == manifest.program_identity:
            return status
        raise ControllerDriftError(
            "first deployment refused an untracked backend pipeline (details redacted)"
        )

    async def _verify_transition_backend_or_pending(
        self,
        manifest: DeploymentManifest,
        token: _ValidatedResnapshotToken,
        *,
        current_backend_identity: BackendPipelineIdentity | None,
    ) -> PipelineStatus | None:
        status, deployed_hash, observed_identity = await self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={
                manifest.program_identity: manifest.program,
                token._prior_program_identity: token._prior_program,
            },
        )
        if status is None:
            raise ControllerDriftError(
                "native PostgreSQL CDC transition observed a missing backend"
            )
        if status.state is not PipelineState.STOPPED:
            raise ControllerDriftError(
                "native PostgreSQL CDC transition requires a stopped backend (details redacted)"
            )
        if deployed_hash == manifest.program_identity:
            if (
                current_backend_identity is None
                or observed_identity is None
                or observed_identity.pipeline_id != current_backend_identity.pipeline_id
            ):
                raise ControllerDriftError(
                    "native PostgreSQL CDC transition observed target object drift"
                )
            return status
        if deployed_hash == token._prior_program_identity:
            if current_backend_identity is None or observed_identity != current_backend_identity:
                raise ControllerDriftError(
                    "native PostgreSQL CDC transition observed prior id/version drift"
                )
            return None
        raise ControllerDriftError(
            "native PostgreSQL CDC transition observed an unrelated backend (details redacted)"
        )

    async def _verify_non_native_transition_backend_or_pending(
        self,
        manifest: DeploymentManifest,
        *,
        current_backend_identity: BackendPipelineIdentity | None,
    ) -> PipelineStatus | None:
        if current_backend_identity is None:
            raise ControllerDriftError("deployment ledger has no trusted prior backend id/version")
        status, deployed_hash, exact_target_identity = await self._observe_backend_deployment(
            manifest.program.name,
            expected_deployments={manifest.program_identity: manifest.program},
        )
        if status is None:
            raise ControllerDriftError("generation transition observed a missing backend")
        raw_identity = await self._observe_backend_pipeline_identity(manifest.program.name)
        if raw_identity is None:
            raise ControllerDriftError(
                "generation transition could not authenticate backend id/version"
            )
        if deployed_hash == manifest.program_identity:
            if exact_target_identity is None or raw_identity != exact_target_identity:
                raise ControllerDriftError(
                    "generation transition target observation was not stable"
                )
            if exact_target_identity.pipeline_id != current_backend_identity.pipeline_id:
                raise ControllerDriftError(
                    "generation transition target has a different backend object"
                )
            return status
        if raw_identity != current_backend_identity:
            raise ControllerDriftError("generation transition observed backend id/version drift")
        return None

    async def apply(
        self,
        manifest: DeploymentManifest,
        *,
        replace: bool = True,
        wait: bool = True,
        resnapshot_token: PostgresResnapshotToken | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentResult:
        """Validate, deploy, or explicitly resume one exact async APPLY."""

        if replace is not True or wait is not True:
            raise ControllerCompatibilityError(
                "deployment controller requires replace=True and wait=True"
            )
        recovery_values = (
            resume_operation_id,
            expected_owner_epoch,
            expected_state_epoch,
        )
        if operation_id is not None:
            operation_id = _validated_operation_id(operation_id)
        if operation_id is not None and resume_operation_id is not None:
            raise ControllerCompatibilityError(
                "apply first-dispatch operation UUID cannot also be recovery authority"
            )
        if operation_id is not None and resnapshot_token is not None:
            raise ControllerCompatibilityError(
                "a resnapshot apply resumes the token operation rather than starting a new UUID"
            )
        if any(value is not None for value in recovery_values) and not all(
            value is not None for value in recovery_values
        ):
            raise ControllerCompatibilityError(
                "apply recovery requires operation UUID, owner epoch, and state epoch"
            )
        self._validate_manifest_structure(manifest)
        self._validate_live_source_requirements(manifest)

        async def locked_apply(connection: Any | None) -> DeploymentResult:
            # Apply runtime admission before consulting a completion receipt so
            # an idempotent retry cannot bypass a newly disqualified runtime.
            await self._validate_live_runtime(manifest)
            if operation_id is not None:
                receipt = await self._ledger_inspect_completion(connection, operation_id)
                if receipt is not None:
                    target_ids = _manifest_postgres_pipeline_ids(manifest)
                    if (
                        not receipt.matches_intent(
                            pipeline_name=manifest.program.name,
                            operation_kind=DeploymentOperationKind.APPLY,
                            source_generation=receipt.source_generation,
                            source_manifest_hash=receipt.source_manifest_hash,
                            source_postgres_pipeline_ids=receipt.source_postgres_pipeline_ids,
                            target_generation=manifest.generation,
                            target_manifest_hash=manifest.manifest_hash,
                            target_postgres_pipeline_ids=target_ids,
                        )
                        or receipt.deployment_result is None
                    ):
                        raise DeploymentGenerationConflictError(
                            "deployment operation UUID was reused with a conflicting intent"
                        )
                    return receipt.deployment_result
            observed_schema = await self._inspect_source_schema(
                manifest,
                "source schema could not be re-observed before deployment",
                control_connection=connection,
            )
            if observed_schema != manifest.program.source_schema_fingerprint:
                raise ControllerCompatibilityError(
                    "observed source schema does not match the immutable manifest"
                )
            await self._revalidate_postgres_preflight(
                manifest,
                control_connection=connection,
            )
            observed_target_ids = (
                await self._verify_postgres_state_reset(
                    manifest,
                    control_connection=connection,
                )
                if manifest.requires_native_postgres_cdc
                else ()
            )
            target_ids = _manifest_postgres_pipeline_ids(manifest)
            takeover_token: _ValidatedResnapshotToken | None = None
            if (
                manifest.requires_native_postgres_cdc
                and manifest.generation > 1
                and resnapshot_token is None
            ):
                try:
                    await self._ledger_verify(
                        connection,
                        manifest.program.name,
                        manifest.generation,
                        manifest.manifest_hash,
                        postgres_pipeline_ids=target_ids,
                    )
                except StaleDeploymentGenerationError:
                    raise
                except (ControllerDriftError, DeploymentLedgerError):
                    self._validate_resnapshot_token(
                        None,
                        pipeline_name=manifest.program.name,
                        target_generation=manifest.generation,
                        target_manifest_hash=manifest.manifest_hash,
                        target_program_identity=manifest.program_identity,
                    )
            if resnapshot_token is not None:
                takeover_token = self._validate_resnapshot_token(
                    resnapshot_token,
                    pipeline_name=manifest.program.name,
                    target_generation=manifest.generation,
                    target_manifest_hash=manifest.manifest_hash,
                    target_program_identity=manifest.program_identity,
                )
                completion_name = (
                    "inspect_completion"
                    if connection is None
                    else "inspect_completion_on_connection"
                )
                completion_method = getattr(self._ledger, completion_name, None)
                if callable(completion_method) and _is_native_async_callable(completion_method):
                    receipt = await self._ledger_inspect_completion(
                        connection,
                        takeover_token._operation_id,
                    )
                    if receipt is not None:
                        if (
                            not receipt.matches_intent(
                                pipeline_name=manifest.program.name,
                                operation_kind=DeploymentOperationKind.RESNAPSHOT,
                                source_generation=takeover_token._prior_generation,
                                source_manifest_hash=takeover_token._prior_manifest_hash,
                                source_postgres_pipeline_ids=takeover_token._prior_pipeline_ids,
                                target_generation=manifest.generation,
                                target_manifest_hash=manifest.manifest_hash,
                                target_postgres_pipeline_ids=target_ids,
                            )
                            or receipt.deployment_result is None
                        ):
                            raise DeploymentGenerationConflictError(
                                "resnapshot operation UUID has a conflicting completion"
                            )
                        return receipt.deployment_result
            if (
                takeover_token is not None
                and resume_operation_id is not None
                and resume_operation_id != takeover_token._operation_id
            ):
                raise ControllerCompatibilityError(
                    "apply recovery operation does not match the resnapshot proof"
                )
            transition_operation_id = (
                takeover_token._operation_id
                if resume_operation_id is None and takeover_token is not None
                else resume_operation_id
            )
            transition_owner_epoch = (
                takeover_token._owner_epoch
                if expected_owner_epoch is None and takeover_token is not None
                else expected_owner_epoch
            )
            transition_state_epoch = (
                takeover_token._state_epoch
                if expected_state_epoch is None and takeover_token is not None
                else expected_state_epoch
            )
            durable_transition = await self._ledger_begin_transition(
                connection,
                manifest.program.name,
                DeploymentPhase.APPLYING,
                manifest.generation,
                manifest.manifest_hash,
                source_generation=(
                    None if takeover_token is None else takeover_token._prior_generation
                ),
                source_manifest_hash=(
                    None if takeover_token is None else takeover_token._prior_manifest_hash
                ),
                source_postgres_pipeline_ids=(
                    () if takeover_token is None else takeover_token._prior_pipeline_ids
                ),
                target_postgres_pipeline_ids=target_ids,
                operation_kind=(
                    DeploymentOperationKind.APPLY
                    if takeover_token is None
                    else DeploymentOperationKind.RESNAPSHOT
                ),
                resume_operation_id=transition_operation_id,
                expected_owner_epoch=transition_owner_epoch,
                expected_state_epoch=transition_state_epoch,
                **({} if operation_id is None else {"operation_id": operation_id}),
            )
            async with self._ledger_admit(
                connection,
                manifest.program.name,
                manifest.generation,
                manifest.manifest_hash,
                postgres_pipeline_ids=_manifest_postgres_pipeline_ids(manifest),
            ) as admission:
                if (
                    admission.apply_required
                    and admission.operation_id != durable_transition.operation_id
                ):
                    raise ControllerDriftError(
                        "deployment apply operation identity changed under its ledger fence"
                    )
                if not admission.apply_required:
                    backend_identity = admission.current_backend_identity
                    if backend_identity is None:
                        raise ControllerDriftError(
                            "deployment ledger has no trusted backend id/version"
                        )
                    status = await self._verify_idempotent_backend(
                        manifest,
                        backend_identity,
                    )
                    idempotent_result = DeploymentResult(
                        pipeline_name=manifest.program.name,
                        operation_id=durable_transition.operation_id,
                        deployment_identity=manifest.program_identity,
                        backend_pipeline_id=backend_identity.pipeline_id,
                        backend_pipeline_version=backend_identity.pipeline_version,
                        replaced=False,
                        applied=False,
                        generation=manifest.generation,
                        status=status,
                    )
                    if durable_transition.operation_id is not None:
                        admission.record_idempotent_terminal_result(
                            durable_transition,
                            idempotent_result,
                        )
                    return idempotent_result

                is_native_transition = bool(admission.current_postgres_pipeline_ids or target_ids)
                pending_status: PipelineStatus | None = None
                if admission.current_generation is None:
                    pending_status = await self._verify_first_create_or_pending(manifest)
                    if target_ids:
                        if manifest.generation != 1:
                            raise ControllerCompatibilityError(
                                "the first native PostgreSQL CDC deployment must use generation 1"
                            )
                        if observed_target_ids != target_ids:
                            raise ControllerCompatibilityError(
                                "PostgreSQL CDC state identity verification failed"
                            )
                elif is_native_transition:
                    if manifest.generation not in {
                        admission.current_generation,
                        admission.current_generation + 1,
                    }:
                        raise ControllerCompatibilityError(
                            "native PostgreSQL CDC generations must advance exactly once"
                        )
                    token = takeover_token
                    if token is None:
                        raise ControllerCompatibilityError(
                            "native transition lacks resnapshot takeover authority"
                        )
                    if (
                        token._prior_generation != admission.current_generation
                        or token._prior_manifest_hash != admission.current_manifest_hash
                    ):
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match prior ledger admission"
                        )
                    if token._operation_id != admission.operation_id:
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match the durable operation identity"
                        )
                    if token._prior_pipeline_ids != admission.current_postgres_pipeline_ids:
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match prior connector ownership"
                        )
                    if (
                        token._target_pipeline_ids != observed_target_ids
                        or observed_target_ids != target_ids
                    ):
                        raise ControllerCompatibilityError(
                            "resnapshot token does not match connector state identity"
                        )
                    pending_status = await self._verify_transition_backend_or_pending(
                        manifest,
                        token,
                        current_backend_identity=(admission.current_backend_identity),
                    )
                else:
                    pending_status = await self._verify_non_native_transition_backend_or_pending(
                        manifest,
                        current_backend_identity=(admission.current_backend_identity),
                    )

                replacing = admission.current_generation is not None or pending_status is not None
                admission.poison_if_aborted()
                result = await self._backend_call(
                    "deploy",
                    manifest.program,
                    deployment_identity=manifest.program_identity,
                    replace=replacing,
                    wait=True,
                )
                try:
                    if (
                        result.backend_pipeline_id is None
                        or result.backend_pipeline_version is None
                    ):
                        raise ValueError("causal backend id/version is absent")
                    backend_identity = BackendPipelineIdentity(
                        pipeline_id=result.backend_pipeline_id,
                        pipeline_version=result.backend_pipeline_version,
                    )
                except (TypeError, ValueError):
                    raise ControllerDriftError(
                        "backend deploy returned no causal id/version (details redacted)"
                    ) from None
                try:
                    verified_status = await self._verify_backend_identity(
                        manifest,
                        expected_backend_identity=backend_identity,
                        require_usable=True,
                    )
                except ControllerDriftError:
                    raise
                admission.record_backend_identity(backend_identity)
                terminal_result = cast(
                    DeploymentResult,
                    result.model_copy(
                        update={
                            "operation_id": admission.operation_id,
                            "deployment_identity": manifest.program_identity,
                            "applied": True,
                            "generation": manifest.generation,
                            "status": verified_status,
                        }
                    ),
                )
                admission.record_terminal_result(terminal_result)
                return terminal_result

        async def dispatched(
            mark_acquired: Callable[[], None],
        ) -> DeploymentResult:
            async with self._exclusive_lock(manifest.program.name) as connection:
                mark_acquired()
                return await locked_apply(connection)

        return await _run_dispatched(dispatched)


__all__ = [
    "AsyncControllerLock",
    "AsyncDeploymentController",
    "AsyncDeploymentLedger",
]
