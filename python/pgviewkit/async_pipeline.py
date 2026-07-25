"""Mode-pure async facade for native PostgreSQL CDC pipelines.

SQLAlchemy database work is performed through ``AsyncEngine`` and
``AsyncConnection`` directly.  The synchronous Feldera SDK is the only work
that crosses :class:`~pgviewkit._async.BoundedSyncRunner`.
"""

from __future__ import annotations

import hmac
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from types import TracebackType
from typing import Any, Literal, NoReturn, TypeVar, cast

import anyio
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ._async import BoundedSyncRunner
from .async_controller import (
    AsyncControllerLock,
    AsyncDeploymentController,
    AsyncDeploymentLedger,
)
from .async_inspection import (
    AsyncDeploymentInspector,
    AsyncPostgresDeploymentLedgerReader,
    AsyncReadableDeploymentLedger,
)
from .async_postgres import AsyncPostgresDeploymentLedger
from .backend import Backend
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeIdentity,
    runtime_identity_matches,
)
from .compiler import compile_pipeline, source_schema_fingerprint
from .controller import (
    DeploymentManifest,
    PostgresPreflightEvidence,
    PostgresResnapshotToken,
)
from .errors import BackendAuthenticationError
from .inspection import DeploymentInspection
from .models import (
    DeletionResult,
    DeploymentResult,
    LifecycleResult,
    PipelineSpec,
    PipelineStatus,
    SourceTable,
)
from .observer import ObserverCallback, OperationAction, observe_operation
from .pipeline import (
    NativePostgresPipeline,
    NativePostgresPlan,
    NativePostgresPreparationReport,
    NativePostgresSourceBinding,
    PipelinePreparationError,
    PreparationBlocker,
    PreparationPreflightSummary,
    SetupPlanSummary,
    StateStoreSetupSummary,
    _identity_fingerprint,
    _raise_detached_preparation_error,
)
from .postgres import (
    PostgresCDCConfig,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    normalize_postgres_relation,
    validate_logical_replication_async,
)
from .service import PGViewService
from .source_contract import compile_source_contracts, source_contract_fingerprint
from .sqlalchemy import SQLAlchemyTableRegistration, reflect_table_async

AsyncPostgresConnectable = AsyncEngine | AsyncConnection
AsyncPostgresConnectionResolver = Callable[
    [PostgresCDCConfig],
    Awaitable[AsyncPostgresConnectable],
]

T = TypeVar("T")


class _AsyncModeError(TypeError):
    """A caller-selected sync/mixed-mode shape, safe to expose unchanged."""


def _raise_type_error(message: str) -> NoReturn:
    raise _AsyncModeError(message) from None


def _is_async_callable(value: Any) -> bool:
    if inspect.iscoroutinefunction(value):
        return True
    call = value.__call__ if callable(value) else None
    return inspect.iscoroutinefunction(call)


def _is_async_context_factory(value: Any) -> bool:
    try:
        target = inspect.unwrap(value)
    except (TypeError, ValueError):
        target = value
    return inspect.isasyncgenfunction(target)


def _require_async_resolver(value: Any) -> AsyncPostgresConnectionResolver:
    if not callable(value) or not _is_async_callable(value):
        _raise_type_error(
            "postgres_connection_resolver must be an async callable returning "
            "a SQLAlchemy AsyncEngine or AsyncConnection"
        )
    return cast(AsyncPostgresConnectionResolver, value)


def _require_async_connectable(value: Any) -> AsyncPostgresConnectable:
    if not isinstance(value, (AsyncEngine, AsyncConnection)):
        _raise_type_error(
            "postgres_connection_resolver returned a synchronous or unsupported "
            "connectable; expected SQLAlchemy AsyncEngine or AsyncConnection"
        )
    return value


def _require_async_lock(value: Any) -> AsyncControllerLock:
    if not isinstance(value, AsyncControllerLock):
        _raise_type_error("lock must implement AsyncControllerLock")
    for name in (
        "acquire",
        "acquire_shared",
        "acquire_connection",
        "acquire_shared_connection",
    ):
        if not _is_async_context_factory(getattr(value, name, None)):
            _raise_type_error(f"lock.{name} must be an async context-manager method")
    return value


def _require_async_ledger(value: Any) -> AsyncDeploymentLedger:
    if not isinstance(value, AsyncDeploymentLedger):
        _raise_type_error("ledger must implement AsyncDeploymentLedger")
    for name in (
        "admit",
        "admit_on_connection",
        "release",
        "release_on_connection",
    ):
        if not _is_async_context_factory(getattr(value, name, None)):
            _raise_type_error(f"ledger.{name} must be an async context-manager method")
    for name in (
        "verify",
        "verify_on_connection",
        "is_decommissioned",
        "is_decommissioned_on_connection",
    ):
        if not _is_async_callable(getattr(value, name, None)):
            _raise_type_error(f"ledger.{name} must be an async method")
    return value


def _require_async_readable_ledger(value: Any) -> AsyncReadableDeploymentLedger:
    if not isinstance(value, AsyncReadableDeploymentLedger):
        _raise_type_error("readable_ledger must implement AsyncReadableDeploymentLedger")
    if not _is_async_callable(getattr(value, "read", None)):
        _raise_type_error("readable_ledger.read must be an async method")
    return value


def _reject_nonidentical_same_engine_connectable(
    source: AsyncPostgresConnectable,
    control_connectables: tuple[Any, ...],
) -> None:
    """Reject pool aliases that cannot be fused onto the lock session safely."""

    source_engine = source.engine if isinstance(source, AsyncConnection) else source
    source_sync_engine = getattr(source_engine, "sync_engine", None)
    source_pool = (
        getattr(source_sync_engine, "pool", None) if source_sync_engine is not None else None
    )
    for control in control_connectables:
        if source is control:
            continue
        if isinstance(control, AsyncConnection):
            control_engine: Any = control.engine
        elif isinstance(control, AsyncEngine):
            control_engine = control
        else:
            continue
        control_sync_engine = getattr(control_engine, "sync_engine", None)
        control_pool = (
            getattr(control_sync_engine, "pool", None) if control_sync_engine is not None else None
        )
        if source_engine is control_engine or (
            source_pool is not None and source_pool is control_pool
        ):
            _raise_type_error(
                "async connectables share an AsyncEngine or pool but are not the "
                "same object; use the exact shared AsyncEngine so the controller "
                "can fuse reads onto its lock connection"
            )


async def _complete_async_call(
    function: Callable[[], Awaitable[T]],
) -> T:
    """Complete resource cleanup even after direct task cancellation."""

    completed = anyio.Event()
    outcome: list[tuple[bool, Any, TracebackType | None]] = []

    async def invoke() -> None:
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
        task_group.start_soon(invoke)
        try:
            await completed.wait()
        except BaseException:
            with anyio.CancelScope(shield=True):
                await completed.wait()
            raise

    succeeded, value, traceback = outcome[0]
    if not succeeded:
        error = cast(BaseException, value)
        raise error.with_traceback(traceback)
    return cast(T, value)


@asynccontextmanager
async def _source_connection(
    connectable: AsyncPostgresConnectable,
) -> AsyncIterator[AsyncConnection]:
    """Borrow a connection while preserving its caller-owned lifecycle."""

    if isinstance(connectable, AsyncConnection):
        if connectable.closed:
            raise RuntimeError("the caller-owned AsyncConnection is closed")
        had_transaction = connectable.in_transaction()
        body_error: BaseException | None = None
        try:
            yield connectable
        except BaseException as exc:
            body_error = exc
            raise
        finally:
            if not had_transaction and connectable.in_transaction():
                try:
                    await _complete_async_call(connectable.rollback)
                except BaseException:
                    with suppress(BaseException):
                        await _complete_async_call(connectable.invalidate)
                    if body_error is None:
                        raise
        return

    connection = await connectable.connect()
    body_error = None
    try:
        yield connection
    except BaseException as exc:
        body_error = exc
        raise
    finally:
        try:
            await _complete_async_call(connection.close)
        except BaseException:
            with suppress(BaseException):
                await _complete_async_call(connection.invalidate)
            if body_error is None:
                raise


async def _resolve_source_connection(
    resolver: AsyncPostgresConnectionResolver,
    config: PostgresCDCConfig,
) -> AsyncPostgresConnectable:
    return _require_async_connectable(await resolver(config))


async def _reflect_source(
    binding: NativePostgresSourceBinding,
    connectable: AsyncPostgresConnectable,
) -> tuple[SQLAlchemyTableRegistration, SourceTable]:
    schema, table = normalize_postgres_relation(binding.config.source_table)
    async with _source_connection(connectable) as connection:
        registration = await reflect_table_async(
            connection,
            table,
            schema=schema,
            feldera_name=binding.source_name,
            require_primary_key=True,
        )
    connector = binding.config.to_connector_config(name=binding.connector_name)
    return registration, registration.to_source_table(connector=connector)


async def _observe_source_fingerprint(
    pipeline: NativePostgresPipeline,
    resolver: AsyncPostgresConnectionResolver,
    *,
    control_connection: AsyncConnection | None = None,
    control_connectable: AsyncPostgresConnectable | None = None,
) -> str:
    sources: list[SourceTable] = []
    for binding in pipeline.sources:
        resolved = await _resolve_source_connection(resolver, binding.config)
        selected = (
            control_connection
            if control_connection is not None
            and (
                resolved is control_connection
                or (control_connectable is not None and resolved is control_connectable)
            )
            else resolved
        )
        _, source = await _reflect_source(binding, selected)
        sources.append(source)
    return source_schema_fingerprint(sources)


async def plan_native_postgres_pipeline_async(
    pipeline: NativePostgresPipeline,
    backend: Backend,
    *,
    generation: int,
    runtime_identity: RuntimeIdentity,
    sdk_version: str,
    alpha_accepted: bool,
    resnapshot_acknowledged: bool = False,
    postgres_connection_resolver: AsyncPostgresConnectionResolver,
    observer: ObserverCallback | None = None,
    runner: BoundedSyncRunner | None = None,
    max_backend_concurrency: int = 4,
) -> NativePostgresPlan:
    """Reflect, compile, and validate using only native async database APIs."""

    resolver = _require_async_resolver(postgres_connection_resolver)
    if generation < 1:
        raise ValueError("generation must be positive")
    selected_runner = runner or BoundedSyncRunner(max_backend_concurrency)

    with observe_operation(
        observer,
        pipeline_name=pipeline.name,
        generation=generation,
        action=OperationAction.PREPARE,
        runtime_identity_fingerprint=_identity_fingerprint(runtime_identity),
    ) as span:
        blockers: list[PreparationBlocker] = []
        if alpha_accepted is not True:
            blockers.append(PreparationBlocker.ALPHA_NOT_ACCEPTED)
        resnapshot_required = generation > 1
        if resnapshot_required and resnapshot_acknowledged is not True:
            blockers.append(PreparationBlocker.RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED)

        source_tables: list[SourceTable] = []
        evidence: list[PostgresPreflightEvidence] = []
        preflight_summaries: list[PreparationPreflightSummary] = []

        for binding in pipeline.sources:
            try:
                resolved = await resolver(binding.config)
            except _AsyncModeError:
                raise
            except Exception:
                _raise_detached_preparation_error(
                    PipelinePreparationError((PreparationBlocker.SOURCE_REFLECTION_FAILED,))
                )
            connectable = _require_async_connectable(resolved)

            try:
                async with _source_connection(connectable) as connection:
                    schema, table = normalize_postgres_relation(binding.config.source_table)
                    registration = await reflect_table_async(
                        connection,
                        table,
                        schema=schema,
                        feldera_name=binding.source_name,
                        require_primary_key=True,
                    )
                    source = registration.to_source_table(
                        connector=binding.config.to_connector_config(name=binding.connector_name)
                    )
                    try:
                        report = await validate_logical_replication_async(
                            connection,
                            binding.config,
                            raise_on_error=False,
                        )
                        failed = tuple(
                            check.code
                            for check in report.checks
                            if check.severity == "error" and not check.passed
                        )
                        item = (
                            None
                            if failed
                            else PostgresPreflightEvidence.from_report(
                                source_name=binding.source_name,
                                connector_name=binding.connector_name,
                                config=binding.config,
                                report=report,
                            )
                        )
                    except Exception:
                        failed = ("PREFLIGHT_QUERY_FAILED",)
                        item = None
            except PipelinePreparationError:
                raise
            except Exception:
                _raise_detached_preparation_error(
                    PipelinePreparationError((PreparationBlocker.SOURCE_REFLECTION_FAILED,))
                )

            source_tables.append(source)
            try:
                if not pipeline._declared_matches(binding, registration):
                    blockers.append(PreparationBlocker.DECLARED_SCHEMA_MISMATCH)
            except Exception:
                blockers.append(PreparationBlocker.SOURCE_REGISTRATION_FAILED)

            if item is None:
                blockers.append(PreparationBlocker.PREFLIGHT_FAILED)
            else:
                evidence.append(item)
            preflight_summaries.append(
                PreparationPreflightSummary(
                    source_name=binding.source_name,
                    connector_name=binding.connector_name,
                    ok=item is not None,
                    failed_check_codes=failed,
                    strict_fingerprint=(None if item is None else item.strict_fingerprint),
                )
            )

        spec = PipelineSpec(
            name=pipeline.name,
            sources=tuple(source_tables),
            views=pipeline.views,
            description=pipeline.description,
            compilation_profile=pipeline.compilation_profile,
        )
        program = compile_pipeline(spec)
        try:
            contracts = compile_source_contracts(source_tables)
        except Exception:
            _raise_detached_preparation_error(
                PipelinePreparationError((PreparationBlocker.SOURCE_CONTRACT_FAILED,))
            )

        capability: NativePostgresCdcCapability | None = None
        try:
            capability_report = await selected_runner.run(backend.capabilities)
            capability = capability_report.native_postgres_cdc
        except BackendAuthenticationError:
            blockers.append(PreparationBlocker.RUNTIME_AUTH_FAILED)
            capability_report = None
        except Exception:
            blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
            capability_report = None
        if capability_report is not None:
            if capability is not NativePostgresCdcCapability.VERIFIED:
                blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
            if not runtime_identity_matches(
                runtime_identity,
                capability_report.identity,
            ):
                blockers.append(PreparationBlocker.RUNTIME_IDENTITY_MISMATCH)
        installed_sdk = getattr(backend, "sdk_version", None)
        if installed_sdk != sdk_version:
            blockers.append(PreparationBlocker.SDK_VERSION_MISMATCH)

        blockers_tuple = tuple(dict.fromkeys(blockers))
        safe_report = NativePostgresPreparationReport(
            pipeline_name=pipeline.name,
            generation=generation,
            resnapshot_required=resnapshot_required,
            resnapshot_acknowledged=resnapshot_acknowledged is True,
            ready=not blockers_tuple,
            blockers=blockers_tuple,
            source_schema_fingerprint=program.source_schema_fingerprint,
            source_contract_fingerprint=source_contract_fingerprint(contracts),
            runtime_identity_fingerprint=_identity_fingerprint(runtime_identity),
            capability=capability,
            sources=contracts,
            setup_plans=tuple(
                SetupPlanSummary.from_plan(generate_postgres_setup(item.config))
                for item in pipeline.sources
            ),
            state_store_setup=StateStoreSetupSummary.from_plan(
                generate_postgres_state_store_setup()
            ),
            preflight=tuple(preflight_summaries),
        )
        if blockers_tuple:
            span.annotate(reason_code=blockers_tuple[0].value)
        return NativePostgresPlan(
            spec=spec,
            sources=tuple(source_tables),
            program=program,
            evidence=tuple(evidence),
            report=safe_report,
        )


class AsyncPreparedNativePostgresPipeline:
    """Prepared async controller/service bundle with a redacted representation."""

    __slots__ = (
        "_backend",
        "_controller",
        "_inspector",
        "_manifest",
        "_observer",
        "_report",
        "_service",
    )

    def __init__(
        self,
        *,
        manifest: DeploymentManifest,
        report: NativePostgresPreparationReport,
        backend: Backend,
        controller: AsyncDeploymentController,
        inspector: AsyncDeploymentInspector,
        service: PGViewService,
        observer: ObserverCallback | None,
    ) -> None:
        self._manifest = manifest
        self._report = report
        self._backend = backend
        self._controller = controller
        self._inspector = inspector
        self._service = service
        self._observer = observer

    def __repr__(self) -> str:
        return (
            "<AsyncPreparedNativePostgresPipeline "
            f"name={self._report.pipeline_name!r} "
            f"generation={self._report.generation} secret-bearing>"
        )

    @property
    def report(self) -> NativePostgresPreparationReport:
        return self._report

    @property
    def service(self) -> PGViewService:
        return self._service

    @property
    def controller(self) -> AsyncDeploymentController:
        return self._controller

    async def inspect(self) -> DeploymentInspection:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.INSPECT,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            inspection = await self._inspector.inspect(self._manifest)
            span.annotate(
                disposition=inspection.disposition.value,
                reason_code=(inspection.reason_codes[0].value if inspection.reason_codes else None),
            )
            return inspection

    async def apply(
        self,
        *,
        resnapshot_token: PostgresResnapshotToken | None = None,
    ) -> DeploymentResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.APPLY,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ):
            return await self._controller.apply(
                self._manifest,
                resnapshot_token=resnapshot_token,
            )

    async def reset_for_resnapshot(
        self,
        *,
        prior: AsyncPreparedNativePostgresPipeline | None = None,
        destructive_acknowledged: Literal[True],
    ) -> PostgresResnapshotToken:
        prior_pipeline = self if prior is None else prior
        if not isinstance(
            prior_pipeline,
            AsyncPreparedNativePostgresPipeline,
        ):
            raise TypeError("prior must be an AsyncPreparedNativePostgresPipeline")
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.RESET_RESNAPSHOT,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ):
            return await self._controller.reset_for_resnapshot(
                prior_pipeline._manifest,
                target_manifest=self._manifest,
                destructive_acknowledged=destructive_acknowledged,
            )

    async def status(self) -> PipelineStatus:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.STATUS,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            result = await self._controller.status_for_manifest(self._manifest)
            span.annotate(state=result.state.value)
            return result

    async def start(
        self,
        *,
        resnapshot_acknowledged: Literal[True],
        resnapshot_token: PostgresResnapshotToken | None = None,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.START,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            result = await self._controller.start(
                self._manifest,
                resnapshot_acknowledged=resnapshot_acknowledged,
                resnapshot_token=resnapshot_token,
                paused=paused,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    async def pause(
        self,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.PAUSE,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            result = await self._controller.pause(
                self._manifest,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    async def resume(
        self,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.RESUME,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            result = await self._controller.resume(
                self._manifest,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    async def shutdown(
        self,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.SHUTDOWN,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ) as span:
            result = await self._controller.shutdown(
                self._manifest,
                force=force,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    async def decommission(
        self,
        *,
        destructive_acknowledged: Literal[True],
    ) -> DeletionResult:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.DECOMMISSION,
            runtime_identity_fingerprint=(self._report.runtime_identity_fingerprint),
        ):
            return await self._controller.decommission(
                self._manifest,
                destructive_acknowledged=destructive_acknowledged,
            )


async def prepare_native_postgres_pipeline_async(
    pipeline: NativePostgresPipeline,
    backend: Backend,
    lock: AsyncControllerLock,
    ledger: AsyncDeploymentLedger,
    *,
    generation: int,
    runtime_identity: RuntimeIdentity,
    sdk_version: str,
    alpha_accepted: Literal[True],
    resnapshot_acknowledged: bool = False,
    postgres_connection_resolver: AsyncPostgresConnectionResolver,
    readable_ledger: AsyncReadableDeploymentLedger | None = None,
    exposed_views: (set[str] | frozenset[str] | tuple[str, ...] | None) = None,
    cursor_signing_key: bytes,
    deployment_identity_key: bytes,
    observer: ObserverCallback | None = None,
    max_backend_concurrency: int = 4,
) -> AsyncPreparedNativePostgresPipeline:
    """Prepare native async controller, inspector, and FastAPI service wiring."""

    resolver = _require_async_resolver(postgres_connection_resolver)
    selected_lock = _require_async_lock(lock)
    selected_ledger = _require_async_ledger(ledger)
    if readable_ledger is None:
        if not isinstance(selected_ledger, AsyncPostgresDeploymentLedger):
            raise ValueError(
                "readable_ledger is required for a non-PostgreSQL async deployment ledger"
            )
    else:
        readable_ledger = _require_async_readable_ledger(readable_ledger)

    if not isinstance(cursor_signing_key, bytes) or len(cursor_signing_key) < 32:
        raise ValueError("cursor_signing_key must be bytes containing at least 32 bytes")
    if not isinstance(deployment_identity_key, bytes) or len(deployment_identity_key) < 32:
        raise ValueError("deployment_identity_key must be bytes containing at least 32 bytes")
    cursor_signing_key = bytes(cursor_signing_key)
    deployment_identity_key = bytes(deployment_identity_key)
    if hmac.compare_digest(
        cursor_signing_key,
        deployment_identity_key,
    ):
        raise ValueError("cursor_signing_key and deployment_identity_key must be distinct")

    control_connectables = tuple(
        item
        for item in (
            getattr(selected_lock, "connectable", None),
            getattr(selected_ledger, "connectable", None),
        )
        if item is not None
    )
    if len(control_connectables) == 2 and isinstance(
        control_connectables[1],
        (AsyncEngine, AsyncConnection),
    ):
        _reject_nonidentical_same_engine_connectable(
            control_connectables[1],
            (control_connectables[0],),
        )

    async def control_safe_resolver(
        config: PostgresCDCConfig,
    ) -> AsyncPostgresConnectable:
        resolved = _require_async_connectable(await resolver(config))
        _reject_nonidentical_same_engine_connectable(
            resolved,
            control_connectables,
        )
        return resolved

    runner = BoundedSyncRunner(max_backend_concurrency)
    plan = await plan_native_postgres_pipeline_async(
        pipeline,
        backend,
        generation=generation,
        runtime_identity=runtime_identity,
        sdk_version=sdk_version,
        alpha_accepted=alpha_accepted,
        resnapshot_acknowledged=resnapshot_acknowledged,
        postgres_connection_resolver=control_safe_resolver,
        observer=observer,
        runner=runner,
    )
    manifest = plan._manifest(
        runtime_identity=runtime_identity,
        sdk_version=sdk_version,
        alpha_accepted=alpha_accepted,
        deployment_identity_key=deployment_identity_key,
    )

    control_connectable = getattr(selected_lock, "connectable", None)

    async def inspect_schema(
        _: DeploymentManifest,
        control_connection: AsyncConnection | None = None,
    ) -> str:
        return await _observe_source_fingerprint(
            pipeline,
            control_safe_resolver,
            control_connection=control_connection,
            control_connectable=cast(
                AsyncPostgresConnectable | None,
                control_connectable,
            ),
        )

    controller = AsyncDeploymentController(
        backend,
        selected_lock,
        selected_ledger,
        expected_sdk_version=sdk_version,
        deployment_identity_key=deployment_identity_key,
        source_schema_inspector=inspect_schema,
        postgres_preflight_connection_resolver=control_safe_resolver,
        runner=runner,
    )
    if readable_ledger is None:
        postgres_ledger = cast(
            AsyncPostgresDeploymentLedger,
            selected_ledger,
        )
        readable_ledger = AsyncPostgresDeploymentLedgerReader(
            postgres_ledger.connectable,
            schema=postgres_ledger.schema,
            table=postgres_ledger.table,
            ownership_table=postgres_ledger.ownership_table,
        )
    inspector = AsyncDeploymentInspector(
        backend,
        readable_ledger,
        runner=runner,
        deployment_identity_key=deployment_identity_key,
        source_schema_inspector=inspect_schema,
        postgres_preflight_connection_resolver=control_safe_resolver,
    )

    async def verify_deployment() -> PipelineStatus:
        return await controller.status_for_manifest(manifest)

    async def execute_deployment(operation: Callable[[], T]) -> T:
        return await controller.execute_for_manifest(manifest, operation)

    service = PGViewService(
        backend,
        manifest.program,
        view_names=(
            tuple(view.name for view in pipeline.views) if exposed_views is None else exposed_views
        ),
        observer=observer,
        async_deployment_verifier=verify_deployment,
        async_deployment_executor=execute_deployment,
        cursor_signing_key=cursor_signing_key,
        cursor_namespace=(f"{manifest.program.name}\0{manifest.generation}"),
    )
    return AsyncPreparedNativePostgresPipeline(
        manifest=manifest,
        report=plan.report,
        backend=backend,
        controller=controller,
        inspector=inspector,
        service=service,
        observer=observer,
    )


__all__ = [
    "AsyncPostgresConnectionResolver",
    "AsyncPreparedNativePostgresPipeline",
    "plan_native_postgres_pipeline_async",
    "prepare_native_postgres_pipeline_async",
]
