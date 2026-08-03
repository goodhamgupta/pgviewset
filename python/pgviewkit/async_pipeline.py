"""Mode-pure async facade for native PostgreSQL CDC pipelines.

SQLAlchemy database work is performed through ``AsyncEngine`` and
``AsyncConnection`` directly.  The synchronous Feldera SDK is the only work
that crosses :class:`~pgviewkit._async.BoundedSyncRunner`.
"""

from __future__ import annotations

import hmac
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractContextManager, asynccontextmanager, suppress
from typing import Any, Literal, NoReturn, cast

import anyio
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ._async import (
    AsyncExecutionClosedError,
    AsyncExecutionPool,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
    AsyncOperationGate,
    BoundedSyncRunner,
    _positive_finite_timeout,
    complete_async_call,
    run_async_call_with_deadline,
)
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
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
)
from .compiler import compile_pipeline, source_schema_fingerprint
from .controller import (
    DeploymentManifest,
    DeploymentTransition,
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
from .service import PGViewService, StreamingWorkerOwnership
from .source_contract import compile_source_contracts, source_contract_fingerprint
from .sqlalchemy import SQLAlchemyTableRegistration, reflect_table_async

AsyncPostgresConnectable = AsyncEngine | AsyncConnection
AsyncPostgresConnectionResolver = Callable[
    [PostgresCDCConfig],
    Awaitable[AsyncPostgresConnectable],
]


class _AsyncModeError(TypeError):
    """A caller-selected sync/mixed-mode shape, safe to expose unchanged."""


def _require_execution_pool(value: Any) -> AsyncExecutionPool:
    if not isinstance(value, AsyncExecutionPool):
        _raise_type_error("execution_pool must be an AsyncExecutionPool")
    return value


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
        "inspect_transition",
        "inspect_transition_on_connection",
        "inspect_completion",
        "inspect_completion_on_connection",
        "begin_transition",
        "begin_transition_on_connection",
        "advance_transition",
        "advance_transition_on_connection",
        "poison_transition",
        "poison_transition_on_connection",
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

                async def restore_idle_connection() -> None:
                    try:
                        await connectable.rollback()
                    except BaseException:
                        with suppress(BaseException):
                            await connectable.invalidate()
                        raise

                try:
                    await complete_async_call(restore_idle_connection)
                except BaseException:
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

        async def close_owned_connection() -> None:
            try:
                await connection.close()
            except BaseException:
                with suppress(BaseException):
                    await connection.invalidate()
                raise

        try:
            await complete_async_call(close_owned_connection)
        except BaseException:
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
    *,
    timeout_s: float = 30.0,
) -> tuple[SQLAlchemyTableRegistration, SourceTable]:
    schema, table = normalize_postgres_relation(binding.config.source_table)
    async with _source_connection(connectable) as connection:
        registration = await reflect_table_async(
            connection,
            table,
            schema=schema,
            feldera_name=binding.source_name,
            require_primary_key=True,
            timeout_s=timeout_s,
        )
    connector = binding.config.to_connector_config(name=binding.connector_name)
    return registration, registration.to_source_table(connector=connector)


async def _observe_source_fingerprint(
    pipeline: NativePostgresPipeline,
    resolver: AsyncPostgresConnectionResolver,
    *,
    control_connection: AsyncConnection | None = None,
    control_connectable: AsyncPostgresConnectable | None = None,
    database_timeout_s: float = 30.0,
) -> str:
    database_deadline = _positive_finite_timeout(
        database_timeout_s,
        label="database_timeout_s",
    )
    sources: list[SourceTable] = []
    for binding in pipeline.sources:

        async def observe_source(
            binding: NativePostgresSourceBinding = binding,
        ) -> SourceTable:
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
            _, source = await _reflect_source(
                binding,
                selected,
                timeout_s=database_deadline,
            )
            return source

        source = await run_async_call_with_deadline(
            observe_source,
            timeout_s=database_deadline,
            operation="source schema observation",
        )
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
    execution_pool: AsyncExecutionPool,
    observer: ObserverCallback | None = None,
    backend_timeout_s: float = 30.0,
    database_timeout_s: float = 30.0,
) -> NativePostgresPlan:
    """Reflect and validate while borrowing application-owned worker capacity."""

    selected_pool = _require_execution_pool(execution_pool)
    with selected_pool.borrow():
        return await _plan_native_postgres_pipeline_async_leased(
            pipeline,
            backend,
            generation=generation,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            resnapshot_acknowledged=resnapshot_acknowledged,
            postgres_connection_resolver=postgres_connection_resolver,
            observer=observer,
            runner=selected_pool._observation_runner,
            backend_timeout_s=backend_timeout_s,
            database_timeout_s=database_timeout_s,
        )


async def _plan_native_postgres_pipeline_async_leased(
    pipeline: NativePostgresPipeline,
    backend: Backend,
    *,
    generation: int,
    runtime_identity: RuntimeIdentity,
    sdk_version: str,
    alpha_accepted: bool,
    resnapshot_acknowledged: bool,
    postgres_connection_resolver: AsyncPostgresConnectionResolver,
    observer: ObserverCallback | None,
    runner: BoundedSyncRunner,
    backend_timeout_s: float,
    database_timeout_s: float,
) -> NativePostgresPlan:
    """Leased implementation shared by planning and preparation."""

    resolver = _require_async_resolver(postgres_connection_resolver)
    backend_deadline = _positive_finite_timeout(
        backend_timeout_s,
        label="backend_timeout_s",
    )
    database_deadline = _positive_finite_timeout(
        database_timeout_s,
        label="database_timeout_s",
    )
    if generation < 1:
        raise ValueError("generation must be positive")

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

            async def inspect_source(
                binding: NativePostgresSourceBinding = binding,
            ) -> tuple[
                SQLAlchemyTableRegistration,
                SourceTable,
                PostgresPreflightEvidence | None,
                tuple[str, ...],
            ]:
                resolved = await resolver(binding.config)
                connectable = _require_async_connectable(resolved)
                async with _source_connection(connectable) as connection:
                    schema, table = normalize_postgres_relation(binding.config.source_table)
                    registration = await reflect_table_async(
                        connection,
                        table,
                        schema=schema,
                        feldera_name=binding.source_name,
                        require_primary_key=True,
                        timeout_s=database_deadline,
                    )
                    source = registration.to_source_table(
                        connector=binding.config.to_connector_config(name=binding.connector_name)
                    )
                    try:
                        report = await validate_logical_replication_async(
                            connection,
                            binding.config,
                            raise_on_error=False,
                            timeout_s=database_deadline,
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
                    except AsyncExecutionTimeoutError:
                        raise
                    except Exception:
                        failed = ("PREFLIGHT_QUERY_FAILED",)
                        item = None
                return registration, source, item, failed

            try:
                registration, source, item, failed = await run_async_call_with_deadline(
                    inspect_source,
                    timeout_s=database_deadline,
                    operation="PostgreSQL source preparation",
                )
            except _AsyncModeError:
                raise
            except AsyncExecutionTimeoutError:
                raise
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
        qualification_reason: RuntimeQualificationReason | None = None
        try:
            capability_report = await runner.run_observation(
                backend.capabilities,
                timeout_s=backend_deadline,
                operation="runtime capability planning",
            )
            capability = capability_report.native_postgres_cdc
        except AsyncExecutionClosedError:
            raise
        except BackendAuthenticationError:
            blockers.append(PreparationBlocker.RUNTIME_AUTH_FAILED)
            qualification_reason = RuntimeQualificationReason.PROBE_FAILED
            capability_report = None
        except Exception:
            blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
            qualification_reason = RuntimeQualificationReason.PROBE_FAILED
            capability_report = None
        if capability_report is not None:
            decision = evaluate_native_postgres_cdc_admission(
                capability_report,
                expected_identity=runtime_identity,
            )
            qualification_reason = decision.reason
            if not decision.deployment_eligible:
                blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
            if decision.reason is RuntimeQualificationReason.IDENTITY_MISMATCH:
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
            qualification_reason=qualification_reason,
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
        "_close_lock",
        "_controller",
        "_execution_pool",
        "_inspector",
        "_manifest",
        "_mutation_runner",
        "_observation_runner",
        "_observer",
        "_operation_gate",
        "_pool_lease",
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
        execution_pool: AsyncExecutionPool,
        pool_lease: AbstractContextManager[None],
        mutation_runner: BoundedSyncRunner,
        observation_runner: BoundedSyncRunner,
        operation_gate: AsyncOperationGate,
        observer: ObserverCallback | None,
    ) -> None:
        self._manifest = manifest
        self._report = report
        self._backend = backend
        self._controller = controller
        self._inspector = inspector
        self._service = service
        self._execution_pool = execution_pool
        self._pool_lease: AbstractContextManager[None] | None = pool_lease
        self._mutation_runner = mutation_runner
        self._observation_runner = observation_runner
        self._operation_gate = operation_gate
        self._observer = observer
        self._close_lock = anyio.Lock()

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
    def state(self) -> AsyncExecutionState:
        """Return the facade's monotonic open/draining/closed lifecycle."""

        return self._operation_gate.state

    async def __aenter__(self) -> AsyncPreparedNativePostgresPipeline:
        self._operation_gate.ensure_open()
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _traceback: Any,
    ) -> None:
        try:
            await self.aclose()
        except BaseException:
            if _exc is None:
                raise

    async def _aclose_impl(self, *, timeout_s: float) -> None:
        started_at = anyio.current_time()
        scope = anyio.move_on_after(timeout_s)
        acquired = False
        with scope:
            await self._close_lock.acquire()
            acquired = True
        if scope.cancel_called or not acquired:
            raise AsyncExecutionTimeoutError(
                operation="prepared pipeline close",
                timeout_s=timeout_s,
                active_workers=(
                    self._mutation_runner.active_workers + self._observation_runner.active_workers
                ),
                active_operations=(
                    self._operation_gate.active_operations + self._service.active_operations
                ),
            ) from None
        try:
            await self._aclose_locked(
                timeout_s=timeout_s,
                started_at=started_at,
            )
        finally:
            self._close_lock.release()

    async def _aclose_locked(self, *, timeout_s: float, started_at: float) -> None:
        if self._operation_gate.state is AsyncExecutionState.CLOSED:
            return
        active_operations, idle_event = self._operation_gate.begin_draining()

        remaining = timeout_s - (anyio.current_time() - started_at)
        if remaining <= 0:
            raise AsyncExecutionTimeoutError(
                operation="prepared pipeline close",
                timeout_s=timeout_s,
                active_workers=(
                    self._mutation_runner.active_workers + self._observation_runner.active_workers
                ),
                active_operations=(
                    self._operation_gate.active_operations + self._service.active_operations
                ),
            ) from None
        try:
            await self._service.aclose(timeout_s=remaining)
        except TimeoutError:
            raise AsyncExecutionTimeoutError(
                operation="prepared pipeline close",
                timeout_s=timeout_s,
                active_workers=(
                    self._mutation_runner.active_workers + self._observation_runner.active_workers
                ),
                active_operations=(
                    self._operation_gate.active_operations + self._service.active_operations
                ),
            ) from None

        if active_operations:
            if idle_event is None:  # pragma: no cover - guarded by gate accounting
                raise RuntimeError("prepared pipeline has active operations without an idle event")
            remaining = timeout_s - (anyio.current_time() - started_at)
            if remaining <= 0:
                raise AsyncExecutionTimeoutError(
                    operation="prepared pipeline close",
                    timeout_s=timeout_s,
                    active_workers=(
                        self._mutation_runner.active_workers
                        + self._observation_runner.active_workers
                    ),
                    active_operations=self._operation_gate.active_operations,
                ) from None
            scope = anyio.move_on_after(remaining)
            with scope:
                await idle_event.wait()
            if scope.cancel_called:
                raise AsyncExecutionTimeoutError(
                    operation="prepared pipeline close",
                    timeout_s=timeout_s,
                    active_workers=(
                        self._mutation_runner.active_workers
                        + self._observation_runner.active_workers
                    ),
                    active_operations=self._operation_gate.active_operations,
                ) from None

        self._operation_gate.mark_closed()
        pool_lease = self._pool_lease
        if pool_lease is None:  # pragma: no cover - close serialization invariant
            raise RuntimeError("prepared pipeline closed without its execution-pool lease")
        self._pool_lease = None
        pool_lease.__exit__(None, None, None)

    async def aclose(self, *, timeout_s: float = 30.0) -> None:
        """Stop new protocols, finish admitted work, and release the pool lease.

        Cancellation after close starts is surfaced only after the bounded
        close protocol has completed or reached its deadline. A timeout leaves
        the facade in ``DRAINING``; retrying after admitted work returns
        completes the transition to ``CLOSED``. The application-owned execution
        pool is never closed by a prepared facade.
        """

        deadline = _positive_finite_timeout(timeout_s, label="timeout_s")
        await complete_async_call(lambda: self._aclose_impl(timeout_s=deadline))

    async def inspect(self) -> DeploymentInspection:
        async with self._operation_gate.admit():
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
                    reason_code=(
                        inspection.reason_codes[0].value if inspection.reason_codes else None
                    ),
                )
                return inspection

    async def inspect_transition(self) -> DeploymentTransition | None:
        """Return read-only crash-recovery authority for this pipeline name."""

        async with self._operation_gate.admit():
            return await self._controller.inspect_transition(self._manifest.program.name)

    async def apply(
        self,
        *,
        resnapshot_token: PostgresResnapshotToken | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentResult:
        async with self._operation_gate.admit():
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
                    operation_id=operation_id,
                    resume_operation_id=resume_operation_id,
                    expected_owner_epoch=expected_owner_epoch,
                    expected_state_epoch=expected_state_epoch,
                )

    async def reset_for_resnapshot(
        self,
        *,
        prior: AsyncPreparedNativePostgresPipeline | None = None,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> PostgresResnapshotToken:
        async with self._operation_gate.admit():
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
                    operation_id=operation_id,
                    resume_operation_id=resume_operation_id,
                    expected_owner_epoch=expected_owner_epoch,
                    expected_state_epoch=expected_state_epoch,
                )

    async def status(self) -> PipelineStatus:
        async with self._operation_gate.admit():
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
        async with self._operation_gate.admit():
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
        async with self._operation_gate.admit():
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
        async with self._operation_gate.admit():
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
        async with self._operation_gate.admit():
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
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeletionResult:
        async with self._operation_gate.admit():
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
                    operation_id=operation_id,
                    resume_operation_id=resume_operation_id,
                    expected_owner_epoch=expected_owner_epoch,
                    expected_state_epoch=expected_state_epoch,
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
    streaming_worker_ownership: StreamingWorkerOwnership | None = None,
    execution_pool: AsyncExecutionPool,
    backend_observation_timeout_s: float = 30.0,
    database_timeout_s: float = 30.0,
) -> AsyncPreparedNativePostgresPipeline:
    """Prepare native async controller, inspector, and FastAPI service wiring."""

    selected_pool = _require_execution_pool(execution_pool)
    if streaming_worker_ownership is not None and not isinstance(
        streaming_worker_ownership,
        StreamingWorkerOwnership,
    ):
        raise TypeError("streaming_worker_ownership must be StreamingWorkerOwnership")
    database_deadline = _positive_finite_timeout(
        database_timeout_s,
        label="database_timeout_s",
    )
    resolver = _require_async_resolver(postgres_connection_resolver)
    selected_lock = _require_async_lock(lock)
    selected_ledger = _require_async_ledger(ledger)
    if readable_ledger is None:
        if not isinstance(cast(object, selected_ledger), AsyncPostgresDeploymentLedger):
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

    pool_lease = selected_pool.borrow()
    pool_lease.__enter__()
    try:
        mutation_runner = selected_pool._mutation_runner
        observation_runner = selected_pool._observation_runner
        plan = await _plan_native_postgres_pipeline_async_leased(
            pipeline,
            backend,
            generation=generation,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            resnapshot_acknowledged=resnapshot_acknowledged,
            postgres_connection_resolver=control_safe_resolver,
            observer=observer,
            runner=observation_runner,
            backend_timeout_s=backend_observation_timeout_s,
            database_timeout_s=database_deadline,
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
                database_timeout_s=database_deadline,
            )

        controller = AsyncDeploymentController(
            backend,
            selected_lock,
            selected_ledger,
            expected_sdk_version=sdk_version,
            deployment_identity_key=deployment_identity_key,
            source_schema_inspector=inspect_schema,
            postgres_preflight_connection_resolver=control_safe_resolver,
            runner=mutation_runner,
            observation_runner=observation_runner,
            backend_observation_timeout_s=backend_observation_timeout_s,
            database_timeout_s=database_deadline,
        )
        if readable_ledger is None:
            postgres_ledger = cast(
                AsyncPostgresDeploymentLedger,
                cast(object, selected_ledger),
            )
            readable_ledger = AsyncPostgresDeploymentLedgerReader(
                postgres_ledger.connectable,
                schema=postgres_ledger.schema,
                table=postgres_ledger.table,
                ownership_table=postgres_ledger.ownership_table,
                timeout_s=database_deadline,
            )
        inspector = AsyncDeploymentInspector(
            backend,
            readable_ledger,
            runner=observation_runner,
            backend_timeout_s=backend_observation_timeout_s,
            database_timeout_s=database_deadline,
            deployment_identity_key=deployment_identity_key,
            source_schema_inspector=inspect_schema,
            postgres_preflight_connection_resolver=control_safe_resolver,
        )
        operation_gate = AsyncOperationGate()

        async def verify_deployment() -> PipelineStatus:
            return await controller.status_for_manifest(manifest)

        service = PGViewService(
            backend,
            manifest.program,
            view_names=(
                tuple(view.name for view in pipeline.views)
                if exposed_views is None
                else exposed_views
            ),
            observer=observer,
            async_deployment_verifier=verify_deployment,
            observation_timeout_s=backend_observation_timeout_s,
            cursor_signing_key=cursor_signing_key,
            cursor_namespace=(f"{manifest.program.name}\0{manifest.generation}"),
            streaming_worker_ownership=streaming_worker_ownership,
        )
        return AsyncPreparedNativePostgresPipeline(
            manifest=manifest,
            report=plan.report,
            backend=backend,
            controller=controller,
            inspector=inspector,
            service=service,
            execution_pool=selected_pool,
            pool_lease=pool_lease,
            mutation_runner=mutation_runner,
            observation_runner=observation_runner,
            operation_gate=operation_gate,
            observer=observer,
        )
    except BaseException:
        pool_lease.__exit__(None, None, None)
        raise


__all__ = [
    "AsyncPostgresConnectionResolver",
    "AsyncPreparedNativePostgresPipeline",
    "plan_native_postgres_pipeline_async",
    "prepare_native_postgres_pipeline_async",
]
