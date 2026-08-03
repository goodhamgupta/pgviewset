"""Native-async PostgreSQL control-plane primitives.

These classes are deliberately SQLAlchemy-async-only.  They never route an
``AsyncEngine`` or ``AsyncConnection`` through a worker thread, never dispose
caller-owned engines, and never close caller-owned connections.
"""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass
from typing import Any, NoReturn, TypeVar

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ._async import complete_async_call
from .backend import BackendPipelineIdentity
from .controller import (
    _DEPLOYMENT_OPERATION_SELECT_COLUMNS,
    CONTROL_SCHEMA_VERSION,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentCompletionReceipt,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresDeploymentLedger,
    StaleDeploymentGenerationError,
    _exception_state,
    _raise_detached_controller_error,
    _raise_preserving_exception_state,
    _validated_operation_id,
)
from .models import DeletionResult

AsyncPostgresConnectable = AsyncEngine | AsyncConnection
T = TypeVar("T")


@dataclass(frozen=True)
class _BorrowedSyncConnectable:
    """Expose one ``run_sync`` connection to the shared sync ledger logic."""

    connection: Any

    @contextmanager
    def connect(self) -> Any:
        yield self.connection


async def _shielded_call(function: Callable[[], Awaitable[T]]) -> T:
    """Finish one dispatched async protocol operation before cancellation.

    AnyIO cancellation scopes shield cancellation raised by AnyIO.  A direct
    ``asyncio.Task.cancel()`` can still interrupt an await in the host task, so
    cleanup and commit operations are owned by a shielded child task and the
    host defers cancellation until that child reports completion.
    """

    return await complete_async_call(function)


def _require_async_connectable(value: Any) -> AsyncPostgresConnectable:
    if not isinstance(value, (AsyncEngine, AsyncConnection)):
        raise TypeError(
            "expected a SQLAlchemy AsyncEngine or AsyncConnection; "
            "the async control plane does not accept synchronous connectables"
        )
    return value


@asynccontextmanager
async def _connection(
    connectable: AsyncPostgresConnectable,
) -> AsyncIterator[AsyncConnection]:
    """Borrow a connection or own one child checkout from an engine."""

    resolved = _require_async_connectable(connectable)
    if isinstance(resolved, AsyncConnection):
        if resolved.closed:
            raise RuntimeError("the caller-owned AsyncConnection is closed")
        yield resolved
        return
    child = await resolved.connect()
    body_error: BaseException | None = None
    body_state: Any = None
    try:
        yield child
    except BaseException as exc:
        body_error = exc
        body_state = _exception_state(exc)
        raise
    finally:
        try:
            await _shielded_call(child.close)
        except BaseException:
            await _invalidate(child)
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            raise


async def _invalidate(connection: AsyncConnection) -> None:
    """Best-effort poison a session whose protocol or lock state is uncertain."""

    with suppress(BaseException):
        await _shielded_call(connection.invalidate)


async def _rollback_if_active(connection: AsyncConnection) -> None:
    if connection.in_transaction():
        await connection.rollback()


_PUBLIC_LEDGER_ERRORS = (
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentLedgerError,
)


def _is_redacted_ledger_error(error: BaseException) -> bool:
    return isinstance(error, DeploymentLedgerError) and "details redacted" in str(error)


async def _restore_idle_connection(
    connection: AsyncConnection,
    *,
    invalidate: bool,
) -> None:
    """Finish rollback before returning a borrowed connection to its caller.

    ``invalidate`` is used for protocol outcomes that cannot be proven from the
    client side (driver failures, failed commits, and direct cancellation).
    Rollback failure independently makes invalidation mandatory.  Every cleanup
    step is completion-shielded so raw ``asyncio.Task.cancel()`` cannot strand a
    caller-owned connection in a transaction.
    """

    must_invalidate = invalidate
    try:
        if connection.in_transaction():
            try:
                await _shielded_call(connection.rollback)
            except BaseException:
                must_invalidate = True
    except BaseException:
        must_invalidate = True
    if must_invalidate:
        await _invalidate(connection)


async def _raise_after_mutation_failure(
    connection: AsyncConnection,
    error: BaseException,
    *,
    failure_message: str,
) -> NoReturn:
    """Clean one failed mutation and raise only its safe public outcome."""

    state = _exception_state(error)
    public = isinstance(error, _PUBLIC_LEDGER_ERRORS)
    await _restore_idle_connection(
        connection,
        invalidate=not public or _is_redacted_ledger_error(error),
    )
    if not isinstance(error, Exception) or public:
        _raise_preserving_exception_state(error, state)
    del state
    del error
    _raise_ledger_error(failure_message)


async def _require_idle_after_mutation(
    connection: AsyncConnection,
    *,
    failure_message: str,
) -> None:
    """Fail closed if a nominally complete mutation retained a transaction."""

    try:
        active = connection.in_transaction()
    except BaseException as exc:
        await _raise_after_mutation_failure(
            connection,
            exc,
            failure_message=failure_message,
        )
    if active:
        await _restore_idle_connection(connection, invalidate=True)
        _raise_ledger_error(failure_message)


def _require_idle(connection: AsyncConnection, *, operation: str) -> None:
    if connection.in_transaction():
        raise DeploymentLedgerError(
            f"{operation} requires an idle AsyncConnection without a caller-owned transaction"
        )


@asynccontextmanager
async def _idle_read(connection: AsyncConnection) -> AsyncIterator[None]:
    """Leave a borrowed async connection idle after an implicit read transaction."""

    _require_idle(connection, operation="deployment ledger verification")
    body_error: BaseException | None = None
    body_state: Any = None
    try:
        yield
    except BaseException as exc:
        body_error = exc
        body_state = _exception_state(exc)
        raise
    finally:
        try:
            if connection.in_transaction():
                await _shielded_call(connection.rollback)
        except BaseException as exc:
            await _invalidate(connection)
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger verification failed (details redacted)")


def _raise_ledger_error(message: str) -> NoReturn:
    _raise_detached_controller_error(DeploymentLedgerError(message))


@dataclass(frozen=True)
class AsyncPostgresAdvisoryLock:
    """Hold a session-level PostgreSQL advisory lock on one async connection."""

    connectable: AsyncPostgresConnectable
    namespace: str = "pgviewkit-controller-v1"

    def __post_init__(self) -> None:
        _require_async_connectable(self.connectable)

    def _key(self, pipeline_name: str) -> int:
        digest = hashlib.blake2b(
            f"{self.namespace}:{pipeline_name}".encode(),
            digest_size=8,
        ).digest()
        return int.from_bytes(digest, "big", signed=True)

    @asynccontextmanager
    async def _acquire(
        self,
        pipeline_name: str,
        *,
        shared: bool,
    ) -> AsyncIterator[AsyncConnection]:
        key = self._key(pipeline_name)
        acquire_function = "pg_try_advisory_lock_shared" if shared else "pg_try_advisory_lock"
        release_function = "pg_advisory_unlock_shared" if shared else "pg_advisory_unlock"
        body_error: BaseException | None = None
        body_state: Any = None
        acquired = False
        connection: AsyncConnection | None = None
        try:
            async with _connection(self.connectable) as connection:
                _require_idle(connection, operation="advisory lock acquisition")
                try:
                    acquired = bool(
                        (
                            await connection.execute(
                                text(f"SELECT {acquire_function}(:key)"),
                                {"key": key},
                            )
                        ).scalar_one()
                    )
                    # End SQLAlchemy's implicit transaction.  The advisory lock
                    # is session scoped and remains held, while the same
                    # connection becomes available for an explicit ledger
                    # transaction.
                    await connection.commit()
                except BaseException as exc:

                    async def poison_acquisition() -> None:
                        with suppress(BaseException):
                            await _rollback_if_active(connection)
                        await _invalidate(connection)

                    await _shielded_call(poison_acquisition)
                    if not isinstance(exc, Exception):
                        raise
                    del exc
                    _raise_detached_controller_error(
                        ControllerOwnershipError(
                            "controller lock acquisition failed (details redacted)"
                        )
                    )
                if not acquired:
                    message = (
                        f"pipeline {pipeline_name!r} is being changed by a controller"
                        if shared
                        else f"another controller owns pipeline {pipeline_name!r}"
                    )
                    raise ControllerOwnershipError(message)
                try:
                    yield connection
                except BaseException as exc:
                    body_error = exc
                    body_state = _exception_state(exc)
                    raise
                finally:
                    if acquired:
                        try:

                            async def release_lock() -> None:
                                await _rollback_if_active(connection)
                                released = bool(
                                    (
                                        await connection.execute(
                                            text(f"SELECT {release_function}(:key)"),
                                            {"key": key},
                                        )
                                    ).scalar_one()
                                )
                                if not released:
                                    raise RuntimeError("advisory unlock returned false")
                                await connection.commit()

                            await _shielded_call(release_lock)
                        except BaseException as exc:

                            async def poison_release() -> None:
                                with suppress(BaseException):
                                    await _rollback_if_active(connection)
                                await _invalidate(connection)

                            await _shielded_call(poison_release)
                            if body_error is None:
                                if not isinstance(exc, Exception):
                                    raise
                                del exc
                                _raise_detached_controller_error(
                                    ControllerOwnershipError(
                                        "controller lock release failed (details redacted)"
                                    )
                                )
        except ControllerOwnershipError:
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            raise
        except BaseException as exc:
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            if connection is not None:
                await _invalidate(connection)
            if not isinstance(exc, Exception):
                raise
            del exc
            phase = "release" if acquired else "acquisition"
            _raise_detached_controller_error(
                ControllerOwnershipError(f"controller lock {phase} failed (details redacted)")
            )

    @asynccontextmanager
    async def acquire(self, pipeline_name: str) -> AsyncIterator[None]:
        async with self._acquire(pipeline_name, shared=False):
            yield

    @asynccontextmanager
    async def acquire_shared(self, pipeline_name: str) -> AsyncIterator[None]:
        async with self._acquire(pipeline_name, shared=True):
            yield

    @asynccontextmanager
    async def acquire_connection(
        self,
        pipeline_name: str,
    ) -> AsyncIterator[AsyncConnection]:
        async with self._acquire(pipeline_name, shared=False) as connection:
            yield connection

    @asynccontextmanager
    async def acquire_shared_connection(
        self,
        pipeline_name: str,
    ) -> AsyncIterator[AsyncConnection]:
        async with self._acquire(pipeline_name, shared=True) as connection:
            yield connection


@dataclass(frozen=True)
class AsyncPostgresDeploymentLedger:
    """Native-async generation CAS and physical CDC ownership ledger."""

    connectable: AsyncPostgresConnectable
    schema: str = "pgviewkit_control"
    table: str = "deployment_ledger"
    ownership_table: str = "cdc_source_ownership"
    operations_table: str = "deployment_operations"
    receipts_table: str = "deployment_operation_receipts"
    metadata_table: str = "control_schema_metadata"

    def __post_init__(self) -> None:
        _require_async_connectable(self.connectable)

    @property
    def _sync_shape(self) -> PostgresDeploymentLedger:
        # SQL rendering and identifier validation are pure and shared with the
        # synchronous implementation.  The connectable is never used here.
        return PostgresDeploymentLedger(
            self.connectable,
            schema=self.schema,
            table=self.table,
            ownership_table=self.ownership_table,
            operations_table=self.operations_table,
            receipts_table=self.receipts_table,
            metadata_table=self.metadata_table,
        )

    def _sync_bound(self, connection: Any) -> PostgresDeploymentLedger:
        return PostgresDeploymentLedger(
            _BorrowedSyncConnectable(connection),
            schema=self.schema,
            table=self.table,
            ownership_table=self.ownership_table,
            operations_table=self.operations_table,
            receipts_table=self.receipts_table,
            metadata_table=self.metadata_table,
        )

    @property
    def qualified_table(self) -> str:
        return self._sync_shape.qualified_table

    @property
    def qualified_ownership_table(self) -> str:
        return self._sync_shape.qualified_ownership_table

    @property
    def qualified_operations_table(self) -> str:
        return self._sync_shape.qualified_operations_table

    @property
    def qualified_receipts_table(self) -> str:
        return self._sync_shape.qualified_receipts_table

    @property
    def qualified_metadata_table(self) -> str:
        return self._sync_shape.qualified_metadata_table

    @property
    def qualified_revisions_table(self) -> str:
        return self._sync_shape.qualified_revisions_table

    @property
    def schema_checksum(self) -> str:
        return self._sync_shape.schema_checksum

    @property
    def schema_version(self) -> int:
        return self._sync_shape.schema_version

    @property
    def setup_sql(self) -> str:
        return self._sync_shape.setup_sql

    @property
    def setup_statements(self) -> tuple[str, ...]:
        return self._sync_shape.setup_statements

    @property
    def migration_statements(self) -> tuple[str, ...]:
        return self._sync_shape.migration_statements

    @staticmethod
    def _validate_expected_pipeline_ids(
        postgres_pipeline_ids: tuple[int, ...],
    ) -> tuple[int, ...]:
        return PostgresDeploymentLedger._validate_expected_pipeline_ids(postgres_pipeline_ids)

    @staticmethod
    async def _rollback(
        transaction: Any,
        connection: AsyncConnection,
    ) -> None:
        try:
            if transaction.is_active:
                await _shielded_call(transaction.rollback)
        except BaseException:
            # A failed rollback leaves transaction/session ownership
            # uncertain. Poison the borrowed or owned connection without
            # masking the primary body/cancellation error.
            await _invalidate(connection)

    @staticmethod
    def _backend_identity(
        backend_id: Any,
        backend_version: Any,
        *,
        error_type: type[DeploymentLedgerError] = DeploymentLedgerError,
    ) -> BackendPipelineIdentity | None:
        if (backend_id is None) != (backend_version is None):
            raise error_type("deployment ledger has an incomplete backend id/version")
        if backend_id is None:
            return None
        try:
            if not isinstance(backend_version, int) or isinstance(backend_version, bool):
                raise ValueError
            return BackendPipelineIdentity(
                pipeline_id=str(backend_id),
                pipeline_version=backend_version,
            )
        except (TypeError, ValueError):
            raise error_type("deployment ledger has an invalid backend id/version") from None

    async def _require_schema_version(self, connection: AsyncConnection) -> None:
        await connection.run_sync(
            lambda sync_connection: self._sync_bound(sync_connection)._require_schema_version(
                sync_connection
            )
        )

    @staticmethod
    def _transition_from_row(
        row: Any,
        *,
        source_backend_identity: BackendPipelineIdentity | None,
    ) -> DeploymentTransition:
        return PostgresDeploymentLedger._transition_from_row(
            row,
            source_backend_identity=source_backend_identity,
        )

    async def _run_sync_mutation(
        self,
        connection: AsyncConnection,
        callback: Callable[[Any], T],
        *,
        failure_message: str,
    ) -> T:
        """Run one greenlet-adapted ledger mutation to a certain outcome."""

        try:
            result = await _shielded_call(lambda: connection.run_sync(callback))
        except BaseException as exc:
            await _raise_after_mutation_failure(
                connection,
                exc,
                failure_message=failure_message,
            )
        await _require_idle_after_mutation(
            connection,
            failure_message=failure_message,
        )
        return result

    async def inspect_transition(
        self,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Return read-only recovery authority for one logical pipeline."""

        async with _connection(self.connectable) as connection:
            return await self.inspect_transition_on_connection(
                connection,
                pipeline_name,
            )

    async def inspect_transition_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
    ) -> DeploymentTransition | None:
        """Inspect recovery authority without nesting a second checkout."""

        if not isinstance(connection, AsyncConnection):
            raise TypeError(
                "inspect_transition_on_connection requires a SQLAlchemy AsyncConnection"
            )
        async with _idle_read(connection):
            return await connection.run_sync(
                lambda sync_connection: self._sync_bound(
                    sync_connection
                ).inspect_transition_on_connection(
                    sync_connection,
                    pipeline_name,
                )
            )

    async def inspect_completion(
        self,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        async with _connection(self.connectable) as connection:
            return await self.inspect_completion_on_connection(connection, operation_id)

    async def inspect_completion_on_connection(
        self,
        connection: AsyncConnection,
        operation_id: str,
    ) -> DeploymentCompletionReceipt | None:
        if not isinstance(connection, AsyncConnection):
            raise TypeError(
                "inspect_completion_on_connection requires a SQLAlchemy AsyncConnection"
            )
        async with _idle_read(connection):
            return await connection.run_sync(
                lambda sync_connection: self._sync_bound(
                    sync_connection
                )._inspect_completion_on_connection(sync_connection, operation_id)
            )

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
        async with _connection(self.connectable) as connection:
            return await self.begin_transition_on_connection(
                connection,
                pipeline_name,
                phase,
                target_generation,
                target_manifest_hash,
                source_generation=source_generation,
                source_manifest_hash=source_manifest_hash,
                source_postgres_pipeline_ids=source_postgres_pipeline_ids,
                target_postgres_pipeline_ids=target_postgres_pipeline_ids,
                operation_kind=operation_kind,
                operation_id=operation_id,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            )

    async def begin_transition_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        phase: DeploymentPhase,
        target_generation: int,
        target_manifest_hash: str,
        **options: Any,
    ) -> DeploymentTransition:
        if not isinstance(connection, AsyncConnection):
            raise TypeError("begin_transition_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment transition admission")
        return await self._run_sync_mutation(
            connection,
            lambda sync_connection: self._sync_bound(sync_connection).begin_transition(
                pipeline_name,
                phase,
                target_generation,
                target_manifest_hash,
                **options,
            ),
            failure_message="deployment transition admission failed (details redacted)",
        )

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
        async with _connection(self.connectable) as connection:
            return await self.advance_transition_on_connection(
                connection,
                pipeline_name,
                operation_id,
                checkpoint,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                target_backend_identity=target_backend_identity,
            )

    async def advance_transition_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        operation_id: str,
        checkpoint: DeploymentCheckpoint,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        target_backend_identity: BackendPipelineIdentity | None = None,
    ) -> DeploymentTransition:
        if not isinstance(connection, AsyncConnection):
            raise TypeError(
                "advance_transition_on_connection requires a SQLAlchemy AsyncConnection"
            )
        _require_idle(connection, operation="deployment transition checkpoint")
        return await self._run_sync_mutation(
            connection,
            lambda sync_connection: self._sync_bound(sync_connection).advance_transition(
                pipeline_name,
                operation_id,
                checkpoint,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
                target_backend_identity=target_backend_identity,
            ),
            failure_message="deployment transition update failed (details redacted)",
        )

    async def poison_transition(
        self,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        async with _connection(self.connectable) as connection:
            return await self.poison_transition_on_connection(
                connection,
                pipeline_name,
                operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            )

    async def poison_transition_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        operation_id: str,
        *,
        expected_owner_epoch: int,
        expected_state_epoch: int,
    ) -> DeploymentTransition:
        if not isinstance(connection, AsyncConnection):
            raise TypeError("poison_transition_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment transition poison")
        return await self._run_sync_mutation(
            connection,
            lambda sync_connection: self._sync_bound(sync_connection).poison_transition(
                pipeline_name,
                operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            ),
            failure_message="deployment transition poison failed (details redacted)",
        )

    @asynccontextmanager
    async def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[DeploymentAdmission]:
        body_error: BaseException | None = None
        body_state: Any = None
        try:
            async with (
                _connection(self.connectable) as connection,
                self.admit_on_connection(
                    connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                ) as admission,
            ):
                try:
                    yield admission
                except BaseException as exc:
                    body_error = exc
                    body_state = _exception_state(exc)
                    raise
        except (
            ControllerDriftError,
            ControllerOwnershipError,
            DeploymentLedgerError,
        ):
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            raise
        except BaseException as exc:
            if body_error is not None:
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger admission failed (details redacted)")

    @asynccontextmanager
    async def admit_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[DeploymentAdmission]:
        """Native-async parity for the v3 epoch-fenced receipt finalizer."""

        if not isinstance(connection, AsyncConnection):
            raise TypeError("admit_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment ledger admission")
        generation, manifest_hash = PostgresDeploymentLedger._validate_transition_target(
            generation,
            manifest_hash,
        )
        target_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        try:
            transaction = await _shielded_call(connection.begin)
        except BaseException as exc:
            await _raise_after_mutation_failure(
                connection,
                exc,
                failure_message="deployment ledger admission failed (details redacted)",
            )
        body_error: BaseException | None = None
        body_state: Any = None
        try:
            await self._require_schema_version(connection)
            prelock_rows = tuple(
                (
                    await connection.execute(
                        text(
                            "SELECT pipeline_id "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .all()
            )
            prelock_ids = self._validate_expected_pipeline_ids(
                tuple(int(item["pipeline_id"]) for item in prelock_rows)
            )
            locked_source_ids = tuple(sorted(set(prelock_ids).union(target_ids)))
            for pipeline_id in locked_source_ids:
                signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                await connection.execute(
                    text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                    {"pipeline_id": signed_id},
                )
            row = (
                (
                    await connection.execute(
                        text(
                            "SELECT schema_version, generation, manifest_hash, "
                            "backend_pipeline_id, backend_pipeline_version, "
                            "admission_state, state_epoch, decommissioned "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .one_or_none()
            )
            owned_rows = tuple(
                (
                    await connection.execute(
                        text(
                            "SELECT schema_version, pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .all()
            )
            operation_row = (
                (
                    await connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .one_or_none()
            )
            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
            current_ids = tuple(sorted(int(item["pipeline_id"]) for item in owned_rows))
            current_backend_identity = self._backend_identity(
                None if row is None else row["backend_pipeline_id"],
                None if row is None else row["backend_pipeline_version"],
            )
            current_head_epoch = None if row is None else int(row["state_epoch"])
            current_state = None if row is None else DeploymentPhase(str(row["admission_state"]))
            if current_ids != prelock_ids:
                raise ControllerDriftError(
                    "PostgreSQL CDC ownership changed while source locks were acquired"
                )
            if row is not None and row["schema_version"] != CONTROL_SCHEMA_VERSION:
                raise DeploymentLedgerError("deployment ledger row schema version is unsupported")
            if any(item["schema_version"] != CONTROL_SCHEMA_VERSION for item in owned_rows):
                raise DeploymentLedgerError("deployment ownership schema version is unsupported")
            if current_generation is None and current_ids:
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership exists without a deployment ledger row"
                )
            if current_generation is not None and (
                current_backend_identity is None
                or any(
                    int(item["generation"]) != current_generation
                    or str(item["manifest_hash"]) != current_hash
                    for item in owned_rows
                )
            ):
                raise DeploymentLedgerError("deployment head and ownership disagree")
            if row is not None and (
                bool(row["decommissioned"]) or current_state is DeploymentPhase.DECOMMISSIONED
            ):
                raise StaleDeploymentGenerationError(
                    f"pipeline {pipeline_name!r} was permanently decommissioned"
                )
            if current_generation is not None and generation < current_generation:
                raise StaleDeploymentGenerationError(
                    f"deployment generation {generation} is older than applied "
                    f"generation {current_generation} for pipeline {pipeline_name!r}"
                )
            if current_generation == generation and current_hash != manifest_hash:
                raise DeploymentGenerationConflictError(
                    f"deployment generation {generation} was reused with a different "
                    f"manifest for pipeline {pipeline_name!r}"
                )
            for pipeline_id in target_ids:
                owner = (
                    (
                        await connection.execute(
                            text(
                                "SELECT pipeline_name "
                                f"FROM {self.qualified_ownership_table} "
                                "WHERE pipeline_id = :pipeline_id FOR UPDATE"
                            ),
                            {"pipeline_id": pipeline_id},
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if owner is not None and str(owner["pipeline_name"]) != pipeline_name:
                    raise ControllerOwnershipError(
                        "a PostgreSQL CDC source identity is owned by another pipeline"
                    )

            transition = (
                None
                if operation_row is None
                else self._transition_from_row(
                    operation_row,
                    source_backend_identity=current_backend_identity,
                )
            )
            idempotent = (
                current_generation == generation
                and current_hash == manifest_hash
                and current_ids == target_ids
                and current_state is DeploymentPhase.SERVING
                and transition is None
            )
            if idempotent:
                admission = DeploymentAdmission(
                    apply_required=False,
                    current_generation=current_generation,
                    current_manifest_hash=current_hash,
                    current_postgres_pipeline_ids=current_ids,
                    current_backend_identity=current_backend_identity,
                )
            else:
                if (
                    transition is None
                    or transition.phase is not DeploymentPhase.APPLYING
                    or transition.operation_kind
                    not in {
                        DeploymentOperationKind.APPLY,
                        DeploymentOperationKind.RESNAPSHOT,
                    }
                    or transition.target_generation != generation
                    or transition.target_manifest_hash != manifest_hash
                    or transition.target_postgres_pipeline_ids != target_ids
                    or transition.source_generation != current_generation
                    or transition.source_manifest_hash != current_hash
                    or transition.source_postgres_pipeline_ids != current_ids
                    or transition.owner_epoch is None
                    or transition.state_epoch is None
                    or current_state not in {None, DeploymentPhase.APPLYING}
                ):
                    raise ControllerDriftError(
                        "deployment apply has no exact epoch-fenced transition intent"
                    )
                expected_checkpoint = (
                    DeploymentCheckpoint.RESET_VERIFIED
                    if transition.operation_kind is DeploymentOperationKind.RESNAPSHOT
                    else DeploymentCheckpoint.INTENT_RECORDED
                )
                if transition.checkpoint is not expected_checkpoint:
                    raise ControllerDriftError(
                        "deployment apply transition is not at its required checkpoint"
                    )
                admission = DeploymentAdmission(
                    apply_required=True,
                    current_generation=current_generation,
                    current_manifest_hash=current_hash,
                    current_postgres_pipeline_ids=current_ids,
                    current_backend_identity=current_backend_identity,
                    operation_id=transition.operation_id,
                    operation_kind=transition.operation_kind,
                    owner_epoch=transition.owner_epoch,
                    state_epoch=transition.state_epoch,
                )

            try:
                yield admission
            except BaseException as exc:
                body_error = exc
                body_state = _exception_state(exc)
                if (
                    admission._poison_on_abort
                    and admission.operation_id is not None
                    and admission.owner_epoch is not None
                    and admission.state_epoch is not None
                ):

                    async def finalize_poison() -> None:
                        poisoned = await connection.execute(
                            text(
                                f"UPDATE {self.qualified_operations_table} "
                                "SET phase = 'poisoned', state_epoch = state_epoch + 1, "
                                "updated_at = CURRENT_TIMESTAMP "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "operation_id": admission.operation_id,
                                "owner_epoch": admission.owner_epoch,
                                "state_epoch": admission.state_epoch,
                            },
                        )
                        if poisoned.rowcount != 1:
                            raise ControllerDriftError("deployment abort poison CAS was lost")
                        if row is not None:
                            head_poisoned = await connection.execute(
                                text(
                                    f"UPDATE {self.qualified_table} "
                                    "SET admission_state = 'poisoned', "
                                    "state_epoch = state_epoch + 1 "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND state_epoch = :state_epoch"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "state_epoch": current_head_epoch,
                                },
                            )
                            if head_poisoned.rowcount != 1:
                                raise ControllerDriftError(
                                    "deployment abort head poison CAS was lost"
                                )
                        await transaction.commit()

                    await _shielded_call(finalize_poison)
                else:
                    await self._rollback(transaction, connection)
                raise
            else:

                async def finalize_admission() -> None:
                    if admission.apply_required:
                        target_backend_identity = admission.target_backend_identity
                        if target_backend_identity is None:
                            raise DeploymentLedgerError(
                                "backend id/version was not recorded before ledger commit"
                            )
                        assert admission.operation_id is not None
                        assert admission.owner_epoch is not None
                        assert admission.state_epoch is not None
                        verified = await connection.execute(
                            text(
                                f"UPDATE {self.qualified_operations_table} "
                                "SET checkpoint = 'backend_verified', "
                                "target_backend_pipeline_id = :backend_pipeline_id, "
                                "target_backend_pipeline_version = :backend_pipeline_version, "
                                "state_epoch = state_epoch + 1, "
                                "updated_at = CURRENT_TIMESTAMP "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch "
                                "AND phase = 'applying' AND checkpoint = :checkpoint"
                            ),
                            {
                                "backend_pipeline_id": target_backend_identity.pipeline_id,
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                                "pipeline_name": pipeline_name,
                                "operation_id": admission.operation_id,
                                "owner_epoch": admission.owner_epoch,
                                "state_epoch": admission.state_epoch,
                                "checkpoint": (
                                    DeploymentCheckpoint.RESET_VERIFIED.value
                                    if admission.operation_kind
                                    is DeploymentOperationKind.RESNAPSHOT
                                    else DeploymentCheckpoint.INTENT_RECORDED.value
                                ),
                            },
                        )
                        if verified.rowcount != 1:
                            raise ControllerDriftError(
                                "backend verification checkpoint CAS was lost"
                            )
                        await connection.execute(
                            text(
                                f"INSERT INTO {self.qualified_revisions_table} "
                                "(pipeline_name, generation, manifest_hash, "
                                "postgres_pipeline_ids, backend_pipeline_id, "
                                "backend_pipeline_version) VALUES "
                                "(:pipeline_name, :generation, :manifest_hash, :pipeline_ids, "
                                ":backend_pipeline_id, :backend_pipeline_version) "
                                "ON CONFLICT DO NOTHING"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "manifest_hash": manifest_hash,
                                "pipeline_ids": list(target_ids),
                                "backend_pipeline_id": target_backend_identity.pipeline_id,
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                            },
                        )
                        revision = (
                            (
                                await connection.execute(
                                    text(
                                        "SELECT manifest_hash, postgres_pipeline_ids "
                                        f"FROM {self.qualified_revisions_table} "
                                        "WHERE pipeline_name = :pipeline_name "
                                        "AND generation = :generation "
                                        "AND backend_pipeline_id = :backend_pipeline_id "
                                        "AND backend_pipeline_version = :backend_pipeline_version"
                                    ),
                                    {
                                        "pipeline_name": pipeline_name,
                                        "generation": generation,
                                        "backend_pipeline_id": (
                                            target_backend_identity.pipeline_id
                                        ),
                                        "backend_pipeline_version": (
                                            target_backend_identity.pipeline_version
                                        ),
                                    },
                                )
                            )
                            .mappings()
                            .one_or_none()
                        )
                        if (
                            revision is None
                            or str(revision["manifest_hash"]) != manifest_hash
                            or tuple(
                                sorted(
                                    int(item) for item in (revision["postgres_pipeline_ids"] or ())
                                )
                            )
                            != target_ids
                        ):
                            raise ControllerDriftError(
                                "immutable deployment revision conflicts with target"
                            )
                        if row is None:
                            await connection.execute(
                                text(
                                    f"INSERT INTO {self.qualified_table} "
                                    "(pipeline_name, schema_version, generation, manifest_hash, "
                                    "backend_pipeline_id, backend_pipeline_version, "
                                    "admission_state, state_epoch, decommissioned) VALUES "
                                    "(:pipeline_name, :schema_version, :generation, "
                                    ":manifest_hash, :backend_pipeline_id, "
                                    ":backend_pipeline_version, 'serving', 1, FALSE)"
                                ),
                                {
                                    "pipeline_name": pipeline_name,
                                    "schema_version": CONTROL_SCHEMA_VERSION,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                    "backend_pipeline_id": target_backend_identity.pipeline_id,
                                    "backend_pipeline_version": (
                                        target_backend_identity.pipeline_version
                                    ),
                                },
                            )
                        else:
                            updated_head = await connection.execute(
                                text(
                                    f"UPDATE {self.qualified_table} SET "
                                    "generation = :generation, manifest_hash = :manifest_hash, "
                                    "backend_pipeline_id = :backend_pipeline_id, "
                                    "backend_pipeline_version = :backend_pipeline_version, "
                                    "admission_state = 'serving', "
                                    "state_epoch = state_epoch + 1, decommissioned = FALSE, "
                                    "applied_at = CURRENT_TIMESTAMP "
                                    "WHERE pipeline_name = :pipeline_name "
                                    "AND admission_state = 'applying' "
                                    "AND state_epoch = :state_epoch"
                                ),
                                {
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                    "backend_pipeline_id": target_backend_identity.pipeline_id,
                                    "backend_pipeline_version": (
                                        target_backend_identity.pipeline_version
                                    ),
                                    "pipeline_name": pipeline_name,
                                    "state_epoch": current_head_epoch,
                                },
                            )
                            if updated_head.rowcount != 1:
                                raise ControllerDriftError(
                                    "deployment head finalization CAS was lost"
                                )
                        for pipeline_id in target_ids:
                            await connection.execute(
                                text(
                                    f"INSERT INTO {self.qualified_ownership_table} "
                                    "(pipeline_id, schema_version, pipeline_name, generation, "
                                    "manifest_hash, claimed_at) VALUES "
                                    "(:pipeline_id, :schema_version, :pipeline_name, "
                                    ":generation, :manifest_hash, CURRENT_TIMESTAMP) "
                                    "ON CONFLICT (pipeline_id) DO UPDATE SET "
                                    "pipeline_name = EXCLUDED.pipeline_name, "
                                    "generation = EXCLUDED.generation, "
                                    "manifest_hash = EXCLUDED.manifest_hash, "
                                    "claimed_at = EXCLUDED.claimed_at"
                                ),
                                {
                                    "pipeline_id": pipeline_id,
                                    "schema_version": CONTROL_SCHEMA_VERSION,
                                    "pipeline_name": pipeline_name,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                },
                            )
                        for pipeline_id in set(current_ids).difference(target_ids):
                            await connection.execute(
                                text(
                                    f"DELETE FROM {self.qualified_ownership_table} "
                                    "WHERE pipeline_id = :pipeline_id "
                                    "AND pipeline_name = :pipeline_name"
                                ),
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                },
                            )
                        terminal_result = admission.terminal_result
                        if terminal_result is None:
                            raise DeploymentLedgerError(
                                "deployment result was not recorded before ledger commit"
                            )
                        assert transition is not None
                        assert admission.state_epoch is not None
                        terminal_state_epoch = admission.state_epoch + 1
                        await connection.run_sync(
                            lambda sync_connection: self._sync_bound(
                                sync_connection
                            )._insert_completion(
                                sync_connection,
                                transition,
                                terminal_state_epoch=terminal_state_epoch,
                                deployment_result=terminal_result,
                            )
                        )
                        deleted_operation = await connection.execute(
                            text(
                                f"DELETE FROM {self.qualified_operations_table} "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND operation_id = :operation_id "
                                "AND owner_epoch = :owner_epoch "
                                "AND state_epoch = :state_epoch "
                                "AND checkpoint = 'backend_verified'"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "operation_id": admission.operation_id,
                                "owner_epoch": admission.owner_epoch,
                                "state_epoch": admission.state_epoch + 1,
                            },
                        )
                        if deleted_operation.rowcount != 1:
                            raise ControllerDriftError(
                                "deployment operation finalization CAS was lost"
                            )
                    else:
                        terminal_result = admission.terminal_result
                        idempotent_transition = admission.idempotent_transition
                        if (terminal_result is None) != (idempotent_transition is None):
                            raise DeploymentLedgerError(
                                "idempotent deployment completion is incomplete"
                            )
                        if terminal_result is not None:
                            assert idempotent_transition is not None
                            assert current_head_epoch is not None
                            await connection.run_sync(
                                lambda sync_connection: self._sync_bound(
                                    sync_connection
                                )._insert_completion(
                                    sync_connection,
                                    idempotent_transition,
                                    terminal_state_epoch=current_head_epoch,
                                    deployment_result=terminal_result,
                                )
                            )
                    await transaction.commit()

                await _shielded_call(finalize_admission)
                await _require_idle_after_mutation(
                    connection,
                    failure_message="deployment ledger admission failed (details redacted)",
                )
        except BaseException as exc:
            if body_error is not None:
                await _restore_idle_connection(
                    connection,
                    invalidate=(
                        not isinstance(exc, _PUBLIC_LEDGER_ERRORS) or _is_redacted_ledger_error(exc)
                    ),
                )
                _raise_preserving_exception_state(
                    body_error,
                    body_state or _exception_state(body_error),
                )
            await _raise_after_mutation_failure(
                connection,
                exc,
                failure_message="deployment ledger admission failed (details redacted)",
            )

    async def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        async with _connection(self.connectable) as connection:
            return await self.verify_on_connection(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            )

    async def verify_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        if not isinstance(connection, AsyncConnection):
            raise TypeError("verify_on_connection requires a SQLAlchemy AsyncConnection")
        async with _idle_read(connection):
            return await connection.run_sync(
                lambda sync_connection: self._sync_bound(sync_connection).verify_on_connection(
                    sync_connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                )
            )

    async def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        async with _connection(self.connectable) as connection:
            return await self.is_decommissioned_on_connection(
                connection,
                pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
                allow_in_progress=allow_in_progress,
            )

    async def is_decommissioned_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        allow_in_progress: bool = False,
    ) -> bool:
        if not isinstance(connection, AsyncConnection):
            raise TypeError("is_decommissioned_on_connection requires a SQLAlchemy AsyncConnection")
        async with _idle_read(connection):
            return await connection.run_sync(
                lambda sync_connection: self._sync_bound(sync_connection).is_decommissioned(
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                    allow_in_progress=allow_in_progress,
                )
            )

    @asynccontextmanager
    async def release(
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
    ) -> AsyncIterator[None]:
        async with (
            _connection(self.connectable) as connection,
            self.release_on_connection(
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
        ):
            yield

    @asynccontextmanager
    async def release_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
        operation_id: str,
        expected_owner_epoch: int,
        expected_state_epoch: int,
        result: DeletionResult,
    ) -> AsyncIterator[None]:
        if not isinstance(connection, AsyncConnection):
            raise TypeError("release_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment ledger release")
        generation, manifest_hash = PostgresDeploymentLedger._validate_transition_target(
            generation,
            manifest_hash,
        )
        operation_id = _validated_operation_id(operation_id)
        if not isinstance(result, DeletionResult) or result.operation_id != operation_id:
            raise DeploymentLedgerError("decommission terminal result has the wrong operation")
        if result.pipeline_name != pipeline_name:
            raise DeploymentLedgerError("decommission terminal result has the wrong pipeline")
        if (
            isinstance(expected_owner_epoch, bool)
            or not isinstance(expected_owner_epoch, int)
            or expected_owner_epoch < 1
            or isinstance(expected_state_epoch, bool)
            or not isinstance(expected_state_epoch, int)
            or expected_state_epoch < 1
        ):
            raise DeploymentLedgerError("decommission finalization epoch is invalid")
        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)

        try:
            transaction = await _shielded_call(connection.begin)
        except BaseException as exc:
            await _raise_after_mutation_failure(
                connection,
                exc,
                failure_message="deployment ledger release failed (details redacted)",
            )

        try:
            await self._require_schema_version(connection)
            for pipeline_id in expected_ids:
                signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                await connection.execute(
                    text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                    {"pipeline_id": signed_id},
                )
            row = (
                (
                    await connection.execute(
                        text(
                            "SELECT schema_version, generation, manifest_hash, "
                            "backend_pipeline_id, backend_pipeline_version, "
                            "admission_state, state_epoch, decommissioned "
                            f"FROM {self.qualified_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .one_or_none()
            )
            ownership_rows = tuple(
                (
                    await connection.execute(
                        text(
                            "SELECT schema_version, pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .all()
            )
            operation_row = (
                (
                    await connection.execute(
                        text(
                            f"SELECT {_DEPLOYMENT_OPERATION_SELECT_COLUMNS} "
                            f"FROM {self.qualified_operations_table} "
                            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .one_or_none()
            )
            revision_row = None
            if row is not None:
                revision_row = (
                    (
                        await connection.execute(
                            text(
                                "SELECT manifest_hash, postgres_pipeline_ids "
                                f"FROM {self.qualified_revisions_table} "
                                "WHERE pipeline_name = :pipeline_name "
                                "AND generation = :generation "
                                "AND backend_pipeline_id = :backend_pipeline_id "
                                "AND backend_pipeline_version = :backend_pipeline_version"
                            ),
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "backend_pipeline_id": row["backend_pipeline_id"],
                                "backend_pipeline_version": row["backend_pipeline_version"],
                            },
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
            observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
            if (
                row is None
                or row["schema_version"] != CONTROL_SCHEMA_VERSION
                or int(row["generation"]) != generation
                or str(row["manifest_hash"]) != manifest_hash
                or row["backend_pipeline_id"] is None
                or row["backend_pipeline_version"] is None
                or bool(row["decommissioned"])
                or str(row["admission_state"]) != DeploymentPhase.DECOMMISSIONING.value
                or observed_ids != expected_ids
                or revision_row is None
                or str(revision_row["manifest_hash"]) != manifest_hash
                or tuple(
                    sorted(int(item) for item in (revision_row["postgres_pipeline_ids"] or ()))
                )
                != expected_ids
                or any(
                    item["schema_version"] != CONTROL_SCHEMA_VERSION
                    or int(item["generation"]) != generation
                    or str(item["manifest_hash"]) != manifest_hash
                    for item in ownership_rows
                )
            ):
                raise ControllerDriftError(
                    "decommission requires the exact ledger and ownership admission"
                )
            transition = (
                None
                if operation_row is None
                else self._transition_from_row(
                    operation_row,
                    source_backend_identity=self._backend_identity(
                        row["backend_pipeline_id"],
                        row["backend_pipeline_version"],
                    ),
                )
            )
            if (
                transition is None
                or transition.operation_kind is not DeploymentOperationKind.DECOMMISSION
                or transition.phase is not DeploymentPhase.DECOMMISSIONING
                or transition.checkpoint is not DeploymentCheckpoint.BACKEND_VERIFIED
                or transition.operation_id != operation_id
                or transition.owner_epoch != expected_owner_epoch
                or transition.state_epoch != expected_state_epoch
                or transition.source_generation != generation
                or transition.source_manifest_hash != manifest_hash
                or transition.source_postgres_pipeline_ids != expected_ids
                or transition.target_generation != generation
                or transition.target_manifest_hash != manifest_hash
                or transition.target_postgres_pipeline_ids
                or transition.target_backend_identity is not None
            ):
                raise ControllerDriftError("decommission has no exact completed durable transition")
        except BaseException as exc:
            await _raise_after_mutation_failure(
                connection,
                exc,
                failure_message="deployment ledger release failed (details redacted)",
            )

        body_error: BaseException | None = None
        body_state: Any = None
        try:
            yield
        except BaseException as exc:
            body_error = exc
            body_state = _exception_state(exc)
            await _restore_idle_connection(connection, invalidate=False)
            _raise_preserving_exception_state(body_error, body_state)
        else:

            async def finalize_release() -> None:
                await connection.execute(
                    text(
                        f"DELETE FROM {self.qualified_ownership_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": pipeline_name},
                )
                updated = await connection.execute(
                    text(
                        f"UPDATE {self.qualified_table} "
                        "SET decommissioned = TRUE, admission_state = 'decommissioned', "
                        "state_epoch = state_epoch + 1, applied_at = CURRENT_TIMESTAMP "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND generation = :generation "
                        "AND manifest_hash = :manifest_hash "
                        "AND admission_state = 'decommissioning' "
                        "AND state_epoch = :state_epoch "
                        "AND decommissioned = FALSE"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "generation": generation,
                        "manifest_hash": manifest_hash,
                        "state_epoch": int(row["state_epoch"]),
                    },
                )
                if updated.rowcount != 1:
                    raise ControllerDriftError(
                        "decommission ledger release lost its exact admission"
                    )
                assert transition is not None
                await connection.run_sync(
                    lambda sync_connection: self._sync_bound(sync_connection)._insert_completion(
                        sync_connection,
                        transition,
                        terminal_state_epoch=expected_state_epoch,
                        deletion_result=result,
                    )
                )
                deleted_operation = await connection.execute(
                    text(
                        f"DELETE FROM {self.qualified_operations_table} "
                        "WHERE pipeline_name = :pipeline_name "
                        "AND operation_id = :operation_id "
                        "AND owner_epoch = :owner_epoch "
                        "AND state_epoch = :state_epoch "
                        "AND checkpoint = 'backend_verified'"
                    ),
                    {
                        "pipeline_name": pipeline_name,
                        "operation_id": transition.operation_id,
                        "owner_epoch": expected_owner_epoch,
                        "state_epoch": expected_state_epoch,
                    },
                )
                if deleted_operation.rowcount != 1:
                    raise ControllerDriftError(
                        "decommission transition was lost before tombstone commit"
                    )
                await transaction.commit()

            try:
                await _shielded_call(finalize_release)
            except BaseException as exc:
                await _raise_after_mutation_failure(
                    connection,
                    exc,
                    failure_message="deployment ledger release failed (details redacted)",
                )
            await _require_idle_after_mutation(
                connection,
                failure_message="deployment ledger release failed (details redacted)",
            )


__all__ = [
    "AsyncPostgresAdvisoryLock",
    "AsyncPostgresConnectable",
    "AsyncPostgresDeploymentLedger",
]
