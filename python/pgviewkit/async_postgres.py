"""Native-async PostgreSQL control-plane primitives.

These classes are deliberately SQLAlchemy-async-only.  They never route an
``AsyncEngine`` or ``AsyncConnection`` through a worker thread, never dispose
caller-owned engines, and never close caller-owned connections.
"""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from types import TracebackType
from typing import Any, NoReturn, TypeVar, cast

import anyio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .backend import BackendPipelineIdentity
from .controller import (
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    PostgresDeploymentLedger,
    StaleDeploymentGenerationError,
    _exception_state,
    _raise_detached_controller_error,
    _raise_preserving_exception_state,
)

AsyncPostgresConnectable = AsyncEngine | AsyncConnection
T = TypeVar("T")


async def _shielded_call(function: Callable[[], Awaitable[T]]) -> T:
    """Finish one dispatched async protocol operation before cancellation.

    AnyIO cancellation scopes shield cancellation raised by AnyIO.  A direct
    ``asyncio.Task.cancel()`` can still interrupt an await in the host task, so
    cleanup and commit operations are owned by a shielded child task and the
    host defers cancellation until that child reports completion.
    """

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
        exception = cast(BaseException, value)
        raise exception.with_traceback(traceback)
    return cast(T, value)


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
        )

    @property
    def qualified_table(self) -> str:
        return self._sync_shape.qualified_table

    @property
    def qualified_ownership_table(self) -> str:
        return self._sync_shape.qualified_ownership_table

    @property
    def setup_sql(self) -> str:
        return self._sync_shape.setup_sql

    @property
    def setup_statements(self) -> tuple[str, ...]:
        return self._sync_shape.setup_statements

    @staticmethod
    def _validate_expected_pipeline_ids(
        postgres_pipeline_ids: tuple[int, ...],
    ) -> tuple[int, ...]:
        return PostgresDeploymentLedger._validate_expected_pipeline_ids(postgres_pipeline_ids)

    @staticmethod
    async def _rollback(transaction: Any) -> None:
        try:
            if transaction.is_active:
                await _shielded_call(transaction.rollback)
        except BaseException:
            pass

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
        """Admit using the exact session that owns the advisory lock."""

        if not isinstance(connection, AsyncConnection):
            raise TypeError("admit_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment ledger admission")
        target_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        select_sql = text(
            "SELECT generation, manifest_hash, backend_pipeline_id, "
            "backend_pipeline_version, decommissioned "
            f"FROM {self.qualified_table} "
            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
        )
        upsert_sql = text(
            f"INSERT INTO {self.qualified_table} "
            "(pipeline_name, generation, manifest_hash, backend_pipeline_id, "
            "backend_pipeline_version, applied_at) "
            "VALUES (:pipeline_name, :generation, :manifest_hash, "
            ":backend_pipeline_id, :backend_pipeline_version, CURRENT_TIMESTAMP) "
            "ON CONFLICT (pipeline_name) DO UPDATE SET "
            "generation = EXCLUDED.generation, "
            "manifest_hash = EXCLUDED.manifest_hash, "
            "backend_pipeline_id = EXCLUDED.backend_pipeline_id, "
            "backend_pipeline_version = EXCLUDED.backend_pipeline_version, "
            "decommissioned = FALSE, "
            "applied_at = EXCLUDED.applied_at"
        )
        select_owned_sql = text(
            "SELECT pipeline_id, generation, manifest_hash "
            f"FROM {self.qualified_ownership_table} "
            "WHERE pipeline_name = :pipeline_name FOR UPDATE"
        )
        select_owner_sql = text(
            "SELECT pipeline_name, generation, manifest_hash "
            f"FROM {self.qualified_ownership_table} "
            "WHERE pipeline_id = :pipeline_id FOR UPDATE"
        )
        upsert_owner_sql = text(
            f"INSERT INTO {self.qualified_ownership_table} "
            "(pipeline_id, pipeline_name, generation, manifest_hash, claimed_at) "
            "VALUES (:pipeline_id, :pipeline_name, :generation, :manifest_hash, "
            "CURRENT_TIMESTAMP) "
            "ON CONFLICT (pipeline_id) DO UPDATE SET "
            "pipeline_name = EXCLUDED.pipeline_name, "
            "generation = EXCLUDED.generation, "
            "manifest_hash = EXCLUDED.manifest_hash, "
            "claimed_at = EXCLUDED.claimed_at"
        )
        delete_owner_sql = text(
            f"DELETE FROM {self.qualified_ownership_table} "
            "WHERE pipeline_id = :pipeline_id AND pipeline_name = :pipeline_name"
        )
        try:
            transaction = await connection.begin()
        except BaseException as exc:
            await _invalidate(connection)
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger transaction failed (details redacted)")
        try:
            try:
                row = (
                    (
                        await connection.execute(
                            select_sql,
                            {"pipeline_name": pipeline_name},
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                owned_rows = tuple(
                    (
                        await connection.execute(
                            select_owned_sql,
                            {"pipeline_name": pipeline_name},
                        )
                    )
                    .mappings()
                    .all()
                )
            except BaseException as exc:
                await self._rollback(transaction)
                await _invalidate(connection)
                if not isinstance(exc, Exception):
                    raise
                del exc
                _raise_ledger_error("deployment ledger read failed (details redacted)")

            current_generation = None if row is None else int(row["generation"])
            current_hash = None if row is None else str(row["manifest_hash"])
            current_decommissioned = False if row is None else bool(row["decommissioned"])
            current_backend_identity = self._backend_identity(
                None if row is None else row["backend_pipeline_id"],
                None if row is None else row["backend_pipeline_version"],
            )
            current_ids = tuple(sorted(int(item["pipeline_id"]) for item in owned_rows))
            if current_generation is None and current_ids:
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership exists without a deployment ledger row"
                )
            if current_generation is not None and any(
                int(item["generation"]) != current_generation
                or str(item["manifest_hash"]) != current_hash
                for item in owned_rows
            ):
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership does not match the deployment ledger"
                )
            if current_generation is not None and generation < current_generation:
                raise StaleDeploymentGenerationError(
                    f"deployment generation {generation} is older than applied "
                    f"generation {current_generation} for pipeline {pipeline_name!r}"
                )
            if current_decommissioned:
                raise StaleDeploymentGenerationError(
                    f"pipeline {pipeline_name!r} was permanently decommissioned"
                )
            if current_generation == generation and current_hash != manifest_hash:
                raise DeploymentGenerationConflictError(
                    f"deployment generation {generation} was reused with a different "
                    f"manifest for pipeline {pipeline_name!r}"
                )
            if current_generation is not None and current_backend_identity is None:
                raise DeploymentLedgerError(
                    "legacy deployment ledger row has no trusted backend id/version"
                )
            try:
                for pipeline_id in sorted(set(current_ids).union(target_ids)):
                    signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                    await connection.execute(
                        text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                        {"pipeline_id": signed_id},
                    )
                for pipeline_id in target_ids:
                    owner = (
                        (
                            await connection.execute(
                                select_owner_sql,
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
            except ControllerOwnershipError:
                raise
            except BaseException as exc:
                await self._rollback(transaction)
                await _invalidate(connection)
                if not isinstance(exc, Exception):
                    raise
                del exc
                _raise_ledger_error("PostgreSQL CDC ownership admission failed (details redacted)")
            if current_generation == generation and current_ids != target_ids:
                raise DeploymentLedgerError(
                    "PostgreSQL CDC ownership does not match the idempotent manifest"
                )

            admission = DeploymentAdmission(
                apply_required=current_generation != generation,
                current_generation=current_generation,
                current_manifest_hash=current_hash,
                current_postgres_pipeline_ids=current_ids,
                current_decommissioned=current_decommissioned,
                current_backend_identity=current_backend_identity,
            )
            try:
                yield admission
            except BaseException:
                await self._rollback(transaction)
                raise
            try:

                async def commit_admission() -> None:
                    if admission.apply_required:
                        target_backend_identity = admission.target_backend_identity
                        if target_backend_identity is None:
                            raise DeploymentLedgerError(
                                "backend id/version was not recorded before ledger commit"
                            )
                        await connection.execute(
                            upsert_sql,
                            {
                                "pipeline_name": pipeline_name,
                                "generation": generation,
                                "manifest_hash": manifest_hash,
                                "backend_pipeline_id": target_backend_identity.pipeline_id,
                                "backend_pipeline_version": (
                                    target_backend_identity.pipeline_version
                                ),
                            },
                        )
                        for pipeline_id in target_ids:
                            await connection.execute(
                                upsert_owner_sql,
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                    "generation": generation,
                                    "manifest_hash": manifest_hash,
                                },
                            )
                        for pipeline_id in set(current_ids).difference(target_ids):
                            await connection.execute(
                                delete_owner_sql,
                                {
                                    "pipeline_id": pipeline_id,
                                    "pipeline_name": pipeline_name,
                                },
                            )
                    await transaction.commit()

                await _shielded_call(commit_admission)
            except BaseException as exc:
                await self._rollback(transaction)
                await _invalidate(connection)
                if not isinstance(exc, Exception):
                    raise
                del exc
                _raise_ledger_error(
                    "deployment ledger update failed after backend deployment "
                    "(details redacted; retry the same manifest)"
                )
        except BaseException:
            await self._rollback(transaction)
            raise

    async def _read_deployment_state(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        *,
        for_update: bool = False,
    ) -> tuple[Any | None, tuple[Any, ...]]:
        suffix = " FOR UPDATE" if for_update else ""
        try:
            row = (
                (
                    await connection.execute(
                        text(
                            "SELECT generation, manifest_hash, backend_pipeline_id, "
                            "backend_pipeline_version, decommissioned "
                            f"FROM {self.qualified_table} "
                            f"WHERE pipeline_name = :pipeline_name{suffix}"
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
                            "SELECT pipeline_id, generation, manifest_hash "
                            f"FROM {self.qualified_ownership_table} "
                            f"WHERE pipeline_name = :pipeline_name{suffix}"
                        ),
                        {"pipeline_name": pipeline_name},
                    )
                )
                .mappings()
                .all()
            )
        except BaseException as exc:
            await _invalidate(connection)
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger verification failed (details redacted)")
        return row, ownership_rows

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
        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        async with _idle_read(connection):
            row, ownership_rows = await self._read_deployment_state(connection, pipeline_name)
            if (
                row is None
                or int(row["generation"]) != generation
                or str(row["manifest_hash"]) != manifest_hash
                or bool(row["decommissioned"])
                or row["backend_pipeline_id"] is None
                or row["backend_pipeline_version"] is None
            ):
                raise ControllerDriftError("deployment ledger does not admit the exact manifest")
            observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
            if observed_ids != expected_ids or any(
                int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
                for item in ownership_rows
            ):
                raise ControllerDriftError(
                    "PostgreSQL CDC ownership does not admit the exact manifest"
                )
            try:
                return BackendPipelineIdentity(
                    pipeline_id=str(row["backend_pipeline_id"]),
                    pipeline_version=int(row["backend_pipeline_version"]),
                )
            except (TypeError, ValueError, OverflowError):
                raise ControllerDriftError(
                    "deployment ledger backend id/version is invalid"
                ) from None

    async def verify(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> BackendPipelineIdentity:
        try:
            async with _connection(self.connectable) as connection:
                return await self.verify_on_connection(
                    connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                )
        except (ControllerDriftError, DeploymentLedgerError):
            raise
        except BaseException as exc:
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger verification failed (details redacted)")

    async def is_decommissioned(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> bool:
        try:
            async with _connection(self.connectable) as connection:
                return await self.is_decommissioned_on_connection(
                    connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                )
        except (ControllerDriftError, DeploymentLedgerError):
            raise
        except BaseException as exc:
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger verification failed (details redacted)")

    async def is_decommissioned_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> bool:
        """Read an exact tombstone on the advisory-lock session.

        The caller owns the connection lifecycle.  The method requires an idle
        session, rolls back only the implicit transaction created by its own
        reads, and never closes the connection.
        """

        if not isinstance(connection, AsyncConnection):
            raise TypeError("is_decommissioned_on_connection requires a SQLAlchemy AsyncConnection")
        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        async with _idle_read(connection):
            row, ownership_rows = await self._read_deployment_state(
                connection,
                pipeline_name,
            )
            if (
                row is None
                or int(row["generation"]) != generation
                or str(row["manifest_hash"]) != manifest_hash
                or row["backend_pipeline_id"] is None
                or row["backend_pipeline_version"] is None
            ):
                raise ControllerDriftError("deployment ledger does not admit the exact manifest")
            observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
            ownership_matches = observed_ids == expected_ids and not any(
                int(item["generation"]) != generation or str(item["manifest_hash"]) != manifest_hash
                for item in ownership_rows
            )
            if bool(row["decommissioned"]):
                if ownership_rows:
                    raise ControllerDriftError(
                        "decommissioned deployment retains PostgreSQL CDC ownership"
                    )
                return True
            if not ownership_matches:
                raise ControllerDriftError(
                    "PostgreSQL CDC ownership does not admit the exact manifest"
                )
            return False

    @asynccontextmanager
    async def release(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[None]:
        body_error: BaseException | None = None
        body_state: Any = None
        try:
            async with (
                _connection(self.connectable) as connection,
                self.release_on_connection(
                    connection,
                    pipeline_name,
                    generation,
                    manifest_hash,
                    postgres_pipeline_ids=postgres_pipeline_ids,
                ),
            ):
                try:
                    yield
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
            _raise_ledger_error("deployment ledger release failed (details redacted)")

    @asynccontextmanager
    async def release_on_connection(
        self,
        connection: AsyncConnection,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
        *,
        postgres_pipeline_ids: tuple[int, ...] = (),
    ) -> AsyncIterator[None]:
        """Tombstone an exact admission on the advisory-lock session."""

        if not isinstance(connection, AsyncConnection):
            raise TypeError("release_on_connection requires a SQLAlchemy AsyncConnection")
        _require_idle(connection, operation="deployment ledger release")
        expected_ids = self._validate_expected_pipeline_ids(postgres_pipeline_ids)
        try:
            transaction = await connection.begin()
        except BaseException as exc:
            await _invalidate(connection)
            if not isinstance(exc, Exception):
                raise
            del exc
            _raise_ledger_error("deployment ledger transaction failed (details redacted)")
        try:
            row, ownership_rows = await self._read_deployment_state(
                connection,
                pipeline_name,
                for_update=True,
            )
            observed_ids = tuple(sorted(int(item["pipeline_id"]) for item in ownership_rows))
            if (
                row is None
                or int(row["generation"]) != generation
                or str(row["manifest_hash"]) != manifest_hash
                or row["backend_pipeline_id"] is None
                or row["backend_pipeline_version"] is None
                or bool(row["decommissioned"])
                or observed_ids != expected_ids
                or any(
                    int(item["generation"]) != generation
                    or str(item["manifest_hash"]) != manifest_hash
                    for item in ownership_rows
                )
            ):
                raise ControllerDriftError(
                    "decommission requires the exact ledger and ownership admission"
                )
            for pipeline_id in expected_ids:
                signed_id = pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)
                await connection.execute(
                    text("SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"),
                    {"pipeline_id": signed_id},
                )
            try:
                yield
            except BaseException:
                await self._rollback(transaction)
                raise
            try:

                async def commit_release() -> None:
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
                            "SET decommissioned = TRUE, applied_at = CURRENT_TIMESTAMP "
                            "WHERE pipeline_name = :pipeline_name "
                            "AND generation = :generation "
                            "AND manifest_hash = :manifest_hash "
                            "AND decommissioned = FALSE"
                        ),
                        {
                            "pipeline_name": pipeline_name,
                            "generation": generation,
                            "manifest_hash": manifest_hash,
                        },
                    )
                    if updated.rowcount != 1:
                        raise ControllerDriftError(
                            "decommission ledger release lost its exact admission"
                        )
                    await transaction.commit()

                await _shielded_call(commit_release)
            except BaseException:
                await self._rollback(transaction)
                await _invalidate(connection)
                raise
        except BaseException:
            await self._rollback(transaction)
            raise


__all__ = [
    "AsyncPostgresAdvisoryLock",
    "AsyncPostgresConnectable",
    "AsyncPostgresDeploymentLedger",
]
