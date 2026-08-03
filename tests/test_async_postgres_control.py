from __future__ import annotations

import asyncio
import contextvars
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import pgviewkit.async_postgres as async_postgres
from pgviewkit._async import (
    AsyncExecutionClosedError,
    AsyncExecutionState,
    AsyncExecutionTimeoutError,
    BoundedSyncRunner,
    complete_async_call,
    run_async_call_with_deadline,
)
from pgviewkit.async_postgres import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
)
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.controller import (
    CONTROL_SCHEMA_VERSION,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresDeploymentLedger,
    StaleDeploymentGenerationError,
)
from pgviewkit.models import DeletionResult, DeploymentResult, PipelineState, PipelineStatus
from tests.integration.conftest import (
    postgres_database_url as _postgres_database_url,
)

postgres_database_url = _postgres_database_url

PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
OTHER_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ac"
MANIFEST = "a" * 64
OTHER_MANIFEST = "b" * 64


async def test_completion_helper_preserves_cancellation_over_late_child_failure() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def fail_late() -> None:
        started.set()
        await release.wait()
        raise RuntimeError("late cleanup failure")

    task = asyncio.create_task(complete_async_call(fail_late))
    await started.wait()
    task.cancel()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task


async def test_native_async_deadline_remains_typed_when_callee_suppresses_cancellation() -> None:
    async def suppress_deadline_cancellation() -> str:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return "late result"

    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await run_async_call_with_deadline(
            suppress_deadline_cancellation,
            timeout_s=0.02,
            operation="suppressed cancellation",
        )
    assert raised.value.operation == "suppressed cancellation"


class _Result:
    def __init__(
        self,
        *,
        scalar: object = None,
        one: Mapping[str, object] | None = None,
        many: tuple[Mapping[str, object], ...] = (),
        rowcount: int = -1,
    ) -> None:
        self._scalar = scalar
        self._one = one
        self._many = many
        self.rowcount = rowcount

    def scalar_one(self) -> object:
        return self._scalar

    def mappings(self) -> _Result:
        return self

    def one_or_none(self) -> Mapping[str, object] | None:
        return self._one

    def one(self) -> Mapping[str, object]:
        assert self._one is not None
        return self._one

    def all(self) -> tuple[Mapping[str, object], ...]:
        return self._many


@dataclass
class _Store:
    deployments: dict[str, dict[str, object]] = field(default_factory=dict)
    ownership: dict[int, dict[str, object]] = field(default_factory=dict)
    operations: dict[str, dict[str, object]] = field(default_factory=dict)
    revisions: dict[tuple[str, int, str, int], dict[str, object]] = field(default_factory=dict)
    receipts: dict[str, dict[str, object]] = field(default_factory=dict)
    locks: dict[int, int] = field(default_factory=dict)
    next_pid: int = 4100


class _Transaction:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.is_active = True
        self._deployments = deepcopy(connection.store.deployments)
        self._ownership = deepcopy(connection.store.ownership)
        self._operations = deepcopy(connection.store.operations)
        self._revisions = deepcopy(connection.store.revisions)
        self._receipts = deepcopy(connection.store.receipts)

    async def commit(self) -> None:
        await self.connection._finish_transaction(commit=True)
        self.is_active = False

    async def rollback(self) -> None:
        await self.connection._finish_transaction(commit=False)
        self.is_active = False
        self.connection.store.deployments = self._deployments
        self.connection.store.ownership = self._ownership
        self.connection.store.operations = self._operations
        self.connection.store.revisions = self._revisions
        self.connection.store.receipts = self._receipts


def _execute_control_sql(
    connection: _Connection,
    sql: str,
    bound: dict[str, object],
) -> _Result:
    store = connection.store
    pipeline_name = str(bound.get("pipeline_name", ""))
    normalized = sql.lstrip()

    if normalized.startswith("SELECT schema_version, schema_checksum, migration_in_progress"):
        return _Result(
            one={
                "schema_version": CONTROL_SCHEMA_VERSION,
                "schema_checksum": PostgresDeploymentLedger(object()).schema_checksum,
                "migration_in_progress": False,
            }
        )
    if "AS catalog_attested" in normalized:
        return _Result(scalar=True)
    if normalized.startswith("SELECT schema_version, generation, manifest_hash"):
        return _Result(one=deepcopy(store.deployments.get(pipeline_name)))
    if normalized.startswith(
        "SELECT backend_pipeline_id, backend_pipeline_version, admission_state, state_epoch"
    ):
        return _Result(one=deepcopy(store.deployments.get(pipeline_name)))
    if normalized.startswith("SELECT schema_version, pipeline_id, generation, manifest_hash"):
        rows = tuple(
            {"pipeline_id": pipeline_id, **deepcopy(row)}
            for pipeline_id, row in store.ownership.items()
            if row["pipeline_name"] == pipeline_name
        )
        return _Result(many=rows)
    if normalized.startswith("SELECT pipeline_id"):
        rows = tuple(
            {"pipeline_id": pipeline_id}
            for pipeline_id, row in store.ownership.items()
            if row["pipeline_name"] == pipeline_name
        )
        return _Result(many=rows)
    if normalized.startswith("SELECT pipeline_name"):
        return _Result(one=deepcopy(store.ownership.get(int(bound["pipeline_id"]))))
    if normalized.startswith("SELECT operation_id") and "operation_receipts" in normalized:
        operation_id = str(bound["operation_id"])
        row = store.receipts.get(operation_id)
        return _Result(one=None if row is None else {"operation_id": operation_id})
    if normalized.startswith("SELECT operation_id") and "deployment_operations" in normalized:
        row = store.operations.get(pipeline_name)
        return _Result(one=None if row is None else {"operation_id": row["operation_id"]})
    if "operation_id, operation_kind" in normalized and "operation_receipts" in normalized:
        return _Result(one=deepcopy(store.receipts.get(str(bound["operation_id"]))))
    if "operation_id, operation_kind" in normalized and normalized.startswith("SELECT"):
        return _Result(one=deepcopy(store.operations.get(pipeline_name)))
    if "_revisions" in normalized and normalized.startswith("SELECT manifest_hash"):
        key = (
            pipeline_name,
            int(bound["generation"]),
            str(bound["backend_pipeline_id"]),
            int(bound["backend_pipeline_version"]),
        )
        return _Result(one=deepcopy(store.revisions.get(key)))
    if "pg_catalog.pg_advisory_xact_lock" in normalized:
        return _Result(scalar=None)

    if normalized.startswith("INSERT INTO") and "deployment_operations" in normalized:
        store.operations[pipeline_name] = {
            "schema_version": int(bound["schema_version"]),
            "operation_id": str(bound["operation_id"]),
            "operation_kind": str(bound["operation_kind"]),
            "phase": str(bound["phase"]),
            "checkpoint": str(bound["checkpoint"]),
            "owner_epoch": 1,
            "state_epoch": 1,
            "source_generation": bound.get("source_generation"),
            "source_manifest_hash": bound.get("source_manifest_hash"),
            "source_postgres_pipeline_ids": tuple(bound.get("source_ids", ())),
            "source_backend_pipeline_id": bound.get("source_backend_id"),
            "source_backend_pipeline_version": bound.get("source_backend_version"),
            "target_generation": int(bound["target_generation"]),
            "target_manifest_hash": str(bound["target_manifest_hash"]),
            "target_postgres_pipeline_ids": tuple(bound.get("target_ids", ())),
            "target_backend_pipeline_id": None,
            "target_backend_pipeline_version": None,
        }
        return _Result(rowcount=1)
    if normalized.startswith("INSERT INTO") and "operation_receipts" in normalized:
        operation_id = str(bound["operation_id"])
        if operation_id in store.receipts:
            raise RuntimeError("duplicate operation receipt")
        store.receipts[operation_id] = {
            "schema_version": int(bound["schema_version"]),
            "operation_id": operation_id,
            "operation_kind": str(bound["operation_kind"]),
            "pipeline_name": str(bound["pipeline_name"]),
            "source_generation": bound.get("source_generation"),
            "source_manifest_hash": bound.get("source_manifest_hash"),
            "source_postgres_pipeline_ids": tuple(bound.get("source_ids", ())),
            "source_backend_pipeline_id": bound.get("source_backend_id"),
            "source_backend_pipeline_version": bound.get("source_backend_version"),
            "target_generation": int(bound["target_generation"]),
            "target_manifest_hash": str(bound["target_manifest_hash"]),
            "target_postgres_pipeline_ids": tuple(bound.get("target_ids", ())),
            "target_backend_pipeline_id": bound.get("target_backend_id"),
            "target_backend_pipeline_version": bound.get("target_backend_version"),
            "terminal_owner_epoch": int(bound["owner_epoch"]),
            "terminal_state_epoch": int(bound["state_epoch"]),
            "terminal_phase": str(bound["terminal_phase"]),
            "completed_at": datetime.now(UTC),
            "deployment_identity": bound.get("deployment_identity"),
            "result_replaced": bound.get("result_replaced"),
            "result_applied": bound.get("result_applied"),
            "result_status_state": bound.get("status_state"),
            "result_program_state": bound.get("program_state"),
            "result_desired_state": bound.get("desired_state"),
            "result_error": bound.get("result_error"),
            "result_raw_state": bound.get("raw_state"),
            "result_observed_at": bound.get("observed_at"),
            "result_existed": bound.get("result_existed"),
            "result_storage_cleared": bound.get("result_storage_cleared"),
        }
        return _Result(rowcount=1)
    if normalized.startswith("UPDATE") and "deployment_operations" in normalized:
        row = store.operations.get(pipeline_name)
        matched = bool(
            row
            and row["operation_id"] == str(bound["operation_id"])
            and row["owner_epoch"] == int(bound["owner_epoch"])
            and row["state_epoch"] == int(bound["state_epoch"])
        )
        if not matched:
            return _Result(rowcount=0)
        assert row is not None
        if "SET phase = :phase, owner_epoch" in normalized:
            row["phase"] = str(bound["phase"])
            row["owner_epoch"] = int(row["owner_epoch"]) + 1
            row["state_epoch"] = int(row["state_epoch"]) + 1
        elif "SET phase = 'poisoned'" in normalized:
            row["phase"] = "poisoned"
            row["state_epoch"] = int(row["state_epoch"]) + 1
        elif "SET checkpoint = 'backend_verified'" in normalized:
            matched = bool(
                row["phase"] == "applying" and row["checkpoint"] == str(bound["checkpoint"])
            )
            if matched:
                row["checkpoint"] = "backend_verified"
                row["target_backend_pipeline_id"] = str(bound["backend_pipeline_id"])
                row["target_backend_pipeline_version"] = int(bound["backend_pipeline_version"])
                row["state_epoch"] = int(row["state_epoch"]) + 1
        elif "SET checkpoint = :checkpoint" in normalized:
            matched = row["checkpoint"] == str(bound["prior_checkpoint"])
            if matched:
                row["checkpoint"] = str(bound["checkpoint"])
                row["target_backend_pipeline_id"] = bound.get("target_backend_id")
                row["target_backend_pipeline_version"] = bound.get("target_backend_version")
                row["state_epoch"] = int(row["state_epoch"]) + 1
        else:
            raise AssertionError(f"unexpected operation update: {sql}")
        return _Result(rowcount=int(matched))
    if normalized.startswith("DELETE FROM") and "deployment_operations" in normalized:
        row = store.operations.get(pipeline_name)
        matched = bool(
            row
            and row["operation_id"] == str(bound["operation_id"])
            and row["owner_epoch"] == int(bound["owner_epoch"])
            and row["state_epoch"] == int(bound["state_epoch"])
            and row["checkpoint"] == "backend_verified"
        )
        if matched:
            del store.operations[pipeline_name]
        return _Result(rowcount=int(matched))

    if normalized.startswith("INSERT INTO") and "_revisions" in normalized:
        key = (
            pipeline_name,
            int(bound["generation"]),
            str(bound["backend_pipeline_id"]),
            int(bound["backend_pipeline_version"]),
        )
        store.revisions.setdefault(
            key,
            {
                "manifest_hash": str(bound["manifest_hash"]),
                "postgres_pipeline_ids": tuple(bound["pipeline_ids"]),
                "backend_pipeline_id": str(bound["backend_pipeline_id"]),
                "backend_pipeline_version": int(bound["backend_pipeline_version"]),
            },
        )
        return _Result(rowcount=1)

    if normalized.startswith("INSERT INTO") and "deployment_ledger" in normalized:
        store.deployments[pipeline_name] = {
            "schema_version": int(bound["schema_version"]),
            "generation": int(bound["generation"]),
            "manifest_hash": str(bound["manifest_hash"]),
            "backend_pipeline_id": str(bound["backend_pipeline_id"]),
            "backend_pipeline_version": int(bound["backend_pipeline_version"]),
            "admission_state": "serving",
            "state_epoch": 1,
            "decommissioned": False,
        }
        return _Result(rowcount=1)
    if normalized.startswith("UPDATE") and "deployment_ledger" in normalized:
        row = store.deployments.get(pipeline_name)
        if row is None:
            return _Result(rowcount=0)
        if "SET admission_state = :phase" in normalized:
            expected_state = (
                "poisoned" if "admission_state = 'poisoned'" in normalized else "serving"
            )
            matched = bool(
                row["admission_state"] == expected_state
                and row["state_epoch"] == int(bound["state_epoch"])
            )
            if matched:
                row["admission_state"] = str(bound["phase"])
                row["state_epoch"] = int(row["state_epoch"]) + 1
        elif "SET admission_state = 'poisoned'" in normalized:
            matched = row["state_epoch"] == int(bound["state_epoch"])
            if matched:
                row["admission_state"] = "poisoned"
                row["state_epoch"] = int(row["state_epoch"]) + 1
        elif "SET generation = :generation" in normalized:
            matched = bool(
                row["admission_state"] == "applying"
                and row["state_epoch"] == int(bound["state_epoch"])
            )
            if matched:
                row.update(
                    generation=int(bound["generation"]),
                    manifest_hash=str(bound["manifest_hash"]),
                    backend_pipeline_id=str(bound["backend_pipeline_id"]),
                    backend_pipeline_version=int(bound["backend_pipeline_version"]),
                    admission_state="serving",
                    state_epoch=int(row["state_epoch"]) + 1,
                    decommissioned=False,
                )
        elif "SET decommissioned = TRUE" in normalized:
            matched = bool(
                row["generation"] == int(bound["generation"])
                and row["manifest_hash"] == str(bound["manifest_hash"])
                and row["admission_state"] == "decommissioning"
                and row["state_epoch"] == int(bound["state_epoch"])
                and not row["decommissioned"]
            )
            if matched:
                row["decommissioned"] = True
                row["admission_state"] = "decommissioned"
                row["state_epoch"] = int(row["state_epoch"]) + 1
        else:
            raise AssertionError(f"unexpected ledger update: {sql}")
        return _Result(rowcount=int(matched))

    if normalized.startswith("INSERT INTO") and "cdc_source_ownership" in normalized:
        store.ownership[int(bound["pipeline_id"])] = {
            "schema_version": int(bound["schema_version"]),
            "pipeline_name": pipeline_name,
            "generation": int(bound["generation"]),
            "manifest_hash": str(bound["manifest_hash"]),
        }
        return _Result(rowcount=1)
    if normalized.startswith("DELETE FROM") and "cdc_source_ownership" in normalized:
        if "pipeline_id" in bound:
            pipeline_id = int(bound["pipeline_id"])
            if store.ownership.get(pipeline_id, {}).get("pipeline_name") == pipeline_name:
                store.ownership.pop(pipeline_id)
        else:
            for pipeline_id, row in tuple(store.ownership.items()):
                if row["pipeline_name"] == pipeline_name:
                    del store.ownership[pipeline_id]
        return _Result(rowcount=1)

    raise AssertionError(f"unexpected SQL: {sql}")


class _SyncTransaction:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.is_active = True
        self._deployments = deepcopy(connection.store.deployments)
        self._ownership = deepcopy(connection.store.ownership)
        self._operations = deepcopy(connection.store.operations)
        self._revisions = deepcopy(connection.store.revisions)
        self._receipts = deepcopy(connection.store.receipts)

    def commit(self) -> None:
        self.connection.commit_count += 1
        if self.connection.fail_commit_at == self.connection.commit_count:
            raise RuntimeError("secret commit failure")
        self.is_active = False
        self.connection.transaction = None

    def rollback(self) -> None:
        self.connection.rollback_count += 1
        if self.connection.fail_rollback:
            raise RuntimeError("secret rollback failure")
        self.connection.store.deployments = self._deployments
        self.connection.store.ownership = self._ownership
        self.connection.store.operations = self._operations
        self.connection.store.revisions = self._revisions
        self.connection.store.receipts = self._receipts
        self.is_active = False
        self.connection.transaction = None


class _SyncConnection:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection

    def in_transaction(self) -> bool:
        return self.connection.in_transaction()

    def begin(self) -> _SyncTransaction:
        if self.in_transaction():
            raise RuntimeError("already in transaction")
        transaction = _SyncTransaction(self.connection)
        self.connection.transaction = transaction
        return transaction

    def rollback(self) -> None:
        transaction = self.connection.transaction
        if transaction is not None:
            assert isinstance(transaction, _SyncTransaction)
            transaction.rollback()

    def execute(
        self,
        statement: object,
        parameters: Mapping[str, object] | None = None,
    ) -> _Result:
        if not self.in_transaction():
            self.begin()
        sql = str(statement)
        bound = dict(parameters or {})
        self.connection.executions.append((sql, bound, self.connection.pid))
        if self.connection.fail_sql and self.connection.fail_sql in sql:
            raise RuntimeError("postgresql://admin:secret@example.invalid/private")
        return _execute_control_sql(self.connection, sql, bound)

    def invalidate(self) -> None:
        self.connection.invalidate_count += 1
        self.connection.transaction = None


class _Connection:
    def __init__(self, store: _Store) -> None:
        self.store = store
        self.pid = store.next_pid
        store.next_pid += 1
        self.closed = False
        self.close_count = 0
        self.invalidate_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.executions: list[tuple[str, dict[str, object], int]] = []
        self.transaction: _Transaction | _SyncTransaction | None = None
        self.fail_sql: str | None = None
        self.fail_commit_at: int | None = None
        self.fail_rollback = False
        self.fail_close = False
        self.unlock_false = False
        self.block_sql: str | None = None
        self.block_started = asyncio.Event()
        self.block_release = asyncio.Event()
        self.block_commit = False
        self.commit_started = asyncio.Event()
        self.commit_release = asyncio.Event()
        self.commit_release.set()
        self.block_rollback = False
        self.rollback_started = asyncio.Event()
        self.rollback_release = asyncio.Event()
        self.rollback_release.set()
        self.block_run_sync = False
        self.run_sync_started = asyncio.Event()
        self.run_sync_release = asyncio.Event()
        self.run_sync_release.set()
        self.fail_run_sync = False
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.close_release.set()

    def in_transaction(self) -> bool:
        return self.transaction is not None and self.transaction.is_active

    async def begin(self) -> _Transaction:
        if self.in_transaction():
            raise RuntimeError("already in transaction")
        self.transaction = _Transaction(self)
        return self.transaction

    async def _finish_transaction(self, *, commit: bool) -> None:
        if commit:
            self.commit_count += 1
            if self.block_commit:
                self.commit_started.set()
                await self.commit_release.wait()
            if self.fail_commit_at == self.commit_count:
                raise RuntimeError("secret commit failure")
        else:
            self.rollback_count += 1
            if self.block_rollback:
                self.rollback_started.set()
                await self.rollback_release.wait()
            if self.fail_rollback:
                raise RuntimeError("secret rollback failure")
        if self.transaction is not None:
            self.transaction.is_active = False
        self.transaction = None

    async def commit(self) -> None:
        await self._finish_transaction(commit=True)

    async def rollback(self) -> None:
        transaction = self.transaction
        if transaction is None:
            return
        if isinstance(transaction, _SyncTransaction):
            transaction.rollback()
        else:
            await transaction.rollback()

    async def invalidate(self) -> None:
        self.invalidate_count += 1
        for key, pid in tuple(self.store.locks.items()):
            if pid == self.pid:
                del self.store.locks[key]
        self.transaction = None

    async def close(self) -> None:
        self.close_started.set()
        await self.close_release.wait()
        self.close_count += 1
        self.closed = True
        for key, pid in tuple(self.store.locks.items()):
            if pid == self.pid:
                del self.store.locks[key]
        if self.fail_close:
            raise RuntimeError("secret close failure")

    async def execute(
        self,
        statement: object,
        parameters: Mapping[str, object] | None = None,
    ) -> _Result:
        if not self.in_transaction():
            self.transaction = _Transaction(self)
        sql = str(statement)
        bound = dict(parameters or {})
        self.executions.append((sql, bound, self.pid))
        if self.block_sql and self.block_sql in sql:
            self.block_started.set()
            await self.block_release.wait()
        if self.fail_sql and self.fail_sql in sql:
            raise RuntimeError("postgresql://admin:secret@example.invalid/private")

        if "pg_try_advisory_lock" in sql:
            key = int(bound["key"])
            owner = self.store.locks.get(key)
            acquired = owner in (None, self.pid)
            if acquired:
                self.store.locks[key] = self.pid
            return _Result(scalar=acquired)
        if "pg_advisory_unlock" in sql:
            key = int(bound["key"])
            released = not self.unlock_false and self.store.locks.get(key) == self.pid
            if released:
                del self.store.locks[key]
            return _Result(scalar=released)
        if "pg_advisory_xact_lock" in sql:
            return _Result(scalar=None)

        return _execute_control_sql(self, sql, bound)

    async def run_sync(self, callback: Callable[[object], object]) -> object:
        if self.block_run_sync:
            self.run_sync_started.set()
            await self.run_sync_release.wait()
        if self.fail_run_sync:
            raise RuntimeError("postgresql://admin:secret@example.invalid/private")
        return callback(_SyncConnection(self))


class _Engine:
    def __init__(self, store: _Store | None = None) -> None:
        self.store = store or _Store()
        self.connections: list[_Connection] = []
        self.connect_count = 0

    async def connect(self) -> _Connection:
        self.connect_count += 1
        connection = _Connection(self.store)
        self.connections.append(connection)
        return connection


@pytest.fixture(autouse=True)
def _strict_async_types(
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> Iterator[None]:
    if request.node.get_closest_marker("integration") is not None:
        yield
        return
    monkeypatch.setattr(async_postgres, "AsyncConnection", _Connection)
    monkeypatch.setattr(async_postgres, "AsyncEngine", _Engine)
    yield


def _identity(value: str = PIPELINE_ID, version: int = 1) -> BackendPipelineIdentity:
    UUID(value)
    return BackendPipelineIdentity(pipeline_id=value, pipeline_version=version)


def _assert_detached_redaction(error: BaseException) -> None:
    assert "details redacted" in str(error)
    assert "secret" not in str(error)
    assert "postgresql://" not in str(error)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert error.__suppress_context__ is True


async def _admit(
    ledger: AsyncPostgresDeploymentLedger,
    *,
    pipeline_name: str = "orders",
    generation: int = 1,
    manifest_hash: str = MANIFEST,
    pipeline_ids: tuple[int, ...] = (7,),
    identity: BackendPipelineIdentity | None = None,
) -> None:
    await ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.APPLYING,
        generation,
        manifest_hash,
        target_postgres_pipeline_ids=pipeline_ids,
        operation_kind=DeploymentOperationKind.APPLY,
    )
    async with ledger.admit(
        pipeline_name,
        generation,
        manifest_hash,
        postgres_pipeline_ids=pipeline_ids,
    ) as admission:
        if admission.apply_required:
            backend_identity = identity or _identity()
            _record_success(admission, backend_identity, pipeline_name, generation)


def _record_success(
    admission: DeploymentAdmission,
    identity: BackendPipelineIdentity,
    pipeline_name: str = "orders",
    generation: int = 1,
) -> None:
    admission.record_backend_identity(identity)
    admission.record_terminal_result(
        DeploymentResult(
            pipeline_name=pipeline_name,
            operation_id=admission.operation_id,
            deployment_identity="d" * 64,
            backend_pipeline_id=identity.pipeline_id,
            backend_pipeline_version=identity.pipeline_version,
            replaced=admission.current_generation is not None,
            generation=generation,
            status=PipelineStatus(
                pipeline_name=pipeline_name,
                state=PipelineState.STOPPED,
            ),
        )
    )


def _deletion_result(
    operation_id: str,
    pipeline_name: str = "orders",
) -> DeletionResult:
    return DeletionResult(
        pipeline_name=pipeline_name,
        operation_id=operation_id,
        existed=True,
        storage_cleared=True,
    )


async def _decommission_authority(
    ledger: AsyncPostgresDeploymentLedger,
    *,
    pipeline_name: str = "orders",
    generation: int = 1,
    manifest_hash: str = MANIFEST,
    pipeline_ids: tuple[int, ...] = (7,),
) -> DeploymentTransition:
    transition = await ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.DECOMMISSIONING,
        generation,
        manifest_hash,
        source_generation=generation,
        source_manifest_hash=manifest_hash,
        source_postgres_pipeline_ids=pipeline_ids,
        operation_kind=DeploymentOperationKind.DECOMMISSION,
    )
    assert transition.operation_id is not None
    assert transition.owner_epoch is not None
    assert transition.state_epoch is not None
    transition = await ledger.advance_transition(
        pipeline_name,
        transition.operation_id,
        DeploymentCheckpoint.RESET_VERIFIED,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )
    transition = await ledger.advance_transition(
        pipeline_name,
        transition.operation_id,
        DeploymentCheckpoint.BACKEND_VERIFIED,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )
    return transition


def test_async_primitives_reject_sync_connectables_before_io() -> None:
    class SyncConnectable:
        calls = 0

        def connect(self) -> None:
            self.calls += 1

    connectable = SyncConnectable()
    with pytest.raises(TypeError, match="does not accept synchronous"):
        AsyncPostgresAdvisoryLock(connectable)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="does not accept synchronous"):
        AsyncPostgresDeploymentLedger(connectable)  # type: ignore[arg-type]
    assert connectable.calls == 0


async def test_borrowed_connection_is_never_closed_and_engine_child_is_closed() -> None:
    borrowed = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(borrowed)  # type: ignore[arg-type]
    async with lock.acquire("orders"):
        pass
    assert borrowed.close_count == 0

    engine = _Engine()
    async with AsyncPostgresAdvisoryLock(engine).acquire("orders"):  # type: ignore[arg-type]
        pass
    assert engine.connect_count == 1
    assert engine.connections[0].close_count == 1


async def test_engine_child_close_finishes_before_direct_task_cancellation() -> None:
    engine = _Engine()
    entered = asyncio.Event()

    async def use_connection() -> None:
        async with async_postgres._connection(engine):  # type: ignore[arg-type]
            entered.set()

    task = asyncio.create_task(use_connection())
    await entered.wait()
    connection = engine.connections[0]
    connection.close_release.clear()
    await connection.close_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.close_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert connection.close_count == 1


async def test_advisory_lock_uses_one_session_key_and_rejects_contention() -> None:
    store = _Store()
    engine = _Engine(store)
    lock = AsyncPostgresAdvisoryLock(engine)  # type: ignore[arg-type]
    key = lock._key("orders")
    seen_pid = 0
    async with lock.acquire_connection("orders") as connection:
        seen_pid = connection.pid
        assert store.locks[key] == seen_pid
        contender = AsyncPostgresAdvisoryLock(_Connection(store))  # type: ignore[arg-type]
        with pytest.raises(ControllerOwnershipError, match="another controller"):
            async with contender.acquire("orders"):
                pytest.fail("contended lock entered")
    assert key not in store.locks
    sql_calls = engine.connections[0].executions
    assert {pid for _, _, pid in sql_calls} == {seen_pid}
    assert [bound["key"] for sql, bound, _ in sql_calls if "advisory_" in sql] == [key, key]


@pytest.mark.parametrize("failure", ["pg_advisory_unlock", "commit"])
async def test_advisory_release_failures_invalidate_and_are_redacted(failure: str) -> None:
    connection = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    if failure == "pg_advisory_unlock":
        connection.fail_sql = failure
    else:
        connection.fail_commit_at = 2
    with pytest.raises(ControllerOwnershipError, match="details redacted") as raised:
        async with lock.acquire("orders"):
            pass
    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert connection.invalidate_count >= 1


async def test_body_exception_wins_over_unlock_failure_and_connection_is_invalidated() -> None:
    connection = _Connection(_Store())
    connection.unlock_false = True
    expected = LookupError("body failure")
    with pytest.raises(LookupError, match="body failure") as raised:
        async with AsyncPostgresAdvisoryLock(connection).acquire("orders"):  # type: ignore[arg-type]
            raise expected
    assert raised.value is expected
    assert connection.invalidate_count >= 1


async def test_lock_cancellation_waits_for_unlock_cleanup() -> None:
    connection = _Connection(_Store())
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    body_started = asyncio.Event()

    async def mutate() -> None:
        async with lock.acquire("orders"):
            body_started.set()
            await asyncio.sleep(3600)

    task = asyncio.create_task(mutate())
    await body_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not connection.store.locks
    assert any("pg_advisory_unlock" in sql for sql, _, _ in connection.executions)


async def test_ledger_generation_conflict_stale_idempotence_and_identity() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity()


async def test_terminal_apply_receipt_is_atomic_typed_and_fences_uuid_reuse() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    operation_id = str(uuid.uuid4())
    transition = await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.APPLY,
        operation_id=operation_id,
    )
    assert transition.operation_id == operation_id
    async with ledger.admit(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
    ) as admission:
        _record_success(admission, _identity())

    assert engine.store.operations == {}
    receipt = await ledger.inspect_completion(operation_id)
    assert receipt is not None
    assert receipt.operation_id == operation_id
    assert receipt.operation_kind is DeploymentOperationKind.APPLY
    assert receipt.terminal_phase is DeploymentPhase.SERVING
    assert receipt.target_backend_identity == _identity()
    assert receipt.deployment_result is not None
    assert receipt.deployment_result.operation_id == operation_id

    with pytest.raises(DeploymentGenerationConflictError, match="completion receipt"):
        await ledger.begin_transition(
            "orders",
            DeploymentPhase.APPLYING,
            1,
            MANIFEST,
            target_postgres_pipeline_ids=(7,),
            operation_kind=DeploymentOperationKind.APPLY,
            operation_id=operation_id,
        )


async def test_idempotent_serving_dispatch_gets_its_own_immutable_receipt() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    operation_id = str(uuid.uuid4())
    transition = await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.APPLY,
        operation_id=operation_id,
    )
    assert transition.phase is DeploymentPhase.SERVING
    result = DeploymentResult(
        pipeline_name="orders",
        operation_id=operation_id,
        deployment_identity="d" * 64,
        backend_pipeline_id=PIPELINE_ID,
        backend_pipeline_version=1,
        replaced=False,
        applied=False,
        generation=1,
        status=PipelineStatus(pipeline_name="orders", state=PipelineState.STOPPED),
    )
    async with ledger.admit(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
    ) as admission:
        assert admission.apply_required is False
        admission.record_idempotent_terminal_result(transition, result)
    assert engine.store.operations == {}
    receipt = await ledger.inspect_completion(operation_id)
    assert receipt is not None
    assert receipt.deployment_result == result

    async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) as idempotent:
        assert idempotent.apply_required is False
        assert idempotent.current_backend_identity == _identity()
        with pytest.raises(DeploymentLedgerError, match="idempotent"):
            idempotent.record_backend_identity(_identity(OTHER_PIPELINE_ID))

    with pytest.raises(DeploymentGenerationConflictError):
        async with ledger.admit("orders", 1, OTHER_MANIFEST, postgres_pipeline_ids=(7,)):
            pass
    await _admit(ledger, generation=2, manifest_hash=OTHER_MANIFEST, pipeline_ids=(7, 8))
    with pytest.raises(StaleDeploymentGenerationError):
        async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)):
            pass


async def test_idempotent_receipt_commit_failure_rolls_back_and_exact_retry_commits() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    operation_id = str(uuid.uuid4())
    transition = await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.APPLY,
        operation_id=operation_id,
    )
    result = DeploymentResult(
        pipeline_name="orders",
        operation_id=operation_id,
        deployment_identity="d" * 64,
        backend_pipeline_id=PIPELINE_ID,
        backend_pipeline_version=1,
        replaced=False,
        applied=False,
        generation=1,
        status=PipelineStatus(pipeline_name="orders", state=PipelineState.STOPPED),
    )
    failing_connection = _Connection(engine.store)
    failing_connection.fail_commit_at = 1
    with pytest.raises(DeploymentLedgerError):
        async with ledger.admit_on_connection(
            failing_connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
        ) as admission:
            admission.record_idempotent_terminal_result(transition, result)

    assert operation_id not in engine.store.receipts
    assert engine.store.deployments["orders"]["state_epoch"] == transition.state_epoch
    assert engine.store.operations == {}

    async with ledger.admit(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
    ) as admission:
        admission.record_idempotent_terminal_result(transition, result)
    receipt = await ledger.inspect_completion(operation_id)
    assert receipt is not None
    assert receipt.deployment_result == result
    with pytest.raises(DeploymentGenerationConflictError, match="completion receipt"):
        await ledger.begin_transition(
            "orders",
            DeploymentPhase.APPLYING,
            1,
            MANIFEST,
            target_postgres_pipeline_ids=(7,),
            operation_kind=DeploymentOperationKind.APPLY,
            operation_id=operation_id,
        )


async def test_transition_takeover_fences_stale_owner_and_checkpoints_monotonically() -> None:
    ledger = AsyncPostgresDeploymentLedger(_Engine())  # type: ignore[arg-type]
    await _admit(ledger)
    first = await ledger.begin_transition(
        "orders",
        DeploymentPhase.DECOMMISSIONING,
        1,
        MANIFEST,
        source_generation=1,
        source_manifest_hash=MANIFEST,
        source_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.DECOMMISSION,
    )
    assert first.operation_id is not None
    assert first.owner_epoch == 1
    assert first.state_epoch == 1
    assert await ledger.inspect_transition("orders") == first
    with pytest.raises(ControllerDriftError, match="explicit takeover"):
        await ledger.begin_transition(
            "orders",
            DeploymentPhase.DECOMMISSIONING,
            1,
            MANIFEST,
            source_generation=1,
            source_manifest_hash=MANIFEST,
            source_postgres_pipeline_ids=(7,),
            operation_kind=DeploymentOperationKind.DECOMMISSION,
        )
    takeover = await ledger.begin_transition(
        "orders",
        DeploymentPhase.DECOMMISSIONING,
        1,
        MANIFEST,
        source_generation=1,
        source_manifest_hash=MANIFEST,
        source_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.DECOMMISSION,
        resume_operation_id=first.operation_id,
        expected_owner_epoch=first.owner_epoch,
        expected_state_epoch=first.state_epoch,
    )
    assert takeover.owner_epoch == 2
    assert takeover.state_epoch == 2
    with pytest.raises(ControllerDriftError, match="superseded"):
        await ledger.advance_transition(
            "orders",
            first.operation_id,
            DeploymentCheckpoint.RESET_VERIFIED,
            expected_owner_epoch=first.owner_epoch,
            expected_state_epoch=first.state_epoch,
        )
    reset = await ledger.advance_transition(
        "orders",
        takeover.operation_id,
        DeploymentCheckpoint.RESET_VERIFIED,
        expected_owner_epoch=takeover.owner_epoch,
        expected_state_epoch=takeover.state_epoch,
    )
    repeated = await ledger.advance_transition(
        "orders",
        reset.operation_id,
        DeploymentCheckpoint.RESET_VERIFIED,
        expected_owner_epoch=reset.owner_epoch,
        expected_state_epoch=reset.state_epoch,
    )
    assert repeated == reset
    with pytest.raises(ControllerDriftError, match="not monotonic"):
        await ledger.advance_transition(
            "orders",
            reset.operation_id,
            DeploymentCheckpoint.INTENT_RECORDED,
            expected_owner_epoch=reset.owner_epoch,
            expected_state_epoch=reset.state_epoch,
        )


@pytest.mark.parametrize("mutation", ["begin", "advance", "poison"])
async def test_connection_bound_transition_mutations_finish_before_direct_cancellation(
    mutation: str,
) -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    transition: DeploymentTransition | None = None
    if mutation != "begin":
        await _admit(ledger)
        transition = await ledger.begin_transition_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            DeploymentPhase.DECOMMISSIONING,
            1,
            MANIFEST,
            source_generation=1,
            source_manifest_hash=MANIFEST,
            source_postgres_pipeline_ids=(7,),
            operation_kind=DeploymentOperationKind.DECOMMISSION,
        )
    connection.block_run_sync = True
    connection.run_sync_release.clear()

    async def mutate() -> None:
        if mutation == "begin":
            await ledger.begin_transition_on_connection(
                connection,  # type: ignore[arg-type]
                "orders",
                DeploymentPhase.APPLYING,
                1,
                MANIFEST,
                operation_kind=DeploymentOperationKind.APPLY,
            )
            return
        assert transition is not None
        assert transition.operation_id is not None
        assert transition.owner_epoch is not None
        assert transition.state_epoch is not None
        if mutation == "advance":
            await ledger.advance_transition_on_connection(
                connection,  # type: ignore[arg-type]
                "orders",
                transition.operation_id,
                DeploymentCheckpoint.RESET_VERIFIED,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )
        else:
            await ledger.poison_transition_on_connection(
                connection,  # type: ignore[arg-type]
                "orders",
                transition.operation_id,
                expected_owner_epoch=transition.owner_epoch,
                expected_state_epoch=transition.state_epoch,
            )

    task = asyncio.create_task(mutate())
    await connection.run_sync_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.run_sync_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.close_count == 0
    operation = connection.store.operations["orders"]
    if mutation == "advance":
        assert operation["checkpoint"] == DeploymentCheckpoint.RESET_VERIFIED.value
    if mutation == "poison":
        assert operation["phase"] == DeploymentPhase.POISONED.value


@pytest.mark.parametrize("mutation", ["begin", "advance", "poison"])
async def test_connection_bound_transition_mutations_redact_raw_run_sync_failures(
    mutation: str,
) -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    transition: DeploymentTransition | None = None
    if mutation != "begin":
        await _admit(ledger)
        transition = await ledger.begin_transition_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            DeploymentPhase.DECOMMISSIONING,
            1,
            MANIFEST,
            source_generation=1,
            source_manifest_hash=MANIFEST,
            source_postgres_pipeline_ids=(7,),
            operation_kind=DeploymentOperationKind.DECOMMISSION,
        )
    connection.fail_run_sync = True

    with pytest.raises(DeploymentLedgerError) as raised:
        if mutation == "begin":
            await ledger.begin_transition_on_connection(
                connection,  # type: ignore[arg-type]
                "orders",
                DeploymentPhase.APPLYING,
                1,
                MANIFEST,
                operation_kind=DeploymentOperationKind.APPLY,
            )
        else:
            assert transition is not None
            assert transition.operation_id is not None
            assert transition.owner_epoch is not None
            assert transition.state_epoch is not None
            if mutation == "advance":
                await ledger.advance_transition_on_connection(
                    connection,  # type: ignore[arg-type]
                    "orders",
                    transition.operation_id,
                    DeploymentCheckpoint.RESET_VERIFIED,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )
            else:
                await ledger.poison_transition_on_connection(
                    connection,  # type: ignore[arg-type]
                    "orders",
                    transition.operation_id,
                    expected_owner_epoch=transition.owner_epoch,
                    expected_state_epoch=transition.state_epoch,
                )

    _assert_detached_redaction(raised.value)
    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1


@pytest.mark.parametrize(
    ("fail_sql", "fail_commit", "fail_rollback"),
    [
        ("SELECT schema_version, schema_checksum", False, False),
        (None, True, False),
        ("SELECT schema_version, schema_checksum", False, True),
    ],
)
async def test_transition_driver_commit_and_rollback_failures_are_detached_and_clean(
    fail_sql: str | None,
    fail_commit: bool,
    fail_rollback: bool,
) -> None:
    connection = _Connection(_Store())
    connection.fail_sql = fail_sql
    connection.fail_commit_at = 1 if fail_commit else None
    connection.fail_rollback = fail_rollback
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]

    with pytest.raises(DeploymentLedgerError) as raised:
        await ledger.begin_transition_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            DeploymentPhase.APPLYING,
            1,
            MANIFEST,
            operation_kind=DeploymentOperationKind.APPLY,
        )

    _assert_detached_redaction(raised.value)
    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.close_count == 0


async def test_resnapshot_checkpoint_revokes_reads_until_authenticated_apply() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    reset = await ledger.begin_transition(
        "orders",
        DeploymentPhase.RESETTING,
        1,
        MANIFEST,
        source_generation=1,
        source_manifest_hash=MANIFEST,
        source_postgres_pipeline_ids=(7,),
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.RESNAPSHOT,
    )
    assert reset.operation_id is not None
    reset = await ledger.advance_transition(
        "orders",
        reset.operation_id,
        DeploymentCheckpoint.RESET_VERIFIED,
        expected_owner_epoch=reset.owner_epoch,
        expected_state_epoch=reset.state_epoch,
    )
    assert engine.store.deployments["orders"]["admission_state"] == "poisoned"
    with pytest.raises(ControllerDriftError):
        await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,))
    apply = await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        source_generation=1,
        source_manifest_hash=MANIFEST,
        source_postgres_pipeline_ids=(7,),
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.RESNAPSHOT,
        resume_operation_id=reset.operation_id,
        expected_owner_epoch=reset.owner_epoch,
        expected_state_epoch=reset.state_epoch,
    )
    async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) as admission:
        assert admission.operation_id == apply.operation_id
        _record_success(admission, _identity(version=2))
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity(
        version=2
    )


def test_control_schema_v3_migration_receipts_are_locked_checksummed_and_immutable() -> None:
    ledger = AsyncPostgresDeploymentLedger(_Engine())  # type: ignore[arg-type]
    setup = ledger.setup_sql
    assert setup.startswith("BEGIN;")
    assert setup.rstrip().endswith("COMMIT;")
    assert "pg_advisory_xact_lock" in setup
    assert "schema_checksum" in setup
    assert ledger.schema_checksum in setup
    assert "migration_in_progress" in setup
    assert "control migration cannot run with active operations" in setup
    assert "control schema is newer than this package" in setup
    assert "deployment revisions are immutable" in setup
    assert "deployment_operation_receipts" in setup
    assert "deployment_operation_receipts_immutable_trigger" in setup
    assert ledger.schema_version == 3
    assert ledger.migration_statements


async def test_ledger_source_ownership_conflict_and_fused_connection_no_pool_hop() -> None:
    store = _Store()
    engine = _Engine(store)
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger, pipeline_name="first", pipeline_ids=(99,))
    with pytest.raises(ControllerOwnershipError, match="owned by another"):
        await _admit(ledger, pipeline_name="second", pipeline_ids=(99,))

    connection = _Connection(store)
    lock = AsyncPostgresAdvisoryLock(connection)  # type: ignore[arg-type]
    fused = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    before = connection.pid
    async with lock.acquire_connection("third") as locked:
        assert locked is connection
        await fused.begin_transition_on_connection(
            locked,
            "third",
            DeploymentPhase.APPLYING,
            1,
            MANIFEST,
            target_postgres_pipeline_ids=(100,),
            operation_kind=DeploymentOperationKind.APPLY,
        )
        async with fused.admit_on_connection(
            locked,
            "third",
            1,
            MANIFEST,
            postgres_pipeline_ids=(100,),
        ) as admission:
            _record_success(admission, _identity(OTHER_PIPELINE_ID), "third")
    assert connection.pid == before
    assert {pid for _, _, pid in connection.executions} == {before}
    assert connection.close_count == 0


async def test_async_ledger_source_locks_precede_every_control_row_lock() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]

    def assert_source_first(expected: list[int]) -> None:
        source_locks = [
            (index, int(bound["pipeline_id"]))
            for index, (sql, bound, _pid) in enumerate(connection.executions)
            if "pg_catalog.pg_advisory_xact_lock" in sql
        ]
        first_control_row_lock = next(
            index
            for index, (sql, _bound, _pid) in enumerate(connection.executions)
            if "FOR UPDATE" in sql
        )
        assert [pipeline_id for _, pipeline_id in source_locks] == expected
        assert max(index for index, _ in source_locks) < first_control_row_lock

    await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(9, 2),
        operation_kind=DeploymentOperationKind.APPLY,
    )
    assert_source_first([2, 9])

    connection.executions.clear()
    async with ledger.admit(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(9, 2),
    ) as admission:
        _record_success(admission, _identity())
    assert_source_first([2, 9])

    connection.executions.clear()
    authority = await _decommission_authority(
        ledger,
        pipeline_ids=(9, 2),
    )
    assert_source_first([2, 9])
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None

    connection.executions.clear()
    async with ledger.release(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(9, 2),
        operation_id=authority.operation_id,
        expected_owner_epoch=authority.owner_epoch,
        expected_state_epoch=authority.state_epoch,
        result=_deletion_result(authority.operation_id),
    ):
        pass
    assert_source_first([2, 9])


async def test_async_admit_fails_closed_when_source_set_changes_during_locking() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger, pipeline_ids=(7,))
    await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        2,
        OTHER_MANIFEST,
        source_generation=1,
        source_manifest_hash=MANIFEST,
        source_postgres_pipeline_ids=(7,),
        target_postgres_pipeline_ids=(8,),
        operation_kind=DeploymentOperationKind.APPLY,
    )

    connection.executions.clear()
    connection.block_sql = "pg_catalog.pg_advisory_xact_lock"
    connection.block_release.clear()
    body_entered = False

    async def finalize() -> None:
        nonlocal body_entered
        async with ledger.admit_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            2,
            OTHER_MANIFEST,
            postgres_pipeline_ids=(8,),
        ):
            body_entered = True

    task = asyncio.create_task(finalize())
    await connection.block_started.wait()
    prior = connection.store.ownership.pop(7)
    connection.store.ownership[6] = prior
    connection.block_release.set()

    with pytest.raises(ControllerDriftError, match="changed while source locks"):
        await task
    assert body_entered is False
    assert not any(
        "pg_catalog.pg_advisory_xact_lock" in sql and bound.get("pipeline_id") == 6
        for sql, bound, _pid in connection.executions
    )
    assert connection.in_transaction() is False


async def test_ledger_requires_backend_identity_and_rolls_back_body_error() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        operation_kind=DeploymentOperationKind.APPLY,
    )
    with pytest.raises(DeploymentLedgerError, match="backend id/version"):
        async with ledger.admit("orders", 1, MANIFEST):
            pass
    assert connection.store.deployments == {}

    expected = RuntimeError("backend failed")
    with pytest.raises(RuntimeError, match="backend failed") as raised:
        async with ledger.admit("orders", 1, MANIFEST) as admission:
            _record_success(admission, _identity())
            raise expected
    assert raised.value is expected
    assert connection.store.deployments == {}


async def test_ledger_body_error_invalidates_when_borrowed_rollback_fails() -> None:
    connection = _Connection(_Store())
    connection.fail_rollback = True
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    expected = LookupError("primary deployment body failure")
    await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        operation_kind=DeploymentOperationKind.APPLY,
    )

    with pytest.raises(LookupError, match="primary deployment body failure") as raised:
        async with ledger.admit_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
        ) as admission:
            _record_success(admission, _identity())
            raise expected

    assert raised.value is expected
    assert connection.invalidate_count >= 1
    assert connection.in_transaction() is False
    assert connection.close_count == 0


async def test_ledger_verify_decommission_tombstone_and_reject_reuse() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger, pipeline_ids=(7, 8))
    assert not await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    authority = await _decommission_authority(ledger, pipeline_ids=(7, 8))
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    async with ledger.release(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7, 8),
        operation_id=authority.operation_id,
        expected_owner_epoch=authority.owner_epoch,
        expected_state_epoch=authority.state_epoch,
        result=_deletion_result(authority.operation_id),
    ):
        pass
    receipt = await ledger.inspect_completion(authority.operation_id)
    assert receipt is not None
    assert receipt.terminal_phase is DeploymentPhase.DECOMMISSIONED
    assert receipt.deletion_result == _deletion_result(authority.operation_id)
    assert await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    assert engine.store.ownership == {}
    with pytest.raises(ControllerDriftError):
        await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7, 8))
    with pytest.raises(StaleDeploymentGenerationError, match="permanently decommissioned"):
        async with ledger.admit("orders", 2, OTHER_MANIFEST):
            pass


async def test_borrowed_ledger_reads_leave_connection_idle_and_open() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    assert await ledger.verify("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) == _identity()
    assert not connection.in_transaction()
    assert connection.close_count == 0
    assert not await ledger.is_decommissioned("orders", 1, MANIFEST, postgres_pipeline_ids=(7,))
    assert not connection.in_transaction()
    assert connection.close_count == 0
    assert (
        await ledger.verify_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
        )
        == _identity()
    )
    assert not connection.in_transaction()
    assert not await ledger.is_decommissioned_on_connection(
        connection,  # type: ignore[arg-type]
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
    )
    assert not connection.in_transaction()
    assert connection.close_count == 0


async def test_ledger_query_and_commit_failures_redact_and_invalidate() -> None:
    query_connection = _Connection(_Store())
    query_ledger = AsyncPostgresDeploymentLedger(query_connection)  # type: ignore[arg-type]
    await query_ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        operation_kind=DeploymentOperationKind.APPLY,
    )
    query_connection.fail_sql = "SELECT schema_version, generation"
    with pytest.raises(DeploymentLedgerError) as query_error:
        async with query_ledger.admit_on_connection(
            query_connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
        ):
            pass
    _assert_detached_redaction(query_error.value)
    assert query_connection.invalidate_count >= 1
    assert query_connection.in_transaction() is False

    commit_connection = _Connection(_Store())
    commit_ledger = AsyncPostgresDeploymentLedger(commit_connection)  # type: ignore[arg-type]
    commit_transition = await commit_ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        operation_kind=DeploymentOperationKind.APPLY,
    )
    commit_connection.fail_commit_at = commit_connection.commit_count + 1
    with pytest.raises(DeploymentLedgerError) as commit_error:
        async with commit_ledger.admit_on_connection(
            commit_connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
        ) as admission:
            _record_success(admission, _identity())
    _assert_detached_redaction(commit_error.value)
    assert commit_connection.invalidate_count >= 1
    assert commit_connection.in_transaction() is False
    assert commit_connection.store.receipts == {}
    assert commit_connection.store.deployments == {}
    assert (
        commit_connection.store.operations["orders"]["operation_id"]
        == commit_transition.operation_id
    )


async def test_admit_on_connection_preserves_typed_conflict_and_cleans_transaction() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)

    with pytest.raises(DeploymentGenerationConflictError, match="different manifest"):
        async with ledger.admit_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            OTHER_MANIFEST,
            postgres_pipeline_ids=(7,),
        ):
            pytest.fail("a conflicting generation reached the deployment body")

    assert connection.in_transaction() is False
    assert connection.store.deployments["orders"]["manifest_hash"] == MANIFEST


async def test_ledger_cancellation_waits_for_dispatched_commit_and_leaves_retryable_state() -> None:
    connection = _Connection(_Store())
    connection.block_sql = 'INSERT INTO "pgviewkit_control"."deployment_ledger"'
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await ledger.begin_transition(
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.APPLY,
    )

    async def deploy() -> None:
        async with ledger.admit("orders", 1, MANIFEST, postgres_pipeline_ids=(7,)) as admission:
            _record_success(admission, _identity())

    task = asyncio.create_task(deploy())
    await connection.block_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.block_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert connection.store.deployments["orders"]["backend_pipeline_id"] == PIPELINE_ID
    assert connection.store.ownership[7]["pipeline_name"] == "orders"
    assert connection.invalidate_count >= 1


async def test_admit_on_connection_direct_cancellation_waits_for_commit_and_cleans_state() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await ledger.begin_transition_on_connection(
        connection,  # type: ignore[arg-type]
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        target_postgres_pipeline_ids=(7,),
        operation_kind=DeploymentOperationKind.APPLY,
    )
    connection.block_commit = True
    connection.commit_release.clear()

    async def deploy() -> None:
        async with ledger.admit_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
        ) as admission:
            _record_success(admission, _identity())

    task = asyncio.create_task(deploy())
    await connection.commit_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.commit_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments["orders"]["backend_pipeline_id"] == PIPELINE_ID
    assert connection.store.ownership[7]["pipeline_name"] == "orders"


async def test_admit_on_connection_direct_cancellation_waits_for_rollback_and_cleans_state() -> (
    None
):
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await ledger.begin_transition_on_connection(
        connection,  # type: ignore[arg-type]
        "orders",
        DeploymentPhase.APPLYING,
        1,
        MANIFEST,
        operation_kind=DeploymentOperationKind.APPLY,
    )
    connection.block_rollback = True
    connection.rollback_release.clear()
    entered = asyncio.Event()

    async def deploy() -> None:
        async with ledger.admit_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
        ):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(deploy())
    await entered.wait()
    task.cancel()
    await connection.rollback_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.rollback_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments == {}
    assert connection.store.operations["orders"]["phase"] == DeploymentPhase.APPLYING.value


async def test_ledger_release_body_error_preserves_active_admission() -> None:
    engine = _Engine()
    ledger = AsyncPostgresDeploymentLedger(engine)  # type: ignore[arg-type]
    await _admit(ledger)
    expected = ValueError("cleanup failed")
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    with pytest.raises(ValueError, match="cleanup failed") as raised:
        async with ledger.release(
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            raise expected
    assert raised.value is expected
    assert not await ledger.is_decommissioned(
        "orders",
        1,
        MANIFEST,
        postgres_pipeline_ids=(7,),
        allow_in_progress=True,
    )


async def test_release_on_connection_stale_authority_never_runs_destructive_body() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    body_ran = False

    with pytest.raises(ControllerDriftError, match="exact completed durable transition"):
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch + 1,
            result=_deletion_result(authority.operation_id),
        ):
            body_ran = True

    assert body_ran is False
    assert connection.in_transaction() is False
    assert connection.store.deployments["orders"]["decommissioned"] is False
    assert 7 in connection.store.ownership


@pytest.mark.parametrize("failure", ["read", "commit"])
async def test_release_on_connection_driver_failures_are_detached_and_clean(
    failure: str,
) -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    if failure == "read":
        connection.fail_sql = "SELECT schema_version, generation"
    else:
        connection.fail_commit_at = connection.commit_count + 1
    body_ran = False

    with pytest.raises(DeploymentLedgerError) as raised:
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            body_ran = True

    _assert_detached_redaction(raised.value)
    assert body_ran is (failure == "commit")
    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments["orders"]["decommissioned"] is False
    assert 7 in connection.store.ownership


async def test_release_on_connection_rollback_failure_preserves_body_and_cleans_state() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    connection.fail_rollback = True
    expected = ValueError("primary backend cleanup failure")

    with pytest.raises(ValueError, match="primary backend cleanup failure") as raised:
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            raise expected

    assert raised.value is expected
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments["orders"]["decommissioned"] is False


async def test_release_on_connection_pre_yield_cancellation_never_runs_body_and_cleans_state() -> (
    None
):
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    connection.block_sql = "SELECT schema_version, generation"
    body_ran = False

    async def release() -> None:
        nonlocal body_ran
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            body_ran = True

    task = asyncio.create_task(release())
    await connection.block_started.wait()
    task.cancel()
    connection.block_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert body_ran is False
    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments["orders"]["decommissioned"] is False


async def test_release_on_connection_direct_cancellation_waits_for_commit() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    connection.block_commit = True
    connection.commit_release.clear()

    async def release() -> None:
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            pass

    task = asyncio.create_task(release())
    await connection.commit_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.commit_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.in_transaction() is False
    assert connection.invalidate_count >= 1
    assert connection.store.deployments["orders"]["decommissioned"] is True
    assert connection.store.ownership == {}
    assert "orders" not in connection.store.operations


async def test_release_on_connection_direct_cancellation_waits_for_rollback() -> None:
    connection = _Connection(_Store())
    ledger = AsyncPostgresDeploymentLedger(connection)  # type: ignore[arg-type]
    await _admit(ledger)
    authority = await _decommission_authority(ledger)
    assert authority.operation_id is not None
    assert authority.owner_epoch is not None
    assert authority.state_epoch is not None
    connection.block_rollback = True
    connection.rollback_release.clear()
    entered = asyncio.Event()

    async def release() -> None:
        async with ledger.release_on_connection(
            connection,  # type: ignore[arg-type]
            "orders",
            1,
            MANIFEST,
            postgres_pipeline_ids=(7,),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id),
        ):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(release())
    await entered.wait()
    task.cancel()
    await connection.rollback_started.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    connection.rollback_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert connection.in_transaction() is False
    assert connection.store.deployments["orders"]["decommissioned"] is False
    assert 7 in connection.store.ownership
    assert "orders" in connection.store.operations


async def test_bounded_runner_keeps_event_loop_alive_and_propagates_context() -> None:
    runner = BoundedSyncRunner(1)
    marker = contextvars.ContextVar("marker", default="missing")
    marker.set("copied")
    started = threading.Event()

    def blocking() -> str:
        started.set()
        time.sleep(0.08)
        return marker.get()

    task = asyncio.create_task(runner.run(blocking))
    await asyncio.to_thread(started.wait)
    ticks = 0
    while not task.done():
        ticks += 1
        await asyncio.sleep(0.005)
    assert await task == "copied"
    assert ticks >= 3


async def test_bounded_runner_enforces_limit_and_waits_after_dispatch_cancellation() -> None:
    runner = BoundedSyncRunner(2)
    lock = threading.Lock()
    release = threading.Event()
    two_started = threading.Event()
    running = 0
    maximum = 0
    completed = 0

    def blocking() -> None:
        nonlocal running, maximum, completed
        with lock:
            running += 1
            maximum = max(maximum, running)
            if running == 2:
                two_started.set()
        release.wait()
        with lock:
            running -= 1
            completed += 1

    tasks = [asyncio.create_task(runner.run(blocking)) for _ in range(4)]
    await asyncio.to_thread(two_started.wait)
    tasks[0].cancel()
    await asyncio.sleep(0.02)
    assert not tasks[0].done()
    assert maximum == 2
    release.set()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert isinstance(results[0], asyncio.CancelledError)
    assert completed == 4
    assert maximum == 2


async def test_bounded_runner_rejects_and_closes_awaitable_results() -> None:
    runner = BoundedSyncRunner(1)

    async def accidental() -> None:
        pass

    coroutine = accidental()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: coroutine)
    assert coroutine.cr_frame is None

    class CustomAwaitable:
        closed = False

        def __await__(self) -> Iterator[None]:
            yield

        def close(self) -> None:
            self.closed = True

    custom = CustomAwaitable()
    with pytest.raises(TypeError, match="returned an awaitable"):
        await runner.run(lambda: custom)
    assert custom.closed


@pytest.mark.parametrize("limit", [0, -1])
def test_bounded_runner_rejects_nonpositive_limits(limit: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        BoundedSyncRunner(limit)


@pytest.mark.parametrize("limit", [True, False, 1.5, "2"])
def test_bounded_runner_rejects_noninteger_limits(limit: object) -> None:
    with pytest.raises(TypeError, match="integer"):
        BoundedSyncRunner(limit)  # type: ignore[arg-type]


async def test_observation_timeout_retains_capacity_until_blackholed_worker_returns() -> None:
    runner = BoundedSyncRunner(1)
    started = threading.Event()
    release = threading.Event()
    queued_started = threading.Event()

    def blackhole() -> None:
        started.set()
        assert release.wait(timeout=5)

    try:
        with pytest.raises(AsyncExecutionTimeoutError) as raised:
            await runner.run_observation(
                blackhole,
                timeout_s=0.02,
                operation="blackhole observation",
            )
        assert started.is_set()
        assert raised.value.operation == "blackhole observation"
        assert raised.value.active_workers == 1
        assert runner.active_workers == 1
        assert runner.state is AsyncExecutionState.OPEN

        with pytest.raises(AsyncExecutionTimeoutError):
            await runner.run_observation(
                queued_started.set,
                timeout_s=0.02,
                operation="capacity wait",
            )
        assert queued_started.is_set() is False
        assert runner.active_workers == 1

        with pytest.raises(AsyncExecutionTimeoutError) as close_timeout:
            await runner.aclose(timeout_s=0.02)
        assert close_timeout.value.operation == "close"
        assert close_timeout.value.active_workers == 1
        assert runner.state is AsyncExecutionState.DRAINING

        with pytest.raises(AsyncExecutionClosedError) as closed:
            await runner.run(lambda: None)
        assert closed.value.state is AsyncExecutionState.DRAINING
        with pytest.raises(AsyncExecutionClosedError):
            await runner.run_observation(lambda: None, timeout_s=0.1)
    finally:
        release.set()

    for _ in range(100):
        if runner.active_workers == 0:
            break
        await asyncio.sleep(0.001)
    assert runner.active_workers == 0
    await runner.aclose(timeout_s=0.5)
    await runner.aclose(timeout_s=0.5)
    assert runner.state is AsyncExecutionState.CLOSED


async def test_observation_cancellation_abandons_waiter_but_not_worker_ownership() -> None:
    runner = BoundedSyncRunner(1)
    started = threading.Event()
    release = threading.Event()

    def blackhole() -> None:
        started.set()
        assert release.wait(timeout=5)

    task = asyncio.create_task(
        runner.run_observation(
            blackhole,
            timeout_s=4,
            operation="cancelled observation",
        )
    )
    await asyncio.wait_for(asyncio.to_thread(started.wait), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=0.5)

    assert runner.active_workers == 1
    release.set()
    for _ in range(100):
        if runner.active_workers == 0:
            break
        await asyncio.sleep(0.001)
    assert runner.active_workers == 0
    await runner.aclose(timeout_s=0.5)


async def test_cancelled_capacity_wait_never_dispatches_stale_observation() -> None:
    runner = BoundedSyncRunner(1)
    started = threading.Event()
    release = threading.Event()
    stale_started = threading.Event()

    def blackhole() -> None:
        started.set()
        assert release.wait(timeout=5)

    first = asyncio.create_task(runner.run_observation(blackhole, timeout_s=4, operation="first"))
    await asyncio.wait_for(asyncio.to_thread(started.wait), timeout=1)
    queued = asyncio.create_task(
        runner.run_observation(stale_started.set, timeout_s=4, operation="queued")
    )
    await asyncio.sleep(0)
    queued.cancel()
    with pytest.raises(asyncio.CancelledError):
        await queued
    assert stale_started.is_set() is False

    release.set()
    await first
    await asyncio.sleep(0.02)
    assert stale_started.is_set() is False
    assert runner.active_workers == 0
    await runner.aclose(timeout_s=0.5)


@pytest.mark.parametrize("timeout_s", [0, -1, float("inf"), float("nan"), True])
async def test_runner_rejects_nonfinite_deadlines_without_changing_lifecycle(
    timeout_s: float,
) -> None:
    runner = BoundedSyncRunner(1)
    with pytest.raises(ValueError, match="positive finite"):
        await runner.run_observation(lambda: None, timeout_s=timeout_s)
    with pytest.raises(ValueError, match="positive finite"):
        await runner.aclose(timeout_s=timeout_s)
    assert runner.state is AsyncExecutionState.OPEN
    assert runner.active_workers == 0


@pytest.fixture
async def real_async_engine(postgres_database_url: str) -> Iterator[AsyncEngine]:
    engine = create_async_engine(postgres_database_url, pool_size=2, max_overflow=0)
    try:
        async with engine.connect() as connection:
            assert (await connection.execute(sa.text("SELECT 1"))).scalar_one() == 1
        yield engine
    finally:
        await engine.dispose()


@pytest.mark.integration
async def test_live_async_lock_and_ledger_keep_session_affinity(
    real_async_engine: AsyncEngine,
) -> None:
    schema = f"pgviewkit_async_{uuid.uuid4().hex[:12]}"
    pipeline_name = f"pipeline-{uuid.uuid4()}"
    ledger = AsyncPostgresDeploymentLedger(real_async_engine, schema=schema)
    try:
        async with real_async_engine.begin() as connection:
            for statement in ledger.setup_statements:
                await connection.execute(sa.text(statement))

        lock = AsyncPostgresAdvisoryLock(real_async_engine)
        async with lock.acquire_connection(pipeline_name) as connection:
            before_pid = int(
                (await connection.execute(sa.text("SELECT pg_backend_pid()"))).scalar_one()
            )
            await connection.commit()
            with pytest.raises(ControllerOwnershipError):
                async with lock.acquire(pipeline_name):
                    pytest.fail("a second PostgreSQL session acquired the exclusive lock")
            await ledger.begin_transition_on_connection(
                connection,
                pipeline_name,
                DeploymentPhase.APPLYING,
                1,
                MANIFEST,
                target_postgres_pipeline_ids=(7, 1 << 63),
                operation_kind=DeploymentOperationKind.APPLY,
            )
            async with ledger.admit_on_connection(
                connection,
                pipeline_name,
                1,
                MANIFEST,
                postgres_pipeline_ids=(7, 1 << 63),
            ) as admission:
                _record_success(admission, _identity(), pipeline_name)
            after_pid = int(
                (await connection.execute(sa.text("SELECT pg_backend_pid()"))).scalar_one()
            )
            await connection.rollback()
            assert after_pid == before_pid

        assert (
            await ledger.verify(
                pipeline_name,
                1,
                MANIFEST,
                postgres_pipeline_ids=(7, 1 << 63),
            )
            == _identity()
        )
        async with ledger.admit(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
        ) as idempotent:
            assert idempotent.apply_required is False
        authority = await _decommission_authority(
            ledger,
            pipeline_name=pipeline_name,
            pipeline_ids=(7, 1 << 63),
        )
        assert authority.operation_id is not None
        assert authority.owner_epoch is not None
        assert authority.state_epoch is not None
        async with ledger.release(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
            operation_id=authority.operation_id,
            expected_owner_epoch=authority.owner_epoch,
            expected_state_epoch=authority.state_epoch,
            result=_deletion_result(authority.operation_id, pipeline_name),
        ):
            pass
        assert await ledger.is_decommissioned(
            pipeline_name,
            1,
            MANIFEST,
            postgres_pipeline_ids=(7, 1 << 63),
        )
    finally:
        async with real_async_engine.begin() as connection:
            await connection.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
