from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence

import psycopg
import pytest
import sqlalchemy as sa

import pgviewkit.postgres as postgres_module
from pgviewkit._async import AsyncExecutionTimeoutError
from pgviewkit.postgres import (
    PostgresCDCConfig,
    PostgresConfigurationError,
    postgres_cdc_pipeline_id,
    postgres_cdc_state_is_reset_async,
    reset_postgres_cdc_state_async,
    validate_logical_replication_async,
)

URI = "postgresql://cdc:supersecret@db.internal:5433/chinook"


def _config(**overrides: object) -> PostgresCDCConfig:
    values: dict[str, object] = {
        "uri": URI,
        "publication": "chinook_publication",
        "source_table": '"public"."Invoice"',
    }
    values.update(overrides)
    return PostgresCDCConfig(**values)  # type: ignore[arg-type]


def _signed_pipeline_id(config: PostgresCDCConfig) -> int:
    pipeline_id = postgres_cdc_pipeline_id(config)
    return pipeline_id if pipeline_id < 1 << 63 else pipeline_id - (1 << 64)


def _state_rows(pipeline_ids: Sequence[int]) -> dict[str, dict[int, int]]:
    return {
        relation: dict.fromkeys(pipeline_ids, 1)
        for relation in postgres_module._ETL_STATE_RELATIONS
    }


def test_asyncpg_guarded_transaction_methods_are_recognized_as_native_async() -> None:
    asyncpg = pytest.importorskip("asyncpg")

    for method_name in ("start", "commit", "rollback"):
        method = getattr(asyncpg.transaction.Transaction, method_name)
        assert postgres_module._is_native_async_method(method)


class _AsyncScalarResult:
    def __init__(self, value: object = None):
        self.value = value

    def scalar_one(self) -> object:
        return self.value


class _AsyncStateStore:
    def __init__(
        self,
        *,
        present_relations: set[str] | None = None,
        rows: dict[str, dict[int, int]] | None = None,
        slots: dict[str, bool] | None = None,
        fail_on_sql: str | None = None,
        ignore_delete_for: str | None = None,
        block_on_sql: str | None = None,
    ) -> None:
        self.present_relations = (
            set(postgres_module._ETL_STATE_RELATIONS)
            if present_relations is None
            else set(present_relations)
        )
        self.rows = {
            relation: dict(relation_rows) for relation, relation_rows in (rows or {}).items()
        }
        self.slots = dict(slots or {})
        self.fail_on_sql = fail_on_sql
        self.ignore_delete_for = ignore_delete_for
        self.block_on_sql = block_on_sql
        self.block_started = asyncio.Event()
        self.block_release = asyncio.Event()
        self.executions: list[tuple[str, dict[str, object]]] = []
        self.transactions: list[_AsyncStateTransaction] = []

    @staticmethod
    def _slot_prefix(escaped_pattern: object) -> str:
        pattern = str(escaped_pattern)
        assert pattern.endswith("%")
        return (
            pattern[:-1]
            .replace("\\\\", "\x00")
            .replace("\\_", "_")
            .replace("\\%", "%")
            .replace("\x00", "\\")
        )

    def _matching_slots(self, parameters: Mapping[str, object]) -> set[str]:
        apply_slot = str(parameters["apply_slot"])
        table_sync_prefix = self._slot_prefix(parameters["table_sync_pattern"])
        return {
            slot_name
            for slot_name in self.slots
            if slot_name == apply_slot or slot_name.startswith(table_sync_prefix)
        }

    async def run(
        self,
        sql: str,
        parameters: Mapping[str, object],
    ) -> _AsyncScalarResult:
        bound = dict(parameters)
        self.executions.append((sql, bound))
        if self.fail_on_sql is not None and self.fail_on_sql in sql:
            raise RuntimeError(f"synthetic failure for {URI}")
        if self.block_on_sql is not None and self.block_on_sql in sql:
            self.block_started.set()
            await self.block_release.wait()

        if "to_regclass" in sql:
            return _AsyncScalarResult(str(bound["relation"]) in self.present_relations)
        if "pg_advisory_xact_lock" in sql:
            return _AsyncScalarResult(None)
        if "pg_drop_replication_slot" in sql:
            for slot_name in self._matching_slots(bound):
                self.slots.pop(slot_name)
            return _AsyncScalarResult(None)
        if "pg_catalog.pg_replication_slots" in sql:
            matching = self._matching_slots(bound)
            if "AND active" in sql:
                matching = {slot_name for slot_name in matching if self.slots[slot_name]}
            return _AsyncScalarResult(len(matching))

        for relation in postgres_module._ETL_STATE_RELATIONS:
            if f"FROM {relation}" not in sql:
                continue
            pipeline_id = int(bound["pipeline_id"])
            if sql.startswith("DELETE"):
                if relation != self.ignore_delete_for:
                    self.rows.setdefault(relation, {}).pop(pipeline_id, None)
                return _AsyncScalarResult(None)
            return _AsyncScalarResult(self.rows.get(relation, {}).get(pipeline_id, 0))
        raise AssertionError(f"unexpected state-store SQL: {sql}")


class _AsyncStateTransaction:
    def __init__(self, store: _AsyncStateStore):
        self.store = store
        self.rows_before = {relation: dict(rows) for relation, rows in store.rows.items()}
        self.started = False
        self.committed = False
        self.rolled_back = False

    async def start(self) -> None:
        self.started = True

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.store.rows = {
            relation: dict(relation_rows) for relation, relation_rows in self.rows_before.items()
        }
        # Replication slot deletion remains nontransactional after rollback.
        self.rolled_back = True


class _AwaitableStateTransaction(_AsyncStateTransaction):
    """Model SQLAlchemy's awaitable-but-unstarted AsyncTransaction object."""

    def __init__(self, store: _AsyncStateStore):
        super().__init__(store)
        self.awaited = False

    def __await__(self):  # type: ignore[no-untyped-def]
        self.awaited = True

        async def unexpected_await() -> _AwaitableStateTransaction:
            raise AssertionError("the transaction object must be started through start()")

        return unexpected_await().__await__()


class _SQLAlchemyAsyncConnection:
    def __init__(self, store: _AsyncStateStore):
        self.store = store
        self.close_count = 0

    def begin(self) -> _AsyncStateTransaction:
        transaction = _AsyncStateTransaction(self.store)
        self.store.transactions.append(transaction)
        return transaction

    def in_transaction(self) -> bool:
        return False

    async def execute(
        self,
        statement: object,
        parameters: Mapping[str, object] | None = None,
    ) -> _AsyncScalarResult:
        return await self.store.run(str(statement), parameters or {})

    async def close(self) -> None:
        self.close_count += 1


class _AwaitableTransactionConnection(_SQLAlchemyAsyncConnection):
    def begin(self) -> _AwaitableStateTransaction:
        transaction = _AwaitableStateTransaction(self.store)
        self.store.transactions.append(transaction)
        return transaction


class _TrackingReadConnection:
    def __init__(self, store: _AsyncStateStore, *, active: bool = False):
        self.store = store
        self.active = active
        self.rollback_count = 0

    def in_transaction(self) -> bool:
        return self.active

    async def execute(
        self,
        statement: object,
        parameters: Mapping[str, object] | None = None,
    ) -> _AsyncScalarResult:
        self.active = True
        return await self.store.run(str(statement), parameters or {})

    async def rollback(self) -> None:
        self.rollback_count += 1
        self.active = False


class _SQLAlchemyAsyncEngine:
    def __init__(self, store: _AsyncStateStore):
        self.connection = _SQLAlchemyAsyncConnection(store)
        self.connect_count = 0

    async def connect(self) -> _SQLAlchemyAsyncConnection:
        self.connect_count += 1
        return self.connection


class _AsyncpgConnection:
    def __init__(self, store: _AsyncStateStore):
        self.store = store
        self.close_count = 0

    @staticmethod
    def _parameters(sql: str, arguments: Sequence[object]) -> dict[str, object]:
        if "to_regclass" in sql:
            return {"relation": arguments[0]}
        if "pg_replication_slots" in sql:
            return {
                "apply_slot": arguments[0],
                "table_sync_pattern": arguments[1],
            }
        if "pipeline_id" in sql or "pg_advisory_xact_lock" in sql:
            return {"pipeline_id": arguments[0]}
        return {}

    def transaction(self) -> _AsyncStateTransaction:
        transaction = _AsyncStateTransaction(self.store)
        self.store.transactions.append(transaction)
        return transaction

    def is_in_transaction(self) -> bool:
        return False

    async def fetchval(self, sql: str, *arguments: object) -> object:
        result = await self.store.run(sql, self._parameters(sql, arguments))
        return result.scalar_one()

    async def execute(self, sql: str, *arguments: object) -> str:
        await self.store.run(sql, self._parameters(sql, arguments))
        return "OK"

    async def close(self) -> None:
        self.close_count += 1


@pytest.mark.parametrize("relation", postgres_module._ETL_STATE_RELATIONS)
async def test_async_state_check_detects_each_relation_and_releases_engine_connection(
    relation: str,
) -> None:
    config = _config()
    store = _AsyncStateStore(rows={relation: {_signed_pipeline_id(config): 1}})
    engine = _SQLAlchemyAsyncEngine(store)

    assert await postgres_cdc_state_is_reset_async(engine, [config]) is False
    assert engine.connect_count == engine.connection.close_count == 1


@pytest.mark.parametrize(
    "slot_name",
    [
        "supabase_etl_apply_13406054229111921695",
        "supabase_etl_table_sync_13406054229111921695_12345",
    ],
)
async def test_async_state_check_supports_asyncpg_and_borrows_caller_connection(
    slot_name: str,
) -> None:
    connection = _AsyncpgConnection(_AsyncStateStore(slots={slot_name: False}))

    assert await postgres_cdc_state_is_reset_async(connection, [_config()]) is False
    assert connection.close_count == 0
    assert any("$1" in sql and ":apply_slot" not in sql for sql, _ in connection.store.executions)


async def test_async_state_check_restores_only_its_implicit_borrowed_transaction() -> None:
    idle = _TrackingReadConnection(_AsyncStateStore())
    assert await postgres_cdc_state_is_reset_async(idle, [_config()]) is True
    assert idle.in_transaction() is False
    assert idle.rollback_count == 1

    caller_transaction = _TrackingReadConnection(
        _AsyncStateStore(),
        active=True,
    )
    assert (
        await postgres_cdc_state_is_reset_async(
            caller_transaction,
            [_config()],
        )
        is True
    )
    assert caller_transaction.in_transaction() is True
    assert caller_transaction.rollback_count == 0


@pytest.mark.parametrize(
    "configs",
    [
        [],
        [_config(), _config(uri="postgresql://cdc@other.internal:5433/chinook")],
        [_config(), _config(uri="postgresql://other@db.internal:5433/chinook")],
        [_config(), _config(uri="postgresql://cdc@db.internal:5433/other")],
    ],
)
async def test_async_state_operations_reject_invalid_groups_before_database_access(
    configs: list[PostgresCDCConfig],
) -> None:
    store = _AsyncStateStore()
    engine = _SQLAlchemyAsyncEngine(store)

    with pytest.raises(ValueError, match=r"at least one|one endpoint"):
        await postgres_cdc_state_is_reset_async(engine, configs)
    with pytest.raises((ValueError, PostgresConfigurationError)):
        await reset_postgres_cdc_state_async(
            engine,
            configs,
            destructive_acknowledged=True,
        )
    assert engine.connect_count == 0


async def test_public_async_postgres_helpers_reject_sync_sqlalchemy_before_io() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    checkouts = 0

    @sa.event.listens_for(engine, "checkout")
    def checkout(*_args: object) -> None:
        nonlocal checkouts
        checkouts += 1

    with pytest.raises(TypeError, match="synchronous connectable"):
        await validate_logical_replication_async(engine, _config())
    with pytest.raises(TypeError, match="synchronous connectable"):
        await postgres_cdc_state_is_reset_async(engine, [_config()])
    with pytest.raises(TypeError, match="synchronous connectable"):
        await reset_postgres_cdc_state_async(
            engine,
            [_config()],
            destructive_acknowledged=True,
        )
    assert checkouts == 0

    with engine.connect() as connection:
        statements = 0

        @sa.event.listens_for(engine, "before_cursor_execute")
        def before_cursor_execute(*_args: object) -> None:
            nonlocal statements
            statements += 1

        with pytest.raises(TypeError, match="synchronous connectable"):
            await validate_logical_replication_async(connection, _config())
        with pytest.raises(TypeError, match="synchronous connectable"):
            await postgres_cdc_state_is_reset_async(connection, [_config()])
        with pytest.raises(TypeError, match="synchronous connectable"):
            await reset_postgres_cdc_state_async(
                connection,
                [_config()],
                destructive_acknowledged=True,
            )

        assert statements == 0
        assert connection.in_transaction() is False

    engine.dispose()


async def test_bare_psycopg_async_connection_is_borrowed_and_state_rejected_before_sql() -> None:
    connection = psycopg.AsyncConnection.__new__(psycopg.AsyncConnection)

    async with postgres_module._async_connectable_context(connection) as borrowed:
        assert borrowed is connection

    with pytest.raises(TypeError, match="bare psycopg AsyncConnection"):
        await validate_logical_replication_async(connection, _config())
    with pytest.raises(TypeError, match="bare psycopg AsyncConnection"):
        await postgres_cdc_state_is_reset_async(connection, [_config()])
    with pytest.raises(TypeError, match="bare psycopg AsyncConnection"):
        await reset_postgres_cdc_state_async(
            connection,
            [_config()],
            destructive_acknowledged=True,
        )


@pytest.mark.parametrize("method_name", ["connect", "execute", "cursor"])
async def test_public_async_postgres_helpers_reject_sync_ducks_before_io(
    method_name: str,
) -> None:
    class SyncDuck:
        calls = 0

    duck = SyncDuck()

    def synchronous_method(*_args: object, **_kwargs: object) -> None:
        duck.calls += 1
        raise AssertionError(f"synchronous {method_name} was called")

    setattr(duck, method_name, synchronous_method)
    with pytest.raises(TypeError, match="native async"):
        await validate_logical_replication_async(duck, _config())
    with pytest.raises(TypeError, match="native async"):
        await postgres_cdc_state_is_reset_async(duck, [_config()])
    with pytest.raises(TypeError, match="native async"):
        await reset_postgres_cdc_state_async(
            duck,
            [_config()],
            destructive_acknowledged=True,
        )
    assert duck.calls == 0


async def test_async_state_check_redacts_and_detaches_database_failures() -> None:
    connection = _SQLAlchemyAsyncConnection(_AsyncStateStore(fail_on_sql="to_regclass"))

    with pytest.raises(PostgresConfigurationError, match="details redacted") as raised:
        await postgres_cdc_state_is_reset_async(connection, [_config()])

    assert URI not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True
    assert connection.close_count == 0

    class _TypeBrokenConnection:
        async def execute(self, *_args: object) -> object:
            raise TypeError(URI)

    with pytest.raises(PostgresConfigurationError, match="details redacted") as type_error:
        await postgres_cdc_state_is_reset_async(_TypeBrokenConnection(), [_config()])
    assert URI not in str(type_error.value)
    assert type_error.value.__cause__ is None

    with pytest.raises(TypeError, match="Expected SQLAlchemy"):
        await postgres_cdc_state_is_reset_async(object(), [_config()])


async def test_async_reset_requires_literal_ack_before_database_access() -> None:
    engine = _SQLAlchemyAsyncEngine(_AsyncStateStore())

    with pytest.raises(PostgresConfigurationError, match="destructive_acknowledged=True"):
        await reset_postgres_cdc_state_async(
            engine,
            [_config()],
            destructive_acknowledged=False,  # type: ignore[arg-type]
        )

    assert engine.connect_count == 0


async def test_async_reset_rejects_caller_transaction_before_mutation_io() -> None:
    class ActiveSQLAlchemyConnection(_SQLAlchemyAsyncConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.begin_calls = 0
            self.execute_calls = 0

        def in_transaction(self) -> bool:
            return True

        def begin(self) -> _AsyncStateTransaction:
            self.begin_calls += 1
            return super().begin()

        async def execute(
            self,
            statement: object,
            parameters: Mapping[str, object] | None = None,
        ) -> _AsyncScalarResult:
            self.execute_calls += 1
            return await super().execute(statement, parameters)

    class ActiveAsyncpgConnection(_AsyncpgConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.transaction_calls = 0
            self.query_calls = 0

        def is_in_transaction(self) -> bool:
            return True

        def transaction(self) -> _AsyncStateTransaction:
            self.transaction_calls += 1
            return super().transaction()

        async def fetchval(self, sql: str, *arguments: object) -> object:
            self.query_calls += 1
            return await super().fetchval(sql, *arguments)

        async def execute(self, sql: str, *arguments: object) -> str:
            self.query_calls += 1
            return await super().execute(sql, *arguments)

    sqlalchemy_connection = ActiveSQLAlchemyConnection(_AsyncStateStore())
    asyncpg_connection = ActiveAsyncpgConnection(_AsyncStateStore())
    for connection in (sqlalchemy_connection, asyncpg_connection):
        with pytest.raises(PostgresConfigurationError, match="idle async PostgreSQL"):
            await reset_postgres_cdc_state_async(
                connection,
                [_config()],
                destructive_acknowledged=True,
            )

    assert sqlalchemy_connection.begin_calls == 0
    assert sqlalchemy_connection.execute_calls == 0
    assert sqlalchemy_connection.in_transaction() is True
    assert asyncpg_connection.transaction_calls == 0
    assert asyncpg_connection.query_calls == 0
    assert asyncpg_connection.is_in_transaction() is True


async def test_async_reset_rejects_sync_transaction_protocol_before_state_sql() -> None:
    class SyncTransaction:
        calls = 0

        def start(self) -> None:
            self.calls += 1

        def commit(self) -> None:
            self.calls += 1

        def rollback(self) -> None:
            self.calls += 1

    class Connection:
        def __init__(self) -> None:
            self.transaction = SyncTransaction()
            self.execute_calls = 0

        def in_transaction(self) -> bool:
            return False

        def begin(self) -> SyncTransaction:
            return self.transaction

        async def execute(self, *_args: object, **_kwargs: object) -> object:
            self.execute_calls += 1
            raise AssertionError("state SQL executed with a sync transaction")

        async def close(self) -> None:
            return None

    connection = Connection()
    with pytest.raises(TypeError, match="missing required operations"):
        await reset_postgres_cdc_state_async(
            connection,
            [_config()],
            destructive_acknowledged=True,
        )
    assert connection.transaction.calls == 0
    assert connection.execute_calls == 0


async def test_async_reset_requires_poison_capability_before_transaction_or_sql() -> None:
    class Connection:
        def __init__(self) -> None:
            self.begin_calls = 0
            self.execute_calls = 0

        def in_transaction(self) -> bool:
            return False

        def begin(self) -> None:
            self.begin_calls += 1

        async def execute(self, *_args: object, **_kwargs: object) -> object:
            self.execute_calls += 1

    connection = Connection()
    with pytest.raises(TypeError, match="connection that can be poisoned"):
        await reset_postgres_cdc_state_async(
            connection,
            [_config()],
            destructive_acknowledged=True,
        )
    assert connection.begin_calls == 0
    assert connection.execute_calls == 0


async def test_async_reset_refuses_incomplete_store_and_active_slots() -> None:
    config = _config()
    signed_id = _signed_pipeline_id(config)
    present = set(postgres_module._ETL_STATE_RELATIONS)
    present.remove("etl.replication_progress")
    incomplete = _AsyncStateStore(
        present_relations=present,
        rows=_state_rows([signed_id]),
    )

    with pytest.raises(PostgresConfigurationError, match="state store is incomplete"):
        await reset_postgres_cdc_state_async(
            _SQLAlchemyAsyncConnection(incomplete),
            [config],
            destructive_acknowledged=True,
        )
    assert incomplete.transactions[0].rolled_back is True
    assert incomplete.rows == _state_rows([signed_id])

    unsigned_id = postgres_cdc_pipeline_id(config)
    active = _AsyncStateStore(
        rows=_state_rows([signed_id]),
        slots={f"supabase_etl_apply_{unsigned_id}": True},
    )
    with pytest.raises(PostgresConfigurationError, match="slots are active"):
        await reset_postgres_cdc_state_async(
            _AsyncpgConnection(active),
            [config],
            destructive_acknowledged=True,
        )
    assert active.transactions[0].rolled_back is True
    assert active.slots == {f"supabase_etl_apply_{unsigned_id}": True}


async def test_async_reset_is_exact_commits_verifies_and_preserves_unrelated_state() -> None:
    invoice = _config()
    customer = _config(
        publication="customer_publication",
        source_table='"public"."Customer"',
    )
    target_unsigned_ids = {
        postgres_cdc_pipeline_id(invoice),
        postgres_cdc_pipeline_id(customer),
    }
    target_signed_ids = {
        _signed_pipeline_id(invoice),
        _signed_pipeline_id(customer),
    }
    unrelated_id = 77
    store = _AsyncStateStore(
        rows=_state_rows([*target_signed_ids, unrelated_id]),
        slots={
            **{f"supabase_etl_apply_{pipeline_id}": False for pipeline_id in target_unsigned_ids},
            **{
                f"supabase_etl_table_sync_{pipeline_id}_{index}": False
                for index, pipeline_id in enumerate(target_unsigned_ids, start=10)
            },
            f"supabase_etl_apply_{unrelated_id}": False,
        },
    )
    engine = _SQLAlchemyAsyncEngine(store)

    reset_ids = await reset_postgres_cdc_state_async(
        engine,
        [customer, invoice],
        destructive_acknowledged=True,
    )

    assert reset_ids == tuple(sorted(target_unsigned_ids))
    assert engine.connect_count == engine.connection.close_count == 2
    assert store.transactions[0].started is True
    assert store.transactions[0].committed is True
    assert store.transactions[0].rolled_back is False
    assert all(rows == {unrelated_id: 1} for rows in store.rows.values())
    assert store.slots == {f"supabase_etl_apply_{unrelated_id}": False}


async def test_async_reset_accepts_sqlalchemy_awaitable_transaction_object() -> None:
    config = _config()
    signed_id = _signed_pipeline_id(config)
    store = _AsyncStateStore(rows=_state_rows([signed_id]))
    connection = _AwaitableTransactionConnection(store)

    assert await reset_postgres_cdc_state_async(
        connection,
        [config],
        destructive_acknowledged=True,
    ) == (postgres_cdc_pipeline_id(config),)

    transaction = store.transactions[0]
    assert isinstance(transaction, _AwaitableStateTransaction)
    assert transaction.awaited is False
    assert transaction.started is True
    assert transaction.committed is True


async def test_asyncpg_reset_uses_positional_queries_commits_and_borrows_connection() -> None:
    config = _config()
    signed_id = _signed_pipeline_id(config)
    store = _AsyncStateStore(rows=_state_rows([signed_id]))
    connection = _AsyncpgConnection(store)

    assert await reset_postgres_cdc_state_async(
        connection,
        [config],
        destructive_acknowledged=True,
    ) == (postgres_cdc_pipeline_id(config),)

    assert store.transactions[0].committed is True
    assert connection.close_count == 0
    assert all(":" not in sql for sql, _ in store.executions)


async def test_async_reset_normalizes_partial_failures_and_restores_sql_rows() -> None:
    config = _config()
    unsigned_id = postgres_cdc_pipeline_id(config)
    signed_id = _signed_pipeline_id(config)
    original_rows = _state_rows([signed_id])
    store = _AsyncStateStore(
        rows=original_rows,
        slots={f"supabase_etl_apply_{unsigned_id}": False},
        fail_on_sql="DELETE FROM etl.table_schemas",
    )

    with pytest.raises(PostgresConfigurationError, match="may be partial") as raised:
        await reset_postgres_cdc_state_async(
            _SQLAlchemyAsyncConnection(store),
            [config],
            destructive_acknowledged=True,
        )

    assert store.transactions[0].rolled_back is True
    assert store.transactions[0].committed is False
    assert store.rows == original_rows
    assert store.slots == {}
    assert URI not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True


async def test_async_reset_fails_closed_when_commit_cannot_be_verified() -> None:
    config = _config()
    signed_id = _signed_pipeline_id(config)
    store = _AsyncStateStore(
        rows=_state_rows([signed_id]),
        ignore_delete_for="etl.replication_state",
    )

    with pytest.raises(PostgresConfigurationError, match="could not be verified"):
        await reset_postgres_cdc_state_async(
            _SQLAlchemyAsyncConnection(store),
            [config],
            destructive_acknowledged=True,
        )

    assert store.transactions[0].committed is True
    assert store.rows["etl.replication_state"] == {signed_id: 1}


async def test_async_reset_cancellation_rolls_back_rows_releases_owned_connection() -> None:
    config = _config()
    unsigned_id = postgres_cdc_pipeline_id(config)
    signed_id = _signed_pipeline_id(config)
    original_rows = _state_rows([signed_id])
    store = _AsyncStateStore(
        rows=original_rows,
        slots={f"supabase_etl_apply_{unsigned_id}": False},
        block_on_sql="DELETE FROM etl.destination_tables_metadata",
    )
    engine = _SQLAlchemyAsyncEngine(store)
    task = asyncio.create_task(
        reset_postgres_cdc_state_async(
            engine,
            [config],
            destructive_acknowledged=True,
        )
    )
    await asyncio.wait_for(store.block_started.wait(), timeout=1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert store.transactions[0].rolled_back is True
    assert store.transactions[0].committed is False
    assert store.rows == original_rows
    assert store.slots == {}
    assert engine.connect_count == engine.connection.close_count == 1


async def test_async_state_check_timeout_waits_for_borrowed_rollback_cleanup() -> None:
    class BlockingRollbackConnection(_TrackingReadConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.rollback_started = asyncio.Event()
            self.rollback_release = asyncio.Event()

        async def rollback(self) -> None:
            self.rollback_count += 1
            self.rollback_started.set()
            await self.rollback_release.wait()
            self.active = False

    store = _AsyncStateStore(block_on_sql="to_regclass")
    connection = BlockingRollbackConnection(store)
    state_check = asyncio.create_task(
        postgres_cdc_state_is_reset_async(
            connection,
            [_config()],
            timeout_s=0.02,
        )
    )
    await asyncio.wait_for(store.block_started.wait(), timeout=1)
    await asyncio.wait_for(connection.rollback_started.wait(), timeout=1)
    assert state_check.done() is False
    assert connection.in_transaction() is True

    connection.rollback_release.set()
    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await state_check
    assert raised.value.operation == "PostgreSQL connector state check"
    assert connection.rollback_count == 1
    assert connection.in_transaction() is False


async def test_async_reset_timeout_rolls_back_before_returning_typed_error() -> None:
    config = _config()
    signed_id = _signed_pipeline_id(config)
    original_rows = _state_rows([signed_id])
    store = _AsyncStateStore(
        rows=original_rows,
        block_on_sql="DELETE FROM etl.destination_tables_metadata",
    )
    engine = _SQLAlchemyAsyncEngine(store)

    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await reset_postgres_cdc_state_async(
            engine,
            [config],
            destructive_acknowledged=True,
            timeout_s=0.02,
        )

    assert raised.value.operation == "PostgreSQL connector state reset"
    assert store.transactions[0].rolled_back is True
    assert store.transactions[0].committed is False
    assert store.rows == original_rows
    assert engine.connect_count == engine.connection.close_count == 1


async def test_async_validation_timeout_restores_borrowed_connection_state() -> None:
    store = _AsyncStateStore(block_on_sql="has_function_privilege")
    connection = _TrackingReadConnection(store)

    with pytest.raises(AsyncExecutionTimeoutError) as raised:
        await validate_logical_replication_async(
            connection,
            _config(),
            timeout_s=0.02,
        )

    assert raised.value.operation == "PostgreSQL logical replication validation"
    assert connection.rollback_count == 1
    assert connection.in_transaction() is False


@pytest.mark.parametrize("timeout_s", [0, -1, float("inf"), float("nan"), True])
async def test_async_postgres_helpers_reject_nonfinite_deadlines_before_io(
    timeout_s: float,
) -> None:
    engine = _SQLAlchemyAsyncEngine(_AsyncStateStore())

    with pytest.raises(ValueError, match="positive finite"):
        await postgres_cdc_state_is_reset_async(engine, [_config()], timeout_s=timeout_s)
    with pytest.raises(ValueError, match="positive finite"):
        await validate_logical_replication_async(engine, _config(), timeout_s=timeout_s)
    with pytest.raises(ValueError, match="positive finite"):
        await reset_postgres_cdc_state_async(
            engine,
            [_config()],
            destructive_acknowledged=True,
            timeout_s=timeout_s,
        )
    assert engine.connect_count == 0


async def test_async_reset_repeated_cancel_waits_for_borrowed_commit() -> None:
    class BlockingCommitTransaction(_AsyncStateTransaction):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.commit_started = asyncio.Event()
            self.commit_release = asyncio.Event()

        async def commit(self) -> None:
            self.commit_started.set()
            await self.commit_release.wait()
            await super().commit()

    class BorrowedConnection(_SQLAlchemyAsyncConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.transaction = BlockingCommitTransaction(store)
            self.invalidations = 0

        def in_transaction(self) -> bool:
            return self.transaction.started and not (
                self.transaction.committed or self.transaction.rolled_back
            )

        def begin(self) -> BlockingCommitTransaction:
            self.store.transactions.append(self.transaction)
            return self.transaction

        async def invalidate(self) -> None:
            self.invalidations += 1

    config = _config()
    connection = BorrowedConnection(
        _AsyncStateStore(rows=_state_rows([_signed_pipeline_id(config)]))
    )
    reset = asyncio.create_task(
        reset_postgres_cdc_state_async(
            connection,
            [config],
            destructive_acknowledged=True,
        )
    )
    await connection.transaction.commit_started.wait()
    reset.cancel()
    await asyncio.sleep(0)
    reset.cancel()
    await asyncio.sleep(0)
    assert reset.done() is False
    connection.transaction.commit_release.set()
    with pytest.raises(asyncio.CancelledError):
        await reset

    assert connection.transaction.committed is True
    assert connection.transaction.rolled_back is False
    assert connection.invalidations == 0
    assert connection.close_count == 0
    assert connection.in_transaction() is False


async def test_async_reset_commit_and_rollback_failure_invalidates_before_cancellation() -> None:
    class FailingTransaction(_AsyncStateTransaction):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.commit_started = asyncio.Event()
            self.commit_release = asyncio.Event()
            self.rollback_started = asyncio.Event()
            self.rollback_release = asyncio.Event()

        async def commit(self) -> None:
            self.commit_started.set()
            await self.commit_release.wait()
            raise RuntimeError("synthetic uncertain commit")

        async def rollback(self) -> None:
            self.rollback_started.set()
            await self.rollback_release.wait()
            raise RuntimeError("synthetic rollback failure")

    class BorrowedConnection(_SQLAlchemyAsyncConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.transaction = FailingTransaction(store)
            self.invalidations = 0

        def in_transaction(self) -> bool:
            return self.transaction.started and not self.transaction.committed

        def begin(self) -> FailingTransaction:
            self.store.transactions.append(self.transaction)
            return self.transaction

        async def invalidate(self) -> None:
            self.invalidations += 1

    config = _config()
    connection = BorrowedConnection(
        _AsyncStateStore(rows=_state_rows([_signed_pipeline_id(config)]))
    )
    reset = asyncio.create_task(
        reset_postgres_cdc_state_async(
            connection,
            [config],
            destructive_acknowledged=True,
        )
    )
    await connection.transaction.commit_started.wait()
    reset.cancel()
    await asyncio.sleep(0)
    reset.cancel()
    connection.transaction.commit_release.set()
    await connection.transaction.rollback_started.wait()
    reset.cancel()
    await asyncio.sleep(0)
    assert reset.done() is False
    connection.transaction.rollback_release.set()
    with pytest.raises(asyncio.CancelledError):
        await reset

    assert connection.invalidations == 1
    assert connection.close_count == 0


async def test_asyncpg_shaped_reset_terminates_after_rollback_failure() -> None:
    class FailingRollbackTransaction(_AsyncStateTransaction):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.rollback_started = asyncio.Event()
            self.rollback_release = asyncio.Event()

        async def rollback(self) -> None:
            self.rollback_started.set()
            await self.rollback_release.wait()
            raise RuntimeError("synthetic asyncpg rollback failure")

    class AsyncpgShapedConnection(_AsyncpgConnection):
        def __init__(self, store: _AsyncStateStore):
            super().__init__(store)
            self.value = FailingRollbackTransaction(store)
            self.terminated = False

        def transaction(self) -> FailingRollbackTransaction:
            self.store.transactions.append(self.value)
            return self.value

        async def terminate(self) -> None:
            self.terminated = True

    config = _config()
    unsigned_id = postgres_cdc_pipeline_id(config)
    signed_id = _signed_pipeline_id(config)
    store = _AsyncStateStore(
        rows=_state_rows([signed_id]),
        slots={f"supabase_etl_apply_{unsigned_id}": False},
        block_on_sql="DELETE FROM etl.destination_tables_metadata",
    )
    connection = AsyncpgShapedConnection(store)
    reset = asyncio.create_task(
        reset_postgres_cdc_state_async(
            connection,
            [config],
            destructive_acknowledged=True,
        )
    )
    await store.block_started.wait()
    reset.cancel()
    await connection.value.rollback_started.wait()
    reset.cancel()
    await asyncio.sleep(0)
    assert reset.done() is False
    connection.value.rollback_release.set()
    with pytest.raises(asyncio.CancelledError):
        await reset

    assert connection.terminated is True
    assert connection.close_count == 0
