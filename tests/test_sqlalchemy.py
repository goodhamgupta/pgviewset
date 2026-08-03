from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from pgviewkit._async import AsyncExecutionTimeoutError
from pgviewkit.models import ConnectorConfig
from pgviewkit.sql import AdHocSql, ProgramSql
from pgviewkit.sqlalchemy import (
    FelderaColumn,
    SchemaMappingError,
    SQLAlchemyIntegrationError,
    SQLAlchemyTableRegistration,
    UnsupportedPostgresTypeError,
    create_table_ddl,
    postgresql_type_to_feldera,
    quote_feldera_identifier,
    reflect_metadata_async,
    reflect_table,
    reflect_table_async,
    register_metadata,
    register_table,
)


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        (sa.Boolean, "BOOLEAN"),
        (postgresql.BYTEA, "VARBINARY"),
        (sa.String, "VARCHAR"),
        (lambda: sa.String(64), "VARCHAR(64)"),
        (lambda: sa.CHAR(4), "CHAR(4)"),
        (sa.Text, "VARCHAR"),
        (sa.Date, "DATE"),
        (sa.Time, "TIME"),
        (sa.DateTime, "TIMESTAMP"),
        (sa.SmallInteger, "SMALLINT"),
        (sa.Integer, "INTEGER"),
        (sa.BigInteger, "BIGINT"),
        (sa.REAL, "REAL"),
        (sa.Float, "DOUBLE"),
        (postgresql.DOUBLE_PRECISION, "DOUBLE"),
        (postgresql.UUID, "UUID"),
        (postgresql.JSON, "VARIANT"),
        (postgresql.JSONB, "VARIANT"),
        (lambda: sa.Numeric(28, 10), "DECIMAL(28, 10)"),
        (lambda: sa.Numeric(12), "DECIMAL(12, 0)"),
        (lambda: postgresql.ARRAY(sa.Integer(), dimensions=2), "INTEGER ARRAY ARRAY"),
    ],
)
def test_documented_postgres_types_map_losslessly(
    factory: Callable[[], object],
    expected: str,
) -> None:
    assert postgresql_type_to_feldera(factory()) == expected


@pytest.mark.parametrize(
    "type_",
    [
        postgresql.TIMESTAMP(timezone=True),
        postgresql.TIME(timezone=True),
        postgresql.INTERVAL(),
        sa.Numeric(),
        sa.Numeric(29, 2),
        sa.Numeric(12, 11),
        postgresql.INET(),
        postgresql.ENUM("open", "closed", name="state"),
    ],
)
def test_ambiguous_or_unsupported_postgres_types_fail_closed(type_: object) -> None:
    with pytest.raises(UnsupportedPostgresTypeError):
        postgresql_type_to_feldera(type_, table="public.orders", column="value")


def test_register_table_preserves_order_keys_and_schema_diagnostics() -> None:
    metadata = sa.MetaData()
    table = sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.BigInteger(), primary_key=True, nullable=True),
        sa.Column("note", sa.Text(), nullable=True, server_default=""),
        schema="billing",
    )

    registration = register_table(table, feldera_name="BillingOrders", require_primary_key=True)

    assert registration.source_key == "billing.orders"
    assert registration.feldera_name == "BillingOrders"
    assert tuple(column.name for column in registration.columns) == ("id", "note")
    assert registration.primary_key == ("id",)
    assert registration.columns[0].nullable is False
    assert {item.code for item in registration.diagnostics} == {
        "primary_key_forces_not_null",
        "server_default_not_copied",
    }


def test_register_table_rejects_omitted_keys_unknown_columns_and_missing_key() -> None:
    metadata = sa.MetaData()
    keyed = sa.Table(
        "keyed",
        metadata,
        sa.Column("tenant_id", sa.Integer(), primary_key=True),
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("value", sa.String()),
    )
    keyless = sa.Table(
        "keyless",
        metadata,
        sa.Column("value", sa.String()),
    )

    with pytest.raises(SchemaMappingError, match="omit primary-key"):
        register_table(keyed, include_columns=("tenant_id", "value"))
    with pytest.raises(SchemaMappingError, match="Unknown columns"):
        register_table(keyed, include_columns=("tenant_id", "id", "missing"))
    warning = register_table(keyless)
    assert warning.has_errors is False
    assert [item.code for item in warning.diagnostics] == ["missing_primary_key"]
    with pytest.raises(SchemaMappingError, match="missing_primary_key"):
        register_table(keyless, require_primary_key=True)


def test_registration_lowers_to_explicit_feldera_ddl_and_source_model() -> None:
    metadata = sa.MetaData()
    table = sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("description", sa.Text(), nullable=True),
    )
    registration = register_table(table)
    connector = ConnectorConfig(
        name="orders_cdc",
        transport="postgres_cdc_input",
        config={
            "uri": "postgresql://cdc:p'ass@db/app",
            "publication": "orders_publication",
            "source_table": "public.orders",
        },
    )

    ddl = create_table_ddl(registration, connector=connector)
    source = registration.to_source_table(connector=connector)

    assert type(ddl) is ProgramSql
    assert '"id" BIGINT NOT NULL' in ddl
    assert '"description" VARCHAR NULL' in ddl
    assert 'PRIMARY KEY ("id")' in ddl
    assert "'materialized' = 'true'" in ddl
    assert "'connectors' =" in ddl
    assert "p''ass" in ddl
    assert source.name == "orders"
    assert source.primary_key == ("id",)
    assert source.columns[1].nullable is True
    assert source.connectors == (connector,)


@pytest.mark.parametrize(
    "sql_type",
    [
        AdHocSql("SELECT * FROM output"),
        sa.select(sa.literal(1)),
    ],
)
def test_manual_feldera_columns_reject_statement_dialects_and_expression_trees(
    sql_type: object,
) -> None:
    with pytest.raises(SchemaMappingError):
        FelderaColumn(name="value", sql_type=sql_type, nullable=False)  # type: ignore[arg-type]


def test_manual_registration_rejects_unvalidated_column_values() -> None:
    with pytest.raises(SchemaMappingError, match="FelderaColumn"):
        SQLAlchemyTableRegistration(
            source_name="orders",
            source_schema=None,
            feldera_name="orders",
            columns=(sa.select(sa.literal(1)),),  # type: ignore[arg-type]
        )


def test_register_metadata_is_deterministic_filterable_and_rejects_name_collisions() -> None:
    metadata = sa.MetaData()
    sa.Table("zeta", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    sa.Table(
        "alpha",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        schema="tenant",
    )

    registrations = register_metadata(metadata)
    assert tuple(item.source_key for item in registrations) == ("zeta", "tenant.alpha")
    selected = register_metadata(metadata, include_tables=("alpha",))
    assert tuple(item.source_key for item in selected) == ("tenant.alpha",)

    with pytest.raises(SchemaMappingError, match="same Feldera name"):
        register_metadata(
            metadata,
            feldera_names={"zeta": "same", "tenant.alpha": "same"},
        )


def test_reflect_table_round_trips_a_real_sqlalchemy_schema() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("name", sa.String(40), nullable=True),
    )
    metadata.create_all(engine)

    registration = reflect_table(engine, "orders", require_primary_key=True)

    assert registration.source_name == "orders"
    assert registration.primary_key == ("id",)
    assert tuple(column.sql_type for column in registration.columns) == (
        "INTEGER",
        "VARCHAR(40)",
    )
    engine.dispose()


def test_invalid_integration_inputs_and_identifiers_fail_with_focused_errors() -> None:
    with pytest.raises(SQLAlchemyIntegrationError, match="Expected a SQLAlchemy"):
        register_table(object())
    with pytest.raises(SchemaMappingError, match="non-empty"):
        quote_feldera_identifier("")
    assert quote_feldera_identifier('A"B') == '"A""B"'


@pytest.mark.parametrize(
    "type_",
    [
        sa.Float(54),
        sa.String(collation="en_US"),
        postgresql.ARRAY(sa.Integer(), dimensions=-1),
    ],
)
def test_type_mapping_rejects_invalid_precision_collation_and_array_shape(
    type_: object,
) -> None:
    with pytest.raises(UnsupportedPostgresTypeError):
        postgresql_type_to_feldera(type_)


def test_array_mapping_requires_an_explicit_fixed_dimension_count() -> None:
    with pytest.raises(UnsupportedPostgresTypeError, match="declared explicitly"):
        postgresql_type_to_feldera(postgresql.ARRAY(sa.Integer()))


class _MissingItemArray:
    __visit_name__ = "ARRAY"
    item_type = None

    def compile(self, **_kwargs: object) -> str:
        return "ARRAY"


class _UncompilableType:
    def compile(self, **_kwargs: object) -> str:
        raise RuntimeError("cannot compile")


def test_type_mapping_reports_missing_array_items_and_compilation_failures() -> None:
    with pytest.raises(UnsupportedPostgresTypeError, match="element type"):
        postgresql_type_to_feldera(_MissingItemArray())
    with pytest.raises(UnsupportedPostgresTypeError):
        postgresql_type_to_feldera(_UncompilableType())


def test_register_table_rejects_generated_columns_for_native_cdc() -> None:
    class Base(DeclarativeBase):
        pass

    class Order(Base):
        __tablename__ = "orders"

        id: Mapped[int] = mapped_column(primary_key=True)
        subtotal: Mapped[int] = mapped_column(sa.Integer())
        tax: Mapped[int] = mapped_column(sa.Integer())
        total: Mapped[int] = mapped_column(
            sa.Integer(),
            sa.Computed("subtotal + tax"),
        )

    with pytest.raises(SchemaMappingError) as raised:
        register_table(Order, require_primary_key=True)

    assert {
        (diagnostic.code, diagnostic.severity)
        for diagnostic in raised.value.diagnostics
        if diagnostic.column == "total"
    } == {("generated_column_not_supported", "error")}

    registration = register_table(
        Order,
        include_columns=("id", "subtotal", "tax"),
        require_primary_key=True,
    )
    assert registration.source_name == "orders"
    assert registration.primary_key == ("id",)
    assert registration.to_source_table().connectors == ()


def test_reflection_rejects_generated_columns_even_without_primary_key_enforcement() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table(
        "computed_orders",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("subtotal", sa.Integer(), nullable=False),
        sa.Column("total", sa.Integer(), sa.Computed("subtotal * 2")),
    )
    metadata.create_all(engine)

    with pytest.raises(SchemaMappingError) as raised:
        reflect_table(engine, "computed_orders", require_primary_key=False)

    assert "generated_column_not_supported" in str(raised.value)
    engine.dispose()


def test_register_table_rejects_empty_selection_and_invalid_output_name() -> None:
    metadata = sa.MetaData()
    table = sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    keyless = sa.Table("keyless", metadata, sa.Column("value", sa.Integer()))

    with pytest.raises(SchemaMappingError, match="no registered columns"):
        register_table(keyless, include_columns=())
    with pytest.raises(SchemaMappingError, match="non-empty"):
        register_table(table, feldera_name="")
    with pytest.raises(SQLAlchemyIntegrationError, match="MetaData"):
        register_metadata(object())


@pytest.mark.parametrize(
    "include_columns",
    [
        "id",
        b"id",
        ("id", 7),
        ("id", ""),
        ("id", "bad\x00name"),
    ],
)
def test_register_table_rejects_ambiguous_column_selectors(
    include_columns: object,
) -> None:
    metadata = sa.MetaData()
    table = sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))

    with pytest.raises(SchemaMappingError, match="include_columns"):
        register_table(table, include_columns=include_columns)  # type: ignore[arg-type]


def test_metadata_exclusion_and_bare_name_mapping_are_explicit() -> None:
    metadata = sa.MetaData()
    sa.Table("first", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    sa.Table("second", metadata, sa.Column("id", sa.Integer(), primary_key=True))

    registrations = register_metadata(
        metadata,
        exclude_tables=("first",),
        feldera_names={"second": "renamed"},
    )

    assert tuple(item.source_key for item in registrations) == ("second",)
    assert registrations[0].feldera_name == "renamed"


class _ConnectorWithDict:
    def to_connector_dict(self) -> dict[str, object]:
        return {"name": "dict"}


class _ConnectorWithAlias:
    def as_connector_dict(self) -> dict[str, object]:
        return {"name": "alias"}


class _ConnectorWithModelDump:
    def model_dump(self, **_kwargs: object) -> dict[str, object]:
        return {"name": "model"}


def test_ddl_accepts_supported_connector_shapes_and_materialization_modes() -> None:
    metadata = sa.MetaData()
    registration = register_table(
        sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    )

    ddl = registration.ddl(
        connector=(
            _ConnectorWithDict(),
            _ConnectorWithAlias(),
            _ConnectorWithModelDump(),
            {"name": "mapping"},
        ),
        materialized=False,
    )
    no_properties = registration.ddl(materialized=None)

    assert '"name":"dict"' in ddl
    assert '"name":"alias"' in ddl
    assert '"name":"model"' in ddl
    assert '"name":"mapping"' in ddl
    assert "'materialized' = 'false'" in ddl
    assert " WITH (" not in no_properties

    with pytest.raises(SchemaMappingError, match="connector must be"):
        registration.ddl(connector=object())
    with pytest.raises(SchemaMappingError, match="finite JSON"):
        registration.ddl(connector={"value": float("nan")})


class _AsyncConnectionBridge:
    def __init__(self, connection: sa.Connection):
        self.connection = connection

    async def run_sync(self, function: Callable[[sa.Connection], object]) -> object:
        return function(self.connection)


class _TransactionTrackingAsyncConnection(_AsyncConnectionBridge):
    def __init__(self, connection: sa.Connection, *, active: bool = False):
        super().__init__(connection)
        self.active = active
        self.rollback_count = 0
        self.invalidations = 0
        self.rollback_started = asyncio.Event()
        self.rollback_release: asyncio.Event | None = None
        self.rollback_error: Exception | None = None

    def in_transaction(self) -> bool:
        return self.active

    async def run_sync(self, function: Callable[[sa.Connection], object]) -> object:
        self.active = True
        return await super().run_sync(function)

    async def rollback(self) -> None:
        self.rollback_count += 1
        self.rollback_started.set()
        if self.rollback_release is not None:
            await self.rollback_release.wait()
        if self.rollback_error is not None:
            raise self.rollback_error
        self.active = False

    async def invalidate(self) -> None:
        self.invalidations += 1


class _AsyncConnectionContext:
    def __init__(self, bridge: _AsyncConnectionBridge):
        self.bridge = bridge

    async def __aenter__(self) -> _AsyncConnectionBridge:
        return self.bridge

    async def __aexit__(self, *_args: object) -> None:
        return None


class _AsyncEngineBridge:
    def __init__(self, connection: sa.Connection):
        self.bridge = _AsyncConnectionBridge(connection)

    async def connect(self) -> _AsyncConnectionContext:
        return _AsyncConnectionContext(self.bridge)


@pytest.mark.asyncio
async def test_async_reflection_uses_sqlalchemy_run_sync_for_connection_and_engine() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table(
        "orders",
        metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
    )
    metadata.create_all(engine)
    with engine.connect() as connection:
        reflected_metadata = sa.MetaData()
        direct = await reflect_table_async(
            _AsyncConnectionBridge(connection),
            "orders",
            metadata=reflected_metadata,
            require_primary_key=True,
        )
        through_engine = await reflect_table_async(
            _AsyncEngineBridge(connection),
            "orders",
            require_primary_key=True,
        )
        all_tables = await reflect_metadata_async(
            _AsyncConnectionBridge(connection),
            only=("orders",),
            require_primary_key=True,
        )

    assert direct.primary_key == ("id",)
    assert tuple(reflected_metadata.tables) == ("orders",)
    assert through_engine.primary_key == ("id",)
    assert tuple(item.source_name for item in all_tables) == ("orders",)
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_repeated_cancel_waits_for_engine_context_exit() -> None:
    class BlockingContext(_AsyncConnectionContext):
        def __init__(self, bridge: _AsyncConnectionBridge):
            super().__init__(bridge)
            self.exit_started = asyncio.Event()
            self.exit_release = asyncio.Event()
            self.exited = False

        async def __aexit__(self, *_args: object) -> None:
            self.exit_started.set()
            await self.exit_release.wait()
            self.exited = True

    class BlockingEngine:
        def __init__(self, context: BlockingContext):
            self.context = context

        async def connect(self) -> BlockingContext:
            return self.context

    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        context = BlockingContext(_AsyncConnectionBridge(connection))
        reflection = asyncio.create_task(
            reflect_table_async(
                BlockingEngine(context),
                "orders",
                require_primary_key=True,
            )
        )
        await context.exit_started.wait()
        reflection.cancel()
        await asyncio.sleep(0)
        reflection.cancel()
        await asyncio.sleep(0)
        assert reflection.done() is False
        context.exit_release.set()
        with pytest.raises(asyncio.CancelledError):
            await reflection

    assert context.exited is True
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_invalidates_checkout_when_context_exit_fails() -> None:
    class InvalidatingBridge(_AsyncConnectionBridge):
        invalidations = 0

        async def invalidate(self) -> None:
            self.invalidations += 1

    class FailingContext(_AsyncConnectionContext):
        async def __aexit__(self, *_args: object) -> None:
            raise RuntimeError("synthetic async context-exit failure")

    class FailingEngine:
        def __init__(self, context: FailingContext):
            self.context = context

        async def connect(self) -> FailingContext:
            return self.context

    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        bridge = InvalidatingBridge(connection)
        with pytest.raises(RuntimeError, match="context-exit failure"):
            await reflect_table_async(
                FailingEngine(FailingContext(bridge)),
                "orders",
                require_primary_key=True,
            )

    assert bridge.invalidations == 1
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_rejects_non_sqlalchemy_objects() -> None:
    with pytest.raises(SQLAlchemyIntegrationError, match="AsyncConnection"):
        await reflect_table_async(object(), "orders")
    with pytest.raises(SQLAlchemyIntegrationError, match="AsyncConnection"):
        await reflect_metadata_async(object())


@pytest.mark.asyncio
async def test_async_reflection_rejects_sync_engine_before_checkout() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    checkouts = 0

    @sa.event.listens_for(engine, "checkout")
    def checkout(*_args: object) -> None:
        nonlocal checkouts
        checkouts += 1

    with pytest.raises(SQLAlchemyIntegrationError, match="synchronous bind"):
        await reflect_table_async(engine, "orders")
    with pytest.raises(SQLAlchemyIntegrationError, match="synchronous bind"):
        await reflect_metadata_async(engine)

    assert checkouts == 0
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_rejects_sync_ducks_before_calling_them() -> None:
    class SyncRunSync:
        calls = 0

        def run_sync(self, _function: object) -> None:
            self.calls += 1
            raise AssertionError("synchronous run_sync was called")

    class SyncConnect:
        calls = 0

        def connect(self) -> None:
            self.calls += 1
            raise AssertionError("synchronous connect was called")

    run_sync = SyncRunSync()
    connect = SyncConnect()
    with pytest.raises(SQLAlchemyIntegrationError, match="native async"):
        await reflect_table_async(run_sync, "orders")
    with pytest.raises(SQLAlchemyIntegrationError, match="native async"):
        await reflect_metadata_async(connect)
    assert run_sync.calls == 0
    assert connect.calls == 0


@pytest.mark.asyncio
async def test_borrowed_async_reflection_restores_only_package_transaction() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        idle = _TransactionTrackingAsyncConnection(connection)
        await reflect_table_async(idle, "orders", require_primary_key=True)
        assert idle.active is False
        assert idle.rollback_count == 1

        caller_owned = _TransactionTrackingAsyncConnection(connection, active=True)
        await reflect_metadata_async(
            caller_owned,
            only=("orders",),
            require_primary_key=True,
        )
        assert caller_owned.active is True
        assert caller_owned.rollback_count == 0
    engine.dispose()


@pytest.mark.asyncio
async def test_borrowed_async_reflection_repeated_cancel_finishes_rollback() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        bridge = _TransactionTrackingAsyncConnection(connection)
        bridge.rollback_release = asyncio.Event()
        reflection = asyncio.create_task(
            reflect_table_async(bridge, "orders", require_primary_key=True)
        )
        await bridge.rollback_started.wait()
        reflection.cancel()
        await asyncio.sleep(0)
        reflection.cancel()
        await asyncio.sleep(0)
        assert reflection.done() is False
        bridge.rollback_release.set()
        with pytest.raises(asyncio.CancelledError):
            await reflection

        assert bridge.active is False
        assert bridge.rollback_count == 1
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_timeout_finishes_borrowed_rollback_before_error() -> None:
    class BlockingReflectionConnection(_TransactionTrackingAsyncConnection):
        def __init__(self, connection: sa.Connection):
            super().__init__(connection)
            self.reflection_started = asyncio.Event()

        async def run_sync(self, function: Callable[[sa.Connection], object]) -> object:
            self.active = True
            self.reflection_started.set()
            await asyncio.Event().wait()
            return function(self.connection)  # pragma: no cover - cancelled blackhole

    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        bridge = BlockingReflectionConnection(connection)
        bridge.rollback_release = asyncio.Event()
        reflection = asyncio.create_task(
            reflect_table_async(
                bridge,
                "orders",
                require_primary_key=True,
                timeout_s=0.02,
            )
        )
        await asyncio.wait_for(bridge.reflection_started.wait(), timeout=1)
        await asyncio.wait_for(bridge.rollback_started.wait(), timeout=1)
        assert reflection.done() is False
        assert bridge.active is True

        bridge.rollback_release.set()
        with pytest.raises(AsyncExecutionTimeoutError) as raised:
            await reflection
        assert raised.value.operation == "SQLAlchemy table reflection"
        assert bridge.active is False
        assert bridge.rollback_count == 1
    engine.dispose()


@pytest.mark.parametrize("timeout_s", [0, -1, float("inf"), float("nan"), True])
@pytest.mark.asyncio
async def test_async_reflection_rejects_nonfinite_deadlines_before_io(
    timeout_s: float,
) -> None:
    class NeverCalled:
        calls = 0

        async def run_sync(self, _function: object) -> object:
            self.calls += 1
            raise AssertionError("reflection was dispatched")

    connection = NeverCalled()
    with pytest.raises(ValueError, match="positive finite"):
        await reflect_table_async(connection, "orders", timeout_s=timeout_s)
    with pytest.raises(ValueError, match="positive finite"):
        await reflect_metadata_async(connection, timeout_s=timeout_s)
    assert connection.calls == 0


@pytest.mark.asyncio
async def test_borrowed_async_reflection_invalidates_after_rollback_failure() -> None:
    engine = sa.create_engine("sqlite+pysqlite:///:memory:")
    metadata = sa.MetaData()
    sa.Table("orders", metadata, sa.Column("id", sa.Integer(), primary_key=True))
    metadata.create_all(engine)
    with engine.connect() as connection:
        bridge = _TransactionTrackingAsyncConnection(connection)
        bridge.rollback_error = RuntimeError("synthetic reflection rollback failure")
        with pytest.raises(RuntimeError, match="reflection rollback failure"):
            await reflect_table_async(bridge, "orders", require_primary_key=True)
        assert bridge.invalidations == 1
    engine.dispose()
