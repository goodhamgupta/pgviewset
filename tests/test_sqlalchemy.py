from __future__ import annotations

from collections.abc import Callable

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from pgviewkit.models import ConnectorConfig
from pgviewkit.sqlalchemy import (
    SchemaMappingError,
    SQLAlchemyIntegrationError,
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

    def connect(self) -> _AsyncConnectionContext:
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
        direct = await reflect_table_async(
            _AsyncConnectionBridge(connection),
            "orders",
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
    assert through_engine.primary_key == ("id",)
    assert tuple(item.source_name for item in all_tables) == ("orders",)
    engine.dispose()


@pytest.mark.asyncio
async def test_async_reflection_rejects_non_sqlalchemy_objects() -> None:
    with pytest.raises(SQLAlchemyIntegrationError, match="AsyncConnection"):
        await reflect_table_async(object(), "orders")
    with pytest.raises(SQLAlchemyIntegrationError, match="AsyncConnection"):
        await reflect_metadata_async(object())
