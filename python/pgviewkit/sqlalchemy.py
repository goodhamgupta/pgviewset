"""SQLAlchemy schema registration and PostgreSQL-to-Feldera DDL lowering.

This module deliberately does not import SQLAlchemy at module import time.  The
package can therefore be imported by tooling that only needs pgviewkit's model
types, and errors caused by a missing/incompatible SQLAlchemy installation are
raised at the first integration call with a focused message.

The type mapping follows the types documented for Feldera's PostgreSQL
connectors.  It is intentionally conservative: silently coercing an unsupported
PostgreSQL type is much more dangerous for CDC than refusing the schema before a
pipeline starts.
"""

from __future__ import annotations

import importlib
import inspect
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

from ._async import complete_async_call, run_async_call_with_deadline
from .sql import AdHocSql, ProgramSql

if TYPE_CHECKING:
    from sqlalchemy import MetaData
    from sqlalchemy.engine import Connection, Engine

Severity = Literal["info", "warning", "error"]

_DEFAULT_ASYNC_REFLECTION_TIMEOUT_S = 30.0

_NUMERIC_RE = re.compile(r"(?:NUMERIC|DECIMAL)\s*\(\s*(-?\d+)\s*,\s*(-?\d+)\s*\)", re.IGNORECASE)
_NUMERIC_PRECISION_RE = re.compile(r"(?:NUMERIC|DECIMAL)\s*\(\s*(-?\d+)\s*\)", re.IGNORECASE)
_VARCHAR_RE = re.compile(r"(?:VARCHAR|CHARACTER VARYING)(?:\s*\(\s*(\d+)\s*\))?", re.IGNORECASE)
_CHAR_RE = re.compile(r"(?:CHAR|CHARACTER|BPCHAR)(?:\s*\(\s*(\d+)\s*\))?", re.IGNORECASE)
_FLOAT_RE = re.compile(r"FLOAT(?:\s*\(\s*(\d+)\s*\))?", re.IGNORECASE)
_TIME_RE = re.compile(r"TIME(?:\s*\(\s*\d+\s*\))?(?:\s+WITHOUT\s+TIME\s+ZONE)?", re.IGNORECASE)
_TIMESTAMP_RE = re.compile(
    r"TIMESTAMP(?:\s*\(\s*\d+\s*\))?(?:\s+WITHOUT\s+TIME\s+ZONE)?", re.IGNORECASE
)


class SQLAlchemyIntegrationError(RuntimeError):
    """Base class for SQLAlchemy integration failures."""


class UnsupportedPostgresTypeError(SQLAlchemyIntegrationError, TypeError):
    """A PostgreSQL column type has no guaranteed Feldera connector mapping."""

    def __init__(
        self,
        source_type: str,
        *,
        table: str | None = None,
        column: str | None = None,
        reason: str | None = None,
    ) -> None:
        self.source_type = source_type
        self.table = table
        self.column = column
        self.reason = reason
        location = ".".join(part for part in (table, column) if part)
        prefix = f"Column {location!r}" if location else "PostgreSQL type"
        detail = reason or "the type is not in Feldera's documented PostgreSQL mapping"
        super().__init__(f"{prefix} uses unsupported type {source_type!r}: {detail}")


class SchemaMappingError(SQLAlchemyIntegrationError, ValueError):
    """A SQLAlchemy table cannot be represented safely as a Feldera table."""

    def __init__(
        self,
        message: str,
        *,
        diagnostics: Sequence[SchemaDiagnostic] = (),
    ) -> None:
        self.diagnostics = tuple(diagnostics)
        super().__init__(message)


async def _run_async_reflection_with_deadline(
    function: Callable[[], Awaitable[Any]],
    *,
    timeout_s: float,
    operation: str,
) -> Any:
    return await run_async_call_with_deadline(
        function,
        timeout_s=timeout_s,
        operation=operation,
    )


@dataclass(frozen=True, slots=True)
class SchemaDiagnostic:
    """Actionable information discovered while registering a table."""

    severity: Severity
    code: str
    message: str
    table: str
    column: str | None = None
    hint: str | None = None


@dataclass(frozen=True, slots=True)
class FelderaColumn:
    """Dependency-light description of one Feldera input column."""

    name: str
    sql_type: str
    nullable: bool
    primary_key: bool = False
    source_type: str | None = None
    default_sql: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name or "\x00" in self.name:
            raise SchemaMappingError("Feldera column names must be non-empty strings without NUL")
        for label, value in (("sql_type", self.sql_type), ("default_sql", self.default_sql)):
            if value is None:
                continue
            if isinstance(value, (AdHocSql, ProgramSql)):
                raise SchemaMappingError(
                    f"Feldera column {label} must be an explicit SQL fragment, "
                    "not an opaque SQL statement"
                )
            if not isinstance(value, str):
                raise SchemaMappingError(f"Feldera column {label} must be a string")
            normalized = value.strip()
            if not normalized:
                raise SchemaMappingError(f"Feldera column {label} must not be empty")
            if "\x00" in normalized or any(
                marker in normalized for marker in (";", "--", "/*", "*/")
            ):
                raise SchemaMappingError(
                    f"Feldera column {label} must be one SQL fragment without "
                    "NUL, comments, or statement terminators"
                )
            object.__setattr__(self, label, normalized)
        if not isinstance(self.nullable, bool) or not isinstance(self.primary_key, bool):
            raise SchemaMappingError("Feldera column flags must be booleans")
        if self.source_type is not None and not isinstance(self.source_type, str):
            raise SchemaMappingError("Feldera column source_type must be a string or None")


@dataclass(frozen=True, slots=True)
class SQLAlchemyTableRegistration:
    """Normalized result of registering a SQLAlchemy table or ORM model."""

    source_name: str
    source_schema: str | None
    feldera_name: str
    columns: tuple[FelderaColumn, ...]
    diagnostics: tuple[SchemaDiagnostic, ...] = ()
    sqlalchemy_table: Any = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        for label, value in (
            ("source_name", self.source_name),
            ("feldera_name", self.feldera_name),
        ):
            if not isinstance(value, str) or not value or "\x00" in value:
                raise SchemaMappingError(f"{label} must be a non-empty string without NUL")
        if self.source_schema is not None and (
            not isinstance(self.source_schema, str)
            or not self.source_schema
            or "\x00" in self.source_schema
        ):
            raise SchemaMappingError("source_schema must be a non-empty string without NUL or None")
        if not isinstance(self.columns, tuple) or not self.columns:
            raise SchemaMappingError("SQLAlchemy table registration needs a column tuple")
        if any(not isinstance(column, FelderaColumn) for column in self.columns):
            raise SchemaMappingError(
                "SQLAlchemy table registration columns must be FelderaColumn values"
            )
        if not isinstance(self.diagnostics, tuple) or any(
            not isinstance(diagnostic, SchemaDiagnostic) for diagnostic in self.diagnostics
        ):
            raise SchemaMappingError(
                "SQLAlchemy table registration diagnostics must be SchemaDiagnostic values"
            )

    @property
    def source_key(self) -> str:
        """Return SQLAlchemy's conventional schema-qualified table key."""

        if self.source_schema:
            return f"{self.source_schema}.{self.source_name}"
        return self.source_name

    @property
    def primary_key(self) -> tuple[str, ...]:
        """Primary-key columns, in declaration order."""

        return tuple(column.name for column in self.columns if column.primary_key)

    @property
    def has_errors(self) -> bool:
        return any(diagnostic.severity == "error" for diagnostic in self.diagnostics)

    def raise_for_errors(self) -> None:
        """Raise :class:`SchemaMappingError` if registration found hard errors."""

        errors = tuple(d.code for d in self.diagnostics if d.severity == "error")
        if errors:
            codes = ", ".join(errors)
            raise SchemaMappingError(
                f"Table {self.source_key!r} has schema errors: {codes}",
                diagnostics=self.diagnostics,
            )

    def ddl(
        self,
        *,
        connector: Any | Sequence[Any] | None = None,
        materialized: bool | None = True,
    ) -> ProgramSql:
        """Render a deterministic Feldera ``CREATE TABLE`` statement."""

        return create_table_ddl(self, connector=connector, materialized=materialized)

    def to_source_table(self, *, connector: Any | None = None) -> Any:
        """Convert to pgviewkit's core ``SourceTable`` model.

        The import is lazy to avoid a circular import between integration and
        core models.  ``connector`` should normally be a core ``ConnectorConfig``.
        """

        from .models import ColumnSpec, SourceTable

        columns = tuple(
            ColumnSpec(
                name=column.name,
                sql_type=column.sql_type,
                nullable=column.nullable,
                primary_key=column.primary_key,
                default_sql=column.default_sql,
            )
            for column in self.columns
        )
        kwargs: dict[str, Any] = {
            "name": self.feldera_name,
            "columns": columns,
            "primary_key": self.primary_key,
        }
        if self.source_schema is not None:
            kwargs["postgres_source_schema"] = self.source_schema
            kwargs["postgres_source_table"] = self.source_name
        model_fields = getattr(SourceTable, "model_fields", {})
        if "connectors" in model_fields:
            kwargs["connectors"] = () if connector is None else (connector,)
        elif connector is not None:
            kwargs["connector"] = connector
        return SourceTable(**kwargs)


def _require_sqlalchemy() -> tuple[Any, Any]:
    try:
        sqlalchemy = importlib.import_module("sqlalchemy")
        postgresql = importlib.import_module("sqlalchemy.dialects.postgresql")
    except ImportError as exc:  # pragma: no cover - dependency is mandatory in the wheel
        raise SQLAlchemyIntegrationError(
            "SQLAlchemy 2.x is required for schema reflection and registration"
        ) from exc
    return sqlalchemy, postgresql


def _is_native_async_callable(value: Any) -> bool:
    try:
        unwrapped = inspect.unwrap(value)
    except (TypeError, ValueError):
        unwrapped = value
    if inspect.iscoroutinefunction(unwrapped):
        return True
    return any(
        inspect.iscoroutinefunction(base.__dict__.get("__call__")) for base in type(value).__mro__
    )


def _require_async_reflection_bind(bind: Any) -> None:
    sqlalchemy, _ = _require_sqlalchemy()
    sqlalchemy_asyncio = importlib.import_module("sqlalchemy.ext.asyncio")
    if isinstance(
        bind,
        (
            sqlalchemy_asyncio.AsyncEngine,
            sqlalchemy_asyncio.AsyncConnection,
        ),
    ):
        return
    if isinstance(
        bind,
        (
            sqlalchemy.engine.Engine,
            sqlalchemy.engine.Connection,
        ),
    ):
        raise SQLAlchemyIntegrationError(
            "async reflection requires SQLAlchemy AsyncEngine or AsyncConnection; "
            "a synchronous bind is not executed on the event loop"
        )
    run_sync = getattr(bind, "run_sync", None)
    if callable(run_sync):
        if _is_native_async_callable(run_sync):
            return
        raise SQLAlchemyIntegrationError(
            "async reflection run_sync must be a native async callable"
        )
    connect = getattr(bind, "connect", None)
    if callable(connect):
        if _is_native_async_callable(connect):
            return
        raise SQLAlchemyIntegrationError("async reflection connect must be a native async callable")
    raise SQLAlchemyIntegrationError(
        "async reflection expects SQLAlchemy AsyncConnection or AsyncEngine"
    )


def _postgres_type_sql(type_: Any) -> str:
    _, postgresql = _require_sqlalchemy()
    try:
        compiled = str(type_.compile(dialect=postgresql.dialect()))
    except Exception as exc:
        raise UnsupportedPostgresTypeError(type(type_).__name__) from exc
    return " ".join(compiled.strip().upper().split())


def _array_mapping(
    type_: Any,
    *,
    table: str | None,
    column: str | None,
) -> str | None:
    visit_name = str(getattr(type_, "__visit_name__", "")).upper()
    if visit_name != "ARRAY":
        return None
    item_type = getattr(type_, "item_type", None)
    if item_type is None:
        raise UnsupportedPostgresTypeError(
            type(type_).__name__,
            table=table,
            column=column,
            reason="an ARRAY must declare an element type",
        )
    dimensions = getattr(type_, "dimensions", None)
    if dimensions is None:
        raise UnsupportedPostgresTypeError(
            _postgres_type_sql(type_),
            table=table,
            column=column,
            reason=(
                "the ARRAY dimension count must be declared explicitly; "
                "PostgreSQL does not enforce a fixed rank when dimensions is omitted"
            ),
        )
    if isinstance(dimensions, bool) or not isinstance(dimensions, int) or dimensions < 1:
        raise UnsupportedPostgresTypeError(
            _postgres_type_sql(type_),
            table=table,
            column=column,
            reason="the ARRAY dimension count must be a positive integer",
        )
    dimension_count = cast(int, dimensions)
    element = postgresql_type_to_feldera(item_type, table=table, column=column)
    return element + (" ARRAY" * dimension_count)


def postgresql_type_to_feldera(
    type_: Any,
    *,
    table: str | None = None,
    column: str | None = None,
) -> str:
    """Map a SQLAlchemy PostgreSQL type to canonical Feldera SQL.

    Supported mappings are deliberately limited to the connector's documented
    interchange types: booleans, byte arrays, strings, temporal values without
    time zones, fixed-width numbers, JSON/JSONB, UUID, and arrays thereof.

    ``NUMERIC`` requires explicit precision; omitted scale means zero.  Feldera
    currently caps connector-safe values at precision 28 and scale 10.
    PostgreSQL interval, timezone-aware, network, range, enum/domain, XML, money,
    bit-string, and full-text types raise :class:`UnsupportedPostgresTypeError`.
    """

    array = _array_mapping(type_, table=table, column=column)
    if array is not None:
        return array

    source = _postgres_type_sql(type_)
    visit_name = str(getattr(type_, "__visit_name__", "")).upper()

    if "WITH TIME ZONE" in source or bool(getattr(type_, "timezone", False)):
        raise UnsupportedPostgresTypeError(
            source,
            table=table,
            column=column,
            reason="timezone-aware TIME/TIMESTAMP is not connector-safe",
        )
    if " COLLATE " in source:
        raise UnsupportedPostgresTypeError(
            source,
            table=table,
            column=column,
            reason="PostgreSQL collation semantics are not represented by Feldera",
        )

    if source in {"BOOL", "BOOLEAN"}:
        return "BOOLEAN"
    if source == "BYTEA":
        return "VARBINARY"

    varchar_match = _VARCHAR_RE.fullmatch(source)
    if varchar_match:
        length = varchar_match.group(1)
        return f"VARCHAR({length})" if length else "VARCHAR"

    char_match = _CHAR_RE.fullmatch(source)
    if char_match:
        length = char_match.group(1)
        return f"CHAR({length})" if length else "CHAR"

    if source in {"TEXT", "NAME", "STRING"}:
        return "VARCHAR"
    if source == "DATE":
        return "DATE"
    if _TIME_RE.fullmatch(source):
        return "TIME"
    if _TIMESTAMP_RE.fullmatch(source):
        return "TIMESTAMP"
    if source in {"SMALLINT", "INT2"}:
        return "SMALLINT"
    if source in {"INTEGER", "INT", "INT4"}:
        return "INTEGER"
    if source in {"BIGINT", "INT8"}:
        return "BIGINT"
    if source in {"REAL", "FLOAT4"}:
        return "REAL"
    if source in {"DOUBLE", "DOUBLE PRECISION", "FLOAT8"}:
        return "DOUBLE"

    declared_float_precision = (
        getattr(type_, "precision", None) if visit_name in {"FLOAT", "DOUBLE"} else None
    )
    float_match = _FLOAT_RE.fullmatch(source)
    if float_match:
        precision_text = float_match.group(1)
        if precision_text is None and declared_float_precision is None:
            # SQLAlchemy's generic Float is a PostgreSQL double precision value.
            return "DOUBLE"
        precision = int(
            declared_float_precision if declared_float_precision is not None else precision_text
        )
        if 1 <= precision <= 24:
            return "REAL"
        if 25 <= precision <= 53:
            return "DOUBLE"
        raise UnsupportedPostgresTypeError(
            source,
            table=table,
            column=column,
            reason="PostgreSQL FLOAT precision must be in the range 1..53",
        )

    if source == "UUID" or visit_name == "UUID":
        return "UUID"
    if source in {"JSON", "JSONB"} or visit_name in {"JSON", "JSONB"}:
        return "VARIANT"

    numeric_match = _NUMERIC_RE.fullmatch(source)
    if numeric_match:
        precision, scale = (int(value) for value in numeric_match.groups())
        if not (1 <= precision <= 28):
            raise UnsupportedPostgresTypeError(
                source,
                table=table,
                column=column,
                reason="Feldera connector-safe DECIMAL precision is 1..28",
            )
        if not (0 <= scale <= 10):
            raise UnsupportedPostgresTypeError(
                source,
                table=table,
                column=column,
                reason="Feldera connector-safe DECIMAL scale is 0..10",
            )
        if scale > precision:
            raise UnsupportedPostgresTypeError(
                source,
                table=table,
                column=column,
                reason="DECIMAL scale cannot exceed precision",
            )
        return f"DECIMAL({precision}, {scale})"

    numeric_precision_match = _NUMERIC_PRECISION_RE.fullmatch(source)
    if numeric_precision_match:
        precision = int(numeric_precision_match.group(1))
        if not (1 <= precision <= 28):
            raise UnsupportedPostgresTypeError(
                source,
                table=table,
                column=column,
                reason="Feldera connector-safe DECIMAL precision is 1..28",
            )
        return f"DECIMAL({precision}, 0)"

    if source in {"NUMERIC", "DECIMAL"}:
        raise UnsupportedPostgresTypeError(
            source,
            table=table,
            column=column,
            reason="NUMERIC must declare precision for a lossless bounded mapping",
        )

    raise UnsupportedPostgresTypeError(source, table=table, column=column)


def _coerce_table(table_or_model: Any) -> Any:
    table = getattr(table_or_model, "__table__", None)
    if table is not None:
        return table
    mapper = getattr(table_or_model, "__mapper__", None)
    if mapper is not None:
        mapped_table = getattr(mapper, "local_table", None)
        if mapped_table is not None:
            return mapped_table
    if (
        getattr(table_or_model, "name", None)
        and getattr(table_or_model, "columns", None) is not None
        and getattr(table_or_model, "metadata", None) is not None
    ):
        return table_or_model
    raise SQLAlchemyIntegrationError(
        "Expected a SQLAlchemy Table, Declarative model class/instance, or mapped class"
    )


def register_table(
    table_or_model: Any,
    *,
    feldera_name: str | None = None,
    include_columns: Iterable[str] | None = None,
    require_primary_key: bool = False,
) -> SQLAlchemyTableRegistration:
    """Register a SQLAlchemy ``Table`` or Declarative model.

    Column declaration order is retained.  An explicitly nullable primary key is
    diagnosed and lowered to ``NOT NULL``, matching both PostgreSQL and Feldera
    primary-key semantics.  Server defaults are informational only: CDC carries
    the value materialized by PostgreSQL, so defaults are not copied into the
    Feldera input declaration.
    """

    table = _coerce_table(table_or_model)
    table_name = str(table.name)
    schema = str(table.schema) if table.schema is not None else None
    source_key = f"{schema}.{table_name}" if schema else table_name
    output_name = table_name if feldera_name is None else feldera_name
    if not isinstance(output_name, str) or not output_name or "\x00" in output_name:
        raise SchemaMappingError("Feldera table names must be non-empty and contain no NUL")

    if include_columns is None:
        requested = None
    else:
        if isinstance(include_columns, (str, bytes, bytearray)):
            raise SchemaMappingError(
                "include_columns must be an iterable of column-name strings, not one string"
            )
        try:
            selected_columns = tuple(include_columns)
        except TypeError:
            raise SchemaMappingError(
                "include_columns must be an iterable of column-name strings"
            ) from None
        if any(
            not isinstance(name, str) or not name or "\x00" in name for name in selected_columns
        ):
            raise SchemaMappingError(
                "include_columns entries must be non-empty strings without NUL"
            )
        requested = tuple(dict.fromkeys(selected_columns))
    requested_set = None if requested is None else set(requested)
    if requested == ():
        raise SchemaMappingError(f"Table {source_key!r} has no registered columns")
    known_names = {str(column.name) for column in table.columns}
    source_primary_key = tuple(
        str(column.name) for column in table.columns if bool(column.primary_key)
    )
    if requested_set is not None:
        missing = sorted(requested_set - known_names)
        if missing:
            raise SchemaMappingError(
                f"Unknown columns requested from table {source_key!r}: {', '.join(missing)}"
            )
        omitted_primary_key = tuple(
            name for name in source_primary_key if name not in requested_set
        )
        if omitted_primary_key:
            raise SchemaMappingError(
                f"Selected columns from table {source_key!r} omit primary-key columns: "
                + ", ".join(omitted_primary_key)
            )

    columns: list[FelderaColumn] = []
    diagnostics: list[SchemaDiagnostic] = []
    for source_column in table.columns:
        column_name = str(source_column.name)
        if requested_set is not None and column_name not in requested_set:
            continue
        primary_key = bool(source_column.primary_key)
        declared_nullable = bool(source_column.nullable)
        nullable = declared_nullable and not primary_key
        source_type = _postgres_type_sql(source_column.type)
        mapped_type = postgresql_type_to_feldera(
            source_column.type,
            table=source_key,
            column=column_name,
        )

        if primary_key and declared_nullable:
            diagnostics.append(
                SchemaDiagnostic(
                    severity="warning",
                    code="primary_key_forces_not_null",
                    message=(
                        f"Primary-key column {column_name!r} was declared nullable; "
                        "Feldera registration forces it to NOT NULL"
                    ),
                    table=source_key,
                    column=column_name,
                    hint="Declare nullable=False on the SQLAlchemy column.",
                )
            )
        computed = getattr(source_column, "computed", None)
        if getattr(source_column, "server_default", None) is not None and computed is None:
            diagnostics.append(
                SchemaDiagnostic(
                    severity="info",
                    code="server_default_not_copied",
                    message=(
                        f"PostgreSQL server default on {column_name!r} is not copied; "
                        "CDC emits the value materialized by PostgreSQL"
                    ),
                    table=source_key,
                    column=column_name,
                )
            )
        if computed is not None:
            diagnostics.append(
                SchemaDiagnostic(
                    severity="error",
                    code="generated_column_not_supported",
                    message=(
                        f"Generated column {column_name!r} is not supported by the "
                        "native PostgreSQL CDC source contract"
                    ),
                    table=source_key,
                    column=column_name,
                    hint=(
                        "Exclude the generated column and compute the value in Feldera, "
                        "or replace it with a stored ordinary PostgreSQL column."
                    ),
                )
            )
        columns.append(
            FelderaColumn(
                name=column_name,
                sql_type=mapped_type,
                nullable=nullable,
                primary_key=primary_key,
                source_type=source_type,
            )
        )

    if not columns:
        raise SchemaMappingError(f"Table {source_key!r} has no registered columns")

    primary_key_columns = tuple(column.name for column in columns if column.primary_key)
    if not primary_key_columns:
        diagnostics.append(
            SchemaDiagnostic(
                severity="error" if require_primary_key else "warning",
                code="missing_primary_key",
                message=(
                    f"Table {source_key!r} has no primary key; PostgreSQL CDC "
                    "UPDATE/DELETE identity is not safe"
                ),
                table=source_key,
                hint="Add a PostgreSQL primary key before using postgres_cdc_input.",
            )
        )

    registration = SQLAlchemyTableRegistration(
        source_name=table_name,
        source_schema=schema,
        feldera_name=output_name,
        columns=tuple(columns),
        diagnostics=tuple(diagnostics),
        sqlalchemy_table=table,
    )
    if registration.has_errors:
        registration.raise_for_errors()
    return registration


def _coerce_metadata(metadata_or_base: Any) -> Any:
    metadata = getattr(metadata_or_base, "metadata", metadata_or_base)
    if getattr(metadata, "tables", None) is None:
        raise SQLAlchemyIntegrationError(
            "Expected SQLAlchemy MetaData or a Declarative base with .metadata"
        )
    return metadata


def register_metadata(
    metadata_or_base: Any,
    *,
    include_tables: Iterable[str] | None = None,
    exclude_tables: Iterable[str] = (),
    feldera_names: Mapping[str, str] | None = None,
    require_primary_key: bool = False,
) -> tuple[SQLAlchemyTableRegistration, ...]:
    """Register all selected tables in ``MetaData`` deterministically.

    Table selectors and ``feldera_names`` keys use SQLAlchemy table keys
    (``schema.table`` when schema-qualified).  A bare table name also selects a
    uniquely named table.  Duplicate Feldera names are rejected.
    """

    metadata = _coerce_metadata(metadata_or_base)
    included = None if include_tables is None else set(include_tables)
    excluded = set(exclude_tables)
    names = dict(feldera_names or {})
    registrations: list[SQLAlchemyTableRegistration] = []

    tables = sorted(
        metadata.tables.values(),
        key=lambda table: (str(table.schema or ""), str(table.name)),
    )
    for table in tables:
        key = str(table.key)
        bare_name = str(table.name)
        if included is not None and key not in included and bare_name not in included:
            continue
        if key in excluded or bare_name in excluded:
            continue
        output_name = names.get(key, names.get(bare_name))
        registrations.append(
            register_table(
                table,
                feldera_name=output_name,
                require_primary_key=require_primary_key,
            )
        )

    duplicate_names = sorted(
        {
            registration.feldera_name
            for registration in registrations
            if sum(
                candidate.feldera_name == registration.feldera_name for candidate in registrations
            )
            > 1
        }
    )
    if duplicate_names:
        raise SchemaMappingError(
            "Multiple SQLAlchemy tables map to the same Feldera name: "
            + ", ".join(repr(name) for name in duplicate_names)
        )
    return tuple(registrations)


def reflect_table(
    bind: Connection | Engine | Any,
    table_name: str,
    *,
    schema: str | None = None,
    metadata: MetaData | Any | None = None,
    feldera_name: str | None = None,
    require_primary_key: bool = False,
) -> SQLAlchemyTableRegistration:
    """Reflect one PostgreSQL table and register it."""

    sqlalchemy, _ = _require_sqlalchemy()
    reflected_metadata = metadata or sqlalchemy.MetaData()
    table = sqlalchemy.Table(
        table_name,
        reflected_metadata,
        schema=schema,
        autoload_with=bind,
    )
    return register_table(
        table,
        feldera_name=feldera_name,
        require_primary_key=require_primary_key,
    )


def reflect_metadata(
    bind: Connection | Engine | Any,
    *,
    schema: str | None = None,
    only: Iterable[str] | Callable[[str, MetaData], bool] | None = None,
    require_primary_key: bool = False,
) -> tuple[SQLAlchemyTableRegistration, ...]:
    """Reflect selected PostgreSQL metadata and register every table."""

    sqlalchemy, _ = _require_sqlalchemy()
    metadata = sqlalchemy.MetaData()
    reflect_kwargs: dict[str, Any] = {"bind": bind, "schema": schema}
    if only is not None:
        reflect_kwargs["only"] = only
    metadata.reflect(**reflect_kwargs)
    return register_metadata(metadata, require_primary_key=require_primary_key)


@asynccontextmanager
async def _async_reflection_connection(bind: Any) -> AsyncIterator[Any]:
    """Own one async-engine checkout through cancellation-safe cleanup."""

    resource = bind.connect()
    enter = getattr(resource, "__aenter__", None)
    exit_context = getattr(resource, "__aexit__", None)
    if callable(enter) and callable(exit_context):
        if not _is_native_async_callable(enter) or not _is_native_async_callable(exit_context):
            raise SQLAlchemyIntegrationError(
                "async engine checkout context methods must be native async callables"
            )
        connection = await enter()
    elif inspect.isawaitable(resource):
        resolved = await resource
        enter = getattr(resolved, "__aenter__", None)
        exit_context = getattr(resolved, "__aexit__", None)
        if callable(enter) and callable(exit_context):
            if not _is_native_async_callable(enter) or not _is_native_async_callable(exit_context):
                raise SQLAlchemyIntegrationError(
                    "async engine checkout context methods must be native async callables"
                )
            connection = await enter()
        else:
            connection = resolved
            exit_context = None
    else:
        raise SQLAlchemyIntegrationError(
            "native async connect must return an awaitable connection or async connection context"
        )
    close = getattr(connection, "close", None)
    close_method = cast(Callable[[], Any] | None, close) if callable(close) else None
    if exit_context is None and (
        close_method is None or not _is_native_async_callable(close_method)
    ):
        raise SQLAlchemyIntegrationError(
            "an async engine checkout must expose native async close()"
        )
    body_error: BaseException | None = None
    try:
        yield connection
    except BaseException as exc:
        body_error = exc
        raise
    finally:

        async def close_checkout() -> None:
            try:
                if exit_context is None:
                    assert close_method is not None
                    result = close_method()
                else:
                    result = (
                        exit_context(None, None, None)
                        if body_error is None
                        else exit_context(
                            type(body_error),
                            body_error,
                            body_error.__traceback__,
                        )
                    )
                if inspect.isawaitable(result):
                    await result
            except BaseException:
                invalidate = getattr(connection, "invalidate", None)
                if callable(invalidate) and _is_native_async_callable(invalidate):
                    with suppress(BaseException):
                        invalidated = invalidate()
                        if inspect.isawaitable(invalidated):
                            await invalidated
                raise

        try:
            await complete_async_call(close_checkout)
        except BaseException:
            if body_error is None:
                raise


@asynccontextmanager
async def _async_reflection_read_connection(connection: Any) -> AsyncIterator[Any]:
    """Restore only an implicit transaction created by package reflection."""

    in_transaction = getattr(connection, "in_transaction", None)
    rollback = getattr(connection, "rollback", None)
    invalidate = getattr(connection, "invalidate", None)
    if callable(rollback) and not _is_native_async_callable(rollback):
        raise SQLAlchemyIntegrationError(
            "async reflection rollback() must be a native async callable"
        )
    transaction_probe = (
        cast(Callable[[], Any], in_transaction) if callable(in_transaction) else None
    )
    rollback_call = cast(Callable[[], Any], rollback) if callable(rollback) else None
    restore_idle = (
        transaction_probe is not None
        and rollback_call is not None
        and not bool(transaction_probe())
    )
    body_error: BaseException | None = None
    try:
        yield connection
    except BaseException as exc:
        body_error = exc
        raise
    finally:
        if (
            restore_idle
            and transaction_probe is not None
            and rollback_call is not None
            and bool(transaction_probe())
        ):

            async def rollback_or_invalidate() -> None:
                try:
                    result = rollback_call()
                    if inspect.isawaitable(result):
                        await result
                except BaseException:
                    if callable(invalidate) and _is_native_async_callable(invalidate):
                        invalidated = invalidate()
                        if inspect.isawaitable(invalidated):
                            await invalidated
                    raise

            try:
                await complete_async_call(rollback_or_invalidate)
            except BaseException:
                if body_error is None:
                    raise


async def _reflect_table_async_impl(
    bind: Any,
    table_name: str,
    *,
    schema: str | None = None,
    metadata: MetaData | Any | None = None,
    feldera_name: str | None = None,
    require_primary_key: bool = False,
) -> SQLAlchemyTableRegistration:
    """Async SQLAlchemy counterpart to :func:`reflect_table`.

    Accepts either ``AsyncConnection`` or ``AsyncEngine`` and performs reflection
    through SQLAlchemy's supported ``run_sync`` bridge.
    """

    _require_async_reflection_bind(bind)
    if hasattr(bind, "run_sync"):
        async with _async_reflection_read_connection(bind):
            reflected = await bind.run_sync(
                lambda connection: reflect_table(
                    connection,
                    table_name,
                    schema=schema,
                    metadata=metadata,
                    feldera_name=feldera_name,
                    require_primary_key=require_primary_key,
                )
            )
        return cast(SQLAlchemyTableRegistration, reflected)
    if hasattr(bind, "connect"):
        async with _async_reflection_connection(bind) as connection:
            return await _reflect_table_async_impl(
                connection,
                table_name,
                schema=schema,
                metadata=metadata,
                feldera_name=feldera_name,
                require_primary_key=require_primary_key,
            )
    raise SQLAlchemyIntegrationError(
        "reflect_table_async expects SQLAlchemy AsyncConnection or AsyncEngine"
    )


async def reflect_table_async(
    bind: Any,
    table_name: str,
    *,
    schema: str | None = None,
    metadata: MetaData | Any | None = None,
    feldera_name: str | None = None,
    require_primary_key: bool = False,
    timeout_s: float = _DEFAULT_ASYNC_REFLECTION_TIMEOUT_S,
) -> SQLAlchemyTableRegistration:
    """Reflect one table through an async bind with a finite deadline."""

    return cast(
        SQLAlchemyTableRegistration,
        await _run_async_reflection_with_deadline(
            lambda: _reflect_table_async_impl(
                bind,
                table_name,
                schema=schema,
                metadata=metadata,
                feldera_name=feldera_name,
                require_primary_key=require_primary_key,
            ),
            timeout_s=timeout_s,
            operation="SQLAlchemy table reflection",
        ),
    )


async def _reflect_metadata_async_impl(
    bind: Any,
    *,
    schema: str | None = None,
    only: Iterable[str] | Callable[[str, MetaData], bool] | None = None,
    require_primary_key: bool = False,
) -> tuple[SQLAlchemyTableRegistration, ...]:
    """Async SQLAlchemy counterpart to :func:`reflect_metadata`."""

    _require_async_reflection_bind(bind)
    if hasattr(bind, "run_sync"):
        async with _async_reflection_read_connection(bind):
            reflected = await bind.run_sync(
                lambda connection: reflect_metadata(
                    connection,
                    schema=schema,
                    only=only,
                    require_primary_key=require_primary_key,
                )
            )
        return cast(tuple[SQLAlchemyTableRegistration, ...], reflected)
    if hasattr(bind, "connect"):
        async with _async_reflection_connection(bind) as connection:
            return await _reflect_metadata_async_impl(
                connection,
                schema=schema,
                only=only,
                require_primary_key=require_primary_key,
            )
    raise SQLAlchemyIntegrationError(
        "reflect_metadata_async expects SQLAlchemy AsyncConnection or AsyncEngine"
    )


async def reflect_metadata_async(
    bind: Any,
    *,
    schema: str | None = None,
    only: Iterable[str] | Callable[[str, MetaData], bool] | None = None,
    require_primary_key: bool = False,
    timeout_s: float = _DEFAULT_ASYNC_REFLECTION_TIMEOUT_S,
) -> tuple[SQLAlchemyTableRegistration, ...]:
    """Reflect metadata through an async bind with a finite deadline."""

    return cast(
        tuple[SQLAlchemyTableRegistration, ...],
        await _run_async_reflection_with_deadline(
            lambda: _reflect_metadata_async_impl(
                bind,
                schema=schema,
                only=only,
                require_primary_key=require_primary_key,
            ),
            timeout_s=timeout_s,
            operation="SQLAlchemy metadata reflection",
        ),
    )


def quote_feldera_identifier(identifier: str) -> str:
    """Quote a Feldera SQL identifier without changing its case."""

    if not isinstance(identifier, str) or not identifier or "\x00" in identifier:
        raise SchemaMappingError("SQL identifiers must be non-empty and contain no NUL")
    return '"' + identifier.replace('"', '""') + '"'


def _connector_payload(connector: Any) -> Any:
    if hasattr(connector, "to_connector_dict"):
        return connector.to_connector_dict()
    if hasattr(connector, "as_connector_dict"):
        return connector.as_connector_dict()
    if hasattr(connector, "to_feldera_dict"):
        return connector.to_feldera_dict()
    if hasattr(connector, "model_dump"):
        return connector.model_dump(mode="json", exclude_none=True)
    if isinstance(connector, Mapping):
        return dict(connector)
    raise SchemaMappingError(
        "connector must be a mapping, ConnectorConfig, or object with to_connector_dict()"
    )


def _normalize_connectors(connector: Any | Sequence[Any]) -> list[Any]:
    if isinstance(connector, Sequence) and not isinstance(
        connector, (str, bytes, bytearray, Mapping)
    ):
        values = list(connector)
    else:
        values = [connector]
    return [_connector_payload(value) for value in values]


def create_table_ddl(
    registration: SQLAlchemyTableRegistration,
    *,
    connector: Any | Sequence[Any] | None = None,
    materialized: bool | None = True,
) -> ProgramSql:
    """Generate deterministic Feldera ``CREATE TABLE`` DDL.

    The generated connector JSON uses sorted keys and compact separators.  URI
    credentials necessarily remain in executable DDL when the caller explicitly
    supplies a connector; callers must treat the returned SQL as a secret and
    must not log it.
    """

    if not isinstance(registration, SQLAlchemyTableRegistration):
        raise SchemaMappingError(
            "create_table_ddl requires a validated SQLAlchemyTableRegistration"
        )
    registration.raise_for_errors()
    column_lines = [
        (
            f"    {quote_feldera_identifier(column.name)} {column.sql_type} "
            f"{'NULL' if column.nullable else 'NOT NULL'}"
        )
        for column in registration.columns
    ]
    if registration.primary_key:
        keys = ", ".join(quote_feldera_identifier(name) for name in registration.primary_key)
        column_lines.append(f"    PRIMARY KEY ({keys})")

    ddl = (
        f"CREATE TABLE {quote_feldera_identifier(registration.feldera_name)} (\n"
        + ",\n".join(column_lines)
        + "\n)"
    )

    properties: list[tuple[str, str]] = []
    if materialized is not None:
        properties.append(("materialized", "true" if materialized else "false"))
    if connector is not None:
        try:
            connector_json = json.dumps(
                _normalize_connectors(connector),
                allow_nan=False,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        except SchemaMappingError:
            raise
        except (TypeError, ValueError):
            raise SchemaMappingError(
                "connector configuration must contain only finite JSON values"
            ) from None
        properties.append(("connectors", connector_json))
    if properties:
        rendered = ",\n".join(
            f"    '{key}' = '{value.replace(chr(39), chr(39) * 2)}'" for key, value in properties
        )
        ddl += f" WITH (\n{rendered}\n)"
    return ProgramSql(ddl + ";")


__all__ = [
    "FelderaColumn",
    "SQLAlchemyIntegrationError",
    "SQLAlchemyTableRegistration",
    "SchemaDiagnostic",
    "SchemaMappingError",
    "UnsupportedPostgresTypeError",
    "create_table_ddl",
    "postgresql_type_to_feldera",
    "quote_feldera_identifier",
    "reflect_metadata",
    "reflect_metadata_async",
    "reflect_table",
    "reflect_table_async",
    "register_metadata",
    "register_table",
]
