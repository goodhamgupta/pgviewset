"""Validated, serialization-friendly public models.

The models intentionally contain no SQLAlchemy, FastAPI, PostgreSQL driver, or
Feldera SDK objects.  This keeps the package layers acyclic and makes pipeline
specifications safe to serialize for deployment ownership and audit logs.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
from collections.abc import Iterator, Mapping
from copy import deepcopy
from datetime import UTC, date, datetime, time
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, ClassVar, Self
from uuid import UUID

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    field_serializer,
    field_validator,
    model_validator,
)
from pydantic_core import core_schema

from .schema import OutputSchema, ViewKey
from .sql import AdHocSql, ProgramSql

_PIPELINE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")
_HASH = re.compile(r"^[0-9a-f]{64}$")
_SQL_COMMENT_OR_TERMINATOR = re.compile(r";|--|/\*|\*/")
_BINARY_JSON_TAG = "$pgviewkit.binary.v1"
_MAX_CONTAINER_DEPTH = 64
_MAX_CONTAINER_NODES = 100_000
_ROW_JSON_DESCRIPTION = (
    "Database row values. On JSON boundaries, binary scalars are encoded as "
    '{"$pgviewkit.binary.v1":"<padded RFC 4648 base64>"}; non-finite floating-point '
    "and Decimal values are rejected. The property name '$pgviewkit.binary.v1' is "
    "reserved at every object depth, so source JSON/JSONB objects containing it are "
    "rejected rather than being confused with binary data."
)

__all__ = [
    "ChangeBatch",
    "ChangeEvent",
    "ChangeOperation",
    "ColumnSpec",
    "CompilationProfile",
    "CompiledConnector",
    "CompiledProgram",
    "CompiledSourceProvenance",
    "CompiledView",
    "ConnectorConfig",
    "DeletionResult",
    "DeploymentResult",
    "FrozenJSONMap",
    "FrozenModel",
    "ImmutableJSONMap",
    "IndexSpec",
    "LifecycleAction",
    "LifecycleResult",
    "MaterializedView",
    "PipelineSpec",
    "PipelineState",
    "PipelineStatus",
    "ProgramState",
    "QueryResult",
    "RelationKind",
    "SourceTable",
    "SubscriptionBatch",
    "SubscriptionMessageKind",
    "is_finite_json_number",
    "thaw_json",
]


def _validate_identifier(value: str, *, label: str = "identifier") -> str:
    value = value.strip()
    if not value:
        raise ValueError(f"{label} must not be empty")
    if len(value) > 255:
        raise ValueError(f"{label} must be at most 255 characters")
    if "\x00" in value or any(ord(char) < 32 for char in value):
        raise ValueError(f"{label} contains a control character")
    return value


def _validate_sql_fragment(value: str, *, label: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError(f"{label} must not be empty")
    if _SQL_COMMENT_OR_TERMINATOR.search(value):
        raise ValueError(f"{label} must be a single SQL fragment without comments or ';'")
    return value


def _consume_container_node(*, label: str, budget: list[int]) -> None:
    budget[0] -= 1
    if budget[0] < 0:
        raise ValueError(
            f"{label} exceeds the maximum supported container size ({_MAX_CONTAINER_NODES} values)"
        )


def _freeze_json(
    value: Any,
    *,
    label: str,
    active_containers: set[int] | None = None,
    depth: int = 0,
    budget: list[int] | None = None,
) -> Any:
    active = set() if active_containers is None else active_containers
    remaining = [_MAX_CONTAINER_NODES] if budget is None else budget
    if depth > _MAX_CONTAINER_DEPTH:
        raise ValueError(
            f"{label} exceeds the maximum supported nesting depth ({_MAX_CONTAINER_DEPTH})"
        )
    if value is None or isinstance(value, (bool, int, str)):
        _consume_container_node(label=label, budget=remaining)
        return value
    if isinstance(value, float):
        _consume_container_node(label=label, budget=remaining)
        if not math.isfinite(value):
            raise ValueError(f"{label} must contain only finite JSON values")
        return value
    if isinstance(value, Mapping):
        return FrozenJSONMap(
            value,
            label=label,
            _active_containers=active,
            _depth=depth,
            _budget=remaining,
        )
    if isinstance(value, (list, tuple)):
        _consume_container_node(label=label, budget=remaining)
        identity = id(value)
        if identity in active:
            raise ValueError(f"{label} must not contain reference cycles")
        active.add(identity)
        try:
            return tuple(
                _freeze_json(
                    item,
                    label=f"{label}[{index}]",
                    active_containers=active,
                    depth=depth + 1,
                    budget=remaining,
                )
                for index, item in enumerate(value)
            )
        finally:
            active.remove(identity)
    raise ValueError(f"{label} must contain only finite JSON values")


def thaw_json(value: Any) -> Any:
    """Return mutable, plain JSON containers from an immutable JSON value."""

    if isinstance(value, Mapping):
        return {key: thaw_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [thaw_json(item) for item in value]
    return value


class FrozenJSONMap(Mapping[str, Any]):
    """Recursively immutable JSON object with native Pydantic serialization."""

    __slots__ = ("_data", "_hash")

    def __init__(
        self,
        value: Mapping[str, Any] | None = None,
        *,
        label: str = "JSON object",
        _active_containers: set[int] | None = None,
        _depth: int = 0,
        _budget: list[int] | None = None,
    ) -> None:
        source = {} if value is None else value
        if not isinstance(source, Mapping):
            raise ValueError(f"{label} must be a mapping")
        if _depth > _MAX_CONTAINER_DEPTH:
            raise ValueError(
                f"{label} exceeds the maximum supported nesting depth ({_MAX_CONTAINER_DEPTH})"
            )
        active = set() if _active_containers is None else _active_containers
        remaining = [_MAX_CONTAINER_NODES] if _budget is None else _budget
        _consume_container_node(label=label, budget=remaining)
        identity = id(source)
        if identity in active:
            raise ValueError(f"{label} must not contain reference cycles")
        invalid_keys = [key for key in source if not isinstance(key, str)]
        if invalid_keys:
            raise ValueError(f"{label} keys must be strings")
        active.add(identity)
        try:
            frozen = {
                key: _freeze_json(
                    item,
                    label=f"{label}.{key}",
                    active_containers=active,
                    depth=_depth + 1,
                    budget=remaining,
                )
                for key, item in source.items()
            }
        finally:
            active.remove(identity)
        self._data = MappingProxyType(frozen)
        canonical_bytes = json.dumps(
            thaw_json(self),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        self._hash = int.from_bytes(
            hashlib.sha256(canonical_bytes).digest()[:8],
            byteorder="big",
            signed=True,
        )

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __hash__(self) -> int:
        return self._hash

    def __repr__(self) -> str:
        keys = ", ".join(repr(key) for key in sorted(self._data))
        return f"FrozenJSONMap(keys=({keys}))"

    def to_dict(self) -> dict[str, Any]:
        """Return a detached mutable JSON object."""

        result = thaw_json(self)
        if not isinstance(result, dict):  # pragma: no cover - invariant
            raise TypeError("FrozenJSONMap did not thaw to a dictionary")
        return result

    @classmethod
    def __get_pydantic_core_schema__(
        cls,
        _source_type: Any,
        _handler: Any,
    ) -> core_schema.CoreSchema:
        object_schema = core_schema.dict_schema(
            keys_schema=core_schema.str_schema(strict=True),
            values_schema=core_schema.any_schema(),
        )
        return core_schema.no_info_after_validator_function(
            cls,
            object_schema,
            serialization=core_schema.plain_serializer_function_ser_schema(
                lambda value: value.to_dict(),
                return_schema=object_schema,
            ),
        )


def _as_frozen_json_map(value: Mapping[str, Any]) -> FrozenJSONMap:
    return FrozenJSONMap(value)


ImmutableJSONMap = Annotated[
    Mapping[str, Any],
    AfterValidator(_as_frozen_json_map),
    PlainSerializer(thaw_json, return_type=dict[str, Any]),
]


def _json_round_trip(value: Any, *, label: str) -> Any:
    """Validate JSON data and detach it from caller-owned mutable containers."""

    try:
        encoded = json.dumps(
            thaw_json(_freeze_json(value, label=label)),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except RecursionError:
        raise ValueError(
            f"{label} exceeds the maximum supported nesting depth ({_MAX_CONTAINER_DEPTH})"
        ) from None
    except ValueError as exc:
        message = str(exc)
        if (
            "reference cycles" in message
            or "maximum supported nesting depth" in message
            or "maximum supported container size" in message
        ):
            raise ValueError(message) from None
        raise ValueError(f"{label} must contain only finite JSON values") from exc
    except TypeError as exc:
        raise ValueError(f"{label} must contain only finite JSON values") from exc
    return json.loads(encoded)


class _FrozenRowDict(dict[str, Any]):
    """A dict-compatible, recursively immutable database row container."""

    __slots__ = ()

    def __init__(self, value: Mapping[str, Any]) -> None:
        dict.__init__(self, value)

    @staticmethod
    def _immutable(*_args: Any, **_kwargs: Any) -> None:
        raise TypeError("database row values are immutable")

    __setitem__ = _immutable
    __delitem__ = _immutable
    clear = _immutable
    pop = _immutable
    setdefault = _immutable
    update = _immutable

    def popitem(self) -> tuple[str, Any]:
        raise TypeError("database row values are immutable")

    def __ior__(self, _value: Any) -> Self:  # type: ignore[override,misc]
        raise TypeError("database row values are immutable")

    def __copy__(self) -> _FrozenRowDict:
        return self

    def __deepcopy__(self, _memo: dict[int, Any]) -> _FrozenRowDict:
        return self


def _normalize_row_value(
    value: Any,
    *,
    label: str,
    active_containers: set[int],
) -> Any:
    """Detach one supported database value and reject unsafe wire values."""

    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{label} must contain only finite numeric values")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"{label} must contain only finite numeric values")
        return value
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, (datetime, date, time, UUID)):
        return value
    if isinstance(value, Mapping):
        identity = id(value)
        if identity in active_containers:
            raise ValueError(f"{label} must not contain reference cycles")
        invalid_keys = [key for key in value if not isinstance(key, str)]
        if invalid_keys:
            raise ValueError(f"{label} object keys must be strings")
        if _BINARY_JSON_TAG in value:
            raise ValueError(f"{label} uses reserved wire property {_BINARY_JSON_TAG!r}")
        active_containers.add(identity)
        try:
            return _FrozenRowDict(
                {
                    key: _normalize_row_value(
                        item,
                        label=f"{label}.{key}",
                        active_containers=active_containers,
                    )
                    for key, item in value.items()
                }
            )
        finally:
            active_containers.remove(identity)
    if isinstance(value, (list, tuple)):
        identity = id(value)
        if identity in active_containers:
            raise ValueError(f"{label} must not contain reference cycles")
        active_containers.add(identity)
        try:
            normalized = tuple(
                _normalize_row_value(
                    item,
                    label=f"{label}[{index}]",
                    active_containers=active_containers,
                )
                for index, item in enumerate(value)
            )
        finally:
            active_containers.remove(identity)
        return normalized
    raise ValueError(f"{label} contains unsupported database value type {type(value).__name__!r}")


def _normalize_row(value: Any, *, label: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{label} must be a mapping")
    normalized = _normalize_row_value(
        value,
        label=label,
        active_containers=set(),
    )
    if not isinstance(normalized, dict):  # pragma: no cover - guarded above
        raise TypeError("normalized row is not a dictionary")
    return normalized


def _row_value_to_json(value: Any) -> Any:
    """Serialize validated database values without implicit UTF-8 or NaN coercion."""

    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("database rows must contain only finite numeric values")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("database rows must contain only finite numeric values")
        # Pydantic's JSON representation for Decimal is a precision-preserving string.
        return str(value)
    if isinstance(value, bytes):
        return {_BINARY_JSON_TAG: base64.b64encode(value).decode("ascii")}
    if isinstance(value, (bytearray, memoryview)):
        # Defensive support for instances created through model_construct/model_copy.
        encoded = base64.b64encode(bytes(value)).decode("ascii")
        return {_BINARY_JSON_TAG: encoded}
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("database row object keys must be strings")
        if _BINARY_JSON_TAG in value:
            raise ValueError(f"database row uses reserved wire property {_BINARY_JSON_TAG!r}")
        return {key: _row_value_to_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_row_value_to_json(item) for item in value]
    raise ValueError(f"database row contains unsupported value type {type(value).__name__!r}")


def _row_to_json(value: Mapping[str, Any]) -> dict[str, Any]:
    encoded = _row_value_to_json(value)
    if not isinstance(encoded, Mapping):  # pragma: no cover - row invariant
        raise TypeError("encoded database row is not a mapping")
    result: dict[str, Any] = {}
    for key, item in encoded.items():
        if not isinstance(key, str):  # pragma: no cover - row invariant
            raise TypeError("encoded database row key is not a string")
        result[key] = item
    return result


class FrozenModel(BaseModel):
    """Base model with a closed and immutable public surface."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        allow_inf_nan=False,
        extra="forbid",
        frozen=True,
        validate_default=True,
    )

    def model_copy(
        self,
        *,
        update: Mapping[str, Any] | None = None,
        deep: bool = False,
    ) -> Self:
        """Copy through validation instead of Pydantic's unchecked update path.

        Several public models carry opaque SQL dialect values.  Allowing an
        unchecked update would let a value validated for one Feldera compiler
        surface occupy a field belonging to the other surface.  Public model
        copies therefore round-trip through Python-mode data and full nested
        validation.
        """

        payload = self.model_dump(mode="python", round_trip=True)
        if deep:
            payload = deepcopy(payload)
        payload.update(dict(update or {}))
        return type(self).model_validate(payload)


class CompilationProfile(StrEnum):
    """Feldera SQL/Rust compilation profile."""

    SERVER_DEFAULT = "server_default"
    DEV = "dev"
    UNOPTIMIZED = "unoptimized"
    OPTIMIZED = "optimized"
    OPTIMIZED_SYMBOLS = "optimized_symbols"


class RelationKind(StrEnum):
    """Kind of SQL relation to which a connector is attached."""

    SOURCE = "source"
    VIEW = "view"


class ConnectorConfig(FrozenModel):
    """A Feldera connector expressed without importing the Feldera SDK.

    ``transport`` and ``config`` become the connector's transport object.
    ``format`` and ``format_config`` are optional because transports such as
    PostgreSQL CDC, Delta Lake, and datagen have an implied format.  ``options``
    holds documented connector-level attributes such as
    ``max_queued_records`` and ``max_queued_bytes``.
    """

    name: str | None = None
    transport: str
    config: ImmutableJSONMap = Field(default_factory=FrozenJSONMap, repr=False)
    format: str | None = None
    format_config: ImmutableJSONMap = Field(default_factory=FrozenJSONMap, repr=False)
    options: ImmutableJSONMap = Field(default_factory=FrozenJSONMap, repr=False)

    @field_validator("name")
    @classmethod
    def _name(cls, value: str | None) -> str | None:
        return None if value is None else _validate_identifier(value, label="connector name")

    @field_validator("transport")
    @classmethod
    def _transport(cls, value: str) -> str:
        return _validate_identifier(value, label="connector transport")

    @field_validator("format")
    @classmethod
    def _format(cls, value: str | None) -> str | None:
        return None if value is None else _validate_identifier(value, label="connector format")

    @field_validator("config", "format_config", "options", mode="before")
    @classmethod
    def _json_mapping(cls, value: Any, info: Any) -> dict[str, Any]:
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            raise ValueError(f"{info.field_name} must be a mapping")
        detached = _json_round_trip(value, label=info.field_name)
        if not isinstance(detached, dict):  # pragma: no cover - guarded by input check
            raise ValueError(f"{info.field_name} must be a JSON object")
        return detached

    @model_validator(mode="after")
    def _reserved_options(self) -> Self:
        reserved = {"name", "transport", "format"}
        overlap = reserved.intersection(self.options)
        if overlap:
            joined = ", ".join(sorted(overlap))
            raise ValueError(f"connector options cannot override reserved fields: {joined}")
        if self.format is None and self.format_config:
            raise ValueError("format_config requires format")
        return self

    def to_feldera_dict(
        self,
        *,
        option_overrides: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return the exact JSON object accepted in a Feldera ``WITH`` clause."""

        payload = thaw_json(self.options)
        if not isinstance(payload, dict):  # pragma: no cover - model invariant
            raise TypeError("connector options did not serialize to an object")
        if option_overrides:
            payload.update(_json_round_trip(option_overrides, label="option_overrides"))
        if self.name is not None:
            payload["name"] = self.name
        payload["transport"] = {
            "name": self.transport,
            "config": thaw_json(self.config),
        }
        if self.format is not None:
            format_payload: dict[str, Any] = {"name": self.format}
            if self.format_config:
                format_payload["config"] = _json_round_trip(
                    self.format_config,
                    label="format_config",
                )
            payload["format"] = format_payload
        return payload


class ColumnSpec(FrozenModel):
    """A column in a Feldera input table."""

    name: str
    sql_type: str
    nullable: bool = True
    primary_key: bool = False
    default_sql: str | None = None

    @field_validator("name")
    @classmethod
    def _column_name(cls, value: str) -> str:
        return _validate_identifier(value, label="column name")

    @field_validator("sql_type")
    @classmethod
    def _sql_type(cls, value: str) -> str:
        return _validate_sql_fragment(value, label="sql_type")

    @field_validator("default_sql")
    @classmethod
    def _default_sql(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_sql_fragment(value, label="default_sql")

    @model_validator(mode="after")
    def _primary_key_not_null(self) -> Self:
        if self.primary_key and self.nullable:
            raise ValueError("a primary-key column cannot be nullable")
        return self


class IndexSpec(FrozenModel):
    """A named Feldera view index used for keyed lookup and ordering.

    Feldera indexes do not enforce uniqueness.  Runtime consumers must treat
    uniqueness as a separate data invariant.
    """

    name: str
    columns: tuple[str, ...]

    @field_validator("name")
    @classmethod
    def _index_name(cls, value: str) -> str:
        return _validate_identifier(value, label="index name")

    @field_validator("columns")
    @classmethod
    def _columns(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value:
            raise ValueError("an index needs at least one column")
        normalized = tuple(_validate_identifier(item, label="index column") for item in value)
        if len(set(normalized)) != len(normalized):
            raise ValueError("index columns must be unique")
        return normalized


class SourceTable(FrozenModel):
    """A Feldera input table.

    Most callers provide ``columns`` and optional ``connectors``.  ``ddl`` is an
    escape hatch for a complete, already-generated ``CREATE TABLE`` statement.
    Because arbitrary SQL cannot be safely rewritten, ``ddl`` is mutually
    exclusive with structured columns and connectors.
    """

    name: str
    columns: tuple[ColumnSpec, ...] = ()
    primary_key: tuple[str, ...] = ()
    connectors: tuple[ConnectorConfig, ...] = Field(default=(), repr=False)
    materialized: bool = True
    postgres_source_schema: str | None = None
    postgres_source_table: str | None = None
    ddl: ProgramSql | None = None
    description: str | None = None

    @field_validator("name")
    @classmethod
    def _table_name(cls, value: str) -> str:
        return _validate_identifier(value, label="table name")

    @field_validator("primary_key")
    @classmethod
    def _primary_key(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        normalized = tuple(_validate_identifier(item, label="primary-key column") for item in value)
        if len(set(normalized)) != len(normalized):
            raise ValueError("primary-key columns must be unique")
        return normalized

    @field_validator("ddl")
    @classmethod
    def _ddl(cls, value: ProgramSql | None) -> ProgramSql | None:
        if value is None:
            return None
        return ProgramSql(value)

    @field_validator("postgres_source_schema", "postgres_source_table")
    @classmethod
    def _postgres_source_identifier(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or "\x00" in value or len(value.encode("utf-8")) > 63:
            raise ValueError(
                "PostgreSQL source identifiers must be non-empty, contain no NUL, "
                "and fit PostgreSQL's 63-byte limit"
            )
        return value

    @model_validator(mode="after")
    def _consistent_table(self) -> Self:
        if self.ddl is not None:
            if (
                self.columns
                or self.primary_key
                or self.connectors
                or self.postgres_source_schema is not None
                or self.postgres_source_table is not None
            ):
                raise ValueError(
                    "ddl cannot be combined with columns, primary_key, connectors, "
                    "or PostgreSQL source identity"
                )
            return self
        if (self.postgres_source_schema is None) != (self.postgres_source_table is None):
            raise ValueError(
                "postgres_source_schema and postgres_source_table must be provided together"
            )
        if not self.columns:
            raise ValueError("a source table needs columns or a complete ddl statement")

        names = [column.name for column in self.columns]
        folded = [name.casefold() for name in names]
        if len(set(folded)) != len(folded):
            raise ValueError("column names must be unique ignoring case")

        flagged = tuple(column.name for column in self.columns if column.primary_key)
        if self.primary_key and flagged and self.primary_key != flagged:
            raise ValueError("table primary_key conflicts with primary_key column flags")
        effective_key = self.primary_key or flagged
        missing = [name for name in effective_key if name.casefold() not in set(folded)]
        if missing:
            raise ValueError(f"primary-key columns do not exist: {', '.join(missing)}")
        columns_by_folded_name = {column.name.casefold(): column for column in self.columns}
        effective_key = tuple(
            columns_by_folded_name[name.casefold()].name for name in effective_key
        )
        nullable = [
            name for name in effective_key if columns_by_folded_name[name.casefold()].nullable
        ]
        if nullable:
            raise ValueError(f"primary-key columns cannot be nullable: {', '.join(nullable)}")
        if effective_key != self.primary_key:
            object.__setattr__(self, "primary_key", effective_key)
        return self


class MaterializedView(FrozenModel):
    """A Feldera SQL materialized view and its output connectors."""

    name: str
    query: ProgramSql | None = None
    connectors: tuple[ConnectorConfig, ...] = Field(default=(), repr=False)
    primary_key: tuple[str, ...] = ()
    key: ViewKey | None = None
    output_schema: OutputSchema | None = None
    indexes: tuple[IndexSpec, ...] = ()
    ddl: ProgramSql | None = None
    description: str | None = None

    @field_validator("name")
    @classmethod
    def _view_name(cls, value: str) -> str:
        return _validate_identifier(value, label="view name")

    @field_validator("query")
    @classmethod
    def _query(cls, value: ProgramSql | None) -> ProgramSql | None:
        if value is None:
            return None
        normalized = str(value)
        while normalized.endswith(";"):
            normalized = normalized[:-1].rstrip()
        return ProgramSql(normalized)

    @field_validator("primary_key")
    @classmethod
    def _primary_key(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        normalized = tuple(
            _validate_identifier(item, label="view primary-key column") for item in value
        )
        if len(set(normalized)) != len(normalized):
            raise ValueError("view primary-key columns must be unique")
        return normalized

    @field_validator("ddl")
    @classmethod
    def _ddl(cls, value: ProgramSql | None) -> ProgramSql | None:
        if value is None:
            return None
        return ProgramSql(value)

    @model_validator(mode="after")
    def _consistent_view(self) -> Self:
        if (self.query is None) == (self.ddl is None):
            raise ValueError("provide exactly one of query or ddl")
        if self.ddl is not None and (
            self.connectors
            or self.primary_key
            or self.key is not None
            or self.output_schema is not None
            or self.indexes
        ):
            raise ValueError(
                "view ddl cannot be combined with connectors, key, output_schema, or indexes"
            )

        if self.key is not None and self.primary_key and self.key.columns != self.primary_key:
            raise ValueError("view key conflicts with the deprecated primary_key argument")
        effective_key = self.key
        if effective_key is None and self.primary_key:
            effective_key = ViewKey(self.primary_key)
            object.__setattr__(self, "key", effective_key)
        if effective_key is not None and not self.primary_key:
            object.__setattr__(self, "primary_key", effective_key.columns)
        if effective_key is not None and self.output_schema is not None:
            self.output_schema.validate_key(effective_key)

        index_names = [index.name.casefold() for index in self.indexes]
        if len(set(index_names)) != len(index_names):
            raise ValueError("view index names must be unique ignoring case")
        return self


class PipelineSpec(FrozenModel):
    """Complete declarative description of one Feldera pipeline."""

    name: str
    sources: tuple[SourceTable, ...] = ()
    views: tuple[MaterializedView, ...] = ()
    prelude_sql: tuple[ProgramSql, ...] = ()
    epilogue_sql: tuple[ProgramSql, ...] = ()
    description: str = ""
    compilation_profile: CompilationProfile = CompilationProfile.OPTIMIZED
    runtime_config: ImmutableJSONMap = Field(default_factory=FrozenJSONMap, repr=False)
    udf_rust: str = Field(default="", repr=False)
    udf_toml: str = Field(default="", repr=False)

    @field_validator("name")
    @classmethod
    def _pipeline_name(cls, value: str) -> str:
        value = value.strip()
        if not _PIPELINE_NAME.fullmatch(value):
            raise ValueError(
                "pipeline name must start with a letter and contain only "
                "letters, digits, '.', '_', or '-' (maximum 128 characters)"
            )
        return value

    @field_validator("prelude_sql", "epilogue_sql")
    @classmethod
    def _statements(cls, value: tuple[ProgramSql, ...]) -> tuple[ProgramSql, ...]:
        statements: list[ProgramSql] = []
        for statement in value:
            normalized = str(statement)
            while normalized.endswith(";"):
                normalized = normalized[:-1].rstrip()
            if not normalized:
                raise ValueError("additional SQL statements must not be empty")
            statements.append(ProgramSql(normalized))
        return tuple(statements)

    @field_validator("runtime_config", mode="before")
    @classmethod
    def _runtime_config(cls, value: Any) -> dict[str, Any]:
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            raise ValueError("runtime_config must be a mapping")
        detached = _json_round_trip(value, label="runtime_config")
        if not isinstance(detached, dict):  # pragma: no cover - guarded by input check
            raise ValueError("runtime_config must be a JSON object")
        return detached

    @model_validator(mode="after")
    def _relations_are_unambiguous(self) -> Self:
        if not (self.sources or self.views or self.prelude_sql or self.epilogue_sql):
            raise ValueError("pipeline must contain at least one SQL relation or statement")
        names = [source.name for source in self.sources]
        names.extend(view.name for view in self.views)
        folded = [name.casefold() for name in names]
        if len(set(folded)) != len(folded):
            raise ValueError("source and view names must be unique ignoring case")
        return self


class CompiledSourceProvenance(FrozenModel):
    """Immutable compiler provenance for one declared source relation.

    ``structured`` records whether the compiler rendered the relation from
    :class:`SourceTable` fields or accepted the complete ``ddl`` escape hatch.
    The deployment controller uses this metadata instead of attempting to
    recognize security-sensitive constructs in SQL text.
    """

    name: str
    structured: bool
    postgres_source_schema: str | None = None
    postgres_source_table: str | None = None
    description: str | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _validate_identifier(value, label="compiled source name")

    @model_validator(mode="after")
    def _postgres_identity_is_paired(self) -> Self:
        if (self.postgres_source_schema is None) != (self.postgres_source_table is None):
            raise ValueError(
                "compiled PostgreSQL source schema and table must be provided together"
            )
        if not self.structured and self.postgres_source_schema is not None:
            raise ValueError("opaque source provenance cannot assert a PostgreSQL identity")
        return self


class CompiledConnector(FrozenModel):
    """Connector metadata extracted while compiling the SQL program."""

    relation_name: str
    relation_kind: RelationKind
    config: ImmutableJSONMap = Field(repr=False)
    canonical_json: str = Field(repr=False)

    @field_validator("relation_name")
    @classmethod
    def _relation_name(cls, value: str) -> str:
        return _validate_identifier(value, label="relation name")

    @field_validator("config", mode="before")
    @classmethod
    def _config(cls, value: Any) -> dict[str, Any]:
        if not isinstance(value, Mapping):
            raise ValueError("compiled connector config must be a mapping")
        detached = _json_round_trip(value, label="compiled connector config")
        if not isinstance(detached, dict):  # pragma: no cover
            raise ValueError("compiled connector config must be an object")
        return detached

    @model_validator(mode="after")
    def _canonical_encoding_matches(self) -> Self:
        expected = json.dumps(
            thaw_json(self.config),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        if self.canonical_json != expected:
            raise ValueError("canonical_json does not match connector config")
        return self

    def model_copy(
        self,
        *,
        update: Mapping[str, Any] | None = None,
        deep: bool = False,
    ) -> Self:
        """Copy through validation; Pydantic's default update path skips it."""

        payload = self.model_dump(mode="python", round_trip=True)
        if deep:
            payload = deepcopy(payload)
        payload.update(dict(update or {}))
        return type(self).model_validate(payload)


class CompiledView(FrozenModel):
    """Immutable materialized-view metadata retained by the compiler."""

    name: str
    primary_key: tuple[str, ...] = ()
    key: ViewKey | None = None
    output_schema: OutputSchema | None = None
    structured: bool = True
    description: str | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _validate_identifier(value, label="compiled view name")

    @field_validator("primary_key")
    @classmethod
    def _primary_key(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        normalized = tuple(
            _validate_identifier(column, label="compiled view primary-key column")
            for column in value
        )
        folded = [column.casefold() for column in normalized]
        if len(set(folded)) != len(folded):
            raise ValueError("compiled view primary-key columns must be unique ignoring case")
        return normalized

    @model_validator(mode="after")
    def _key_contract(self) -> Self:
        if self.key is not None and self.primary_key and self.key.columns != self.primary_key:
            raise ValueError("compiled view key conflicts with primary_key")
        effective_key = self.key
        if effective_key is None and self.primary_key:
            effective_key = ViewKey(self.primary_key)
            object.__setattr__(self, "key", effective_key)
        if effective_key is not None and not self.primary_key:
            object.__setattr__(self, "primary_key", effective_key.columns)
        if effective_key is not None and self.output_schema is not None:
            self.output_schema.validate_key(effective_key)
        return self


class CompiledProgram(FrozenModel):
    """Deterministic compiler output ready for a :class:`Backend`.

    Hashes, connector encodings, and provenance flags are checked whenever this
    model is constructed or copied with updates. This protects normal Python
    data-model boundaries from inconsistent caller-supplied values. It is not an
    authenticity mechanism: code that can construct an entirely self-consistent
    forged program remains inside the trusted process boundary. In particular,
    the controller intentionally does not parse arbitrary SQL to reconstruct
    provenance.
    """

    name: str
    sql: ProgramSql = Field(repr=False)
    spec_hash: str
    program_hash: str
    source_schema_fingerprint: str
    source_schema_inspectable: bool
    sources: tuple[CompiledSourceProvenance, ...] = ()
    connectors: tuple[CompiledConnector, ...] = Field(default=(), repr=False)
    views: tuple[CompiledView, ...] = ()
    prelude_statement_count: int = Field(default=0, ge=0)
    epilogue_statement_count: int = Field(default=0, ge=0)
    description: str = ""
    compilation_profile: CompilationProfile = CompilationProfile.OPTIMIZED
    runtime_config: ImmutableJSONMap = Field(default_factory=FrozenJSONMap, repr=False)
    udf_rust: str = Field(default="", repr=False)
    udf_toml: str = Field(default="", repr=False)

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        value = value.strip()
        if not _PIPELINE_NAME.fullmatch(value):
            raise ValueError("invalid compiled pipeline name")
        return value

    @field_validator("sql", mode="before")
    @classmethod
    def _sql(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            raise ValueError("compiled SQL must not be empty")
        return value

    @field_validator("spec_hash", "program_hash", "source_schema_fingerprint")
    @classmethod
    def _hash(cls, value: str) -> str:
        if not _HASH.fullmatch(value):
            raise ValueError("hashes must be lowercase SHA-256 hex digests")
        return value

    @field_validator("runtime_config", mode="before")
    @classmethod
    def _runtime(cls, value: Any) -> dict[str, Any]:
        if not isinstance(value, Mapping):
            raise ValueError("runtime_config must be a mapping")
        detached = _json_round_trip(value, label="runtime_config")
        if not isinstance(detached, dict):  # pragma: no cover
            raise ValueError("runtime_config must be an object")
        return detached

    @model_validator(mode="after")
    def _compiled_metadata_is_consistent(self) -> Self:
        source_names = [source.name.casefold() for source in self.sources]
        if len(set(source_names)) != len(source_names):
            raise ValueError("compiled source names must be unique ignoring case")
        folded = [view.name.casefold() for view in self.views]
        if len(set(folded)) != len(folded):
            raise ValueError("compiled view names must be unique ignoring case")
        if set(source_names).intersection(folded):
            raise ValueError("compiled source and view names must be unique ignoring case")

        expected_inspectable = all(source.structured for source in self.sources)
        if self.source_schema_inspectable is not expected_inspectable:
            raise ValueError("source_schema_inspectable does not match immutable source provenance")

        expected_program_hash, expected_spec_hash = self._derived_hashes()
        if self.program_hash != expected_program_hash:
            raise ValueError("program_hash does not match compiled program behavior")
        if self.spec_hash != expected_spec_hash:
            raise ValueError("spec_hash does not match compiled program metadata")
        return self

    @staticmethod
    def _json_model(value: Any) -> Any:
        if isinstance(value, BaseModel):
            return value.model_dump(mode="json", round_trip=True)
        return thaw_json(value)

    @classmethod
    def _hashes_for_values(cls, values: Mapping[str, Any]) -> tuple[str, str]:
        profile = values.get("compilation_profile", CompilationProfile.OPTIMIZED)
        profile_value = profile.value if isinstance(profile, CompilationProfile) else str(profile)
        behavior_payload = {
            "sql": values["sql"],
            "udf_rust": values.get("udf_rust", ""),
            "udf_toml": values.get("udf_toml", ""),
            "compilation_profile": profile_value,
            "runtime_config": thaw_json(values.get("runtime_config", {})),
        }
        program_hash = hashlib.sha256(
            json.dumps(
                behavior_payload,
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()
        spec_payload = {
            "name": values["name"],
            "behavior": behavior_payload,
            "source_schema_fingerprint": values["source_schema_fingerprint"],
            "source_schema_inspectable": values["source_schema_inspectable"],
            "sources": [cls._json_model(item) for item in values.get("sources", ())],
            "connectors": [cls._json_model(item) for item in values.get("connectors", ())],
            "views": [cls._json_model(item) for item in values.get("views", ())],
            "prelude_statement_count": values.get("prelude_statement_count", 0),
            "epilogue_statement_count": values.get("epilogue_statement_count", 0),
            "description": values.get("description", ""),
        }
        spec_hash = hashlib.sha256(
            json.dumps(
                spec_payload,
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()
        return program_hash, spec_hash

    def _derived_hashes(self) -> tuple[str, str]:
        return self._hashes_for_values(self.model_dump(mode="python", round_trip=True))

    @classmethod
    def from_compiler(cls, **values: Any) -> Self:
        """Construct compiler output with hashes derived from validated inputs."""

        normalized_values = dict(values)
        # ProgramSql deliberately canonicalizes surrounding whitespace.  Hash
        # the same value that model validation retains so compiler output is
        # stable across construction and subsequent round trips.
        normalized_values["sql"] = ProgramSql(normalized_values["sql"])
        program_hash, spec_hash = cls._hashes_for_values(normalized_values)
        return cls(
            **normalized_values,
            program_hash=program_hash,
            spec_hash=spec_hash,
        )

    def model_copy(
        self,
        *,
        update: Mapping[str, Any] | None = None,
        deep: bool = False,
    ) -> Self:
        """Copy through full validation instead of Pydantic's unchecked update."""

        payload = self.model_dump(mode="python", round_trip=True)
        if deep:
            payload = deepcopy(payload)
        payload.update(dict(update or {}))
        return type(self).model_validate(payload)


class PipelineState(StrEnum):
    """Normalized states across supported Feldera SDK/server releases."""

    NOT_FOUND = "not_found"
    STOPPED = "stopped"
    PROVISIONING = "provisioning"
    UNAVAILABLE = "unavailable"
    STANDBY = "standby"
    AWAITING_APPROVAL = "awaiting_approval"
    INITIALIZING = "initializing"
    BOOTSTRAPPING = "bootstrapping"
    CONCURRENT_BOOTSTRAPPING = "concurrent_bootstrapping"
    SYNCHRONIZING = "synchronizing"
    REPLAYING = "replaying"
    PAUSED = "paused"
    RUNNING = "running"
    SUSPENDED = "suspended"
    STOPPING = "stopping"
    FAILED = "failed"
    UNKNOWN = "unknown"


class ProgramState(StrEnum):
    """Normalized Feldera program-compilation state."""

    PENDING = "pending"
    COMPILING_SQL = "compiling_sql"
    SQL_COMPILED = "sql_compiled"
    COMPILING_RUST = "compiling_rust"
    SUCCESS = "success"
    SQL_ERROR = "sql_error"
    RUST_ERROR = "rust_error"
    SYSTEM_ERROR = "system_error"
    UNKNOWN = "unknown"


class LifecycleAction(StrEnum):
    """Pipeline lifecycle command represented by :class:`LifecycleResult`."""

    DEPLOY = "deploy"
    START = "start"
    START_PAUSED = "start_paused"
    RESUME = "resume"
    PAUSE = "pause"
    STOP = "stop"
    DELETE = "delete"


class PipelineStatus(FrozenModel):
    """Observed backend state at a point in time."""

    pipeline_name: str
    state: PipelineState
    program_state: ProgramState | None = None
    desired_state: PipelineState | None = None
    error: str | None = None
    raw_state: str | None = None
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


PipelineStatusResult = PipelineStatus


class LifecycleResult(FrozenModel):
    """Result of a lifecycle mutation."""

    pipeline_name: str
    action: LifecycleAction
    state: PipelineState
    previous_state: PipelineState | None = None
    changed: bool
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class DeploymentResult(FrozenModel):
    """Successful creation or replacement of a compiled program."""

    pipeline_name: str
    operation_id: str | None = Field(
        default=None,
        pattern=(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
            r"[0-9a-f]{4}-[0-9a-f]{12}$"
        ),
    )
    deployment_identity: str = Field(pattern=r"^[0-9a-f]{64}$")
    backend_pipeline_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=256,
        pattern=r"^[^\x00]+$",
    )
    backend_pipeline_version: int | None = Field(default=None, ge=1)
    replaced: bool
    applied: bool = True
    generation: int | None = Field(default=None, ge=1)
    status: PipelineStatus

    @model_validator(mode="after")
    def _backend_identity_is_complete(self) -> DeploymentResult:
        if (self.backend_pipeline_id is None) != (self.backend_pipeline_version is None):
            raise ValueError(
                "backend_pipeline_id and backend_pipeline_version must be provided together"
            )
        return self


class DeletionResult(FrozenModel):
    """Successful, idempotence-aware pipeline deletion."""

    pipeline_name: str
    operation_id: str | None = Field(
        default=None,
        pattern=(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
            r"[0-9a-f]{4}-[0-9a-f]{12}$"
        ),
    )
    existed: bool
    storage_cleared: bool


class QueryResult(FrozenModel):
    """Materialized ad-hoc query result with an explicit JSON wire encoding."""

    pipeline_name: str
    sql: AdHocSql
    columns: tuple[str, ...] = ()
    rows: tuple[dict[str, Any], ...] = Field(
        default=(),
        description=_ROW_JSON_DESCRIPTION,
    )
    row_count: int = Field(default=0, ge=0)
    observed_state: PipelineState | None = None
    elapsed_ms: float | None = Field(default=None, ge=0)
    next_cursor: str | None = Field(
        default=None,
        min_length=1,
        max_length=4_096,
        description=(
            "Opaque keyset cursor for the next page. It orders traversal but does not provide "
            "cross-page snapshot consistency while rows are changing."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _derive_count(cls, value: Any) -> Any:
        if isinstance(value, Mapping) and "row_count" not in value:
            result = dict(value)
            result["row_count"] = len(result.get("rows", ()))
            return result
        return value

    @field_validator("rows", mode="before")
    @classmethod
    def _prepare_rows(cls, value: Any) -> tuple[dict[str, Any], ...]:
        if value is None:
            return ()
        rows: list[dict[str, Any]] = []
        for index, row in enumerate(value):
            rows.append(_normalize_row(row, label=f"query row {index}"))
        return tuple(rows)

    @field_validator("rows", mode="after")
    @classmethod
    def _rows(cls, value: tuple[dict[str, Any], ...]) -> tuple[dict[str, Any], ...]:
        rows: list[dict[str, Any]] = []
        for index, row in enumerate(value):
            rows.append(_normalize_row(row, label=f"query row {index}"))
        return tuple(rows)

    @field_serializer("rows", when_used="json")
    def _serialize_rows(
        self,
        value: tuple[dict[str, Any], ...],
    ) -> list[dict[str, Any]]:
        return [_row_to_json(row) for row in value]

    @model_validator(mode="after")
    def _count_matches(self) -> Self:
        if self.row_count != len(self.rows):
            raise ValueError("row_count must equal the number of rows")
        return self


class ChangeOperation(StrEnum):
    """Feldera insert/delete/update change envelope."""

    INSERT = "insert"
    DELETE = "delete"
    UPDATE = "update"


class ChangeEvent(FrozenModel):
    """One logical row change with the same JSON encoding as query rows."""

    operation: ChangeOperation
    row: dict[str, Any] = Field(description=_ROW_JSON_DESCRIPTION)

    @field_validator("row", mode="before")
    @classmethod
    def _prepare_row(cls, value: Any) -> dict[str, Any]:
        return _normalize_row(value, label="change row")

    @field_validator("row", mode="after")
    @classmethod
    def _row(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _normalize_row(value, label="change row")

    @field_serializer("row", when_used="json")
    def _serialize_row(self, value: dict[str, Any]) -> dict[str, Any]:
        return _row_to_json(value)


class SubscriptionMessageKind(StrEnum):
    """Meaning of a subscription message."""

    DATA = "data"
    OVERFLOW = "overflow"
    RESYNC_REQUIRED = "resync_required"
    HEARTBEAT = "heartbeat"
    END = "end"


class SubscriptionBatch(FrozenModel):
    """A sequenced chunk from a materialized-view subscription.

    ``snapshot`` is ``None`` when a snapshot was requested but the upstream SDK
    does not identify the boundary between snapshot rows and live deltas.
    ``lossless=False`` makes it explicit that Feldera was allowed to drop chunks
    under downstream backpressure.
    """

    pipeline_name: str
    relation_name: str
    sequence: int = Field(ge=0)
    events: tuple[ChangeEvent, ...] = ()
    kind: SubscriptionMessageKind = SubscriptionMessageKind.DATA
    snapshot: bool | None = False
    lossless: bool = True
    dropped_batches: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _message_shape(self) -> Self:
        if self.kind is SubscriptionMessageKind.DATA and not self.events:
            raise ValueError("a data subscription batch must contain events")
        if self.kind is not SubscriptionMessageKind.DATA and self.events:
            raise ValueError("control subscription messages cannot contain row events")
        if self.kind is SubscriptionMessageKind.OVERFLOW and self.dropped_batches == 0:
            raise ValueError("an overflow message must report at least one dropped batch")
        return self


ChangeBatch = SubscriptionBatch


def is_finite_json_number(value: Any) -> bool:
    """Return whether ``value`` is JSON numeric data accepted by the models."""

    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and (not isinstance(value, float) or math.isfinite(value))
    )
