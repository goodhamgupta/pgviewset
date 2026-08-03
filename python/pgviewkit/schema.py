"""Canonical Feldera output-schema and stable-view-key contracts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

__all__ = [
    "FelderaField",
    "FelderaOutputRelation",
    "FelderaSqlType",
    "FelderaType",
    "OutputSchema",
    "ViewKey",
    "parse_program_info_outputs",
    "verify_output_contracts",
]


def _identifier(value: str, *, label: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{label} must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{label} must not be empty")
    if len(normalized) > 255 or "\x00" in normalized:
        raise ValueError(f"{label} is invalid")
    if any(ord(character) < 32 for character in normalized):
        raise ValueError(f"{label} contains a control character")
    return normalized


class _FrozenSchemaModel(BaseModel):
    model_config = ConfigDict(
        allow_inf_nan=False,
        extra="forbid",
        frozen=True,
        validate_default=True,
    )


class FelderaSqlType(StrEnum):
    """Exact SQL type names emitted in Feldera compiler metadata."""

    BOOLEAN = "BOOLEAN"
    TINYINT = "TINYINT"
    SMALLINT = "SMALLINT"
    INTEGER = "INTEGER"
    BIGINT = "BIGINT"
    UTINYINT = "UTINYINT"
    USMALLINT = "USMALLINT"
    UINTEGER = "UINTEGER"
    UBIGINT = "UBIGINT"
    REAL = "REAL"
    DOUBLE = "DOUBLE"
    DECIMAL = "DECIMAL"
    CHAR = "CHAR"
    VARCHAR = "VARCHAR"
    BINARY = "BINARY"
    VARBINARY = "VARBINARY"
    TIME = "TIME"
    DATE = "DATE"
    TIMESTAMP = "TIMESTAMP"
    TIMESTAMP_TZ = "TIMESTAMP_TZ"
    INTERVAL_DAY = "INTERVAL_DAY"
    INTERVAL_DAY_HOUR = "INTERVAL_DAY_HOUR"
    INTERVAL_DAY_MINUTE = "INTERVAL_DAY_MINUTE"
    INTERVAL_DAY_SECOND = "INTERVAL_DAY_SECOND"
    INTERVAL_HOUR = "INTERVAL_HOUR"
    INTERVAL_HOUR_MINUTE = "INTERVAL_HOUR_MINUTE"
    INTERVAL_HOUR_SECOND = "INTERVAL_HOUR_SECOND"
    INTERVAL_MINUTE = "INTERVAL_MINUTE"
    INTERVAL_MINUTE_SECOND = "INTERVAL_MINUTE_SECOND"
    INTERVAL_MONTH = "INTERVAL_MONTH"
    INTERVAL_SECOND = "INTERVAL_SECOND"
    INTERVAL_YEAR = "INTERVAL_YEAR"
    INTERVAL_YEAR_MONTH = "INTERVAL_YEAR_MONTH"
    ARRAY = "ARRAY"
    STRUCT = "STRUCT"
    MAP = "MAP"
    NULL = "NULL"
    UUID = "UUID"
    VARIANT = "VARIANT"


_NON_CURSOR_KEY_TYPES = {
    FelderaSqlType.ARRAY,
    FelderaSqlType.STRUCT,
    FelderaSqlType.MAP,
    FelderaSqlType.NULL,
    FelderaSqlType.VARIANT,
    # QueryResult deliberately rejects non-finite database values, while SQL
    # floating-point keys can contain NaN or infinities.  A schema alone cannot
    # prove that every future key remains cursor-encodable.
    FelderaSqlType.REAL,
    FelderaSqlType.DOUBLE,
    # The public cursor codec has no lossless, dialect-stable interval atom.
    FelderaSqlType.INTERVAL_DAY,
    FelderaSqlType.INTERVAL_DAY_HOUR,
    FelderaSqlType.INTERVAL_DAY_MINUTE,
    FelderaSqlType.INTERVAL_DAY_SECOND,
    FelderaSqlType.INTERVAL_HOUR,
    FelderaSqlType.INTERVAL_HOUR_MINUTE,
    FelderaSqlType.INTERVAL_HOUR_SECOND,
    FelderaSqlType.INTERVAL_MINUTE,
    FelderaSqlType.INTERVAL_MINUTE_SECOND,
    FelderaSqlType.INTERVAL_MONTH,
    FelderaSqlType.INTERVAL_SECOND,
    FelderaSqlType.INTERVAL_YEAR,
    FelderaSqlType.INTERVAL_YEAR_MONTH,
}


class FelderaType(_FrozenSchemaModel):
    """Recursive, lossless form of one Feldera compiler ``ColumnType``."""

    kind: FelderaSqlType
    nullable: bool
    precision: int | None = Field(default=None, ge=-1)
    scale: int | None = Field(default=None, ge=0)
    component: FelderaType | None = None
    fields: tuple[FelderaField, ...] = ()
    key: FelderaType | None = None
    value: FelderaType | None = None

    @model_validator(mode="after")
    def _shape_matches_kind(self) -> Self:
        if self.kind is FelderaSqlType.ARRAY:
            if (
                self.component is None
                or self.fields
                or self.key is not None
                or self.value is not None
            ):
                raise ValueError("ARRAY requires only a component type")
        elif self.kind is FelderaSqlType.STRUCT:
            if self.component is not None or self.key is not None or self.value is not None:
                raise ValueError("STRUCT accepts fields only")
        elif self.kind is FelderaSqlType.MAP:
            if self.key is None or self.value is None or self.component is not None or self.fields:
                raise ValueError("MAP requires only key and value types")
            if self.key.nullable:
                raise ValueError("MAP key types must be non-null")
        elif (
            self.component is not None
            or self.fields
            or self.key is not None
            or self.value is not None
        ):
            raise ValueError(f"{self.kind.value} cannot contain nested type members")
        return self

    @property
    def total_orderable(self) -> bool:
        """Whether PgViewKit can use this non-null scalar in a keyset cursor."""

        return self.kind not in _NON_CURSOR_KEY_TYPES

    @classmethod
    def scalar(
        cls,
        kind: FelderaSqlType | str,
        *,
        nullable: bool,
        precision: int | None = None,
        scale: int | None = None,
    ) -> FelderaType:
        """Construct a scalar or interval compiler type."""

        resolved = FelderaSqlType(kind)
        if resolved in {FelderaSqlType.ARRAY, FelderaSqlType.STRUCT, FelderaSqlType.MAP}:
            raise ValueError(f"{resolved.value} requires a nested-type constructor")
        return cls(kind=resolved, nullable=nullable, precision=precision, scale=scale)

    @classmethod
    def array(cls, component: FelderaType, *, nullable: bool) -> FelderaType:
        return cls(kind=FelderaSqlType.ARRAY, nullable=nullable, component=component)

    @classmethod
    def struct(
        cls,
        fields: Sequence[FelderaField],
        *,
        nullable: bool,
    ) -> FelderaType:
        return cls(kind=FelderaSqlType.STRUCT, nullable=nullable, fields=tuple(fields))

    @classmethod
    def map(
        cls,
        key: FelderaType,
        value: FelderaType,
        *,
        nullable: bool,
    ) -> FelderaType:
        return cls(kind=FelderaSqlType.MAP, nullable=nullable, key=key, value=value)

    @classmethod
    def from_compiler_json(cls, value: Mapping[str, Any]) -> FelderaType:
        """Parse the exact recursive type object returned in ``program_info``."""

        if not isinstance(value, Mapping):
            raise TypeError("Feldera compiler column type must be an object")
        raw_fields = value.get("fields")
        raw_kind = value.get("type", "STRUCT" if raw_fields is not None else None)
        if not isinstance(raw_kind, str):
            raise ValueError("Feldera compiler column type is missing type")
        nullable = value.get("nullable")
        if not isinstance(nullable, bool):
            raise ValueError("Feldera compiler column type is missing nullable")

        fields_value = raw_fields
        if isinstance(fields_value, Mapping):
            nested_nullable = fields_value.get("nullable")
            if isinstance(nested_nullable, bool) and nested_nullable != nullable:
                raise ValueError("nested STRUCT nullability is inconsistent")
            fields_value = fields_value.get("fields")
        if fields_value is None:
            fields: tuple[FelderaField, ...] = ()
        elif isinstance(fields_value, Sequence) and not isinstance(
            fields_value, (str, bytes, bytearray)
        ):
            fields = tuple(FelderaField.from_compiler_json(item) for item in fields_value)
        else:
            raise ValueError("Feldera STRUCT fields must be a list")

        def nested(name: str) -> FelderaType | None:
            item = value.get(name)
            if item is None:
                return None
            if not isinstance(item, Mapping):
                raise ValueError(f"Feldera {name} type must be an object")
            return cls.from_compiler_json(item)

        return cls(
            kind=FelderaSqlType(raw_kind.upper()),
            nullable=nullable,
            precision=value.get("precision"),
            scale=value.get("scale"),
            component=nested("component"),
            fields=fields,
            key=nested("key"),
            value=nested("value"),
        )


class FelderaField(_FrozenSchemaModel):
    """Named field with compiler-authenticated case and type semantics."""

    name: str
    data_type: FelderaType
    case_sensitive: bool = False

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _identifier(value, label="Feldera field name")

    @property
    def canonical_name(self) -> str:
        return self.name if self.case_sensitive else self.name.casefold()

    @classmethod
    def from_compiler_json(cls, value: Mapping[str, Any]) -> FelderaField:
        if not isinstance(value, Mapping):
            raise TypeError("Feldera compiler field must be an object")
        name = value.get("name")
        case_sensitive = value.get("case_sensitive", False)
        if not isinstance(name, str) or not isinstance(case_sensitive, bool):
            raise ValueError("Feldera compiler field identity is invalid")
        column_type = value.get("columntype")
        if column_type is None:
            column_type = {
                key: item
                for key, item in value.items()
                if key
                in {
                    "type",
                    "nullable",
                    "precision",
                    "scale",
                    "component",
                    "fields",
                    "key",
                    "value",
                }
            }
        if not isinstance(column_type, Mapping):
            raise ValueError("Feldera compiler field type is invalid")
        return cls(
            name=name,
            case_sensitive=case_sensitive,
            data_type=FelderaType.from_compiler_json(column_type),
        )


class ViewKey(_FrozenSchemaModel):
    """Explicit stable total-order key for one materialized view."""

    columns: tuple[str, ...]

    def __init__(
        self,
        columns: Sequence[str] | None = None,
        **data: Any,
    ) -> None:
        if columns is not None:
            if "columns" in data:
                raise TypeError("ViewKey columns were provided twice")
            data["columns"] = tuple(columns)
        super().__init__(**data)

    @model_validator(mode="before")
    @classmethod
    def _tuple_shorthand(cls, value: Any) -> Any:
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray, Mapping)):
            return {"columns": tuple(value)}
        return value

    @field_validator("columns")
    @classmethod
    def _columns(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value:
            raise ValueError("view key needs at least one column")
        normalized = tuple(_identifier(item, label="view key column") for item in value)
        if len(set(normalized)) != len(normalized):
            raise ValueError("view key columns must be unique")
        return normalized


class OutputSchema(_FrozenSchemaModel):
    """Declared materialized-view output checked against Feldera metadata."""

    columns: tuple[FelderaField, ...]

    @field_validator("columns")
    @classmethod
    def _columns(cls, value: tuple[FelderaField, ...]) -> tuple[FelderaField, ...]:
        if not value:
            raise ValueError("output schema needs at least one column")
        canonical = [column.canonical_name for column in value]
        if len(set(canonical)) != len(canonical):
            raise ValueError("output schema column identifiers must be unique")
        return value

    @classmethod
    def from_compiler_fields(cls, fields: Sequence[Mapping[str, Any]]) -> OutputSchema:
        """Build a schema from one output relation in Feldera ``program_info``."""

        return cls(columns=tuple(FelderaField.from_compiler_json(field) for field in fields))

    def _resolve_key_column(self, name: str) -> FelderaField:
        exact = [column for column in self.columns if column.name == name]
        if len(exact) == 1:
            return exact[0]
        folded = [
            column
            for column in self.columns
            if not column.case_sensitive and column.name.casefold() == name.casefold()
        ]
        if len(folded) == 1:
            return folded[0]
        raise ValueError(f"view key column {name!r} is absent or ambiguous in output schema")

    def validate_key(self, key: ViewKey) -> tuple[FelderaField, ...]:
        """Return resolved key fields or reject nullable/non-orderable keys."""

        resolved = tuple(self._resolve_key_column(name) for name in key.columns)
        canonical = [column.canonical_name for column in resolved]
        if len(set(canonical)) != len(canonical):
            raise ValueError("view key resolves to duplicate output columns")
        nullable = [column.name for column in resolved if column.data_type.nullable]
        if nullable:
            raise ValueError(f"view key columns must be non-null: {', '.join(nullable)}")
        unsupported = [column.name for column in resolved if not column.data_type.total_orderable]
        if unsupported:
            raise ValueError(
                "view key columns must have total-orderable scalar types: " + ", ".join(unsupported)
            )
        return resolved


class FelderaOutputRelation(_FrozenSchemaModel):
    """One output relation parsed from authenticated compiler metadata."""

    name: str
    case_sensitive: bool
    materialized: bool
    output_schema: OutputSchema

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _identifier(value, label="Feldera output relation name")

    @property
    def canonical_name(self) -> str:
        return self.name if self.case_sensitive else self.name.casefold()

    @classmethod
    def from_compiler_json(cls, value: Mapping[str, Any]) -> FelderaOutputRelation:
        if not isinstance(value, Mapping):
            raise TypeError("Feldera compiler output relation must be an object")
        name = value.get("name")
        case_sensitive = value.get("case_sensitive", False)
        materialized = value.get("materialized", False)
        fields = value.get("fields")
        if (
            not isinstance(name, str)
            or not isinstance(case_sensitive, bool)
            or not isinstance(materialized, bool)
            or not isinstance(fields, Sequence)
            or isinstance(fields, (str, bytes, bytearray))
        ):
            raise ValueError("Feldera compiler output relation is malformed")
        return cls(
            name=name,
            case_sensitive=case_sensitive,
            materialized=materialized,
            output_schema=OutputSchema.from_compiler_fields(fields),
        )


def parse_program_info_outputs(
    program_info: Mapping[str, Any],
) -> tuple[FelderaOutputRelation, ...]:
    """Parse and validate all output metadata returned by Feldera compilation."""

    if not isinstance(program_info, Mapping):
        raise TypeError("Feldera program_info must be an object")
    schema = program_info.get("schema")
    if not isinstance(schema, Mapping):
        raise ValueError("Feldera program_info is missing schema")
    outputs = schema.get("outputs")
    if not isinstance(outputs, Sequence) or isinstance(outputs, (str, bytes, bytearray)):
        raise ValueError("Feldera program_info schema is missing outputs")
    parsed = tuple(FelderaOutputRelation.from_compiler_json(output) for output in outputs)
    canonical = [output.canonical_name for output in parsed]
    if len(set(canonical)) != len(canonical):
        raise ValueError("Feldera compiler returned duplicate output relations")
    return parsed


def verify_output_contracts(
    program_info: Mapping[str, Any],
    contracts: Mapping[str, tuple[OutputSchema, ViewKey]],
) -> tuple[FelderaOutputRelation, ...]:
    """Fail unless compiler outputs exactly satisfy declared managed contracts."""

    outputs = parse_program_info_outputs(program_info)
    resolved: list[FelderaOutputRelation] = []
    for declared_name, (declared_schema, declared_key) in contracts.items():
        name = _identifier(declared_name, label="declared output relation name")
        exact = [output for output in outputs if output.name == name]
        candidates = exact or [
            output
            for output in outputs
            if not output.case_sensitive and output.name.casefold() == name.casefold()
        ]
        if len(candidates) != 1:
            raise ValueError(f"declared output relation {name!r} is absent or ambiguous")
        output = candidates[0]
        if not output.materialized:
            raise ValueError(f"declared output relation {name!r} is not materialized")
        if output.output_schema != declared_schema:
            raise ValueError(f"declared output relation {name!r} schema differs from compiler")
        output.output_schema.validate_key(declared_key)
        resolved.append(output)
    return tuple(resolved)


FelderaType.model_rebuild()
FelderaField.model_rebuild()
