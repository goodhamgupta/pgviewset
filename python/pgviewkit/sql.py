"""Opaque SQL value types for Feldera's two distinct compiler surfaces."""

from __future__ import annotations

from typing import Any, ClassVar

from pydantic_core import core_schema

__all__ = ["AdHocSql", "ProgramSql"]


class _OpaqueSql(str):
    """A non-empty SQL value that cannot cross Feldera dialect boundaries."""

    __slots__ = ()

    dialect: ClassVar[str]

    def __new__(cls, value: str) -> _OpaqueSql:
        if type(value) is cls:
            return str.__new__(cls, str(value).strip())
        if type(value) is not str:
            if isinstance(value, _OpaqueSql):
                raise TypeError(
                    f"{type(value).__name__} cannot be used as {cls.__name__}; "
                    "Feldera program and ad-hoc SQL are different dialects"
                )
            raise TypeError(
                f"{cls.__name__} requires a string; only plain str or an exact "
                f"{cls.__name__} value is accepted"
            )
        normalized = value.strip()
        if not normalized:
            raise ValueError(f"{cls.__name__} must not be empty")
        if "\x00" in normalized:
            raise ValueError(f"{cls.__name__} must not contain NUL")
        return str.__new__(cls, normalized)

    @classmethod
    def _validate(cls, value: Any) -> _OpaqueSql:
        try:
            return cls(value)
        except TypeError as exc:
            raise ValueError(str(exc)) from None

    @classmethod
    def __get_pydantic_core_schema__(
        cls,
        _source_type: Any,
        _handler: Any,
    ) -> core_schema.CoreSchema:
        return core_schema.json_or_python_schema(
            json_schema=core_schema.no_info_after_validator_function(
                cls._validate,
                core_schema.str_schema(strict=True),
            ),
            python_schema=core_schema.no_info_plain_validator_function(cls._validate),
            serialization=core_schema.to_string_ser_schema(),
        )


class ProgramSql(_OpaqueSql):
    """Opaque SQL compiled as a Feldera incremental program by Calcite."""

    dialect = "feldera-program"


class AdHocSql(_OpaqueSql):
    """Opaque read-only SQL executed by Feldera's DataFusion query engine."""

    dialect = "feldera-ad-hoc"
