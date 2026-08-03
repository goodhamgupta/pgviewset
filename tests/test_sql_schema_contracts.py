from __future__ import annotations

import pytest
from pydantic import BaseModel, ValidationError

from pgviewkit.schema import (
    FelderaField,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
    ViewKey,
)
from pgviewkit.sql import AdHocSql, ProgramSql


class _SqlEnvelope(BaseModel):
    program: ProgramSql
    query: AdHocSql


def test_program_and_ad_hoc_sql_are_distinct_opaque_values() -> None:
    program = ProgramSql("  SELECT * FROM source  ")
    query = AdHocSql("  SELECT * FROM output LIMIT 10  ")

    assert type(program) is ProgramSql
    assert type(query) is AdHocSql
    assert str(program) == "SELECT * FROM source"
    assert str(query) == "SELECT * FROM output LIMIT 10"
    with pytest.raises(TypeError, match="different dialects"):
        ProgramSql(query)
    with pytest.raises(TypeError, match="different dialects"):
        AdHocSql(program)


def test_opaque_sql_pydantic_validation_preserves_runtime_type() -> None:
    value = _SqlEnvelope.model_validate(
        {"program": "CREATE VIEW v AS SELECT 1", "query": "SELECT * FROM v LIMIT 1"}
    )

    assert type(value.program) is ProgramSql
    assert type(value.query) is AdHocSql
    assert value.model_dump(mode="json") == {
        "program": "CREATE VIEW v AS SELECT 1",
        "query": "SELECT * FROM v LIMIT 1",
    }
    with pytest.raises(ValidationError, match="different dialects"):
        _SqlEnvelope(program=AdHocSql("SELECT 1"), query=AdHocSql("SELECT 1"))


@pytest.mark.parametrize("sql_type", [ProgramSql, AdHocSql])
def test_opaque_sql_rejects_empty_nul_and_non_strings(sql_type: type[str]) -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        sql_type("  ")
    with pytest.raises(ValueError, match="NUL"):
        sql_type("SELECT '\x00'")
    with pytest.raises(TypeError, match="requires a string"):
        sql_type(1)  # type: ignore[arg-type]


def test_compiler_schema_parser_is_recursive_and_lossless() -> None:
    parsed = FelderaType.from_compiler_json(
        {
            "type": "MAP",
            "nullable": True,
            "key": {"type": "VARCHAR", "nullable": False, "precision": -1},
            "value": {
                "type": "ARRAY",
                "nullable": True,
                "component": {
                    "type": "DECIMAL",
                    "nullable": False,
                    "precision": 38,
                    "scale": 2,
                },
            },
        }
    )

    assert parsed.kind is FelderaSqlType.MAP
    assert parsed.key == FelderaType.scalar(
        FelderaSqlType.VARCHAR,
        nullable=False,
        precision=-1,
    )
    assert parsed.value == FelderaType.array(
        FelderaType.scalar(
            FelderaSqlType.DECIMAL,
            nullable=False,
            precision=38,
            scale=2,
        ),
        nullable=True,
    )


def test_compiler_struct_fields_support_flattened_wire_shape() -> None:
    parsed = FelderaType.from_compiler_json(
        {
            "nullable": False,
            "fields": [
                {
                    "name": "City",
                    "case_sensitive": True,
                    "type": "VARCHAR",
                    "nullable": False,
                    "precision": 64,
                }
            ],
        }
    )

    assert parsed == FelderaType.struct(
        (
            FelderaField(
                name="City",
                case_sensitive=True,
                data_type=FelderaType.scalar(
                    FelderaSqlType.VARCHAR,
                    nullable=False,
                    precision=64,
                ),
            ),
        ),
        nullable=False,
    )


def test_output_schema_validates_view_key_semantics() -> None:
    schema = OutputSchema(
        columns=(
            FelderaField(
                name="CustomerId",
                case_sensitive=False,
                data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
            ),
            FelderaField(
                name="payload",
                data_type=FelderaType.scalar(FelderaSqlType.VARIANT, nullable=False),
            ),
            FelderaField(
                name="optional",
                data_type=FelderaType.scalar(FelderaSqlType.VARCHAR, nullable=True),
            ),
        )
    )

    assert schema.validate_key(ViewKey(("customerid",)))[0].name == "CustomerId"
    with pytest.raises(ValueError, match="total-orderable"):
        schema.validate_key(ViewKey(("payload",)))
    with pytest.raises(ValueError, match="non-null"):
        schema.validate_key(ViewKey(("optional",)))
    with pytest.raises(ValueError, match="absent or ambiguous"):
        schema.validate_key(ViewKey(("missing",)))


def test_recursive_type_shape_and_duplicate_identifiers_fail_closed() -> None:
    scalar = FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False)
    with pytest.raises(ValidationError, match="cannot contain nested"):
        FelderaType(kind=FelderaSqlType.BIGINT, nullable=False, component=scalar)
    with pytest.raises(ValidationError, match="MAP key types must be non-null"):
        FelderaType.map(
            FelderaType.scalar(FelderaSqlType.VARCHAR, nullable=True),
            scalar,
            nullable=False,
        )
    with pytest.raises(ValidationError, match="identifiers must be unique"):
        OutputSchema(
            columns=(
                FelderaField(name="ID", data_type=scalar),
                FelderaField(name="id", data_type=scalar),
            )
        )
