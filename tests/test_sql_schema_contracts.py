from __future__ import annotations

from collections.abc import Callable

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ValidationError

from pgviewkit.compiler import compile_pipeline
from pgviewkit.errors import CompilationError
from pgviewkit.models import CompiledProgram, MaterializedView, PipelineSpec, SourceTable
from pgviewkit.schema import (
    FelderaField,
    FelderaOutputRelation,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
    ViewKey,
    parse_program_info_outputs,
    verify_output_contracts,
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


def test_every_program_escape_hatch_preserves_the_program_sql_boundary() -> None:
    source = SourceTable(name="source", ddl="  CREATE TABLE source (id BIGINT);  ")
    query_view = MaterializedView(name="query_output", query="  SELECT 1;  ")
    view = MaterializedView(name="output", ddl="  CREATE VIEW output AS SELECT 1;  ")
    pipeline = PipelineSpec(
        name="opaque_program",
        prelude_sql=("  CREATE TYPE status AS VARCHAR;  ",),
        sources=(source,),
        views=(view,),
        epilogue_sql=("  CREATE VIEW final AS SELECT 1;;  ",),
    )

    assert type(source.ddl) is ProgramSql
    assert type(query_view.query) is ProgramSql
    assert type(view.ddl) is ProgramSql
    assert type(pipeline.prelude_sql[0]) is ProgramSql
    assert type(pipeline.epilogue_sql[0]) is ProgramSql
    assert pipeline.prelude_sql == ("CREATE TYPE status AS VARCHAR",)
    assert pipeline.epilogue_sql == ("CREATE VIEW final AS SELECT 1",)


@pytest.mark.parametrize(
    "factory",
    [
        lambda value: SourceTable(name="source", ddl=value),
        lambda value: MaterializedView(name="output", query=value),
        lambda value: MaterializedView(name="output", ddl=value),
        lambda value: PipelineSpec(name="program", prelude_sql=(value,)),
        lambda value: PipelineSpec(name="program", epilogue_sql=(value,)),
    ],
)
def test_program_escape_hatches_reject_other_sql_dialects_and_expression_trees(
    factory: Callable[[object], object],
) -> None:
    with pytest.raises(ValidationError, match="different dialects"):
        factory(AdHocSql("SELECT 1"))
    with pytest.raises(ValidationError, match="requires a string"):
        factory(sa.select(sa.literal(1)))


@pytest.mark.parametrize(
    "value",
    [
        AdHocSql("SELECT * FROM output"),
        sa.select(sa.literal(1)),
    ],
)
def test_program_models_revalidate_sql_dialects_on_copy(value: object) -> None:
    source = SourceTable(name="source", ddl="CREATE TABLE source (id BIGINT)")
    view = MaterializedView(name="output", query="SELECT 1")
    pipeline = PipelineSpec(name="program", prelude_sql=("CREATE TYPE status AS VARCHAR",))

    with pytest.raises(ValidationError):
        source.model_copy(update={"ddl": value})
    with pytest.raises(ValidationError):
        view.model_copy(update={"query": value})
    with pytest.raises(ValidationError):
        pipeline.model_copy(update={"prelude_sql": (value,)})


@pytest.mark.parametrize(
    "value",
    [
        AdHocSql("SELECT * FROM output"),
        sa.select(sa.literal(1)),
    ],
)
def test_compiler_revalidates_deliberately_unchecked_pydantic_models(value: object) -> None:
    unchecked_view = MaterializedView.model_construct(name="output", query=value)
    unchecked_pipeline = PipelineSpec.model_construct(
        name="program",
        views=(unchecked_view,),
    )

    with pytest.raises(CompilationError, match="compiler-boundary validation"):
        compile_pipeline(unchecked_pipeline)


@pytest.mark.parametrize("sql_type", [ProgramSql, AdHocSql])
def test_opaque_sql_rejects_empty_nul_and_non_strings(sql_type: type[str]) -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        sql_type("  ")
    with pytest.raises(ValueError, match="NUL"):
        sql_type("SELECT '\x00'")
    with pytest.raises(TypeError, match="requires a string"):
        sql_type(1)  # type: ignore[arg-type]


@pytest.mark.parametrize("sql_type", [ProgramSql, AdHocSql])
def test_opaque_sql_rejects_unclassified_string_subclasses(sql_type: type[str]) -> None:
    class UnknownSql(str):
        pass

    with pytest.raises(TypeError, match="only plain str or an exact"):
        sql_type(UnknownSql("SELECT 1"))


@pytest.mark.parametrize(
    "value",
    [
        AdHocSql("SELECT * FROM output"),
        sa.select(sa.literal(1)),
    ],
)
def test_compiled_program_factory_rejects_non_program_sql(value: object) -> None:
    with pytest.raises(TypeError):
        CompiledProgram.from_compiler(
            name="program",
            sql=value,
            source_schema_fingerprint="0" * 64,
            source_schema_inspectable=True,
        )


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


@pytest.mark.parametrize(
    "kind",
    [
        FelderaSqlType.REAL,
        FelderaSqlType.DOUBLE,
        FelderaSqlType.INTERVAL_DAY,
        FelderaSqlType.INTERVAL_YEAR_MONTH,
        FelderaSqlType.ARRAY,
        FelderaSqlType.MAP,
        FelderaSqlType.STRUCT,
        FelderaSqlType.NULL,
        FelderaSqlType.VARIANT,
    ],
)
def test_output_key_rejects_types_without_a_total_cursor_encoding(
    kind: FelderaSqlType,
) -> None:
    if kind is FelderaSqlType.ARRAY:
        data_type = FelderaType.array(
            FelderaType.scalar(FelderaSqlType.INTEGER, nullable=True),
            nullable=False,
        )
    elif kind is FelderaSqlType.MAP:
        data_type = FelderaType.map(
            FelderaType.scalar(FelderaSqlType.VARCHAR, nullable=False),
            FelderaType.scalar(FelderaSqlType.INTEGER, nullable=True),
            nullable=False,
        )
    elif kind is FelderaSqlType.STRUCT:
        data_type = FelderaType.struct((), nullable=False)
    else:
        data_type = FelderaType.scalar(kind, nullable=False)
    schema = OutputSchema(columns=(FelderaField(name="key", data_type=data_type),))

    with pytest.raises(ValueError, match="total-orderable scalar types"):
        schema.validate_key(ViewKey(("key",)))


def test_program_info_output_contract_requires_exact_compiler_metadata() -> None:
    program_info = {
        "schema": {
            "outputs": [
                {
                    "name": "CustomerTotals",
                    "case_sensitive": True,
                    "materialized": True,
                    "fields": [
                        {
                            "name": "CustomerId",
                            "case_sensitive": True,
                            "columntype": {"type": "BIGINT", "nullable": False},
                        },
                        {
                            "name": "Total",
                            "case_sensitive": True,
                            "columntype": {
                                "type": "DECIMAL",
                                "nullable": False,
                                "precision": 38,
                                "scale": 2,
                            },
                        },
                    ],
                }
            ]
        }
    }
    expected = OutputSchema.from_compiler_fields(
        program_info["schema"]["outputs"][0]["fields"]  # type: ignore[index]
    )

    parsed = parse_program_info_outputs(program_info)
    assert parsed == (
        FelderaOutputRelation(
            name="CustomerTotals",
            case_sensitive=True,
            materialized=True,
            output_schema=expected,
        ),
    )
    assert (
        verify_output_contracts(
            program_info,
            {"CustomerTotals": (expected, ViewKey(("CustomerId",)))},
        )
        == parsed
    )

    wrong = expected.model_copy(
        update={
            "columns": (
                FelderaField(
                    name="CustomerId",
                    case_sensitive=True,
                    data_type=FelderaType.scalar(FelderaSqlType.INTEGER, nullable=False),
                ),
                expected.columns[1],
            )
        }
    )
    with pytest.raises(ValueError, match="schema differs"):
        verify_output_contracts(
            program_info,
            {"CustomerTotals": (wrong, ViewKey(("CustomerId",)))},
        )


def test_program_info_output_contract_rejects_missing_duplicate_and_nonmaterialized() -> None:
    field = {
        "name": "id",
        "case_sensitive": False,
        "columntype": {"type": "BIGINT", "nullable": False},
    }
    schema = OutputSchema.from_compiler_fields((field,))
    with pytest.raises(ValueError, match="not materialized"):
        verify_output_contracts(
            {
                "schema": {
                    "outputs": [
                        {
                            "name": "v",
                            "case_sensitive": False,
                            "materialized": False,
                            "fields": [field],
                        }
                    ]
                }
            },
            {"v": (schema, ViewKey(("id",)))},
        )
    with pytest.raises(ValueError, match="duplicate output"):
        parse_program_info_outputs(
            {
                "schema": {
                    "outputs": [
                        {
                            "name": name,
                            "case_sensitive": False,
                            "materialized": True,
                            "fields": [field],
                        }
                        for name in ("V", "v")
                    ]
                }
            }
        )
    with pytest.raises(ValueError, match="absent or ambiguous"):
        verify_output_contracts(
            {"schema": {"outputs": []}},
            {"v": (schema, ViewKey(("id",)))},
        )
