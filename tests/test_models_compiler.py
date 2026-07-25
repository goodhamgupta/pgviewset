from __future__ import annotations

import json
from decimal import Decimal

import pytest
from pydantic import ValidationError

from pgviewkit.compiler import (
    PipelineCompiler,
    canonical_json,
    compile_pipeline,
    quote_identifier,
    quote_sql_string,
    sha256_json,
    source_schema_fingerprint,
)
from pgviewkit.errors import CompilationError
from pgviewkit.models import (
    ChangeEvent,
    ChangeOperation,
    ColumnSpec,
    CompiledConnector,
    CompiledProgram,
    CompiledView,
    ConnectorConfig,
    FrozenJSONMap,
    IndexSpec,
    MaterializedView,
    PipelineSpec,
    QueryResult,
    RelationKind,
    SourceTable,
    SubscriptionBatch,
    SubscriptionMessageKind,
    is_finite_json_number,
    thaw_json,
)


def _source(*, connector: ConnectorConfig | None = None) -> SourceTable:
    return SourceTable(
        name="Customer",
        columns=(
            ColumnSpec(
                name="CustomerId",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
            ColumnSpec(name="DisplayName", sql_type="VARCHAR(80)", nullable=True),
        ),
        connectors=() if connector is None else (connector,),
        postgres_source_schema="public",
        postgres_source_table="customer",
    )


def _spec(
    *, description: str = "", runtime_config: dict[str, object] | None = None
) -> PipelineSpec:
    return PipelineSpec(
        name="customer_rollup",
        sources=(_source(),),
        views=(
            MaterializedView(
                name="CustomerRollup",
                query='SELECT "CustomerId", COUNT(*) AS "row_count" FROM "Customer" '
                'GROUP BY "CustomerId"',
                primary_key=("CustomerId",),
            ),
        ),
        description=description,
        runtime_config=runtime_config or {},
    )


def test_frozen_json_detaches_and_recursively_freezes_caller_data() -> None:
    original = {"nested": {"items": [1, 2]}, "enabled": True}
    config = ConnectorConfig(transport="postgres_cdc_input", config=original)

    original["nested"]["items"].append(3)  # type: ignore[index,union-attr]

    assert thaw_json(config.config) == {
        "enabled": True,
        "nested": {"items": [1, 2]},
    }
    assert isinstance(config.config, FrozenJSONMap)
    assert isinstance(config.config["nested"], FrozenJSONMap)
    assert config.model_dump(mode="json")["config"]["nested"]["items"] == [1, 2]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"transport": "x", "options": {"transport": "other"}}, "reserved fields"),
        ({"transport": "x", "format_config": {"x": 1}}, "requires format"),
        ({"transport": "x", "config": {"nan": float("nan")}}, "finite JSON"),
        ({"transport": "x", "config": {1: "not a string key"}}, "finite JSON"),
    ],
)
def test_connector_rejects_ambiguous_or_non_json_configuration(
    kwargs: dict[str, object],
    message: str,
) -> None:
    with pytest.raises(ValidationError, match=message):
        ConnectorConfig(**kwargs)  # type: ignore[arg-type]


def test_connector_feldera_payload_has_exact_transport_format_and_options() -> None:
    connector = ConnectorConfig(
        name="orders_cdc",
        transport="postgres_cdc_input",
        config={"publication": "orders_publication", "source_table": "public.orders"},
        format="json",
        format_config={"array": True},
        options={"max_queued_records": 500},
    )

    assert connector.to_feldera_dict() == {
        "max_queued_records": 500,
        "name": "orders_cdc",
        "transport": {
            "name": "postgres_cdc_input",
            "config": {
                "publication": "orders_publication",
                "source_table": "public.orders",
            },
        },
        "format": {"name": "json", "config": {"array": True}},
    }


def test_structured_models_enforce_keys_relations_and_sql_fragments() -> None:
    with pytest.raises(ValidationError, match="primary-key column cannot be nullable"):
        ColumnSpec(name="id", sql_type="BIGINT", primary_key=True)
    with pytest.raises(ValidationError, match="single SQL fragment"):
        ColumnSpec(name="id", sql_type="BIGINT; DROP TABLE x")
    with pytest.raises(ValidationError, match="do not exist"):
        SourceTable(
            name="orders",
            columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
            primary_key=("missing",),
        )
    with pytest.raises(ValidationError, match="conflicts"):
        SourceTable(
            name="orders",
            columns=(
                ColumnSpec(
                    name="id",
                    sql_type="BIGINT",
                    nullable=False,
                    primary_key=True,
                ),
                ColumnSpec(name="tenant", sql_type="BIGINT", nullable=False),
            ),
            primary_key=("tenant",),
        )
    with pytest.raises(ValidationError, match="exactly one"):
        MaterializedView(name="v")
    with pytest.raises(ValidationError, match="unique ignoring case"):
        PipelineSpec(
            name="duplicate_relations",
            sources=(_source(),),
            views=(MaterializedView(name="customer", query="SELECT 1"),),
        )


def test_query_and_subscription_models_reject_inconsistent_shapes() -> None:
    result = QueryResult(
        pipeline_name="p",
        sql="SELECT 1",
        rows=({"value": 1}, {"value": 2}),
    )
    assert result.row_count == 2
    with pytest.raises(ValidationError, match="row_count must equal"):
        QueryResult(
            pipeline_name="p",
            sql="SELECT 1",
            rows=({"value": 1},),
            row_count=2,
        )
    with pytest.raises(ValidationError, match="must contain events"):
        SubscriptionBatch(
            pipeline_name="p",
            relation_name="v",
            sequence=0,
        )
    with pytest.raises(ValidationError, match="cannot contain row events"):
        SubscriptionBatch(
            pipeline_name="p",
            relation_name="v",
            sequence=0,
            kind=SubscriptionMessageKind.END,
            events=(ChangeEvent(operation=ChangeOperation.INSERT, row={"id": 1}),),
        )
    with pytest.raises(ValidationError, match="at least one dropped"):
        SubscriptionBatch(
            pipeline_name="p",
            relation_name="v",
            sequence=0,
            kind=SubscriptionMessageKind.OVERFLOW,
        )


def test_query_and_change_rows_have_stable_binary_json_encoding() -> None:
    mutable_binary = bytearray(b"\x00\xff")
    mutable_nested = bytearray(b"\x01\xfe")
    result = QueryResult(
        pipeline_name="p",
        sql="SELECT payload",
        rows=(
            {
                "payload": mutable_binary,
                "nested": [memoryview(mutable_nested)],
                "amount": Decimal("12.340"),
            },
        ),
    )
    event = ChangeEvent(
        operation=ChangeOperation.INSERT,
        row={"payload": b"\x80\x00"},
    )
    batch = SubscriptionBatch(
        pipeline_name="p",
        relation_name="v",
        sequence=0,
        events=(event,),
    )

    mutable_binary[:] = b"changed"
    mutable_nested[:] = b"changed"

    assert result.rows[0]["payload"] == b"\x00\xff"
    assert result.rows[0]["nested"] == (b"\x01\xfe",)
    assert result.model_dump(mode="python")["rows"][0]["payload"] == b"\x00\xff"
    assert result.model_dump(mode="json")["rows"] == [
        {
            "payload": {"$pgviewkit.binary.v1": "AP8="},
            "nested": [{"$pgviewkit.binary.v1": "Af4="}],
            "amount": "12.340",
        }
    ]
    assert json.loads(result.model_dump_json())["rows"] == result.model_dump(mode="json")["rows"]
    assert json.loads(batch.model_dump_json())["events"][0]["row"]["payload"] == {
        "$pgviewkit.binary.v1": "gAA="
    }


@pytest.mark.parametrize(
    "row",
    [
        {"$pgviewkit.binary.v1": "AP8="},
        {"payload": {"$pgviewkit.binary.v1": "AP8="}},
        {
            "payload": [
                {
                    "$pgviewkit.binary.v1": "legitimate JSONB text",
                    "another_property": True,
                }
            ]
        },
    ],
)
def test_row_models_reserve_binary_wire_property_to_prevent_jsonb_ambiguity(
    row: dict[str, object],
) -> None:
    with pytest.raises(ValidationError, match="reserved wire property"):
        QueryResult(
            pipeline_name="p",
            sql="SELECT payload",
            rows=(row,),
        )
    with pytest.raises(ValidationError, match="reserved wire property"):
        ChangeEvent(
            operation=ChangeOperation.INSERT,
            row=row,
        )


@pytest.mark.parametrize(
    "value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
    ],
)
def test_query_and_change_rows_reject_non_finite_numbers(value: object) -> None:
    with pytest.raises(ValidationError, match="finite numeric values"):
        QueryResult(
            pipeline_name="p",
            sql="SELECT value",
            rows=({"nested": [value]},),
        )
    with pytest.raises(ValidationError, match="finite numeric values"):
        ChangeEvent(
            operation=ChangeOperation.INSERT,
            row={"nested": {"value": value}},
        )


def test_database_rows_fail_closed_for_unsupported_keys_values_and_cycles() -> None:
    with pytest.raises(ValidationError, match="object keys must be strings"):
        QueryResult(
            pipeline_name="p",
            sql="SELECT value",
            rows=({1: "value"},),  # type: ignore[dict-item]
        )
    with pytest.raises(ValidationError, match="unsupported database value type"):
        ChangeEvent(
            operation=ChangeOperation.INSERT,
            row={"value": object()},
        )

    cyclic: list[object] = []
    cyclic.append(cyclic)
    with pytest.raises(ValidationError, match="reference cycles"):
        QueryResult(
            pipeline_name="p",
            sql="SELECT value",
            rows=({"value": cyclic},),
        )


def test_database_row_models_are_recursively_immutable() -> None:
    result = QueryResult(
        pipeline_name="p",
        sql="SELECT value",
        rows=({"nested": [{"value": 1}]},),
    )
    event = ChangeEvent(
        operation=ChangeOperation.INSERT,
        row={"nested": [{"value": 1}]},
    )

    with pytest.raises(TypeError, match="immutable"):
        result.rows[0]["new"] = 2
    with pytest.raises(TypeError, match="immutable"):
        result.rows[0]["nested"][0]["value"] = 2
    with pytest.raises(TypeError, match="immutable"):
        event.row["new"] = 2
    assert isinstance(result.rows[0]["nested"], tuple)


def test_connector_and_runtime_json_fail_closed_on_reference_cycles() -> None:
    cyclic: dict[str, object] = {}
    cyclic["self"] = cyclic

    with pytest.raises(ValidationError, match="reference cycles"):
        ConnectorConfig(transport="postgres_cdc_input", config=cyclic)
    with pytest.raises(ValidationError, match="reference cycles"):
        PipelineSpec(
            name="cyclic_runtime",
            prelude_sql=("CREATE TABLE t (id BIGINT)",),
            runtime_config=cyclic,
        )
    with pytest.raises(ValueError, match="reference cycles"):
        FrozenJSONMap(cyclic)


def test_compiler_generates_explicit_nullability_connector_json_and_key_index() -> None:
    connector = ConnectorConfig(
        name="customer_cdc",
        transport="postgres_cdc_input",
        config={
            "uri": "postgresql://cdc:secret@postgres/chinook",
            "publication": "chinook_publication",
            "source_table": "public.customer",
        },
    )
    spec = PipelineSpec(
        name="chinook",
        sources=(_source(connector=connector),),
        views=(
            MaterializedView(
                name="CustomerNames",
                query='SELECT "CustomerId", "DisplayName" FROM "Customer"',
                primary_key=("CustomerId",),
                indexes=(IndexSpec(name="customer_name_idx", columns=("DisplayName",)),),
            ),
        ),
    )

    compiled = PipelineCompiler().compile(spec)

    assert '"CustomerId" BIGINT NOT NULL' in compiled.sql
    assert '"DisplayName" VARCHAR(80) NULL' in compiled.sql
    assert 'PRIMARY KEY ("CustomerId")' in compiled.sql
    assert 'CREATE MATERIALIZED VIEW "CustomerNames"' in compiled.sql
    assert "CustomerNames__pgviewkit_key_" in compiled.sql
    assert 'CREATE INDEX "customer_name_idx"' in compiled.sql
    assert len(compiled.connectors) == 1
    assert compiled.connectors[0].relation_kind is RelationKind.SOURCE
    assert compiled.views == (CompiledView(name="CustomerNames", primary_key=("CustomerId",)),)
    encoded = compiled.connectors[0].canonical_json
    assert encoded == json.dumps(
        thaw_json(compiled.connectors[0].config),
        sort_keys=True,
        separators=(",", ":"),
    )


def test_compilation_is_deterministic_and_hashes_behavior_separately() -> None:
    first = compile_pipeline(_spec(description="first", runtime_config={"workers": 2}))
    again = compile_pipeline(_spec(description="first", runtime_config={"workers": 2}))
    documentation_only = compile_pipeline(
        _spec(description="updated documentation", runtime_config={"workers": 2})
    )
    runtime_change = compile_pipeline(_spec(description="first", runtime_config={"workers": 3}))

    assert first == again
    assert first.sql == documentation_only.sql
    assert first.spec_hash != documentation_only.spec_hash
    assert first.program_hash == documentation_only.program_hash
    assert first.program_hash != runtime_change.program_hash
    assert len(first.spec_hash) == len(first.program_hash) == 64
    assert first.views == (CompiledView(name="CustomerRollup", primary_key=("CustomerId",)),)


def test_source_schema_fingerprint_is_stable_secret_free_and_schema_sensitive() -> None:
    first_connector = ConnectorConfig(
        transport="postgres_cdc_input",
        config={
            "uri": "postgresql://first:secret@db/app",
            "publication": "customer_publication",
            "source_table": "public.customer",
        },
    )
    second_connector = ConnectorConfig(
        transport="postgres_cdc_input",
        config={
            "uri": "postgresql://second:other-secret@db/app",
            "publication": "customer_publication",
            "source_table": "public.customer",
        },
    )
    first = _source(connector=first_connector)
    second = _source(connector=second_connector)
    changed = first.model_copy(
        update={
            "columns": (
                *first.columns,
                ColumnSpec(name="created_at", sql_type="TIMESTAMP", nullable=True),
            )
        }
    )
    changed_database = _source(
        connector=ConnectorConfig(
            transport="postgres_cdc_input",
            config={
                "uri": "postgresql://first:secret@db/other_app",
                "publication": "customer_publication",
                "source_table": "public.customer",
            },
        )
    )
    changed_relation = _source(
        connector=ConnectorConfig(
            transport="postgres_cdc_input",
            config={
                "uri": "postgresql://first:secret@db/app",
                "publication": "customer_publication",
                "source_table": "billing.customer",
            },
        )
    ).model_copy(
        update={
            "postgres_source_schema": "billing",
            "postgres_source_table": "customer",
        }
    )
    changed_source_name = first.model_copy(update={"name": "CustomerReplica"})

    assert source_schema_fingerprint((first,)) == source_schema_fingerprint((second,))
    assert source_schema_fingerprint((first,)) != source_schema_fingerprint((changed,))
    assert source_schema_fingerprint((first,)) != source_schema_fingerprint((changed_database,))
    assert source_schema_fingerprint((first,)) != source_schema_fingerprint((changed_relation,))
    assert source_schema_fingerprint((first,)) != source_schema_fingerprint((changed_source_name,))
    assert compile_pipeline(PipelineSpec(name="first", sources=(first,))).source_schema_fingerprint


def test_source_schema_fingerprint_rejects_incomplete_native_cdc_identity() -> None:
    incomplete = _source(
        connector=ConnectorConfig(
            transport="postgres_cdc_input",
            config={"uri": "postgresql://reader:secret@db/app"},
        )
    )

    with pytest.raises(CompilationError, match="identity is incomplete"):
        source_schema_fingerprint((incomplete,))


def test_native_cdc_rejects_connector_relation_mismatching_registered_relation() -> None:
    connector = ConnectorConfig(
        transport="postgres_cdc_input",
        config={
            "uri": "postgresql://reader:secret@db/app",
            "publication": "customer_publication",
            "source_table": "public.customer",
        },
    )
    reflected_archive = _source(connector=connector).model_copy(
        update={
            "postgres_source_schema": "archive",
            "postgres_source_table": "customer",
        }
    )

    with pytest.raises(CompilationError, match="registered PostgreSQL relation"):
        source_schema_fingerprint((reflected_archive,))


def test_compiler_rejects_wrong_complete_ddl_and_duplicate_global_indexes() -> None:
    wrong_source = PipelineSpec(
        name="wrong_source",
        sources=(SourceTable(name="source", ddl="CREATE VIEW source AS SELECT 1"),),
    )
    with pytest.raises(CompilationError, match="CREATE TABLE"):
        compile_pipeline(wrong_source)

    wrong_view = PipelineSpec(
        name="wrong_view",
        views=(MaterializedView(name="view", ddl="CREATE VIEW view AS SELECT 1"),),
    )
    with pytest.raises(CompilationError, match="CREATE MATERIALIZED VIEW"):
        compile_pipeline(wrong_view)

    duplicate_indexes = PipelineSpec(
        name="duplicate_indexes",
        views=(
            MaterializedView(
                name="v1",
                query="SELECT 1 AS id",
                indexes=(IndexSpec(name="same", columns=("id",)),),
            ),
            MaterializedView(
                name="v2",
                query="SELECT 2 AS id",
                indexes=(IndexSpec(name="SAME", columns=("id",)),),
            ),
        ),
    )
    with pytest.raises(CompilationError, match="duplicate index"):
        compile_pipeline(duplicate_indexes)


@pytest.mark.parametrize(
    "spec",
    [
        PipelineSpec(
            name="multi_source",
            sources=(
                SourceTable(
                    name="source",
                    ddl="CREATE TABLE source (id BIGINT); DROP TABLE source",
                ),
            ),
        ),
        PipelineSpec(
            name="multi_view",
            views=(
                MaterializedView(
                    name="view",
                    ddl=(
                        "CREATE MATERIALIZED VIEW view AS SELECT 1; "
                        "CREATE TABLE surprise (id BIGINT)"
                    ),
                ),
            ),
        ),
        PipelineSpec(
            name="multi_prelude",
            prelude_sql=("CREATE TABLE first (id BIGINT); CREATE TABLE second (id BIGINT)",),
        ),
    ],
)
def test_compiler_rejects_multiple_statements_in_every_raw_sql_escape_hatch(
    spec: PipelineSpec,
) -> None:
    with pytest.raises(CompilationError, match="exactly one statement"):
        compile_pipeline(spec)


def test_statement_scanner_ignores_semicolons_inside_sql_lexical_regions() -> None:
    compiled = compile_pipeline(
        PipelineSpec(
            name="lexical_semicolons",
            prelude_sql=(
                "CREATE FUNCTION marker() RETURNS VARCHAR AS $$ SELECT ';' $$ LANGUAGE SQL",
            ),
            views=(
                MaterializedView(
                    name="markers",
                    query="SELECT ';' AS marker /* ; is data, not a separator */",
                ),
            ),
        )
    )

    assert "$$ SELECT ';' $$" in compiled.sql
    assert "SELECT ';' AS marker /* ; is data, not a separator */;" in compiled.sql


def test_statement_scanner_rejects_unterminated_quoted_regions() -> None:
    with pytest.raises(CompilationError, match="unterminated"):
        compile_pipeline(
            PipelineSpec(
                name="unterminated",
                prelude_sql=("CREATE TABLE broken (value VARCHAR DEFAULT 'oops)",),
            )
        )


def test_compiled_connector_checks_its_canonical_encoding() -> None:
    with pytest.raises(ValidationError, match="canonical_json does not match"):
        CompiledConnector(
            relation_name="source",
            relation_kind=RelationKind.SOURCE,
            config={"b": 2, "a": 1},
            canonical_json='{"b":2,"a":1}',
        )


def test_compiled_metadata_copy_revalidates_hashes_flags_and_connector_json() -> None:
    connector = CompiledConnector(
        relation_name="source",
        relation_kind=RelationKind.SOURCE,
        config={"a": 1},
        canonical_json='{"a":1}',
    )
    with pytest.raises(ValidationError, match="canonical_json does not match"):
        connector.model_copy(update={"canonical_json": '{"a":2}'})

    program = compile_pipeline(_spec())
    with pytest.raises(ValidationError, match="program_hash does not match"):
        program.model_copy(update={"program_hash": "f" * 64})
    with pytest.raises(ValidationError, match="source_schema_inspectable"):
        program.model_copy(update={"source_schema_inspectable": False})
    with pytest.raises(ValidationError, match="program_hash does not match"):
        program.model_copy(update={"sql": program.sql + "\nSELECT 1;\n"})

    dumped = program.model_dump(mode="python", round_trip=True)
    dumped["spec_hash"] = "f" * 64
    with pytest.raises(ValidationError, match="spec_hash does not match"):
        CompiledProgram.model_validate(dumped)


def test_sql_and_json_quoting_are_deterministic_and_reject_nul() -> None:
    assert quote_identifier('Mixed"Name') == '"Mixed""Name"'
    assert quote_sql_string("it's") == "'it''s'"
    assert canonical_json({"z": 1, "a": [True]}) == '{"a":[true],"z":1}'
    assert sha256_json({"a": 1}) == sha256_json({"a": 1})
    with pytest.raises(CompilationError, match="NUL"):
        quote_identifier("bad\x00name")
    with pytest.raises(CompilationError, match="NUL"):
        quote_sql_string("bad\x00value")


def test_frozen_json_map_validates_direct_construction_hash_and_detached_thaw() -> None:
    value = FrozenJSONMap({"nested": {"items": [1, 2]}})
    detached = value.to_dict()
    detached["nested"]["items"].append(3)

    assert value.to_dict() == {"nested": {"items": [1, 2]}}
    assert hash(value) == hash(FrozenJSONMap({"nested": {"items": [1, 2]}}))
    assert "nested" in repr(value)
    with pytest.raises(ValueError, match="keys must be strings"):
        FrozenJSONMap({1: "value"})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="finite JSON"):
        FrozenJSONMap({"bad": object()})


@pytest.mark.parametrize(
    "value",
    [float("inf"), float("-inf"), float("nan"), object()],
)
def test_non_finite_or_non_json_runtime_values_fail_closed(value: object) -> None:
    with pytest.raises(ValidationError, match="finite JSON"):
        PipelineSpec(
            name="invalid_runtime",
            prelude_sql=("CREATE TYPE x AS INTEGER",),
            runtime_config={"value": value},
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": "", "sql_type": "BIGINT"},
        {"name": "control\nname", "sql_type": "BIGINT"},
        {"name": "x" * 256, "sql_type": "BIGINT"},
        {"name": "id", "sql_type": ""},
        {"name": "id", "sql_type": "BIGINT", "default_sql": "-- comment"},
    ],
)
def test_column_identifiers_and_fragments_are_strict(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ColumnSpec(**kwargs)  # type: ignore[arg-type]


def test_source_and_view_escape_hatches_are_mutually_exclusive() -> None:
    with pytest.raises(ValidationError, match="ddl cannot be combined"):
        SourceTable(
            name="source",
            ddl="CREATE TABLE source (id BIGINT)",
            columns=(ColumnSpec(name="id", sql_type="BIGINT"),),
        )
    with pytest.raises(ValidationError, match="unique ignoring case"):
        SourceTable(
            name="source",
            columns=(
                ColumnSpec(name="ID", sql_type="BIGINT"),
                ColumnSpec(name="id", sql_type="BIGINT"),
            ),
        )
    with pytest.raises(ValidationError, match="cannot be nullable"):
        SourceTable(
            name="source",
            columns=(ColumnSpec(name="id", sql_type="BIGINT"),),
            primary_key=("id",),
        )
    with pytest.raises(ValidationError, match="cannot be combined"):
        MaterializedView(
            name="view",
            ddl="CREATE MATERIALIZED VIEW view AS SELECT 1",
            indexes=(IndexSpec(name="idx", columns=("id",)),),
        )
    with pytest.raises(ValidationError, match="unique ignoring case"):
        MaterializedView(
            name="view",
            query="SELECT 1 AS id",
            indexes=(
                IndexSpec(name="idx", columns=("id",)),
                IndexSpec(name="IDX", columns=("id",)),
            ),
        )


def test_primary_key_flags_are_canonicalized_to_declared_column_case() -> None:
    source = SourceTable(
        name="source",
        columns=(
            ColumnSpec(
                name="OrderId",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
    )
    assert source.primary_key == ("OrderId",)


@pytest.mark.parametrize("name", ["1pipeline", "bad name", "a" * 129])
def test_pipeline_names_are_bounded_and_machine_safe(name: str) -> None:
    with pytest.raises(ValidationError, match="pipeline name"):
        PipelineSpec(name=name, prelude_sql=("SELECT 1",))


def test_pipeline_requires_content_and_nonempty_additional_statements() -> None:
    with pytest.raises(ValidationError, match="at least one"):
        PipelineSpec(name="empty")
    with pytest.raises(ValidationError, match="must not be empty"):
        PipelineSpec(name="empty_statement", prelude_sql=(" ; ",))
    with pytest.raises(ValidationError, match="must be a mapping"):
        PipelineSpec(
            name="runtime",
            prelude_sql=("SELECT 1",),
            runtime_config=["not", "a", "mapping"],  # type: ignore[arg-type]
        )
    with pytest.raises(ValidationError, match="replace"):
        PipelineSpec(
            name="no_dead_replace_option",
            prelude_sql=("SELECT 1",),
            replace=False,  # type: ignore[call-arg]
        )


def test_compiled_program_and_result_payloads_validate_external_data() -> None:
    digest = "0" * 64
    with pytest.raises(ValidationError, match="compiled SQL"):
        CompiledProgram(
            name="p",
            sql="",
            spec_hash=digest,
            program_hash=digest,
            source_schema_fingerprint=digest,
            source_schema_inspectable=True,
        )
    with pytest.raises(ValidationError, match="SHA-256"):
        CompiledProgram(
            name="p",
            sql="SELECT 1",
            spec_hash="bad",
            program_hash=digest,
            source_schema_fingerprint=digest,
            source_schema_inspectable=True,
        )
    with pytest.raises(ValidationError, match="must be a mapping"):
        CompiledProgram(
            name="p",
            sql="SELECT 1",
            spec_hash=digest,
            program_hash=digest,
            source_schema_fingerprint=digest,
            source_schema_inspectable=True,
            runtime_config=[],  # type: ignore[arg-type]
        )
    with pytest.raises(ValidationError, match="primary-key columns must be unique"):
        CompiledView(name="v", primary_key=("ID", "id"))
    with pytest.raises(ValidationError, match="view names must be unique"):
        CompiledProgram(
            name="p",
            sql="SELECT 1",
            spec_hash=digest,
            program_hash=digest,
            source_schema_fingerprint=digest,
            source_schema_inspectable=True,
            views=(CompiledView(name="V"), CompiledView(name="v")),
        )
    with pytest.raises(ValidationError, match="mapping"):
        QueryResult(pipeline_name="p", sql="SELECT 1", rows=(1,))  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="at least 1 character"):
        QueryResult(pipeline_name="p", sql="SELECT 1", next_cursor="")


def test_change_rows_detach_and_control_subscription_messages_are_explicit() -> None:
    row = {"nested": {"value": 1}}
    event = ChangeEvent(operation=ChangeOperation.UPDATE, row=row)
    row["other"] = 2
    heartbeat = SubscriptionBatch(
        pipeline_name="p",
        relation_name="v",
        sequence=2,
        kind=SubscriptionMessageKind.HEARTBEAT,
    )
    overflow = SubscriptionBatch(
        pipeline_name="p",
        relation_name="v",
        sequence=3,
        kind=SubscriptionMessageKind.OVERFLOW,
        lossless=False,
        dropped_batches=2,
    )

    assert event.row == {"nested": {"value": 1}}
    assert heartbeat.events == ()
    assert overflow.dropped_batches == 2
    assert is_finite_json_number(1.25) is True
    assert is_finite_json_number(1) is True
    assert is_finite_json_number(float("inf")) is False
    assert is_finite_json_number("1.25") is False
    assert is_finite_json_number(True) is False


def test_compiler_orders_prelude_raw_ddl_and_epilogue_and_normalizes_semicolons() -> None:
    spec = PipelineSpec(
        name="raw",
        prelude_sql=("CREATE TYPE status AS VARCHAR;;",),
        sources=(SourceTable(name="raw_source", ddl="CREATE TABLE raw_source (id BIGINT);"),),
        views=(
            MaterializedView(
                name="raw_view",
                ddl="CREATE MATERIALIZED VIEW raw_view AS SELECT id FROM raw_source;",
            ),
        ),
        epilogue_sql=("CREATE INDEX final_idx ON raw_view (id);",),
    )

    statements = compile_pipeline(spec).sql.split("\n\n")

    assert statements[0] == "CREATE TYPE status AS VARCHAR;"
    assert statements[1] == "CREATE TABLE raw_source (id BIGINT);"
    assert statements[2] == "CREATE MATERIALIZED VIEW raw_view AS SELECT id FROM raw_source;"
    assert statements[3] == "CREATE INDEX final_idx ON raw_view (id);\n"


def test_canonical_json_rejects_values_outside_json() -> None:
    with pytest.raises(CompilationError, match="non-JSON"):
        canonical_json({"bad": object()})
