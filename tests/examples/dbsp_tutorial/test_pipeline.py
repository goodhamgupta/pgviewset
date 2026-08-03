from __future__ import annotations

import sqlalchemy as sa
from examples.dbsp_tutorial.pipeline import (
    DEFAULT_PIPELINE_NAME,
    TUTORIAL_VIEWS,
    build_pipeline,
    build_source_bindings,
)
from examples.dbsp_tutorial.schema import populations, vaccinations
from examples.dbsp_tutorial.source import read_fixture_async
from examples.dbsp_tutorial.t02_execution import OUTPUT_SCHEMA as RECORD_COUNT_SCHEMA
from examples.dbsp_tutorial.t02_execution import VIEW as RECORD_COUNT_VIEW
from examples.dbsp_tutorial.t05_rolling_average import SQL as ROLLING_SQL
from examples.dbsp_tutorial.t07_topk import SQL as TOP_THREE_SQL
from examples.dbsp_tutorial.t09_incremental import (
    TOP_THREE_VIEW_NAME,
    iter_input_batches,
)

SOURCE_URI = "postgresql://tutorial:secret@postgres:5432/tutorial"


def _binding_contract(bindings):
    return tuple(
        (
            binding.source_name,
            binding.connector_name,
            binding.config.publication,
            binding.config.normalized_source_table,
            binding.declared_table_or_model.schema,
            tuple(column.name for column in binding.declared_table_or_model.columns),
        )
        for binding in bindings
    )


def test_composed_pipeline_has_two_declared_sources_and_all_safe_views() -> None:
    pipeline = build_pipeline(SOURCE_URI)
    assert pipeline.name == DEFAULT_PIPELINE_NAME
    assert [source.source_name for source in pipeline.sources] == [
        "vaccinations",
        "populations",
    ]
    assert [view.name for view in pipeline.views] == [
        "t01_input_records",
        "t02_record_count",
        "t03_uk_vaccinations",
        "t04_monthly_totals",
        "t05_rolling_averages",
        "t06_monthly_with_averages",
        "t07_top_three_months",
        "t08_vaccination_rates",
    ]
    assert pipeline.views == TUTORIAL_VIEWS
    assert all(view.key is not None for view in pipeline.views)
    assert all(view.output_schema is not None for view in pipeline.views)
    assert all(
        view.output_schema is not None
        and view.key is not None
        and view.output_schema.validate_key(view.key)
        for view in pipeline.views
    )


def test_record_count_declares_an_exact_live_compiler_contract() -> None:
    assert RECORD_COUNT_VIEW.key is not None
    assert RECORD_COUNT_VIEW.key.columns == ("metric_id",)
    assert RECORD_COUNT_VIEW.output_schema == RECORD_COUNT_SCHEMA
    observed = [
        (field.name, field.data_type.kind.value, field.data_type.nullable)
        for field in RECORD_COUNT_SCHEMA.columns
    ]
    assert observed == [
        ("metric_id", "INTEGER", False),
        ("record_count", "BIGINT", False),
    ]


def test_source_keys_preserve_identity_and_order_as_separate_constraints() -> None:
    assert tuple(column.name for column in vaccinations.primary_key.columns) == (
        "location",
        "report_date",
    )
    ordinal = vaccinations.c.source_ordinal
    assert isinstance(ordinal.type, sa.BigInteger)
    assert not ordinal.nullable
    assert any(
        isinstance(constraint, sa.UniqueConstraint)
        and tuple(column.name for column in constraint.columns) == ("source_ordinal",)
        for constraint in vaccinations.constraints
    )
    assert tuple(column.name for column in populations.primary_key.columns) == ("location",)

    bindings = build_source_bindings(SOURCE_URI)
    assert bindings[0].declared_table_or_model is vaccinations
    assert bindings[1].declared_table_or_model is populations
    assert "secret" not in repr(bindings)


def test_custom_source_schema_updates_declared_tables_and_cdc_relations() -> None:
    bindings = build_source_bindings(
        SOURCE_URI,
        source_schema="tutorial_run_42",
        vaccinations_publication="tutorial_run_42_vaccinations",
        populations_publication="tutorial_run_42_populations",
    )
    pipeline = build_pipeline(
        SOURCE_URI,
        source_schema="tutorial_run_42",
        vaccinations_publication="tutorial_run_42_vaccinations",
        populations_publication="tutorial_run_42_populations",
    )

    assert _binding_contract(pipeline.sources) == _binding_contract(bindings)
    assert [binding.config.source_table for binding in bindings] == [
        "tutorial_run_42.dbsp_tutorial_vaccinations",
        "tutorial_run_42.dbsp_tutorial_populations",
    ]
    assert [binding.declared_table_or_model.schema for binding in bindings] == [
        "tutorial_run_42",
        "tutorial_run_42",
    ]
    assert bindings[0].declared_table_or_model is not vaccinations
    assert bindings[1].declared_table_or_model is not populations


def test_quoted_custom_source_schema_is_canonical_and_preserved() -> None:
    bindings = build_source_bindings(
        SOURCE_URI,
        source_schema='"Tutorial.Run"',
    )

    assert [binding.config.source_table for binding in bindings] == [
        '"Tutorial.Run".dbsp_tutorial_vaccinations',
        '"Tutorial.Run".dbsp_tutorial_populations',
    ]
    assert [binding.declared_table_or_model.schema for binding in bindings] == [
        "Tutorial.Run",
        "Tutorial.Run",
    ]


def test_sql_encodes_range_average_and_single_expression_deterministic_topk() -> None:
    assert "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW" in ROLLING_SQL
    assert "FLOOR(" in ROLLING_SQL
    assert "COUNT(*) OVER (" in ROLLING_SQL

    assert "ROW_NUMBER() OVER (" in TOP_THREE_SQL
    assert "CAST(10000000 AS DECIMAL(38, 0))" in TOP_THREE_SQL
    assert 'WHERE "top_rank" <= 3' in TOP_THREE_SQL
    assert TOP_THREE_VIEW_NAME == "t07_top_three_months"
    final_projection = TOP_THREE_SQL.split('FROM "ranked"', maxsplit=1)[0]
    assert '"top_rank"' not in final_projection.rsplit("SELECT", maxsplit=1)[1]


async def test_async_fixture_api_and_t09_batching() -> None:
    rows = await read_fixture_async()
    assert len(rows) == 3_961
    assert [len(batch) for batch in iter_input_batches(rows)] == [500] * 7 + [461]
