from __future__ import annotations

from dataclasses import fields

import pytest
from examples.dbsp_tutorial.experimental import tutorial12

from pgviewkit import PostgresCDCConfig, compile_pipeline


def _cdc_by_source() -> dict[str, PostgresCDCConfig]:
    return {
        name: PostgresCDCConfig(
            uri="postgresql://cdc:secret@postgres/tutorials",
            publication=f"tutorial12_{name}_publication",
            source_table=f"public.tutorial12_{name}",
        )
        for name in tutorial12.SOURCE_NAMES
    }


def test_tutorial12_oracle_matches_all_three_signed_output_steps() -> None:
    assert tutorial12.oracle_deltas() == (
        tutorial12.OutputDelta(
            var_points_to=(
                ("ac", "oCat", 1),
                ("c", "oCat", 1),
                ("d", "oDog", 1),
                ("g", "oG", 1),
                ("x", "oCat", 1),
                ("x", "oDog", 1),
            ),
            call_graph=(
                ("s1", "Greeter.greet", 1),
                ("s2", "Greeter.greet", 1),
                ("s3", "Cat.speak", 1),
                ("s3", "Dog.speak", 1),
            ),
        ),
        tutorial12.OutputDelta(
            var_points_to=(("m", "oMouse", 1), ("x", "oMouse", 1)),
            call_graph=(
                ("s3", "Mouse.speak", 1),
                ("s4", "Greeter.greet", 1),
            ),
        ),
        tutorial12.OutputDelta(
            var_points_to=(("ac", "oCat", -1), ("x", "oCat", -1)),
            call_graph=(
                ("s2", "Greeter.greet", -1),
                ("s3", "Cat.speak", -1),
            ),
        ),
    )


def test_tutorial12_preserves_but_does_not_execute_redundant_zset_input() -> None:
    assert tuple(field.name for field in fields(tutorial12.SourceStep)) == tutorial12.SOURCE_NAMES
    assert tutorial12.OFFICIAL_REDUNDANT_ACTUAL_ARG_DELTA == ("s2", "ac", 1)
    assert tutorial12.SOURCE_STEPS[2].actual_arg == ()


def test_tutorial12_spec_has_seven_structured_sources_and_one_recursive_scc() -> None:
    spec = tutorial12.build_pipeline_spec(_cdc_by_source())
    program = compile_pipeline(spec)

    assert spec.description == tutorial12.CONTROLLER_ADMISSION_WARNING
    assert len(spec.description) <= 300
    assert len(spec.sources) == 7
    assert all(
        source.primary_key == tuple(column.name for column in source.columns)
        for source in spec.sources
    )
    assert all(source.postgres_source_schema == "public" for source in spec.sources)
    assert all(source.postgres_source_table == source.name for source in spec.sources)
    assert all(source.structured for source in program.sources)
    assert all(view.structured for view in program.views)
    assert len(program.connectors) == 7
    assert program.prelude_statement_count == 2
    assert program.sql.count("DECLARE RECURSIVE VIEW") == 2
    assert 'FROM "tutorial12_call_graph" AS calls' in program.sql
    assert 'FROM "tutorial12_virtual_call" AS vc' in program.sql
    assert 'SELECT vc."site" AS "site"' in program.sql
    assert 'ON vc."recv" = receiver_points."var"' in program.sql
    assert 'AND vc."sig" = dispatch."sig"' in program.sql
    assert "AS call\n" not in program.sql
    assert 'call."' not in program.sql
    assert 'JOIN "tutorial12_var_points_to" AS receiver_points' in program.sql
    assert "GROUP BY" not in program.sql
    assert " OVER " not in program.sql


def test_tutorial12_builder_requires_exactly_the_seven_edb_bindings() -> None:
    configs = _cdc_by_source()
    del configs["alloc"]
    configs["surprise"] = PostgresCDCConfig(
        uri="postgresql://cdc:secret@postgres/tutorials",
        publication="surprise_publication",
        source_table="public.surprise",
    )

    with pytest.raises(
        ValueError,
        match=r"missing sources: alloc; unexpected sources: surprise",
    ):
        tutorial12.build_pipeline_spec(configs)
