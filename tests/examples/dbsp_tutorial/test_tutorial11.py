from __future__ import annotations

import pytest
from examples.dbsp_tutorial.experimental import tutorial11

from pgviewkit import PostgresCDCConfig, compile_pipeline


def _cdc() -> PostgresCDCConfig:
    return PostgresCDCConfig(
        uri="postgresql://cdc:secret@postgres/tutorials",
        publication="tutorial11_publication",
        source_table="public.tutorial11_edges",
    )


def test_tutorial11_oracle_matches_min_path_changes_for_the_cycle() -> None:
    first, second = tutorial11.oracle_deltas()

    assert first == (
        (0, 1, 1, 1, 1),
        (0, 2, 2, 2, 1),
        (0, 3, 4, 3, 1),
        (0, 4, 6, 4, 1),
        (1, 2, 1, 1, 1),
        (1, 3, 3, 2, 1),
        (1, 4, 5, 3, 1),
        (2, 3, 2, 1, 1),
        (2, 4, 4, 2, 1),
        (3, 4, 2, 1, 1),
    )
    assert second == (
        (0, 0, 9, 5, 1),
        (1, 0, 8, 4, 1),
        (1, 1, 9, 5, 1),
        (2, 0, 7, 3, 1),
        (2, 1, 8, 4, 1),
        (2, 2, 9, 5, 1),
        (3, 0, 5, 2, 1),
        (3, 1, 6, 3, 1),
        (3, 2, 7, 4, 1),
        (3, 3, 9, 5, 1),
        (4, 0, 3, 1, 1),
        (4, 1, 4, 2, 1),
        (4, 2, 5, 3, 1),
        (4, 3, 7, 4, 1),
        (4, 4, 9, 5, 1),
    )


def test_tutorial11_oracle_rejects_nonpositive_weights() -> None:
    with pytest.raises(ValueError, match="positive edge weights"):
        tutorial11.oracle_deltas((((0, 1, 0, 1),),))


def test_tutorial11_sql_uses_lexicographic_arg_min_and_composite_cdc_key() -> None:
    spec = tutorial11.build_pipeline_spec(_cdc())
    program = compile_pipeline(spec)

    assert spec.description == tutorial11.CONTROLLER_ADMISSION_WARNING
    assert len(spec.description) <= 300
    assert spec.sources[0].primary_key == ("from_node", "to_node", "edge_weight")
    assert program.prelude_statement_count == 1
    assert program.sources[0].structured is True
    assert program.views[0].structured is True
    assert 'DECLARE RECURSIVE VIEW "tutorial11_shortest_paths"' in program.sql
    assert program.sql.count("ARG_MIN(") == 2
    assert program.sql.count("ROW(") == 2
    assert "GROUP BY" in program.sql
    assert 'FROM "tutorial11_shortest_paths" AS p' in program.sql
