from __future__ import annotations

import pytest
from examples.dbsp_tutorial.experimental import tutorial10

from pgviewkit import PostgresCDCConfig, compile_pipeline


def _cdc() -> PostgresCDCConfig:
    return PostgresCDCConfig(
        uri="postgresql://cdc:secret@postgres/tutorials",
        publication="tutorial10_publication",
        source_table="public.tutorial10_edges",
    )


def test_tutorial10_oracle_matches_both_official_signed_batches() -> None:
    assert tutorial10.oracle_deltas() == (
        (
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
        ),
        (
            (0, 2, 2, 2, -1),
            (0, 3, 4, 3, -1),
            (0, 4, 6, 4, -1),
            (1, 2, 1, 1, -1),
            (1, 3, 3, 2, -1),
            (1, 4, 5, 3, -1),
        ),
    )


def test_tutorial10_oracle_refuses_the_nonterminating_optional_cycle() -> None:
    cycle_step = ((1, 2, 1, 1), (4, 0, 3, 1))

    with pytest.raises(ValueError, match="no fixed point for cyclic input"):
        tutorial10.oracle_deltas((*tutorial10.EDGE_STEPS, cycle_step))


def test_tutorial10_spec_is_structured_but_not_controller_admitted() -> None:
    spec = tutorial10.build_pipeline_spec(_cdc())
    program = compile_pipeline(spec)

    assert tutorial10.CONTROLLER_ADMISSION_WARNING == (
        "mode=experimental-low-level controller_admission=none safety_contract=not-applied"
    )
    assert spec.description == tutorial10.CONTROLLER_ADMISSION_WARNING
    assert len(spec.description) <= 300
    assert spec.sources[0].primary_key == ("from_node", "to_node", "edge_weight")
    assert spec.sources[0].postgres_source_schema == "public"
    assert spec.sources[0].postgres_source_table == "tutorial10_edges"
    assert program.prelude_statement_count == 1
    assert program.sources[0].structured is True
    assert program.views[0].structured is True
    assert len(program.connectors) == 1
    assert 'DECLARE RECURSIVE VIEW "tutorial10_paths"' in program.sql
    assert 'FROM "tutorial10_paths" AS p' in program.sql
    assert "optional tutorial cycle" in spec.views[0].description
