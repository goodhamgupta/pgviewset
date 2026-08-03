"""DBSP tutorial 10: incremental weighted transitive closure.

This is a fixed SQL translation of ``dbsp==0.324.0``'s ``tutorial10.rs``.
The optional third input step from the Rust source is intentionally absent: it
creates a cycle, so cumulative weight and hop count grow forever and the
recursive query has no fixed point.

The resulting :class:`~pgviewkit.PipelineSpec` contains a recursive forward
declaration in ``prelude_sql``.  ``DeploymentController`` v1 therefore rejects
it by design; see :data:`CONTROLLER_ADMISSION_WARNING`.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

from pgviewkit import ColumnSpec, MaterializedView, PipelineSpec, PostgresCDCConfig
from pgviewkit.sql import ProgramSql

from ._shared import (
    CONTROLLER_ADMISSION_WARNING,
    structured_cdc_source,
)

__all__ = [
    "CONTROLLER_ADMISSION_WARNING",
    "EDGE_STEPS",
    "EXPECTED_PATH_DELTAS",
    "build_pipeline_spec",
    "oracle_deltas",
]

Edge = tuple[int, int, int]
EdgeDelta = tuple[int, int, int, int]
Path = tuple[int, int, int, int]
PathDelta = tuple[int, int, int, int, int]

EDGE_STEPS: tuple[tuple[EdgeDelta, ...], ...] = (
    (
        (0, 1, 1, 1),
        (1, 2, 1, 1),
        (2, 3, 2, 1),
        (3, 4, 2, 1),
    ),
    ((1, 2, 1, -1),),
)


def build_pipeline_spec(cdc: PostgresCDCConfig) -> PipelineSpec:
    """Return the fixed recursive SQL program bound to one PostgreSQL edge table."""

    edges = structured_cdc_source(
        name="tutorial10_edges",
        cdc=cdc,
        columns=(
            ColumnSpec(
                name="from_node",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
            ColumnSpec(
                name="to_node",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
            ColumnSpec(
                name="edge_weight",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
    )
    paths = MaterializedView(
        name="tutorial10_paths",
        query=ProgramSql("""
            SELECT
                e."from_node" AS "start_node",
                e."to_node" AS "end_node",
                e."edge_weight" AS "cumulative_weight",
                CAST(1 AS BIGINT) AS "hop_count"
            FROM "tutorial10_edges" AS e
            UNION
            SELECT
                p."start_node" AS "start_node",
                e."to_node" AS "end_node",
                p."cumulative_weight" + e."edge_weight" AS "cumulative_weight",
                p."hop_count" + CAST(1 AS BIGINT) AS "hop_count"
            FROM "tutorial10_paths" AS p
            JOIN "tutorial10_edges" AS e
              ON p."end_node" = e."from_node"
        """),
        description=(
            "Recursive weighted path closure. Do not add the optional tutorial "
            "cycle: this relation would not converge."
        ),
    )
    return PipelineSpec(
        name="dbsp_tutorial10_experimental",
        sources=(edges,),
        views=(paths,),
        prelude_sql=(
            """
            DECLARE RECURSIVE VIEW "tutorial10_paths" (
                "start_node" BIGINT,
                "end_node" BIGINT,
                "cumulative_weight" BIGINT,
                "hop_count" BIGINT
            )
            """,
        ),
        # Feldera limits pipeline descriptions to 300 characters.  Keep the
        # machine-readable warning exact; the module docstring carries the
        # longer deployment explanation.
        description=CONTROLLER_ADMISSION_WARNING,
    )


def _apply_edge_step(edges: set[Edge], step: Iterable[EdgeDelta]) -> None:
    for from_node, to_node, edge_weight, z_weight in step:
        edge = (from_node, to_node, edge_weight)
        if z_weight == 1:
            if edge in edges:
                raise ValueError(f"edge {edge!r} is already present")
            edges.add(edge)
        elif z_weight == -1:
            if edge not in edges:
                raise ValueError(f"edge retraction {edge!r} does not match current state")
            edges.remove(edge)
        else:
            raise ValueError("edge deltas must have weight +1 or -1")


def _assert_acyclic(edges: Iterable[Edge]) -> None:
    adjacency: dict[int, set[int]] = defaultdict(set)
    nodes: set[int] = set()
    for from_node, to_node, _edge_weight in edges:
        adjacency[from_node].add(to_node)
        nodes.update((from_node, to_node))

    visiting: set[int] = set()
    visited: set[int] = set()

    def visit(node: int) -> None:
        if node in visiting:
            raise ValueError(
                "tutorial 10 has no fixed point for cyclic input; "
                "the optional third Rust step must never be executed"
            )
        if node in visited:
            return
        visiting.add(node)
        for next_node in adjacency[node]:
            visit(next_node)
        visiting.remove(node)
        visited.add(node)

    for node in nodes:
        visit(node)


def _paths(edges: Iterable[Edge]) -> set[Path]:
    edge_tuple = tuple(edges)
    _assert_acyclic(edge_tuple)
    adjacency: dict[int, list[tuple[int, int]]] = defaultdict(list)
    for from_node, to_node, edge_weight in edge_tuple:
        adjacency[from_node].append((to_node, edge_weight))

    result: set[Path] = set()
    for from_node, to_node, edge_weight in edge_tuple:
        initial = (from_node, to_node, edge_weight, 1)
        stack = [initial]
        while stack:
            start_node, end_node, cumulative_weight, hop_count = stack.pop()
            path = (start_node, end_node, cumulative_weight, hop_count)
            if path in result:
                continue
            result.add(path)
            stack.extend(
                (
                    start_node,
                    next_node,
                    cumulative_weight + next_weight,
                    hop_count + 1,
                )
                for next_node, next_weight in adjacency[end_node]
            )
    return result


def oracle_deltas(
    steps: Iterable[Iterable[EdgeDelta]] = EDGE_STEPS,
) -> tuple[tuple[PathDelta, ...], ...]:
    """Compute the exact signed output Z-set for each transaction."""

    edges: set[Edge] = set()
    previous: set[Path] = set()
    output: list[tuple[PathDelta, ...]] = []
    for step in steps:
        _apply_edge_step(edges, step)
        current = _paths(edges)
        delta = [(*path, 1) for path in current - previous]
        delta.extend((*path, -1) for path in previous - current)
        output.append(tuple(sorted(delta)))
        previous = current
    return tuple(output)


EXPECTED_PATH_DELTAS = oracle_deltas()
