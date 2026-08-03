"""DBSP tutorial 11: terminating minimum paths over a cyclic graph.

This fixed ``dbsp==0.324.0`` translation groups candidates by node pair and
chooses the lexicographic minimum ``(cumulative_weight, hop_count)``.  The SQL
uses Feldera's ``ARG_MIN`` aggregate over a ``ROW`` comparison key, matching
the Rust tutorial's ``Min`` over its tuple value.

The recursive declaration is intentionally outside ``DeploymentController`` v1
admission; see :data:`CONTROLLER_ADMISSION_WARNING`.
"""

from __future__ import annotations

import heapq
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
    ((4, 0, 3, 1),),
)


def build_pipeline_spec(cdc: PostgresCDCConfig) -> PipelineSpec:
    """Return the fixed minimum-path SQL program for one PostgreSQL edge table."""

    edges = structured_cdc_source(
        name="tutorial11_edges",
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
    shortest_paths = MaterializedView(
        name="tutorial11_shortest_paths",
        query=ProgramSql("""
            SELECT
                candidates."start_node" AS "start_node",
                candidates."end_node" AS "end_node",
                ARG_MIN(
                    candidates."cumulative_weight",
                    ROW(
                        candidates."cumulative_weight",
                        candidates."hop_count"
                    )
                ) AS "cumulative_weight",
                ARG_MIN(
                    candidates."hop_count",
                    ROW(
                        candidates."cumulative_weight",
                        candidates."hop_count"
                    )
                ) AS "hop_count"
            FROM (
                SELECT
                    e."from_node" AS "start_node",
                    e."to_node" AS "end_node",
                    e."edge_weight" AS "cumulative_weight",
                    CAST(1 AS BIGINT) AS "hop_count"
                FROM "tutorial11_edges" AS e
                UNION ALL
                SELECT
                    p."start_node" AS "start_node",
                    e."to_node" AS "end_node",
                    p."cumulative_weight" + e."edge_weight" AS "cumulative_weight",
                    p."hop_count" + CAST(1 AS BIGINT) AS "hop_count"
                FROM "tutorial11_shortest_paths" AS p
                JOIN "tutorial11_edges" AS e
                  ON p."end_node" = e."from_node"
            ) AS candidates
            GROUP BY
                candidates."start_node",
                candidates."end_node"
        """),
        description=(
            "Recursive minimum non-empty path by (cumulative_weight, hop_count). "
            "The audited tutorial domain requires strictly positive edge weights."
        ),
    )
    return PipelineSpec(
        name="dbsp_tutorial11_experimental",
        sources=(edges,),
        views=(shortest_paths,),
        prelude_sql=(
            """
            DECLARE RECURSIVE VIEW "tutorial11_shortest_paths" (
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
        if edge_weight <= 0:
            raise ValueError("tutorial 11's terminating oracle requires positive edge weights")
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


def _shortest_paths(edges: Iterable[Edge]) -> set[Path]:
    adjacency: dict[int, list[tuple[int, int]]] = defaultdict(list)
    starts: set[int] = set()
    for from_node, to_node, edge_weight in edges:
        if edge_weight <= 0:
            raise ValueError("tutorial 11's terminating oracle requires positive edge weights")
        adjacency[from_node].append((to_node, edge_weight))
        starts.add(from_node)

    result: set[Path] = set()
    for start_node in starts:
        best: dict[int, tuple[int, int]] = {}
        frontier: list[tuple[int, int, int]] = []
        for to_node, edge_weight in adjacency[start_node]:
            heapq.heappush(frontier, (edge_weight, 1, to_node))

        while frontier:
            cumulative_weight, hop_count, end_node = heapq.heappop(frontier)
            rank = (cumulative_weight, hop_count)
            if rank >= best.get(end_node, (1 << 63, 1 << 63)):
                continue
            best[end_node] = rank
            for next_node, next_weight in adjacency[end_node]:
                heapq.heappush(
                    frontier,
                    (cumulative_weight + next_weight, hop_count + 1, next_node),
                )

        result.update(
            (start_node, end_node, cumulative_weight, hop_count)
            for end_node, (cumulative_weight, hop_count) in best.items()
        )
    return result


def oracle_deltas(
    steps: Iterable[Iterable[EdgeDelta]] = EDGE_STEPS,
) -> tuple[tuple[PathDelta, ...], ...]:
    """Compute exact signed changes to the minimum-path relation."""

    edges: set[Edge] = set()
    previous: set[Path] = set()
    output: list[tuple[PathDelta, ...]] = []
    for step in steps:
        _apply_edge_step(edges, step)
        current = _shortest_paths(edges)
        delta = [(*path, 1) for path in current - previous]
        delta.extend((*path, -1) for path in previous - current)
        output.append(tuple(sorted(delta)))
        previous = current
    return tuple(output)


EXPECTED_PATH_DELTAS = oracle_deltas()
