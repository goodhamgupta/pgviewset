"""DBSP tutorial 12: mutual recursion for context-insensitive points-to analysis.

The SQL is a fixed translation of the seven EDB relations and two mutually
recursive IDB relations in ``dbsp==0.324.0``.  Both recursive definitions use
``UNION`` set semantics and form one finite, monotone strongly connected
component.  No aggregate, window, or negation is used.

The two forward declarations live in ``PipelineSpec.prelude_sql`` and are
deliberately outside ``DeploymentController`` v1 admission; see
:data:`CONTROLLER_ADMISSION_WARNING`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, fields
from typing import TypeAlias, cast

from pgviewkit import ColumnSpec, MaterializedView, PipelineSpec, PostgresCDCConfig
from pgviewkit.sql import ProgramSql

from ._shared import (
    CONTROLLER_ADMISSION_WARNING,
    structured_cdc_source,
)

__all__ = [
    "CONTROLLER_ADMISSION_WARNING",
    "EXPECTED_OUTPUT_DELTAS",
    "OFFICIAL_REDUNDANT_ACTUAL_ARG_DELTA",
    "SOURCE_NAMES",
    "SOURCE_STEPS",
    "OutputDelta",
    "SourceStep",
    "build_pipeline_spec",
    "oracle_deltas",
]

Pair: TypeAlias = tuple[str, str]
Triple: TypeAlias = tuple[str, str, str]
PairFactDelta: TypeAlias = tuple[str, str, int]
TripleFactDelta: TypeAlias = tuple[str, str, str, int]
WeightedPair: TypeAlias = tuple[str, str, int]

SOURCE_NAMES = (
    "alloc",
    "assign",
    "virtual_call",
    "heap_type",
    "dispatch",
    "actual_arg",
    "formal_param",
)


@dataclass(frozen=True, slots=True)
class SourceStep:
    """Signed updates for all seven tutorial EDB relations in one transaction."""

    alloc: tuple[PairFactDelta, ...] = ()
    assign: tuple[PairFactDelta, ...] = ()
    virtual_call: tuple[TripleFactDelta, ...] = ()
    heap_type: tuple[PairFactDelta, ...] = ()
    dispatch: tuple[TripleFactDelta, ...] = ()
    actual_arg: tuple[PairFactDelta, ...] = ()
    formal_param: tuple[PairFactDelta, ...] = ()


@dataclass(frozen=True, slots=True)
class OutputDelta:
    """Signed changes produced by one fixed-point transaction."""

    var_points_to: tuple[WeightedPair, ...]
    call_graph: tuple[WeightedPair, ...]


SOURCE_STEPS = (
    SourceStep(
        alloc=(
            ("g", "oG", 1),
            ("d", "oDog", 1),
            ("c", "oCat", 1),
        ),
        assign=(("ac", "c", 1),),
        virtual_call=(
            ("s1", "g", "greet", 1),
            ("s2", "g", "greet", 1),
            ("s3", "x", "speak", 1),
        ),
        heap_type=(
            ("oG", "Greeter", 1),
            ("oDog", "Dog", 1),
            ("oCat", "Cat", 1),
        ),
        dispatch=(
            ("Greeter", "greet", "Greeter.greet", 1),
            ("Dog", "speak", "Dog.speak", 1),
            ("Cat", "speak", "Cat.speak", 1),
        ),
        actual_arg=(
            ("s1", "d", 1),
            ("s2", "ac", 1),
        ),
        formal_param=(("Greeter.greet", "x", 1),),
    ),
    SourceStep(
        alloc=(("m", "oMouse", 1),),
        virtual_call=(("s4", "g", "greet", 1),),
        heap_type=(("oMouse", "Mouse", 1),),
        dispatch=(("Mouse", "speak", "Mouse.speak", 1),),
        actual_arg=(("s4", "m", 1),),
    ),
    SourceStep(
        assign=(("ac", "c", -1),),
        virtual_call=(("s2", "g", "greet", -1),),
    ),
)

# ``tutorial12.rs`` adds a second +1 copy of this already-present Z-set fact in
# step 3. A PostgreSQL relation with the tuple as its primary key is set-valued,
# so that multiplicity event has no executable CDC mutation. It also has no
# effect on either DISTINCT recursive output. Keep it as audited provenance
# rather than introducing a row identity absent from the tutorial relation.
OFFICIAL_REDUNDANT_ACTUAL_ARG_DELTA: PairFactDelta = ("s2", "ac", 1)


def _pair_columns(first: str, second: str) -> tuple[ColumnSpec, ...]:
    return (
        ColumnSpec(
            name=first,
            sql_type="VARCHAR",
            nullable=False,
            primary_key=True,
        ),
        ColumnSpec(
            name=second,
            sql_type="VARCHAR",
            nullable=False,
            primary_key=True,
        ),
    )


def _triple_columns(first: str, second: str, third: str) -> tuple[ColumnSpec, ...]:
    return (
        *_pair_columns(first, second),
        ColumnSpec(
            name=third,
            sql_type="VARCHAR",
            nullable=False,
            primary_key=True,
        ),
    )


def build_pipeline_spec(
    cdc_by_source: Mapping[str, PostgresCDCConfig],
) -> PipelineSpec:
    """Return the fixed mutual-recursion program bound to seven CDC tables."""

    missing = sorted(set(SOURCE_NAMES) - set(cdc_by_source))
    unexpected = sorted(set(cdc_by_source) - set(SOURCE_NAMES))
    if missing or unexpected:
        parts = []
        if missing:
            parts.append(f"missing sources: {', '.join(missing)}")
        if unexpected:
            parts.append(f"unexpected sources: {', '.join(unexpected)}")
        raise ValueError("; ".join(parts))

    source_columns = {
        "alloc": _pair_columns("var", "obj"),
        "assign": _pair_columns("dst", "src"),
        "virtual_call": _triple_columns("site", "recv", "sig"),
        "heap_type": _pair_columns("obj", "ty"),
        "dispatch": _triple_columns("ty", "sig", "meth"),
        "actual_arg": _pair_columns("site", "arg"),
        "formal_param": _pair_columns("meth", "param"),
    }
    sources = tuple(
        structured_cdc_source(
            name=f"tutorial12_{name}",
            cdc=cdc_by_source[name],
            columns=source_columns[name],
        )
        for name in SOURCE_NAMES
    )

    var_points_to = MaterializedView(
        name="tutorial12_var_points_to",
        query=ProgramSql("""
            SELECT a."var" AS "var", a."obj" AS "obj"
            FROM "tutorial12_alloc" AS a
            UNION
            SELECT a."dst" AS "var", points."obj" AS "obj"
            FROM "tutorial12_assign" AS a
            JOIN "tutorial12_var_points_to" AS points
              ON a."src" = points."var"
            UNION
            SELECT formal."param" AS "var", argument_points."obj" AS "obj"
            FROM "tutorial12_call_graph" AS calls
            JOIN "tutorial12_actual_arg" AS actual
              ON calls."site" = actual."site"
            JOIN "tutorial12_formal_param" AS formal
              ON calls."meth" = formal."meth"
            JOIN "tutorial12_var_points_to" AS argument_points
              ON actual."arg" = argument_points."var"
        """),
        description="Mutually recursive VarPointsTo relation from tutorial 12.",
    )
    call_graph = MaterializedView(
        name="tutorial12_call_graph",
        query=ProgramSql("""
            SELECT vc."site" AS "site", dispatch."meth" AS "meth"
            FROM "tutorial12_virtual_call" AS vc
            JOIN "tutorial12_var_points_to" AS receiver_points
              ON vc."recv" = receiver_points."var"
            JOIN "tutorial12_heap_type" AS heap
              ON receiver_points."obj" = heap."obj"
            JOIN "tutorial12_dispatch" AS dispatch
              ON heap."ty" = dispatch."ty"
             AND vc."sig" = dispatch."sig"
        """),
        description="Mutually recursive CallGraph relation from tutorial 12.",
    )
    return PipelineSpec(
        name="dbsp_tutorial12_experimental",
        sources=sources,
        views=(var_points_to, call_graph),
        prelude_sql=(
            """
            DECLARE RECURSIVE VIEW "tutorial12_var_points_to" (
                "var" VARCHAR,
                "obj" VARCHAR
            )
            """,
            """
            DECLARE RECURSIVE VIEW "tutorial12_call_graph" (
                "site" VARCHAR,
                "meth" VARCHAR
            )
            """,
        ),
        # Feldera limits pipeline descriptions to 300 characters.  Keep the
        # machine-readable warning exact; the module docstring carries the
        # longer deployment explanation.
        description=CONTROLLER_ADMISSION_WARNING,
    )


PairState: TypeAlias = set[Pair]
TripleState: TypeAlias = set[Triple]
SourceState: TypeAlias = dict[str, PairState | TripleState]


def _apply_relation_deltas(
    state: PairState | TripleState,
    deltas: Iterable[PairFactDelta | TripleFactDelta],
) -> None:
    for delta in deltas:
        fact = delta[:-1]
        z_weight = delta[-1]
        if z_weight == 1:
            if fact in state:
                raise ValueError(f"fact {fact!r} is already present")
            state.add(fact)  # type: ignore[arg-type]
        elif z_weight == -1:
            if fact not in state:
                raise ValueError(f"fact retraction {fact!r} does not match current state")
            state.remove(fact)  # type: ignore[arg-type]
        else:
            raise ValueError("fact deltas must have weight +1 or -1")


def _apply_source_step(state: SourceState, step: SourceStep) -> None:
    for field in fields(step):
        _apply_relation_deltas(state[field.name], getattr(step, field.name))


def _fixed_point(state: SourceState) -> tuple[set[Pair], set[Pair]]:
    alloc = set(cast(PairState, state["alloc"]))
    assign = set(cast(PairState, state["assign"]))
    virtual_call = set(cast(TripleState, state["virtual_call"]))
    heap_type = set(cast(PairState, state["heap_type"]))
    dispatch = set(cast(TripleState, state["dispatch"]))
    actual_arg = set(cast(PairState, state["actual_arg"]))
    formal_param = set(cast(PairState, state["formal_param"]))

    var_points_to: set[Pair] = set()
    call_graph: set[Pair] = set()
    for _iteration in range(1_000):
        next_call_graph = {
            (site, meth)
            for site, recv, sig in virtual_call
            for points_var, obj in var_points_to
            if recv == points_var
            for heap_obj, ty in heap_type
            if obj == heap_obj
            for dispatch_ty, dispatch_sig, meth in dispatch
            if ty == dispatch_ty and sig == dispatch_sig
        }
        next_var_points_to = set(alloc)
        next_var_points_to.update(
            (dst, obj)
            for dst, src in assign
            for points_var, obj in var_points_to
            if src == points_var
        )
        next_var_points_to.update(
            (param, obj)
            for site, meth in call_graph
            for actual_site, arg in actual_arg
            if site == actual_site
            for formal_meth, param in formal_param
            if meth == formal_meth
            for points_var, obj in var_points_to
            if arg == points_var
        )
        if next_var_points_to == var_points_to and next_call_graph == call_graph:
            return var_points_to, call_graph
        var_points_to = next_var_points_to
        call_graph = next_call_graph
    raise RuntimeError("tutorial 12 fixed-point oracle did not converge")


def _signed_pair_delta(current: set[Pair], previous: set[Pair]) -> tuple[WeightedPair, ...]:
    delta = [(left, right, 1) for left, right in current - previous]
    delta.extend((left, right, -1) for left, right in previous - current)
    return tuple(sorted(delta))


def oracle_deltas(
    steps: Iterable[SourceStep] = SOURCE_STEPS,
) -> tuple[OutputDelta, ...]:
    """Evaluate the seven EDBs to an exact per-transaction signed IDB oracle."""

    state: SourceState = {
        "alloc": set(),
        "assign": set(),
        "virtual_call": set(),
        "heap_type": set(),
        "dispatch": set(),
        "actual_arg": set(),
        "formal_param": set(),
    }
    previous_var_points_to: set[Pair] = set()
    previous_call_graph: set[Pair] = set()
    output: list[OutputDelta] = []
    for step in steps:
        _apply_source_step(state, step)
        var_points_to, call_graph = _fixed_point(state)
        output.append(
            OutputDelta(
                var_points_to=_signed_pair_delta(
                    var_points_to,
                    previous_var_points_to,
                ),
                call_graph=_signed_pair_delta(call_graph, previous_call_graph),
            )
        )
        previous_var_points_to = var_points_to
        previous_call_graph = call_graph
    return tuple(output)


EXPECTED_OUTPUT_DELTAS = oracle_deltas()
