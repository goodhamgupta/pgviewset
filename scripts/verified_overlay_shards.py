"""Exact pytest target manifest for the diagnostic Feldera overlay evidence set.

This module is intentionally pure standard library so the shell runner, the
evidence verifier, and focused contract tests can share one fail-closed source
of truth without installing the package under test.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

ALL_SHARDS = "all"
SHARDS = (
    "chinook",
    "dbsp-safe",
    "dbsp-t08",
    "dbsp-t09",
    "dbsp-t10",
    "dbsp-t11",
    "dbsp-t12",
)

EXPECTED_NODE_IDS: dict[str, tuple[str, ...]] = {
    "chinook": (
        "tests/e2e/test_chinook_cdc.py::test_chinook_postgres_cdc_reaches_quiescent_batch_equality",
    ),
    "dbsp-safe": (
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_live_feldera_snapshot_rejects_duplicate_declared_view_keys",
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_dbsp_tutorials_01_through_08_match_independent_oracles",
    ),
    "dbsp-t08": (
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_dbsp_tutorial_08_remains_live_across_committed_prefixes",
    ),
    "dbsp-t09": (
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_dbsp_tutorial_09_preserves_transaction_fenced_signed_diffs",
    ),
    "dbsp-t10": (
        "tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t10]",
    ),
    "dbsp-t11": (
        "tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t11]",
    ),
    "dbsp-t12": (
        "tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_12_mutually_recursive_output_deltas",
    ),
}

STOCK_PROFILE_NODE_IDS = (
    "tests/e2e/test_chinook_cdc.py::"
    "test_stock_runtime_rejects_native_postgres_cdc_without_pipeline_mutation",
    "tests/e2e/test_dbsp_tutorial.py::"
    "test_stock_runtime_tutorial08_direct_input_remains_live_across_prefixes",
    "tests/e2e/test_dbsp_tutorial.py::"
    "test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows",
)


def _all_targets() -> tuple[str, ...]:
    if tuple(EXPECTED_NODE_IDS) != SHARDS:
        raise RuntimeError("verified-positive shard mapping must exactly match SHARDS")
    targets = tuple(target for shard in SHARDS for target in EXPECTED_NODE_IDS[shard])
    if len(targets) != len(set(targets)):
        raise RuntimeError("verified-positive shard targets must be unique")
    return targets


ALL_EXPECTED_NODE_IDS = _all_targets()


def targets_for_shard(shard: str) -> tuple[str, ...]:
    """Return exact pytest node IDs for one shard or their ordered union."""

    if shard == ALL_SHARDS:
        return ALL_EXPECTED_NODE_IDS
    try:
        return EXPECTED_NODE_IDS[shard]
    except KeyError as error:
        choices = ", ".join((ALL_SHARDS, *SHARDS))
        raise ValueError(
            f"unknown verified-positive shard {shard!r}; expected one of: {choices}"
        ) from error


def _junit_case(node_id: str) -> tuple[str, str, str]:
    file_name, separator, test_name = node_id.partition("::")
    if separator != "::" or not file_name.endswith(".py") or "::" in test_name:
        raise RuntimeError(f"unsupported pytest node ID in shard manifest: {node_id!r}")
    classname = file_name.removesuffix(".py").replace("/", ".")
    return file_name, classname, test_name


EXPECTED_JUNIT_CASES: dict[str, tuple[tuple[str, str, str], ...]] = {
    shard: tuple(_junit_case(node_id) for node_id in EXPECTED_NODE_IDS[shard]) for shard in SHARDS
}


def expected_junit_cases(shard: str) -> tuple[tuple[str, str, str], ...]:
    """Return expected ``(file, classname, name)`` JUnit identities."""

    return tuple(_junit_case(node_id) for node_id in targets_for_shard(shard))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shard", choices=(ALL_SHARDS, *SHARDS))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    for target in targets_for_shard(args.shard):
        print(target)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
