from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from scripts import verified_overlay_shards as manifest
from scripts import verify_overlay_shards as evidence

ROOT = Path(__file__).resolve().parents[1]


def test_atomic_completion_v2_evidence_contract_is_exact() -> None:
    assert evidence.ATTESTATION_TOOL == (
        ROOT / "tests" / "infra" / "feldera-0.324.0-cdc-atomic-completion-v2" / "attest-overlay.py"
    )
    assert (
        evidence.LOCAL_IMAGE_REFERENCE
        == "localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2"
    )
    assert evidence.EXPECTED_BUILD_ID == "pgviewkit-test-postgres-cdc-atomic-completion-v2"
    assert evidence.EXPECTED_STATEMENT_TYPE == "https://in-toto.io/Statement/v1"
    assert (
        evidence.EXPECTED_PREDICATE_TYPE
        == "https://pgviewkit.dev/attestation/feldera-test-overlay/v3"
    )
    assert evidence.EXPECTED_PREDICATE_SCHEMA_VERSION == 3


def test_manifest_has_seven_ordered_state_isolated_shards() -> None:
    assert manifest.SHARDS == (
        "chinook",
        "dbsp-safe",
        "dbsp-t08",
        "dbsp-t09",
        "dbsp-t10",
        "dbsp-t11",
        "dbsp-t12",
    )
    assert tuple(manifest.EXPECTED_NODE_IDS) == manifest.SHARDS
    assert all(manifest.EXPECTED_NODE_IDS[shard] for shard in manifest.SHARDS)


def test_all_is_the_unique_ordered_union_and_unknown_shards_are_rejected() -> None:
    expected = tuple(
        node_id for shard in manifest.SHARDS for node_id in manifest.EXPECTED_NODE_IDS[shard]
    )
    assert manifest.targets_for_shard("all") == expected
    assert expected == manifest.ALL_EXPECTED_NODE_IDS
    assert len(expected) == len(set(expected)) == 8

    with pytest.raises(ValueError, match="unknown verified-positive shard"):
        manifest.targets_for_shard("dbsp-tutorial")


def test_recursive_parameter_targets_have_stable_explicit_ids() -> None:
    assert manifest.targets_for_shard("dbsp-t10") == (
        "tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t10]",
    )
    assert manifest.targets_for_shard("dbsp-t11") == (
        "tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t11]",
    )
    assert manifest.STOCK_PROFILE_NODE_IDS == (
        "tests/e2e/test_chinook_cdc.py::"
        "test_stock_runtime_rejects_native_postgres_cdc_without_pipeline_mutation",
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_stock_runtime_tutorial08_direct_input_remains_live_across_prefixes",
        "tests/e2e/test_dbsp_tutorial.py::"
        "test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows",
    )


def test_junit_identities_are_derived_from_exact_pytest_nodes() -> None:
    assert manifest.expected_junit_cases("dbsp-t10") == (
        (
            "tests/e2e/test_dbsp_tutorial.py",
            "tests.e2e.test_dbsp_tutorial",
            "test_dbsp_tutorials_10_and_11_recursive_path_deltas[t10]",
        ),
    )
    assert manifest.EXPECTED_JUNIT_CASES["chinook"] == (
        (
            "tests/e2e/test_chinook_cdc.py",
            "tests.e2e.test_chinook_cdc",
            "test_chinook_postgres_cdc_reaches_quiescent_batch_equality",
        ),
    )


def test_cli_emits_one_exact_node_per_line_and_rejects_unknowns(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert manifest.main(["dbsp-t12"]) == 0
    assert capsys.readouterr().out.splitlines() == list(manifest.EXPECTED_NODE_IDS["dbsp-t12"])

    with pytest.raises(SystemExit, match="2"):
        manifest.main(["dbsp-tutorial"])
    assert "invalid choice: 'dbsp-tutorial'" in capsys.readouterr().err


def test_every_collected_e2e_case_is_explicitly_allocated() -> None:
    result = subprocess.run(
        [
            "uv",
            "run",
            "pytest",
            "--collect-only",
            "-q",
            "tests/e2e/test_chinook_cdc.py",
            "tests/e2e/test_dbsp_tutorial.py",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    collected = tuple(line for line in result.stdout.splitlines() if "::" in line)
    expected = (*manifest.STOCK_PROFILE_NODE_IDS, *manifest.ALL_EXPECTED_NODE_IDS)

    assert len(collected) == len(set(collected))
    assert set(collected) == set(expected)
