from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import subprocess
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from scripts import verified_overlay_shards

MODULE_PATH = (
    Path(__file__).parent / "infra" / "feldera-0.324.0-cdc-classifier" / "attest-overlay.py"
)
V2_MODULE_PATH = (
    Path(__file__).parent
    / "infra"
    / "feldera-0.324.0-cdc-atomic-completion-v2"
    / "attest-overlay.py"
)
REPOSITORY_ROOT = Path(__file__).parent.parent


@pytest.fixture(scope="module")
def evidence_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("pgviewkit_overlay_evidence", MODULE_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def v2_evidence_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("pgviewkit_overlay_evidence_v2", V2_MODULE_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _write_junit(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    return path


def _observation(module: ModuleType) -> dict[str, Any]:
    return {
        "image": {
            "reference": "localhost/pgviewkit-feldera:test",
            "manifest_digest": f"sha256:{'1' * 64}",
            "config_digest": f"sha256:{'2' * 64}",
            "repo_digests": [],
            "platform": "linux/arm64",
            "labels": {
                "org.opencontainers.image.version": "0.324.0+test",
                "io.pgviewkit.feldera.upstream-revision": "a" * 40,
            },
        },
        "runtime_binary": {
            "path": module.IMAGE_BINARY,
            "sha256": "3" * 64,
        },
        "cargo_dependency_inventory": {
            "format": "cargo-lock-package-inventory-v1",
            "package_count": 2,
            "inventory_sha256": "4" * 64,
            "packages": [
                {
                    "name": "alpha",
                    "version": "1.2.3",
                    "purl": "pkg:cargo/alpha@1.2.3",
                    "source": "registry+https://github.com/rust-lang/crates.io-index",
                    "checksum": "5" * 64,
                    "dependencies": ["beta"],
                },
                {
                    "name": "beta",
                    "version": "2.0.0",
                    "purl": "pkg:cargo/beta@2.0.0",
                    "source": None,
                    "checksum": None,
                    "dependencies": [],
                },
            ],
        },
    }


def test_complete_junit_is_summarized(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    report = _write_junit(
        tmp_path / "report.xml",
        """<?xml version="1.0"?>
<testsuites tests="3" failures="0" errors="0" skipped="1">
  <testsuite name="outer" tests="3" failures="0" errors="0" skipped="1">
    <testcase classname="cdc" name="snapshot"/>
    <testcase classname="cdc" name="mutations"/>
    <testcase classname="cdc" name="negative"><skipped/></testcase>
  </testsuite>
</testsuites>
""",
    )

    result = evidence_module.junit_evidence(report, require_passed=True)

    assert result == {
        "format": "junit-xml",
        "complete": True,
        "suite_count": 1,
        "tests": 3,
        "failures": 0,
        "errors": 0,
        "skipped": 1,
        "executed": 2,
        "passed": 2,
    }


def test_nested_junit_suite_counts_are_checked(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    report = _write_junit(
        tmp_path / "nested.xml",
        """<testsuite tests="2" failures="0" errors="0" skipped="0">
  <testsuite tests="1" failures="0" errors="0" skipped="0">
    <testcase name="one"/>
  </testsuite>
  <testcase name="two"/>
</testsuite>
""",
    )

    result = evidence_module.junit_evidence(report, require_passed=True)

    assert result["suite_count"] == 2
    assert result["tests"] == 2


def test_pytest_testsuites_wrapper_may_omit_aggregate_counts(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    report = _write_junit(
        tmp_path / "pytest.xml",
        """<testsuites name="pytest tests">
  <testsuite name="pytest" tests="1" failures="0" errors="0" skipped="0">
    <testcase classname="cdc" name="positive"/>
  </testsuite>
</testsuites>
""",
    )

    result = evidence_module.junit_evidence(report, require_passed=True)

    assert result["tests"] == 1
    assert result["passed"] == 1


@pytest.mark.parametrize(
    "body,match",
    [
        (
            """<testsuite tests="2" failures="0" errors="0" skipped="0">
<testcase name="only"/></testsuite>""",
            "declared counts",
        ),
        (
            """<testsuite tests="1" failures="1" errors="0" skipped="0">
<testcase name="bad"><failure/></testcase></testsuite>""",
            "failures or errors",
        ),
        (
            """<testsuite tests="1" failures="0" errors="0" skipped="1">
<testcase name="none"><skipped/></testcase></testsuite>""",
            "all-skipped",
        ),
        (
            """<!DOCTYPE testsuite [<!ENTITY x "bad">]>
<testsuite tests="1" failures="0" errors="0" skipped="0">
<testcase name="&x;"/></testsuite>""",
            "DTD or entity",
        ),
    ],
)
def test_incomplete_or_nonpassing_junit_is_rejected(
    evidence_module: ModuleType,
    tmp_path: Path,
    body: str,
    match: str,
) -> None:
    report = _write_junit(tmp_path / "invalid.xml", body)

    with pytest.raises(evidence_module.AttestationError, match=match):
        evidence_module.junit_evidence(report, require_passed=True)


def test_passed_attestation_requires_junit(evidence_module: ModuleType) -> None:
    args = argparse.Namespace(
        test_result="passed",
        test_report=None,
        test_command="pytest -m e2e",
    )

    with pytest.raises(evidence_module.AttestationError, match="requires a complete JUnit"):
        evidence_module.test_evidence(args)


def test_json_evidence_rejects_duplicate_keys(evidence_module: ModuleType) -> None:
    with pytest.raises(evidence_module.AttestationError, match="duplicate key"):
        evidence_module.load_json('{"subject": 1, "subject": 2}')


def test_select_engine_rejects_non_podman(
    evidence_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(evidence_module.shutil, "which", lambda _value: "/usr/bin/docker")

    with pytest.raises(evidence_module.AttestationError, match="requires Podman"):
        evidence_module.select_engine("docker")


def test_image_inspection_requires_manifest_and_unambiguous_provenance_labels(
    evidence_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    document = {
        "Id": "2" * 64,
        "Digest": f"sha256:{'1' * 64}",
        "Os": "linux",
        "Architecture": "arm64",
        "RepoDigests": [],
        "Config": {"Labels": dict(evidence_module.REQUIRED_LABELS)},
    }
    monkeypatch.setattr(
        evidence_module,
        "run",
        lambda *_args, **_kwargs: argparse.Namespace(stdout=json.dumps([document]).encode()),
    )

    result = evidence_module.inspect_image("podman", "localhost/test")

    assert result["manifest_digest"] == f"sha256:{'1' * 64}"
    assert result["config_digest"] == f"sha256:{'2' * 64}"

    document["Config"]["Labels"]["io.pgviewkit.feldera.patch-commit"] = (
        evidence_module.CLASSIFIER_HUNK_PROVENANCE_COMMIT
    )
    with pytest.raises(evidence_module.AttestationError, match="ambiguous full-commit"):
        evidence_module.inspect_image("podman", "localhost/test")


def test_generate_subject_uses_manifest_not_config_digest(
    evidence_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    observation = _observation(evidence_module)
    captured: dict[str, Any] = {}
    monkeypatch.setattr(evidence_module, "select_engine", lambda _engine: "podman")
    monkeypatch.setattr(evidence_module, "observe", lambda *_args: observation)
    monkeypatch.setattr(evidence_module, "cyclonedx_sbom", lambda *_args: {"bomFormat": "x"})
    monkeypatch.setattr(
        evidence_module,
        "sbom_evidence",
        lambda *_args: {"document_sha256": "6" * 64},
    )
    monkeypatch.setattr(
        evidence_module,
        "test_evidence",
        lambda _args: {"result": "failed"},
    )
    monkeypatch.setattr(
        evidence_module,
        "atomic_write_json",
        lambda _path, value, _force: captured.update(value=value),
    )
    args = argparse.Namespace(
        engine="podman",
        context_dir=str(tmp_path),
        image="localhost/pgviewkit-feldera:test",
        sbom=str(tmp_path / "sbom.json"),
        test_result="failed",
        test_report=None,
        test_command="pytest -m e2e",
        output=str(tmp_path / "attestation.json"),
        force=False,
    )

    evidence_module.generate(args)

    assert captured["value"]["subject"] == [
        {
            "name": "localhost/pgviewkit-feldera:test",
            "digest": {"sha256": "1" * 64},
        }
    ]
    assert (
        captured["value"]["predicate"]["observation"]["image"]["config_digest"]
        == f"sha256:{'2' * 64}"
    )
    assert captured["value"]["predicate"]["applied_change"]["classifier_hunk_provenance"] == {
        "pull_request": "https://github.com/feldera/feldera/pull/6652",
        "commit": evidence_module.CLASSIFIER_HUNK_PROVENANCE_COMMIT,
        "commit_changed_file_count": 8,
        "full_commit_applied": False,
    }


def test_cyclonedx_sbom_is_deterministic_and_covers_inventories(
    evidence_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observation = _observation(evidence_module)
    os_release = b'ID=ubuntu\nVERSION_ID="24.04"\nNAME="Ubuntu"\n'
    monkeypatch.setattr(evidence_module, "image_file", lambda *_args: os_release)
    monkeypatch.setattr(
        evidence_module,
        "deb_inventory",
        lambda *_args: [
            {
                "name": "zlib1g",
                "version": "1:1.3.dfsg-3.1ubuntu2.1",
                "architecture": "arm64",
                "purl": (
                    "pkg:deb/ubuntu/zlib1g@1%3A1.3.dfsg-3.1ubuntu2.1?arch=arm64&distro=ubuntu-24.04"
                ),
            }
        ],
    )

    first = evidence_module.cyclonedx_sbom(
        "podman", "localhost/pgviewkit-feldera:test", observation
    )
    second = evidence_module.cyclonedx_sbom(
        "podman", "localhost/pgviewkit-feldera:test", observation
    )

    assert evidence_module.pretty_json_bytes(first) == evidence_module.pretty_json_bytes(second)
    assert first["bomFormat"] == "CycloneDX"
    assert first["specVersion"] == "1.6"
    assert "timestamp" not in first["metadata"]
    inventories = {
        property_["value"]
        for component in first["components"]
        for property_ in component.get("properties", [])
        if property_["name"] == "pgviewkit:inventory"
    }
    assert {
        "image-os-release",
        "runtime-application",
        "pinned-embedded-postgresql-input",
        "cargo-lock",
        "image-dpkg-status",
    } <= inventories
    container_properties = {
        property_["name"]: property_["value"]
        for property_ in first["metadata"]["component"]["properties"]
    }
    assert container_properties["pgviewkit:manifest-digest"] == f"sha256:{'1' * 64}"
    assert first["metadata"]["component"]["hashes"] == [{"alg": "SHA-256", "content": "1" * 64}]
    archive = next(
        component
        for component in first["components"]
        if component["name"] == "postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz"
    )
    assert archive["hashes"] == [
        {
            "alg": "SHA-256",
            "content": evidence_module.EXPECTED_POSTGRESQL_ARCHIVE_SHA256,
        }
    ]
    assert archive["externalReferences"] == [
        {
            "type": "distribution",
            "url": evidence_module.EXPECTED_POSTGRESQL_ARCHIVE_URL,
        }
    ]
    assert len({component["bom-ref"] for component in first["components"]}) == len(
        first["components"]
    )


def test_sbom_evidence_rejects_semantic_drift(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    expected = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "serialNumber": "urn:uuid:00000000-0000-5000-8000-000000000000",
        "metadata": {
            "component": {
                "properties": [
                    {
                        "name": "pgviewkit:manifest-digest",
                        "value": f"sha256:{'1' * 64}",
                    }
                ]
            }
        },
        "components": [],
    }
    changed = json.loads(json.dumps(expected))
    changed["specVersion"] = "1.5"
    path = tmp_path / "sbom.json"
    path.write_text(json.dumps(changed), encoding="utf-8")

    with pytest.raises(evidence_module.AttestationError, match=r"sbom\.specVersion"):
        evidence_module.sbom_evidence(path, expected, f"sha256:{'1' * 64}")


def test_verify_passed_evidence_requires_report(evidence_module: ModuleType) -> None:
    test = {
        "result": "passed",
        "command": "pytest -m e2e",
        "report_sha256": "7" * 64,
        "report_name": "report.xml",
        "junit": {"complete": True},
        "claim_basis": "operator-result-bound-to-complete-junit",
    }
    args = argparse.Namespace(require_passed=True, test_report=None)

    with pytest.raises(evidence_module.AttestationError, match="--test-report"):
        evidence_module._verify_test_evidence(test, args)


def test_verify_passed_evidence_rehashes_and_reparses_report(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    report = _write_junit(
        tmp_path / "report.xml",
        """<testsuite tests="1" failures="0" errors="0" skipped="0">
<testcase classname="cdc" name="positive"/></testsuite>""",
    )
    junit = evidence_module.junit_evidence(report, require_passed=True)
    test = {
        "result": "passed",
        "command": "pytest -m e2e",
        "report_sha256": hashlib.sha256(report.read_bytes()).hexdigest(),
        "report_name": "report.xml",
        "junit": junit,
        "claim_basis": "operator-result-bound-to-complete-junit",
    }
    args = argparse.Namespace(require_passed=True, test_report=str(report))

    evidence_module._verify_test_evidence(test, args)

    test["report_sha256"] = "7" * 64
    with pytest.raises(evidence_module.AttestationError, match="SHA-256 does not match"):
        evidence_module._verify_test_evidence(test, args)


def test_safe_evidence_outputs_are_confined_to_workspace_evidence(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    evidence = workspace / "evidence"
    evidence.mkdir(parents=True)

    result = evidence_module.safe_evidence_output(
        workspace,
        evidence,
        "evidence/nested/report.xml",
        ".xml",
    )

    assert result == evidence / "nested/report.xml"

    with pytest.raises(evidence_module.AttestationError, match="must resolve below"):
        evidence_module.safe_evidence_output(
            workspace,
            evidence,
            "../outside.xml",
            ".xml",
        )
    with pytest.raises(evidence_module.AttestationError, match=r"must be a \.json file"):
        evidence_module.safe_evidence_output(
            workspace,
            evidence,
            "evidence/report.xml",
            ".json",
        )


def test_safe_evidence_outputs_reject_symlinks(
    evidence_module: ModuleType,
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    evidence = workspace / "evidence"
    evidence.mkdir(parents=True)
    linked_output = evidence / "report.xml"
    linked_output.symlink_to(tmp_path / "outside.xml")

    with pytest.raises(evidence_module.AttestationError, match="must not be a symlink"):
        evidence_module.safe_evidence_output(
            workspace,
            evidence,
            str(linked_output),
            ".xml",
        )


def test_diagnostic_workflow_keeps_identity_public_and_uploads_complete_evidence() -> None:
    workflow = (REPOSITORY_ROOT / ".github/workflows/verified-positive.yml").read_text()

    assert workflow.startswith("name: Diagnostic Feldera CDC overlay (non-release)\n")
    assert "permissions:\n  contents: read" in workflow
    assert "actions: read" in workflow
    assert "packages: read" in workflow
    assert "runs-on: ubuntu-24.04-arm" in workflow
    assert "secrets." not in workflow
    assert workflow.count("actions/checkout@") == workflow.count("persist-credentials: false")
    assert "vars.PGVIEWKIT_E2E_EXPECTED_VERSION" in workflow
    assert "docker compose" not in workflow
    assert "podman compose" in workflow
    assert workflow.count("bash scripts/ci_podman_service.sh start") == 1
    assert workflow.count("bash scripts/ci_podman_service.sh stop") == 1
    assert workflow.index("bash scripts/ci_podman_service.sh start") < workflow.index(
        "run: ./scripts/run_verified_overlay_e2e.sh"
    )
    assert "if: always()\n        run: bash scripts/ci_podman_service.sh stop" in workflow
    matrix = re.search(r"matrix:\n        shard:\n(?P<items>(?:          - [^\n]+\n)+)", workflow)
    assert matrix is not None
    matrix_shards = tuple(
        line.removeprefix("          - ") for line in matrix.group("items").splitlines()
    )
    assert matrix_shards == verified_overlay_shards.SHARDS
    assert "max-parallel: 7" in workflow
    assert "PGVIEWKIT_E2E_TEST_SHARD: ${{ matrix.shard }}" in workflow
    assert "evidence/verified-positive-${{ matrix.shard }}.xml" in workflow
    assert "evidence/pgviewkit-feldera-overlay-${{ matrix.shard }}.cdx.json" in workflow
    assert "evidence/pgviewkit-feldera-overlay-${{ matrix.shard }}.attestation.json" in workflow
    assert "resolve-overlay:" in workflow
    assert "needs: resolve-overlay" in workflow
    assert "needs.resolve-overlay.outputs.image" in workflow
    assert workflow.index("scripts/validate_overlay_reference.py") < workflow.index(
        "podman pull --platform linux/arm64"
    )
    assert r"ghcr\.io/goodhamgupta/pgviewkit-feldera-test@sha256:[0-9a-f]{64}" in workflow
    assert "podman logout ghcr.io" in workflow
    assert "scripts/verify_overlay_shards.py verify-set evidence" in workflow
    assert "- verified_positive_shard" in workflow
    assert "merge-multiple: true" in workflow
    for shard in verified_overlay_shards.SHARDS:
        assert f"evidence/verified-positive-{shard}.xml" in workflow
        assert f"evidence/pgviewkit-feldera-overlay-{shard}.cdx.json" in workflow
        assert f"evidence/pgviewkit-feldera-overlay-{shard}.attestation.json" in workflow
    assert "always() && needs.resolve-overlay.result == 'success'" in workflow
    assert "needs.verified_positive_shard.result" in workflow
    assert "if: success()" in workflow
    assert workflow.count("run: ./scripts/run_verified_overlay_e2e.sh") == 1
    assert "attest-overlay.py" not in workflow
    assert "Upload shard failure diagnostics" in workflow


def test_ci_workflow_is_least_privilege_and_stock_e2e_is_native_arm64() -> None:
    workflow = (REPOSITORY_ROOT / ".github/workflows/ci.yml").read_text()

    assert "permissions:\n  contents: read" in workflow
    assert workflow.count("actions/checkout@") == workflow.count("persist-credentials: false")
    assert "docker compose" not in workflow
    assert workflow.count("podman compose") >= 6
    assert "scripts/project_version.py" in workflow
    assert "pgviewkit.__version__ == '${version}'" in workflow
    feldera_job = workflow.split("  feldera-e2e:", 1)[1]
    assert "runs-on: ubuntu-24.04-arm" in feldera_job


def test_verified_runner_preserves_properties_and_validates_new_junit() -> None:
    runner = (REPOSITORY_ROOT / "scripts/run_verified_overlay_e2e.sh").read_text()

    assert 'rm -f -- "${JUNIT_XML}" "${SBOM_JSON}" "${ATTESTATION_JSON}"' in runner
    assert "-o junit_family=legacy" in runner
    assert "validate-junit" in runner
    assert '"${ATTEST_TOOL}" sbom' in runner
    assert '"${ATTEST_TOOL}" generate' in runner
    assert '"${ATTEST_TOOL}" verify' in runner
    assert "PGVIEWKIT_E2E_SBOM_JSON" in runner
    assert "PGVIEWKIT_E2E_ATTESTATION_JSON" in runner
    assert "resolve-output" in runner
    assert "--require-passed" in runner
    assert 'readonly TEST_SHARD="${PGVIEWKIT_E2E_TEST_SHARD:-all}"' in runner
    assert 'readonly SHARD_MANIFEST="${ROOT_DIR}/scripts/verified_overlay_shards.py"' in runner
    assert (
        'readonly SHARD_EVIDENCE_VERIFIER="${ROOT_DIR}/scripts/verify_overlay_shards.py"' in runner
    )
    assert 'uv_python "${SHARD_MANIFEST}" "${TEST_SHARD}"' in runner
    assert "TEST_TARGETS=()" in runner
    assert 'pytest "${TEST_TARGETS[@]}" -m e2e' in runner
    assert "--durations=20" in runner
    assert 'uv_python "${SHARD_EVIDENCE_VERIFIER}" validate-junit' in runner
    assert '--shard "${TEST_SHARD}"' in runner
    assert "PGVIEWKIT_E2E_TEST_SHARD=${TEST_SHARD}" in runner
    assert "verified-positive-${TEST_SHARD}.containers.log" in runner


def test_overlay_labels_distinguish_package_source_from_upstream_source(
    evidence_module: ModuleType,
) -> None:
    dockerfile = (
        REPOSITORY_ROOT / "tests/infra/feldera-0.324.0-cdc-classifier/Dockerfile"
    ).read_text(encoding="utf-8")

    assert (
        'org.opencontainers.image.source="https://github.com/goodhamgupta/pgviewset"' in dockerfile
    )
    assert 'io.pgviewkit.feldera.upstream-source="https://github.com/feldera/feldera"' in dockerfile
    assert evidence_module.REQUIRED_LABELS["org.opencontainers.image.source"] == (
        "https://github.com/goodhamgupta/pgviewset"
    )
    assert evidence_module.REQUIRED_LABELS["io.pgviewkit.feldera.upstream-source"] == (
        "https://github.com/feldera/feldera"
    )


def test_verified_shards_cover_every_positive_e2e_module() -> None:
    e2e_modules = {
        path.relative_to(REPOSITORY_ROOT).as_posix()
        for path in (REPOSITORY_ROOT / "tests" / "e2e").glob("test_*.py")
        if "@pytest.mark.e2e" in path.read_text(encoding="utf-8")
    }

    assert e2e_modules == {
        "tests/e2e/test_chinook_cdc.py",
        "tests/e2e/test_dbsp_tutorial.py",
    }
    manifested_modules = {
        node_id.partition("::")[0] for node_id in verified_overlay_shards.ALL_EXPECTED_NODE_IDS
    }
    assert manifested_modules == e2e_modules


def test_atomic_completion_v2_patch_set_is_frozen_and_consistent(
    v2_evidence_module: ModuleType,
) -> None:
    context = V2_MODULE_PATH.parent
    classifier = context / "postgres-cdc-classifier.patch"
    completion = context / "postgres-cdc-atomic-completion.patch"
    lock = json.loads((context / "provenance.lock.json").read_text(encoding="utf-8"))

    assert hashlib.sha256(classifier.read_bytes()).hexdigest() == (
        v2_evidence_module.CLASSIFIER_PATCH_SHA256
    )
    assert hashlib.sha256(completion.read_bytes()).hexdigest() == (
        v2_evidence_module.COMPLETION_PATCH_SHA256
    )
    assert v2_evidence_module.patch_set_evidence() == {
        "canonicalization": v2_evidence_module.PATCH_SET_CANONICALIZATION,
        "sha256": f"sha256:{v2_evidence_module.PATCH_SET_SHA256}",
        "patch_count": 2,
        "ordered_patches": [
            {
                "name": item["name"],
                "sha256": f"sha256:{item['sha256']}",
            }
            for item in v2_evidence_module.ORDERED_PATCHES
        ],
    }
    assert lock["expected_inputs"]["patch_set"]["sha256"] == (v2_evidence_module.PATCH_SET_SHA256)
    assert lock["expected_inputs"]["patch_set"]["ordered_patches"] == list(
        v2_evidence_module.ORDERED_PATCHES
    )
    assert lock["expected_inputs"]["files"][v2_evidence_module.COMPLETION_SOURCE_PATH] == {
        "pre_patch_sha256": v2_evidence_module.EXPECTED_COMPLETION_SOURCE_PRE_SHA256,
        "post_patch_sha256": v2_evidence_module.EXPECTED_COMPLETION_SOURCE_POST_SHA256,
    }
    numstat = subprocess.run(
        ["git", "apply", "--numstat", "--", str(completion)],
        cwd=REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert numstat == f"551\t84\t{v2_evidence_module.COMPLETION_SOURCE_PATH}"


def test_atomic_completion_v2_identity_rejects_legacy_patch_label(
    v2_evidence_module: ModuleType,
) -> None:
    assert v2_evidence_module.BUILD_ID == "pgviewkit-test-postgres-cdc-atomic-completion-v2"
    assert v2_evidence_module.PREDICATE_SCHEMA_VERSION == 3
    assert v2_evidence_module.PREDICATE_TYPE.endswith("/v3")
    assert "io.pgviewkit.feldera.patch-sha256" not in v2_evidence_module.REQUIRED_LABELS
    assert v2_evidence_module.REQUIRED_LABELS["io.pgviewkit.feldera.patch-count"] == "2"
    assert (
        v2_evidence_module.REQUIRED_LABELS["io.pgviewkit.feldera.completion-patch-sha256"]
        == f"sha256:{v2_evidence_module.COMPLETION_PATCH_SHA256}"
    )


def test_atomic_completion_v2_attestation_keeps_narrow_diagnostic_claims(
    v2_evidence_module: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    observation = _observation(v2_evidence_module)
    captured: dict[str, Any] = {}
    monkeypatch.setattr(v2_evidence_module, "select_engine", lambda _engine: "podman")
    monkeypatch.setattr(v2_evidence_module, "observe", lambda *_args: observation)
    monkeypatch.setattr(v2_evidence_module, "cyclonedx_sbom", lambda *_args: {"bomFormat": "x"})
    monkeypatch.setattr(
        v2_evidence_module,
        "sbom_evidence",
        lambda *_args: {"document_sha256": "6" * 64},
    )
    monkeypatch.setattr(
        v2_evidence_module,
        "test_evidence",
        lambda _args: {"result": "failed"},
    )
    monkeypatch.setattr(
        v2_evidence_module,
        "atomic_write_json",
        lambda _path, value, _force: captured.update(value=value),
    )
    args = argparse.Namespace(
        engine="podman",
        context_dir=str(tmp_path),
        image="localhost/pgviewkit-feldera:test",
        sbom=str(tmp_path / "sbom.json"),
        test_result="failed",
        test_report=None,
        test_command="pytest -m e2e",
        output=str(tmp_path / "attestation.json"),
        force=False,
    )

    v2_evidence_module.generate(args)

    predicate = captured["value"]["predicate"]
    assert predicate["schema_version"] == 3
    assert predicate["patch_set"] == v2_evidence_module.patch_set_evidence()
    assert predicate["applied_changes"] == v2_evidence_module.applied_changes_evidence()
    completion_change = predicate["applied_changes"][1]
    assert (
        "correct acknowledgement-frontier binding under output lag"
        in completion_change["excluded_claims"]
    )
    assert any("known-incomplete" in item for item in predicate["limitations"])
    assert predicate["production_eligible"] is False
