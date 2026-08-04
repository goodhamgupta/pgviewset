from __future__ import annotations

import hashlib
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
from scripts import verified_overlay_shards, verify_overlay_shards

MANIFEST_HEX = "1" * 64
OVERLAY_IMAGE = f"ghcr.io/goodhamgupta/pgviewkit-feldera-test@sha256:{MANIFEST_HEX}"
CaseIdentity = tuple[str, str, str]


def _json_bytes(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def _junit_bytes(
    shard: str,
    *,
    cases: tuple[CaseIdentity, ...] | None = None,
    outcomes: dict[int, str] | None = None,
) -> bytes:
    selected = verified_overlay_shards.expected_junit_cases(shard) if cases is None else cases
    terminal = {} if outcomes is None else outcomes
    counts = {"failures": 0, "errors": 0, "skipped": 0}
    root = ET.Element("testsuites", {"name": "pytest tests"})
    suite = ET.SubElement(
        root,
        "testsuite",
        {
            "name": "pytest",
            "tests": str(len(selected)),
            "failures": "0",
            "errors": "0",
            "skipped": "0",
        },
    )
    for index, (file_name, classname, name) in enumerate(selected):
        testcase = ET.SubElement(
            suite,
            "testcase",
            {"file": file_name, "classname": classname, "name": name, "time": "0.001"},
        )
        outcome = terminal.get(index)
        if outcome is not None:
            if outcome not in counts:
                raise ValueError(f"unsupported JUnit outcome: {outcome}")
            counts[outcome] += 1
            ET.SubElement(testcase, outcome)
    for name, value in counts.items():
        suite.set(name, str(value))
    return ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"


def _write_evidence_set(root: Path) -> None:
    root.mkdir()
    tool = verify_overlay_shards._load_attestation_tool()
    manifest_digest = f"sha256:{MANIFEST_HEX}"
    sbom = {
        "bomFormat": "CycloneDX",
        "specVersion": tool.CYCLONEDX_SPEC_VERSION,
        "serialNumber": "urn:uuid:00000000-0000-5000-8000-000000000000",
        "metadata": {
            "component": {
                "hashes": [{"alg": "SHA-256", "content": MANIFEST_HEX}],
                "properties": [{"name": "pgviewkit:manifest-digest", "value": manifest_digest}],
            }
        },
        "components": [],
    }
    sbom_bytes = _json_bytes(sbom)
    sbom_sha256 = hashlib.sha256(sbom_bytes).hexdigest()
    sbom_evidence = {
        "format": "CycloneDX",
        "spec_version": tool.CYCLONEDX_SPEC_VERSION,
        "document_name": "unused-and-replaced-per-shard",
        "document_sha256": sbom_sha256,
        "serial_number": sbom["serialNumber"],
        "subject_manifest_digest": manifest_digest,
        "component_count": 1,
        "inventory_scope": (
            "oci-manifest,os-release,dpkg-status,runtime-binary,cargo-lock,"
            "embedded-postgresql,overlay-patches"
        ),
    }
    observation = {
        "image": {
            "reference": verify_overlay_shards.LOCAL_IMAGE_REFERENCE,
            "manifest_digest": manifest_digest,
            "config_digest": f"sha256:{'2' * 64}",
            "platform": verify_overlay_shards.EXPECTED_PLATFORM,
            "labels": dict(tool.REQUIRED_LABELS),
        },
        "runtime_binary": {"sha256": "3" * 64},
    }

    for shard in verify_overlay_shards.SHARDS:
        junit_name = f"verified-positive-{shard}.xml"
        sbom_name = f"pgviewkit-feldera-overlay-{shard}.cdx.json"
        attestation_name = f"pgviewkit-feldera-overlay-{shard}.attestation.json"
        junit_path = root / junit_name
        junit_bytes = _junit_bytes(shard)
        junit_path.write_bytes(junit_bytes)
        (root / sbom_name).write_bytes(sbom_bytes)
        recorded_sbom = {**sbom_evidence, "document_name": sbom_name}
        statement = {
            "_type": "https://in-toto.io/Statement/v1",
            "subject": [
                {
                    "name": verify_overlay_shards.LOCAL_IMAGE_REFERENCE,
                    "digest": {"sha256": MANIFEST_HEX},
                }
            ],
            "predicateType": tool.PREDICATE_TYPE,
            "predicate": {
                "schema_version": verify_overlay_shards.EXPECTED_PREDICATE_SCHEMA_VERSION,
                "build_id": tool.BUILD_ID,
                "production_eligible": False,
                "observation": observation,
                "sbom": recorded_sbom,
                "test": {
                    "result": "passed",
                    "command": (
                        "PGVIEWKIT_ENABLE_TEST_OVERLAY=1 "
                        f"PGVIEWKIT_E2E_TEST_SHARD={shard} "
                        "./scripts/run_verified_overlay_e2e.sh"
                    ),
                    "report_name": junit_name,
                    "report_sha256": hashlib.sha256(junit_bytes).hexdigest(),
                    "junit": tool.junit_evidence(junit_path, require_passed=True),
                    "claim_basis": "operator-result-bound-to-complete-junit",
                },
            },
        }
        (root / attestation_name).write_bytes(_json_bytes(statement))


def _attestation(root: Path, shard: str) -> tuple[Path, dict[str, Any]]:
    path = root / f"pgviewkit-feldera-overlay-{shard}.attestation.json"
    return path, json.loads(path.read_text(encoding="utf-8"))


def test_complete_exact_shards_are_verified(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)

    verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)


def test_wrong_repository_or_digest_is_rejected(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="overlay image must be"):
        verify_overlay_shards.verify_evidence_set(
            evidence,
            f"ghcr.io/other/pgviewkit-feldera-test@sha256:{MANIFEST_HEX}",
        )
    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="manifest digest"):
        verify_overlay_shards.verify_evidence_set(
            evidence,
            f"ghcr.io/goodhamgupta/pgviewkit-feldera-test@sha256:{'4' * 64}",
        )


def test_shards_must_record_the_same_image_identity(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)
    path, statement = _attestation(evidence, "dbsp-t12")
    statement["predicate"]["observation"]["image"]["config_digest"] = f"sha256:{'9' * 64}"
    path.write_bytes(_json_bytes(statement))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="same immutable image"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)


def test_shard_command_is_enforced(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)
    path, statement = _attestation(evidence, "chinook")
    statement["predicate"]["test"]["command"] = statement["predicate"]["test"]["command"].replace(
        "chinook", "dbsp-t12"
    )
    path.write_bytes(_json_bytes(statement))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="shard command"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)


@pytest.mark.parametrize("unexpected", [True, False])
def test_exact_inventory_rejects_extra_or_missing_shard_files(
    tmp_path: Path, unexpected: bool
) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)
    if unexpected:
        (evidence / "unexpected.txt").write_text("extra", encoding="utf-8")
    else:
        (evidence / "verified-positive-dbsp-t11.xml").unlink()

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="inventory mismatch"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)


def test_exact_junit_accepts_one_shard_and_the_complete_union(tmp_path: Path) -> None:
    one = tmp_path / "one.xml"
    one.write_bytes(_junit_bytes("dbsp-safe"))
    verify_overlay_shards.validate_junit_report(one, "dbsp-safe")

    all_cases = tmp_path / "all.xml"
    all_cases.write_bytes(_junit_bytes("all"))
    verify_overlay_shards.validate_junit_report(all_cases, "all")


@pytest.mark.parametrize(
    ("cases", "match"),
    [
        (
            verified_overlay_shards.expected_junit_cases("dbsp-safe")[1:],
            "testcase identity mismatch",
        ),
        (
            (
                *verified_overlay_shards.expected_junit_cases("dbsp-safe"),
                ("tests/e2e/extra.py", "tests.e2e.extra", "test_extra"),
            ),
            "testcase identity mismatch",
        ),
        (
            verified_overlay_shards.expected_junit_cases("dbsp-safe")
            + verified_overlay_shards.expected_junit_cases("dbsp-safe")[:1],
            "duplicate testcase identities",
        ),
        (
            (
                (
                    "tests/e2e/wrong.py",
                    verified_overlay_shards.expected_junit_cases("chinook")[0][1],
                    verified_overlay_shards.expected_junit_cases("chinook")[0][2],
                ),
            ),
            "testcase identity mismatch",
        ),
    ],
)
def test_exact_junit_rejects_missing_extra_duplicate_or_wrong_cases(
    tmp_path: Path,
    cases: tuple[CaseIdentity, ...],
    match: str,
) -> None:
    report = tmp_path / "report.xml"
    shard = "chinook" if len(cases) == 1 and cases[0][0].endswith("wrong.py") else "dbsp-safe"
    report.write_bytes(_junit_bytes(shard, cases=cases))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match=match):
        verify_overlay_shards.validate_junit_report(report, shard)


def test_exact_junit_rejects_a_skipped_required_case(tmp_path: Path) -> None:
    report = tmp_path / "report.xml"
    report.write_bytes(_junit_bytes("dbsp-safe", outcomes={0: "skipped"}))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="were not passed"):
        verify_overlay_shards.validate_junit_report(report, "dbsp-safe")
