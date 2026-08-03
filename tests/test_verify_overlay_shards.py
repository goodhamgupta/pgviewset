from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from scripts import verify_overlay_shards

MANIFEST_HEX = "1" * 64
OVERLAY_IMAGE = f"ghcr.io/goodhamgupta/pgviewkit-feldera-test@sha256:{MANIFEST_HEX}"


def _json_bytes(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def _write_evidence_set(root: Path) -> None:
    root.mkdir()
    tool = verify_overlay_shards._load_attestation_tool()
    manifest_digest = f"sha256:{MANIFEST_HEX}"
    junit_bytes = (
        b'<testsuite tests="1" failures="0" errors="0" skipped="0">'
        b'<testcase classname="cdc" name="positive"/></testsuite>\n'
    )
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
            "oci-manifest,os-release,dpkg-status,runtime-binary,cargo-lock,embedded-postgresql"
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
    junit_evidence = {
        "format": "junit-xml",
        "complete": True,
        "suite_count": 1,
        "tests": 1,
        "failures": 0,
        "errors": 0,
        "skipped": 0,
        "executed": 1,
        "passed": 1,
    }

    for shard in verify_overlay_shards.SHARDS:
        junit_name = f"verified-positive-{shard}.xml"
        sbom_name = f"pgviewkit-feldera-overlay-{shard}.cdx.json"
        attestation_name = f"pgviewkit-feldera-overlay-{shard}.attestation.json"
        (root / junit_name).write_bytes(junit_bytes)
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
                "schema_version": 2,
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
                    "junit": junit_evidence,
                    "claim_basis": "operator-result-bound-to-complete-junit",
                },
            },
        }
        (root / attestation_name).write_bytes(_json_bytes(statement))


def _attestation(root: Path, shard: str) -> tuple[Path, dict[str, Any]]:
    path = root / f"pgviewkit-feldera-overlay-{shard}.attestation.json"
    return path, json.loads(path.read_text(encoding="utf-8"))


def test_complete_complementary_shards_are_verified(tmp_path: Path) -> None:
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
    path, statement = _attestation(evidence, "dbsp-tutorial")
    statement["predicate"]["observation"]["image"]["config_digest"] = f"sha256:{'9' * 64}"
    path.write_bytes(_json_bytes(statement))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="same immutable image"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)


def test_shard_command_and_exact_inventory_are_enforced(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence"
    _write_evidence_set(evidence)
    path, statement = _attestation(evidence, "chinook")
    statement["predicate"]["test"]["command"] = statement["predicate"]["test"]["command"].replace(
        "chinook", "dbsp-tutorial"
    )
    path.write_bytes(_json_bytes(statement))

    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="shard command"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)

    path, statement = _attestation(evidence, "chinook")
    statement["predicate"]["test"]["command"] = statement["predicate"]["test"]["command"].replace(
        "dbsp-tutorial", "chinook"
    )
    path.write_bytes(_json_bytes(statement))
    (evidence / "unexpected.txt").write_text("extra", encoding="utf-8")
    with pytest.raises(verify_overlay_shards.EvidenceSetError, match="inventory mismatch"):
        verify_overlay_shards.verify_evidence_set(evidence, OVERLAY_IMAGE)
