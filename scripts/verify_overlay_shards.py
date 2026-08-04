"""Validate exact JUnit identities and a complete overlay evidence set."""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path
from types import ModuleType
from typing import Any

if __package__:
    from scripts.verified_overlay_shards import SHARDS, expected_junit_cases
else:
    from verified_overlay_shards import SHARDS, expected_junit_cases

ROOT = Path(__file__).resolve().parents[1]
ATTESTATION_TOOL = (
    ROOT / "tests" / "infra" / "feldera-0.324.0-cdc-atomic-completion-v2" / "attest-overlay.py"
)
OVERLAY_REPOSITORY = "ghcr.io/goodhamgupta/pgviewkit-feldera-test"
OVERLAY_REFERENCE_RE = re.compile(
    rf"{re.escape(OVERLAY_REPOSITORY)}@sha256:(?P<digest>[0-9a-f]{{64}})"
)
LOCAL_IMAGE_REFERENCE = "localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2"
EXPECTED_BUILD_ID = "pgviewkit-test-postgres-cdc-atomic-completion-v2"
EXPECTED_STATEMENT_TYPE = "https://in-toto.io/Statement/v1"
EXPECTED_PREDICATE_TYPE = "https://pgviewkit.dev/attestation/feldera-test-overlay/v3"
EXPECTED_PREDICATE_SCHEMA_VERSION = 3
EXPECTED_PLATFORM = "linux/arm64"
MAX_JSON_BYTES = 64 * 1024 * 1024


class EvidenceSetError(RuntimeError):
    """Raised when shard evidence is incomplete, inconsistent, or malformed."""


def _local_name(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def validate_junit_cases(junit_path: Path, shard: str) -> tuple[tuple[str, str, str], ...]:
    """Require exactly the source-controlled passed test cases for ``shard``."""

    try:
        expected = expected_junit_cases(shard)
    except ValueError as error:
        raise EvidenceSetError(str(error)) from error
    try:
        root = ET.fromstring(junit_path.read_bytes())
    except (OSError, ET.ParseError) as error:
        raise EvidenceSetError(
            f"{junit_path.name}: cannot read exact JUnit cases: {error}"
        ) from error

    actual: list[tuple[str, str, str]] = []
    non_passed: list[tuple[str, str, str]] = []
    for testcase in (element for element in root.iter() if _local_name(element) == "testcase"):
        file_name = testcase.get("file")
        classname = testcase.get("classname")
        name = testcase.get("name")
        if not file_name or not classname or not name:
            raise EvidenceSetError(
                f"{junit_path.name}: every testcase must declare non-empty "
                "file, classname, and name"
            )
        typed_identity = (file_name, classname, name)
        actual.append(typed_identity)
        if any(_local_name(outcome) in {"failure", "error", "skipped"} for outcome in testcase):
            non_passed.append(typed_identity)

    duplicates = sorted(identity for identity, count in Counter(actual).items() if count > 1)
    if duplicates:
        raise EvidenceSetError(f"{junit_path.name}: duplicate testcase identities: {duplicates}")
    if non_passed:
        raise EvidenceSetError(
            f"{junit_path.name}: required testcases were not passed: {sorted(non_passed)}"
        )
    actual_set = set(actual)
    expected_set = set(expected)
    if actual_set != expected_set or len(actual) != len(expected):
        missing = sorted(expected_set - actual_set)
        unexpected = sorted(actual_set - expected_set)
        raise EvidenceSetError(
            f"{junit_path.name}: testcase identity mismatch; "
            f"missing={missing}, unexpected={unexpected}"
        )
    return tuple(actual)


def validate_junit_report(junit_path: Path, shard: str) -> None:
    """Validate aggregate counts and exact passed identities for one report."""

    attestation_tool = _load_attestation_tool()
    try:
        attestation_tool.junit_evidence(junit_path, require_passed=True)
    except (
        ValueError,
        attestation_tool.AttestationError,
        attestation_tool.ET.ParseError,
    ) as error:
        raise EvidenceSetError(f"{junit_path.name}: {error}") from error
    validate_junit_cases(junit_path, shard)


def _load_attestation_tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("pgviewkit_overlay_attestation", ATTESTATION_TOOL)
    if spec is None or spec.loader is None:
        raise EvidenceSetError(f"cannot load attestation verifier: {ATTESTATION_TOOL}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load_json(path: Path, attestation_tool: ModuleType) -> dict[str, Any]:
    size = path.stat().st_size
    if size == 0:
        raise EvidenceSetError(f"evidence file is empty: {path.name}")
    if size > MAX_JSON_BYTES:
        raise EvidenceSetError(
            f"evidence file exceeds the {MAX_JSON_BYTES}-byte limit: {path.name}"
        )
    try:
        document = attestation_tool.load_json(path.read_bytes())
    except (ValueError, attestation_tool.AttestationError) as error:
        raise EvidenceSetError(f"invalid JSON evidence {path.name}: {error}") from error
    if not isinstance(document, dict):
        raise EvidenceSetError(f"JSON evidence root is not an object: {path.name}")
    return document


def _properties(component: Any, path: str) -> dict[str, str]:
    if not isinstance(component, dict):
        raise EvidenceSetError(f"{path} is not an object")
    raw_properties = component.get("properties")
    if not isinstance(raw_properties, list):
        raise EvidenceSetError(f"{path}.properties is not a list")
    properties: dict[str, str] = {}
    for index, item in enumerate(raw_properties):
        if not isinstance(item, dict):
            raise EvidenceSetError(f"{path}.properties[{index}] is not an object")
        name = item.get("name")
        value = item.get("value")
        if not isinstance(name, str) or not isinstance(value, str):
            raise EvidenceSetError(f"{path}.properties[{index}] is not a string property")
        if name in properties:
            raise EvidenceSetError(f"{path}.properties repeats {name!r}")
        properties[name] = value
    return properties


def _require_exact_inventory(evidence_dir: Path) -> dict[str, Path]:
    if not evidence_dir.is_dir() or evidence_dir.is_symlink():
        raise EvidenceSetError(f"evidence directory is not a real directory: {evidence_dir}")
    expected = {f"verified-positive-{shard}.xml" for shard in SHARDS} | {
        f"pgviewkit-feldera-overlay-{shard}.{suffix}"
        for shard in SHARDS
        for suffix in ("cdx.json", "attestation.json")
    }
    entries = list(evidence_dir.iterdir())
    invalid = sorted(
        entry.name
        for entry in entries
        if not entry.is_file() or entry.is_symlink() or entry.stat().st_size == 0
    )
    if invalid:
        raise EvidenceSetError(f"evidence entries must be non-empty regular files: {invalid}")
    actual = {entry.name: entry for entry in entries}
    if set(actual) != expected:
        missing = sorted(expected - set(actual))
        unexpected = sorted(set(actual) - expected)
        raise EvidenceSetError(
            f"evidence inventory mismatch; missing={missing}, unexpected={unexpected}"
        )
    return actual


def _validate_sbom(
    document: dict[str, Any],
    path: Path,
    manifest_digest: str,
    attestation_tool: ModuleType,
) -> dict[str, Any]:
    if document.get("bomFormat") != "CycloneDX":
        raise EvidenceSetError(f"{path.name}: unsupported SBOM format")
    if document.get("specVersion") != attestation_tool.CYCLONEDX_SPEC_VERSION:
        raise EvidenceSetError(f"{path.name}: unsupported CycloneDX version")
    metadata = document.get("metadata")
    if not isinstance(metadata, dict):
        raise EvidenceSetError(f"{path.name}: SBOM metadata is missing")
    component = metadata.get("component")
    properties = _properties(component, f"{path.name}.metadata.component")
    if properties.get("pgviewkit:manifest-digest") != manifest_digest:
        raise EvidenceSetError(f"{path.name}: SBOM manifest digest does not match")
    manifest_hex = manifest_digest.removeprefix("sha256:")
    hashes = component.get("hashes")
    if (
        not isinstance(hashes, list)
        or {
            "alg": "SHA-256",
            "content": manifest_hex,
        }
        not in hashes
    ):
        raise EvidenceSetError(f"{path.name}: SBOM subject SHA-256 does not match")
    try:
        return attestation_tool.sbom_evidence(path, document, manifest_digest)
    except attestation_tool.AttestationError as error:
        raise EvidenceSetError(f"{path.name}: {error}") from error


def _validate_shard(
    shard: str,
    files: dict[str, Path],
    manifest_digest: str,
    attestation_tool: ModuleType,
) -> dict[str, Any]:
    junit_path = files[f"verified-positive-{shard}.xml"]
    sbom_path = files[f"pgviewkit-feldera-overlay-{shard}.cdx.json"]
    attestation_path = files[f"pgviewkit-feldera-overlay-{shard}.attestation.json"]

    try:
        junit = attestation_tool.junit_evidence(junit_path, require_passed=True)
    except (
        ValueError,
        attestation_tool.AttestationError,
        attestation_tool.ET.ParseError,
    ) as error:
        raise EvidenceSetError(f"{junit_path.name}: {error}") from error
    junit_cases = validate_junit_cases(junit_path, shard)
    sbom_document = _load_json(sbom_path, attestation_tool)
    sbom_evidence = _validate_sbom(
        sbom_document,
        sbom_path,
        manifest_digest,
        attestation_tool,
    )
    statement = _load_json(attestation_path, attestation_tool)

    if statement.get("_type") != EXPECTED_STATEMENT_TYPE:
        raise EvidenceSetError(f"{attestation_path.name}: unsupported statement type")
    if attestation_tool.PREDICATE_TYPE != EXPECTED_PREDICATE_TYPE:
        raise EvidenceSetError("attestation verifier exposes an unsupported predicate type")
    if statement.get("predicateType") != EXPECTED_PREDICATE_TYPE:
        raise EvidenceSetError(f"{attestation_path.name}: unsupported predicate type")
    expected_subject = [
        {
            "name": LOCAL_IMAGE_REFERENCE,
            "digest": {"sha256": manifest_digest.removeprefix("sha256:")},
        }
    ]
    if statement.get("subject") != expected_subject:
        raise EvidenceSetError(f"{attestation_path.name}: subject image or digest does not match")

    predicate = statement.get("predicate")
    if not isinstance(predicate, dict):
        raise EvidenceSetError(f"{attestation_path.name}: predicate is missing")
    if predicate.get("schema_version") != EXPECTED_PREDICATE_SCHEMA_VERSION:
        raise EvidenceSetError(f"{attestation_path.name}: unsupported predicate schema")
    if attestation_tool.BUILD_ID != EXPECTED_BUILD_ID:
        raise EvidenceSetError("attestation verifier exposes an unsupported build identity")
    if predicate.get("build_id") != EXPECTED_BUILD_ID:
        raise EvidenceSetError(f"{attestation_path.name}: build identity does not match")
    if predicate.get("production_eligible") is not False:
        raise EvidenceSetError(f"{attestation_path.name}: image is not test-only")

    observation = predicate.get("observation")
    if not isinstance(observation, dict):
        raise EvidenceSetError(f"{attestation_path.name}: observation is missing")
    image = observation.get("image")
    if not isinstance(image, dict):
        raise EvidenceSetError(f"{attestation_path.name}: image observation is missing")
    if image.get("reference") != LOCAL_IMAGE_REFERENCE:
        raise EvidenceSetError(f"{attestation_path.name}: local image identity does not match")
    if image.get("manifest_digest") != manifest_digest:
        raise EvidenceSetError(f"{attestation_path.name}: manifest digest does not match")
    if image.get("platform") != EXPECTED_PLATFORM:
        raise EvidenceSetError(f"{attestation_path.name}: platform identity does not match")
    labels = image.get("labels")
    if not isinstance(labels, dict):
        raise EvidenceSetError(f"{attestation_path.name}: image labels are missing")
    for name, expected in attestation_tool.REQUIRED_LABELS.items():
        if labels.get(name) != expected:
            raise EvidenceSetError(f"{attestation_path.name}: image label {name!r} does not match")

    recorded_sbom = predicate.get("sbom")
    try:
        attestation_tool.compare_observation(
            recorded_sbom,
            sbom_evidence,
            f"{attestation_path.name}.predicate.sbom",
        )
    except attestation_tool.AttestationError as error:
        raise EvidenceSetError(str(error)) from error

    test = predicate.get("test")
    if not isinstance(test, dict):
        raise EvidenceSetError(f"{attestation_path.name}: test evidence is missing")
    expected_command = (
        "PGVIEWKIT_ENABLE_TEST_OVERLAY=1 "
        f"PGVIEWKIT_E2E_TEST_SHARD={shard} ./scripts/run_verified_overlay_e2e.sh"
    )
    expected_test_fields = {
        "result": "passed",
        "command": expected_command,
        "report_name": junit_path.name,
        "report_sha256": _sha256(junit_path),
        "junit": junit,
        "claim_basis": "operator-result-bound-to-complete-junit",
    }
    if test != expected_test_fields:
        raise EvidenceSetError(
            f"{attestation_path.name}: shard command or JUnit binding does not match"
        )
    return {
        "observation": observation,
        "sbom_sha256": _sha256(sbom_path),
        "manifest_digest": manifest_digest,
        "junit_cases": junit_cases,
    }


def verify_evidence_set(evidence_dir: Path, overlay_image: str) -> None:
    match = OVERLAY_REFERENCE_RE.fullmatch(overlay_image)
    if match is None:
        raise EvidenceSetError(
            f"overlay image must be {OVERLAY_REPOSITORY}@sha256:<64 lowercase hex>"
        )
    manifest_digest = f"sha256:{match.group('digest')}"
    files = _require_exact_inventory(evidence_dir)
    attestation_tool = _load_attestation_tool()
    verified = {
        shard: _validate_shard(shard, files, manifest_digest, attestation_tool) for shard in SHARDS
    }
    baseline = verified[SHARDS[0]]
    for shard in SHARDS[1:]:
        current = verified[shard]
        if baseline["observation"] != current["observation"]:
            raise EvidenceSetError("shards do not record the same immutable image observation")
        if baseline["sbom_sha256"] != current["sbom_sha256"]:
            raise EvidenceSetError("shards do not record the same deterministic image SBOM")

    observed_cases = tuple(
        identity for shard in SHARDS for identity in verified[shard]["junit_cases"]
    )
    expected_cases = tuple(identity for shard in SHARDS for identity in expected_junit_cases(shard))
    if observed_cases != expected_cases or len(observed_cases) != len(set(observed_cases)):
        raise EvidenceSetError(
            "shard testcase identities are not the exact disjoint positive manifest"
        )


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    subparsers = result.add_subparsers(dest="command", required=True)
    verify_set = subparsers.add_parser("verify-set", help="validate the complete evidence set")
    verify_set.add_argument("evidence_dir", type=Path)
    verify_set.add_argument("--overlay-image", required=True)
    validate_junit = subparsers.add_parser(
        "validate-junit", help="validate one shard's exact JUnit testcase identities"
    )
    validate_junit.add_argument("junit_path", type=Path)
    validate_junit.add_argument("--shard", required=True, choices=("all", *SHARDS))
    return result


def main() -> int:
    args = parser().parse_args()
    try:
        if args.command == "validate-junit":
            validate_junit_report(args.junit_path.absolute(), args.shard)
            print(f"verified exact passed JUnit cases for shard {args.shard}")
            return 0
        verify_evidence_set(args.evidence_dir.absolute(), args.overlay_image)
    except EvidenceSetError as error:
        print(f"overlay shard evidence rejected: {error}", file=sys.stderr)
        return 1
    print(f"verified complete overlay shard evidence for {args.overlay_image}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
