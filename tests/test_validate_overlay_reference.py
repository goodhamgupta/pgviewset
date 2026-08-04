from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from scripts.validate_overlay_reference import ReferenceValidationError, validate_reference

BUILD_ID = "pgviewkit-test-postgres-cdc-atomic-completion-v2"
REPOSITORY = "ghcr.io/goodhamgupta/pgviewkit-feldera-test"
DIGEST = f"sha256:{'1' * 64}"
IMAGE = f"{REPOSITORY}@{DIGEST}"
HISTORICAL_V1_BUILD_ID = "pgviewkit-test-postgres-cdc-classifier-v1"
HISTORICAL_V1_DIGEST = "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2"
ROOT = Path(__file__).resolve().parents[1]
COMMITTED_LOCK = ROOT / "tests" / "infra" / "feldera-known-broken-images.json"
REAL_CAPABILITIES = ROOT / "python" / "pgviewkit" / "capabilities.py"


def _committed_v2_record() -> dict[str, object]:
    if not COMMITTED_LOCK.is_file():
        pytest.fail(
            "the v2 diagnostic image lock must be committed before digest admission tests run: "
            f"{COMMITTED_LOCK}"
        )

    document = json.loads(COMMITTED_LOCK.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    assert set(document) == {"schema_version", "artifact_kind", "images"}
    assert document["schema_version"] == 1
    assert document["artifact_kind"] == "pgviewkit-known-broken-feldera-images"

    images = document["images"]
    assert isinstance(images, list)
    assert len(images) == 1, "the workflow lock must admit exactly one diagnostic image"
    record = images[0]
    assert isinstance(record, dict)
    assert set(record) == {
        "build_id",
        "repository",
        "digest",
        "platform",
        "production_eligible",
    }
    assert record["build_id"] == BUILD_ID
    assert record["repository"] == REPOSITORY
    assert record["platform"] == "linux/arm64"
    assert record["production_eligible"] is False
    assert isinstance(record["digest"], str)
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", record["digest"])
    assert record["digest"] != HISTORICAL_V1_DIGEST
    return record


def _write_lock(path: Path, *, digest: str = DIGEST, build_id: str = BUILD_ID) -> Path:
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "artifact_kind": "pgviewkit-known-broken-feldera-images",
                "images": [
                    {
                        "build_id": build_id,
                        "repository": REPOSITORY,
                        "digest": digest,
                        "platform": "linux/arm64",
                        "production_eligible": False,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return path


def _write_capabilities(path: Path, *digests: str) -> Path:
    rendered = ",\n".join(f'        "{digest}"' for digest in digests or (DIGEST,))
    path.write_text(
        f"_KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS = frozenset(\n    {{\n{rendered}\n    }}\n)\n",
        encoding="utf-8",
    )
    return path


def test_exact_source_controlled_reference_is_accepted(tmp_path: Path) -> None:
    record = validate_reference(
        _write_lock(tmp_path / "images.json"),
        _write_capabilities(tmp_path / "capabilities.py"),
        IMAGE,
        BUILD_ID,
    )

    assert record["digest"] == DIGEST
    assert record["production_eligible"] is False


def test_committed_lock_contains_exactly_one_v2_record() -> None:
    _committed_v2_record()


def test_committed_v2_reference_is_accepted_by_real_capability_registry() -> None:
    expected = _committed_v2_record()

    admitted = validate_reference(
        COMMITTED_LOCK,
        REAL_CAPABILITIES,
        f"{REPOSITORY}@{expected['digest']}",
        BUILD_ID,
    )

    assert admitted == expected


def test_historical_v1_reference_is_not_admitted_by_v2_workflow_lock() -> None:
    _committed_v2_record()

    with pytest.raises(ReferenceValidationError, match="not an exact"):
        validate_reference(
            COMMITTED_LOCK,
            REAL_CAPABILITIES,
            f"{REPOSITORY}@{HISTORICAL_V1_DIGEST}",
            HISTORICAL_V1_BUILD_ID,
        )


@pytest.mark.parametrize(
    ("image", "build_id", "match"),
    [
        (f"ghcr.io/other/image@{DIGEST}", BUILD_ID, "permitted GHCR"),
        (f"{REPOSITORY}:mutable", BUILD_ID, "permitted GHCR"),
        (f"{REPOSITORY}@sha256:{'2' * 64}", BUILD_ID, "not an exact"),
        (IMAGE, "wrong-build", "not an exact"),
    ],
)
def test_uncontrolled_repository_tag_digest_or_build_is_rejected(
    tmp_path: Path,
    image: str,
    build_id: str,
    match: str,
) -> None:
    lock = _write_lock(tmp_path / "images.json")
    capabilities = _write_capabilities(tmp_path / "capabilities.py")

    with pytest.raises(ReferenceValidationError, match=match):
        validate_reference(lock, capabilities, image, build_id)


def test_production_eligible_or_duplicate_records_are_rejected(tmp_path: Path) -> None:
    lock = _write_lock(tmp_path / "images.json")
    capabilities = _write_capabilities(tmp_path / "capabilities.py")
    document = json.loads(lock.read_text(encoding="utf-8"))
    document["images"][0]["production_eligible"] = True
    lock.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ReferenceValidationError, match="production-ineligible"):
        validate_reference(lock, capabilities, IMAGE, BUILD_ID)

    document["images"][0]["production_eligible"] = False
    document["images"].append(dict(document["images"][0]))
    lock.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ReferenceValidationError, match="duplicate identity"):
        validate_reference(lock, capabilities, IMAGE, BUILD_ID)


def test_lock_and_package_capability_registry_must_match(tmp_path: Path) -> None:
    lock = _write_lock(tmp_path / "images.json")
    capabilities = _write_capabilities(tmp_path / "capabilities.py", f"sha256:{'2' * 64}")

    with pytest.raises(ReferenceValidationError, match="inconsistent"):
        validate_reference(lock, capabilities, IMAGE, BUILD_ID)


def test_boolean_schema_and_invalid_nonselected_record_are_rejected(tmp_path: Path) -> None:
    lock = _write_lock(tmp_path / "images.json")
    capabilities = _write_capabilities(tmp_path / "capabilities.py")
    document = json.loads(lock.read_text(encoding="utf-8"))
    document["schema_version"] = True
    lock.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ReferenceValidationError, match="version or artifact"):
        validate_reference(lock, capabilities, IMAGE, BUILD_ID)

    document["schema_version"] = 1
    document["images"].append(
        {
            "build_id": "other",
            "repository": REPOSITORY,
            "digest": "not-a-digest",
            "platform": "linux/arm64",
            "production_eligible": False,
        }
    )
    lock.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ReferenceValidationError, match="invalid identity"):
        validate_reference(lock, capabilities, IMAGE, BUILD_ID)
