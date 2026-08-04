"""Validate an immutable diagnostic image against a source-controlled lock."""

from __future__ import annotations

import argparse
import ast
import json
import re
from pathlib import Path
from typing import Any

IMAGE_REFERENCE = re.compile(
    r"^(?P<repository>ghcr\.io/goodhamgupta/pgviewkit-feldera-test)"
    r"@(?P<digest>sha256:[0-9a-f]{64})$"
)
EXPECTED_ARTIFACT_KIND = "pgviewkit-known-broken-feldera-images"
EXPECTED_PLATFORM = "linux/arm64"
OCI_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
BUILD_ID = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
CAPABILITY_DIGEST_SET = "_KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS"


class ReferenceValidationError(RuntimeError):
    """Raised when a diagnostic image is not exactly source controlled."""


def _load_json(path: Path) -> Any:
    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ReferenceValidationError(f"duplicate JSON key: {key!r}")
            result[key] = value
        return result

    try:
        return json.loads(path.read_bytes(), object_pairs_hook=reject_duplicates)
    except (OSError, json.JSONDecodeError) as error:
        raise ReferenceValidationError(f"cannot read runtime image lock {path}: {error}") from error


def _known_broken_capability_digests(path: Path) -> frozenset[str]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError) as error:
        raise ReferenceValidationError(
            f"cannot parse capability registry {path}: {error}"
        ) from error

    candidates = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == CAPABILITY_DIGEST_SET
            for target in node.targets
        )
    ]
    if len(candidates) != 1:
        raise ReferenceValidationError(
            "capability registry must define one known-broken digest set"
        )
    call = candidates[0]
    if not (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "frozenset"
        and len(call.args) == 1
        and not call.keywords
    ):
        raise ReferenceValidationError("known-broken capability registry has unsupported syntax")
    try:
        values = ast.literal_eval(call.args[0])
    except (ValueError, SyntaxError) as error:
        raise ReferenceValidationError("known-broken capability registry is not literal") from error
    if not isinstance(values, (set, list, tuple)) or not values:
        raise ReferenceValidationError("known-broken capability registry must not be empty")
    if any(not isinstance(value, str) or OCI_DIGEST.fullmatch(value) is None for value in values):
        raise ReferenceValidationError(
            "known-broken capability registry contains an invalid digest"
        )
    if len(values) != len(set(values)):
        raise ReferenceValidationError(
            "known-broken capability registry contains a duplicate digest"
        )
    return frozenset(values)


def validate_reference(
    lock_path: Path,
    capabilities_path: Path,
    image: str,
    build_id: str,
) -> dict[str, Any]:
    """Return the exact admitted record or fail before the image is pulled."""

    match = IMAGE_REFERENCE.fullmatch(image)
    if match is None:
        raise ReferenceValidationError(
            "image must be the permitted GHCR repository at an immutable sha256 digest"
        )
    document = _load_json(lock_path)
    if not isinstance(document, dict) or set(document) != {
        "schema_version",
        "artifact_kind",
        "images",
    }:
        raise ReferenceValidationError("runtime image lock has an unsupported root schema")
    if (
        type(document["schema_version"]) is not int
        or document["schema_version"] != 1
        or document["artifact_kind"] != EXPECTED_ARTIFACT_KIND
    ):
        raise ReferenceValidationError("runtime image lock version or artifact kind is unsupported")
    images = document["images"]
    if not isinstance(images, list) or not images:
        raise ReferenceValidationError("runtime image lock must contain at least one image")

    expected_keys = {
        "build_id",
        "repository",
        "digest",
        "platform",
        "production_eligible",
    }
    matches: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for raw in images:
        if not isinstance(raw, dict) or set(raw) != expected_keys:
            raise ReferenceValidationError("runtime image record has an unsupported schema")
        if (
            not isinstance(raw["build_id"], str)
            or BUILD_ID.fullmatch(raw["build_id"]) is None
            or raw["repository"] != match["repository"]
            or not isinstance(raw["digest"], str)
            or OCI_DIGEST.fullmatch(raw["digest"]) is None
            or not isinstance(raw["platform"], str)
        ):
            raise ReferenceValidationError("runtime image record contains an invalid identity")
        if raw["production_eligible"] is not False:
            raise ReferenceValidationError(
                "diagnostic runtime image must remain production-ineligible"
            )
        if raw["platform"] != EXPECTED_PLATFORM:
            raise ReferenceValidationError("diagnostic runtime image has an unsupported platform")
        identity = (raw["build_id"], raw["repository"], raw["digest"])
        if identity in seen:
            raise ReferenceValidationError("runtime image lock contains a duplicate identity")
        seen.add(identity)
        if identity == (build_id, match["repository"], match["digest"]):
            matches.append(raw)

    if len(matches) != 1:
        raise ReferenceValidationError(
            "image digest and build ID are not an exact source-controlled diagnostic identity"
        )
    capability_digests = _known_broken_capability_digests(capabilities_path)
    if match["digest"] not in capability_digests:
        raise ReferenceValidationError(
            "source-controlled image lock is inconsistent with the package capability registry"
        )
    return matches[0]


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument("--lock", type=Path, required=True)
    root.add_argument("--capabilities", type=Path, required=True)
    root.add_argument("--image", required=True)
    root.add_argument("--build-id", required=True)
    return root


def main() -> int:
    args = parser().parse_args()
    try:
        record = validate_reference(
            args.lock.resolve(),
            args.capabilities.resolve(),
            args.image,
            args.build_id,
        )
    except ReferenceValidationError as error:
        print(f"overlay reference refused: {error}")
        return 1
    print(
        "overlay reference admitted as known-broken diagnostic: "
        f"build_id={record['build_id']} digest={record['digest']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
