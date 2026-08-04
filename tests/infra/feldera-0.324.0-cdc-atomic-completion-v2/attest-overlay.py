"""Generate and verify local evidence for the test-only Feldera overlay."""

from __future__ import annotations

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any
from urllib.parse import quote

BUILD_ID = "pgviewkit-test-postgres-cdc-atomic-completion-v2"
PREDICATE_TYPE = "https://pgviewkit.dev/attestation/feldera-test-overlay/v3"
PREDICATE_SCHEMA_VERSION = 3
CYCLONEDX_SPEC_VERSION = "1.6"
MAX_JUNIT_BYTES = 16 * 1024 * 1024
UPSTREAM_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
CLASSIFIER_HUNK_PROVENANCE_COMMIT = "19b8d33d8b9fc15049a4b78405e2877dc06cd235"
CLASSIFIER_PATCH_SHA256 = "966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd"
COMPLETION_PATCH_SHA256 = "1aef5d605c317244df3a0a49cdbebae5b00b0bca78325fb9db5f3be5f4a5a651"
PATCH_SET_SHA256 = "ba061532909b5e5dc26ad2a0e7b355b782a2dd7a7dd88f08f458e4c908c430fb"
PATCH_SET_CANONICALIZATION = (
    "UTF-8 JSON array; object keys sorted; compact separators; array order preserved"
)
ORDERED_PATCHES = (
    {
        "name": "postgres-cdc-classifier.patch",
        "sha256": CLASSIFIER_PATCH_SHA256,
    },
    {
        "name": "postgres-cdc-atomic-completion.patch",
        "sha256": COMPLETION_PATCH_SHA256,
    },
)
EXPECTED_BASE_DIGEST = "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
IMAGE_BINARY = "/home/ubuntu/feldera/build/pipeline-manager"
IMAGE_CARGO_LOCK = "/home/ubuntu/feldera/Cargo.lock"
CLASSIFIER_SOURCE_PATH = "crates/pipeline-manager/src/db/types/program.rs"
COMPLETION_SOURCE_PATH = "crates/adapters/src/integrated/postgres/cdc_input.rs"
IMAGE_CLASSIFIER_SOURCE = f"/home/ubuntu/feldera/{CLASSIFIER_SOURCE_PATH}"
IMAGE_COMPLETION_SOURCE = f"/home/ubuntu/feldera/{COMPLETION_SOURCE_PATH}"
EXPECTED_CLASSIFIER_SOURCE_PRE_SHA256 = (
    "6b7c30349dd259b5d367c0a357475e72542b8da5c8d48ea2c3ae6351738dcf57"
)
EXPECTED_CLASSIFIER_SOURCE_POST_SHA256 = (
    "027af0d32abf1a155fb63b01a184782058fcc41c7e6fc69647d2372774477c62"
)
EXPECTED_COMPLETION_SOURCE_PRE_SHA256 = (
    "d88217b724f17a2978840553162b4169dda520ca27aa6311fa40dd876c491190"
)
EXPECTED_COMPLETION_SOURCE_POST_SHA256 = (
    "0e2a67a8f627304d2595baa24da2803ba823cf2a82bf24214d86bb75ddf66b07"
)
IMAGE_BUILD_OBSERVATIONS = "/home/ubuntu/feldera/pgviewkit-test-overlay/build-observations.json"
IMAGE_BUILD_INPUTS = "/home/ubuntu/feldera/pgviewkit-test-overlay/build-inputs"
IMAGE_OS_RELEASE = "/etc/os-release"
EXPECTED_CARGO_LOCK_SHA256 = "dfd2fed55f1518f6002bc4d94e280bc324df41c3ffea921d7fdbe700bc044193"
EXPECTED_POSTGRESQL_ARCHIVE_SHA256 = (
    "d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad"
)
EXPECTED_POSTGRESQL_ARCHIVE_URL = (
    "https://github.com/theseus-rs/postgresql-binaries/releases/download/"
    "15.13.0/postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz"
)
TARGETED_TEST_COMMAND = (
    "cargo test --locked --offline --package dbsp_adapters --lib "
    "--no-default-features --features with-postgres-cdc "
    "cdc_input::tests -- --test-threads=1"
)
BUILD_INPUTS = (
    ".dockerignore",
    "Dockerfile",
    "fetch-locked-dependencies.sh",
    "postgres-cdc-classifier.patch",
    "postgres-cdc-atomic-completion.patch",
    "provenance.lock.json",
    "verify-and-build.sh",
)
REQUIRED_LABELS = {
    "io.pgviewkit.build-id": BUILD_ID,
    "io.pgviewkit.build-network-model": (
        "locked-cargo-fetch-plus-pinned-postgresql-build-download"
    ),
    "io.pgviewkit.purpose": "test-only",
    "io.pgviewkit.production-eligible": "false",
    "io.pgviewkit.official-feldera-image": "false",
    "io.pgviewkit.target-platform": "linux/arm64",
    "org.opencontainers.image.source": "https://github.com/goodhamgupta/pgviewset",
    "io.pgviewkit.feldera.upstream-source": "https://github.com/feldera/feldera",
    "org.opencontainers.image.base.name": ("images.feldera.com/feldera/pipeline-manager:0.324.0"),
    "org.opencontainers.image.base.digest": EXPECTED_BASE_DIGEST,
    "org.opencontainers.image.version": (
        "0.324.0+pgviewkit-test-postgres-cdc-atomic-completion-v2"
    ),
    "org.opencontainers.image.revision": UPSTREAM_REVISION,
    "io.pgviewkit.feldera.upstream-version": "0.324.0",
    "io.pgviewkit.feldera.upstream-revision": UPSTREAM_REVISION,
    "io.pgviewkit.feldera.classifier-hunk-provenance-pr": "6652",
    "io.pgviewkit.feldera.classifier-hunk-provenance-commit": (CLASSIFIER_HUNK_PROVENANCE_COMMIT),
    "io.pgviewkit.feldera.classifier-hunk-provenance-status": ("unmerged-red-ci-test-only"),
    "io.pgviewkit.feldera.completion-patch-provenance-status": (
        "pgviewkit-local-unsubmitted-diagnostic-test-only"
    ),
    "io.pgviewkit.feldera.classifier-patch-sha256": (f"sha256:{CLASSIFIER_PATCH_SHA256}"),
    "io.pgviewkit.feldera.completion-patch-sha256": (f"sha256:{COMPLETION_PATCH_SHA256}"),
    "io.pgviewkit.feldera.patch-count": "2",
    "io.pgviewkit.feldera.patch-set-sha256": f"sha256:{PATCH_SET_SHA256}",
    "io.pgviewkit.postgresql-embedded.version": "15.13.0",
    "io.pgviewkit.postgresql-embedded.archive-url": EXPECTED_POSTGRESQL_ARCHIVE_URL,
    "io.pgviewkit.postgresql-embedded.archive-sha256": (
        f"sha256:{EXPECTED_POSTGRESQL_ARCHIVE_SHA256}"
    ),
}


class AttestationError(RuntimeError):
    """Raised when an observation cannot be made or verified."""


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def pretty_json_bytes(value: Any) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode()


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def patch_set_evidence() -> dict[str, Any]:
    ordered = [dict(patch) for patch in ORDERED_PATCHES]
    actual_sha256 = sha256_bytes(canonical_json_bytes(ordered))
    if actual_sha256 != PATCH_SET_SHA256:
        raise AttestationError("ordered patch-set constant is inconsistent with its canonical JSON")
    return {
        "canonicalization": PATCH_SET_CANONICALIZATION,
        "sha256": f"sha256:{PATCH_SET_SHA256}",
        "patch_count": len(ordered),
        "ordered_patches": [
            {"name": patch["name"], "sha256": f"sha256:{patch['sha256']}"} for patch in ordered
        ],
    }


def load_json(value: bytes | str) -> Any:
    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                raise AttestationError(f"JSON object contains duplicate key: {key!r}")
            result[key] = item
        return result

    return json.loads(value, object_pairs_hook=reject_duplicate_keys)


def normalize_sha256(value: str | None) -> str | None:
    if not value:
        return None
    if not isinstance(value, str):
        raise AttestationError("SHA-256 digest is not a string")
    if value.startswith("sha256:"):
        value = value.removeprefix("sha256:")
    if not re.fullmatch(r"[0-9a-f]{64}", value):
        raise AttestationError(f"invalid SHA-256 digest: {value!r}")
    return f"sha256:{value}"


def run(
    command: list[str],
    *,
    check: bool = True,
    text: bool = False,
) -> subprocess.CompletedProcess[Any]:
    completed = subprocess.run(
        command,
        check=False,
        capture_output=True,
        text=text,
    )
    if check and completed.returncode != 0:
        stderr = completed.stderr if text else completed.stderr.decode(errors="replace")
        raise AttestationError(
            f"command failed ({completed.returncode}): {' '.join(command)}\n{stderr.strip()}"
        )
    return completed


def select_engine(requested: str | None) -> str:
    configured = requested or os.environ.get("CONTAINER_ENGINE") or "podman"
    if Path(configured).name != "podman":
        raise AttestationError(
            "this evidence format requires Podman so the observed manifest digest "
            "has one defined source"
        )
    if not shutil.which(configured):
        raise AttestationError(f"Podman is not executable: {configured}")
    return configured


def image_file(engine: str, image: str, path: str) -> bytes:
    return run([engine, "run", "--rm", "--entrypoint", "/bin/cat", image, path]).stdout


def inspect_image(engine: str, image: str) -> dict[str, Any]:
    raw = run([engine, "image", "inspect", image]).stdout
    documents = load_json(raw)
    if not isinstance(documents, list) or len(documents) != 1:
        raise AttestationError("Podman returned an unexpected inspect result")
    document = documents[0]
    if not isinstance(document, dict):
        raise AttestationError("Podman image inspect document is not an object")
    labels = document.get("Config", {}).get("Labels") or {}
    if not isinstance(labels, dict):
        raise AttestationError("image labels are not an object")
    for key, expected in REQUIRED_LABELS.items():
        actual = labels.get(key)
        if actual != expected:
            raise AttestationError(f"image label {key!r}: expected {expected!r}, got {actual!r}")
    forbidden_labels = {
        "io.pgviewkit.feldera.patch-sha256",
        "io.pgviewkit.feldera.patch-commit",
        "io.pgviewkit.feldera.patch-pr",
        "io.pgviewkit.feldera.patch-status",
    }
    present_forbidden = sorted(forbidden_labels & labels.keys())
    if present_forbidden:
        raise AttestationError("image uses ambiguous patch labels: " + ", ".join(present_forbidden))
    platform = f"{document.get('Os')}/{document.get('Architecture')}"
    if platform != "linux/arm64":
        raise AttestationError(f"expected linux/arm64 image, got {platform!r}")
    config_digest = normalize_sha256(document.get("Id"))
    manifest_digest = normalize_sha256(document.get("Digest"))
    if config_digest is None:
        raise AttestationError("Podman image inspect did not provide a config digest")
    if manifest_digest is None:
        raise AttestationError("Podman image inspect did not provide a manifest digest")
    repo_digests = document.get("RepoDigests") or []
    if not isinstance(repo_digests, list) or not all(
        isinstance(item, str) for item in repo_digests
    ):
        raise AttestationError("image repository digests are not a string list")
    return {
        "reference": image,
        "manifest_digest": manifest_digest,
        "config_digest": config_digest,
        "repo_digests": sorted(repo_digests),
        "platform": platform,
        "labels": dict(sorted(labels.items())),
    }


def cargo_inventory(lock_bytes: bytes) -> dict[str, Any]:
    document = tomllib.loads(lock_bytes.decode("utf-8"))
    packages = []
    for package in document.get("package", []):
        name = str(package["name"])
        version = str(package["version"])
        packages.append(
            {
                "name": name,
                "version": version,
                "purl": f"pkg:cargo/{quote(name, safe='')}@{quote(version, safe='')}",
                "source": package.get("source"),
                "checksum": package.get("checksum"),
                "dependencies": sorted(str(item) for item in package.get("dependencies", [])),
            }
        )
    packages.sort(
        key=lambda item: (
            item["name"],
            item["version"],
            item["source"] or "",
            item["checksum"] or "",
        )
    )
    return {
        "format": "cargo-lock-package-inventory-v1",
        "package_count": len(packages),
        "inventory_sha256": sha256_bytes(canonical_json_bytes(packages)),
        "packages": packages,
    }


def build_input_hashes(
    engine: str,
    image: str,
    context_dir: Path,
) -> dict[str, Any]:
    host: dict[str, str] = {}
    embedded: dict[str, str] = {}
    for filename in BUILD_INPUTS:
        local_path = context_dir / filename
        if not local_path.is_file():
            raise AttestationError(f"missing local build input: {local_path}")
        host[filename] = sha256_bytes(local_path.read_bytes())
        embedded_bytes = image_file(engine, image, f"{IMAGE_BUILD_INPUTS}/{filename}")
        embedded[filename] = sha256_bytes(embedded_bytes)
    if host != embedded:
        mismatches = [name for name in BUILD_INPUTS if host.get(name) != embedded.get(name)]
        raise AttestationError(
            "local inputs do not match copies embedded in the image: " + ", ".join(mismatches)
        )
    expected_patch_hashes = {
        "postgres-cdc-classifier.patch": CLASSIFIER_PATCH_SHA256,
        "postgres-cdc-atomic-completion.patch": COMPLETION_PATCH_SHA256,
    }
    for filename, expected_sha256 in expected_patch_hashes.items():
        if host[filename] != expected_sha256:
            raise AttestationError(f"build input {filename} does not match its frozen SHA-256")
    return {
        "binding": "local-inputs-match-image-embedded-copies",
        "context_allowlist": list(BUILD_INPUTS),
        "host_sha256": host,
        "embedded_sha256": embedded,
    }


def _require_exact_keys(value: dict[str, Any], expected: set[str], location: str) -> None:
    actual = set(value)
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        raise AttestationError(
            f"{location} keys differ: missing={missing!r}, unexpected={unexpected!r}"
        )


def validate_build_observations(value: Any, binary_sha256: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise AttestationError("embedded build observation is not an object")
    _require_exact_keys(
        value,
        {
            "schema_version",
            "artifact_kind",
            "build_id",
            "pipeline_manager_sha256",
            "cargo_lock_sha256",
            "patch_set",
            "source_observations",
            "targeted_tests",
            "postgresql_embedded_archive",
            "network_observation",
        },
        "embedded build observation",
    )
    if value["schema_version"] != 2:
        raise AttestationError("embedded build observation schema is not 2")
    if value["artifact_kind"] != "pgviewkit-feldera-overlay-build-observation":
        raise AttestationError("embedded build observation artifact kind does not match")
    if value["build_id"] != BUILD_ID:
        raise AttestationError("embedded build observation build ID does not match")
    if value["pipeline_manager_sha256"] != binary_sha256:
        raise AttestationError("embedded build observation does not match runtime binary hash")
    if value["cargo_lock_sha256"] != EXPECTED_CARGO_LOCK_SHA256:
        raise AttestationError("embedded build observation Cargo.lock hash does not match")

    expected_patch_set = {
        "canonicalization": PATCH_SET_CANONICALIZATION,
        "sha256": PATCH_SET_SHA256,
        "patch_count": len(ORDERED_PATCHES),
        "ordered_patches": [dict(patch) for patch in ORDERED_PATCHES],
    }
    compare_observation(expected_patch_set, value["patch_set"], "build.patch_set")

    expected_sources = {
        CLASSIFIER_SOURCE_PATH: {
            "pre_patch_sha256": EXPECTED_CLASSIFIER_SOURCE_PRE_SHA256,
            "post_patch_sha256": EXPECTED_CLASSIFIER_SOURCE_POST_SHA256,
        },
        COMPLETION_SOURCE_PATH: {
            "pre_patch_sha256": EXPECTED_COMPLETION_SOURCE_PRE_SHA256,
            "post_patch_sha256": EXPECTED_COMPLETION_SOURCE_POST_SHA256,
        },
    }
    compare_observation(
        expected_sources,
        value["source_observations"],
        "build.source_observations",
    )

    expected_tests = {
        "command": TARGETED_TEST_COMMAND,
        "result": "passed",
        "cargo_build_jobs": 1,
        "cmake_build_parallel_level": 1,
        "cargo_profile_test_debug": 0,
        "cargo_incremental": 0,
        "test_threads": 1,
        "target_directory_cleaned_before_release": True,
    }
    compare_observation(expected_tests, value["targeted_tests"], "build.targeted_tests")

    archive = value["postgresql_embedded_archive"]
    if not isinstance(archive, dict):
        raise AttestationError("embedded PostgreSQL archive observation is not an object")
    _require_exact_keys(
        archive,
        {
            "version",
            "source_url",
            "sha256",
            "staged_archive_count",
            "adjacent_version_marker_count",
        },
        "embedded PostgreSQL archive observation",
    )
    expected_archive = {
        "version": "15.13.0",
        "source_url": EXPECTED_POSTGRESQL_ARCHIVE_URL,
        "sha256": EXPECTED_POSTGRESQL_ARCHIVE_SHA256,
        "staged_archive_count": 1,
    }
    for key, expected in expected_archive.items():
        if archive[key] != expected:
            raise AttestationError(f"embedded PostgreSQL archive {key} does not match")
    marker_count = archive["adjacent_version_marker_count"]
    if type(marker_count) is not int or marker_count < 0:
        raise AttestationError("embedded PostgreSQL version-marker count is invalid")

    expected_network = {
        "cargo_dependency_fetch": True,
        "cargo_resolver_offline_during_tests": True,
        "cargo_resolver_offline_during_compile": True,
        "compile_process_network_access": True,
        "compile_time_postgresql_archive_download": True,
    }
    compare_observation(
        expected_network,
        value["network_observation"],
        "build.network_observation",
    )
    return value


def observe(
    engine: str,
    image: str,
    context_dir: Path,
) -> dict[str, Any]:
    image_observation = inspect_image(engine, image)
    binary_output = run(
        [
            engine,
            "run",
            "--rm",
            "--entrypoint",
            "/usr/bin/sha256sum",
            image,
            IMAGE_BINARY,
        ],
        text=True,
    ).stdout
    binary_fields = binary_output.split()
    if not binary_fields:
        raise AttestationError("runtime binary hash command returned no output")
    binary_sha256 = binary_fields[0]
    normalize_sha256(binary_sha256)

    lock_bytes = image_file(engine, image, IMAGE_CARGO_LOCK)
    cargo_lock_sha256 = sha256_bytes(lock_bytes)
    if cargo_lock_sha256 != EXPECTED_CARGO_LOCK_SHA256:
        raise AttestationError(
            f"image Cargo.lock does not match provenance.lock.json: {cargo_lock_sha256}"
        )

    classifier_source_bytes = image_file(engine, image, IMAGE_CLASSIFIER_SOURCE)
    classifier_source_sha256 = sha256_bytes(classifier_source_bytes)
    if classifier_source_sha256 != EXPECTED_CLASSIFIER_SOURCE_POST_SHA256:
        raise AttestationError("runtime classifier source does not match its frozen post-image")
    completion_source_bytes = image_file(engine, image, IMAGE_COMPLETION_SOURCE)
    completion_source_sha256 = sha256_bytes(completion_source_bytes)
    if completion_source_sha256 != EXPECTED_COMPLETION_SOURCE_POST_SHA256:
        raise AttestationError("runtime completion source does not match its frozen post-image")

    build_observations_bytes = image_file(engine, image, IMAGE_BUILD_OBSERVATIONS)
    build_observations = validate_build_observations(
        load_json(build_observations_bytes), binary_sha256
    )

    label_binary = image_observation["labels"].get("io.pgviewkit.feldera.binary-sha256")
    if label_binary is not None and normalize_sha256(label_binary) != normalize_sha256(
        binary_sha256
    ):
        raise AttestationError("binary SHA label does not match the runtime binary")

    context = build_input_hashes(engine, image, context_dir)
    inventory = cargo_inventory(lock_bytes)
    return {
        "image": image_observation,
        "runtime_binary": {
            "path": IMAGE_BINARY,
            "sha256": binary_sha256,
        },
        "patched_sources": {
            CLASSIFIER_SOURCE_PATH: {
                "image_path": IMAGE_CLASSIFIER_SOURCE,
                "sha256": classifier_source_sha256,
            },
            COMPLETION_SOURCE_PATH: {
                "image_path": IMAGE_COMPLETION_SOURCE,
                "sha256": completion_source_sha256,
            },
        },
        "build_inputs": context,
        "embedded_build_observations": {
            "path": IMAGE_BUILD_OBSERVATIONS,
            "sha256": sha256_bytes(build_observations_bytes),
            "value": build_observations,
        },
        "cargo_lock": {
            "path": IMAGE_CARGO_LOCK,
            "sha256": cargo_lock_sha256,
        },
        "cargo_dependency_inventory": inventory,
    }


def parse_os_release(value: bytes) -> dict[str, str]:
    result: dict[str, str] = {}
    for raw_line in value.decode("utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise AttestationError(f"malformed os-release line: {raw_line!r}")
        key, raw_value = line.split("=", 1)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
            raise AttestationError(f"malformed os-release key: {key!r}")
        try:
            fields = shlex.split(raw_value, posix=True)
        except ValueError as error:
            raise AttestationError(f"malformed os-release value for {key}") from error
        if len(fields) != 1:
            raise AttestationError(f"os-release value for {key} is not singular")
        result[key] = fields[0]
    for key in ("ID", "VERSION_ID", "NAME"):
        if not result.get(key):
            raise AttestationError(f"os-release is missing {key}")
    return result


def deb_inventory(engine: str, image: str, os_release: dict[str, str]) -> list[dict[str, str]]:
    output = run(
        [
            engine,
            "run",
            "--rm",
            "--entrypoint",
            "/usr/bin/dpkg-query",
            image,
            "--show",
            "--showformat=${binary:Package}\\t${Version}\\t${Architecture}"
            "\\t${db:Status-Status}\\n",
        ],
        text=True,
    ).stdout
    packages: list[dict[str, str]] = []
    for line in output.splitlines():
        fields = line.split("\t")
        if len(fields) != 4:
            raise AttestationError("dpkg-query returned a malformed inventory row")
        binary_name, version, architecture, status = fields
        if status != "installed":
            continue
        if not binary_name or not version or not architecture:
            raise AttestationError("dpkg-query returned an incomplete inventory row")
        name = binary_name.removesuffix(f":{architecture}")
        distro = f"{os_release['ID']}-{os_release['VERSION_ID']}"
        purl = (
            f"pkg:deb/{quote(os_release['ID'], safe='')}/{quote(name, safe='')}"
            f"@{quote(version, safe='')}?arch={quote(architecture, safe='')}"
            f"&distro={quote(distro, safe='')}"
        )
        packages.append(
            {
                "name": name,
                "version": version,
                "architecture": architecture,
                "purl": purl,
            }
        )
    packages.sort(
        key=lambda item: (item["name"], item["version"], item["architecture"], item["purl"])
    )
    if not packages:
        raise AttestationError("the image has no installed dpkg packages")
    if len({item["purl"] for item in packages}) != len(packages):
        raise AttestationError("the image dpkg inventory contains duplicate package identities")
    return packages


def _properties(**values: str) -> list[dict[str, str]]:
    return [{"name": name, "value": value} for name, value in sorted(values.items())]


def cyclonedx_sbom(
    engine: str,
    image: str,
    observation: dict[str, Any],
) -> dict[str, Any]:
    image_observation = observation["image"]
    manifest_digest = image_observation["manifest_digest"]
    config_digest = image_observation["config_digest"]
    manifest_hex = manifest_digest.removeprefix("sha256:")
    os_release = parse_os_release(image_file(engine, image, IMAGE_OS_RELEASE))
    deb_packages = deb_inventory(engine, image, os_release)

    os_ref = f"os:{os_release['ID']}:{os_release['VERSION_ID']}"
    application_ref = f"application:pipeline-manager:{observation['runtime_binary']['sha256']}"
    archive_ref = f"file:postgresql-embedded:{EXPECTED_POSTGRESQL_ARCHIVE_SHA256}"
    classifier_patch_ref = f"file:overlay-patch:{CLASSIFIER_PATCH_SHA256}"
    completion_patch_ref = f"file:overlay-patch:{COMPLETION_PATCH_SHA256}"
    container_ref = f"oci-manifest:{manifest_digest}"

    os_component = {
        "type": "operating-system",
        "bom-ref": os_ref,
        "name": os_release["NAME"],
        "version": os_release["VERSION_ID"],
        "properties": _properties(
            **{
                "pgviewkit:inventory": "image-os-release",
                "pgviewkit:os-id": os_release["ID"],
            }
        ),
    }
    application_component = {
        "type": "application",
        "bom-ref": application_ref,
        "name": "feldera-pipeline-manager",
        "version": image_observation["labels"]["org.opencontainers.image.version"],
        "hashes": [
            {
                "alg": "SHA-256",
                "content": observation["runtime_binary"]["sha256"],
            }
        ],
        "properties": _properties(
            **{
                "pgviewkit:build-id": BUILD_ID,
                "pgviewkit:applied-changes": (
                    "postgres-cdc-input-classifier-hunk,postgres-cdc-atomic-completion-diagnostic"
                ),
                "pgviewkit:classifier-hunk-provenance-commit": (CLASSIFIER_HUNK_PROVENANCE_COMMIT),
                "pgviewkit:completion-patch-provenance": ("pgviewkit-local-unsubmitted-diagnostic"),
                "pgviewkit:full-provenance-commit-applied": "false",
                "pgviewkit:inventory": "runtime-application",
                "pgviewkit:patch-set-sha256": PATCH_SET_SHA256,
                "pgviewkit:runtime-path": IMAGE_BINARY,
                "pgviewkit:upstream-revision": image_observation["labels"][
                    "io.pgviewkit.feldera.upstream-revision"
                ],
            }
        ),
    }
    archive_component = {
        "type": "file",
        "bom-ref": archive_ref,
        "name": "postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz",
        "version": "15.13.0",
        "hashes": [
            {
                "alg": "SHA-256",
                "content": EXPECTED_POSTGRESQL_ARCHIVE_SHA256,
            }
        ],
        "externalReferences": [
            {
                "type": "distribution",
                "url": EXPECTED_POSTGRESQL_ARCHIVE_URL,
            }
        ],
        "properties": _properties(
            **{
                "pgviewkit:inventory": "pinned-embedded-postgresql-input",
                "pgviewkit:target": "aarch64-unknown-linux-gnu",
            }
        ),
    }
    classifier_patch_component = {
        "type": "file",
        "bom-ref": classifier_patch_ref,
        "name": "postgres-cdc-classifier.patch",
        "hashes": [{"alg": "SHA-256", "content": CLASSIFIER_PATCH_SHA256}],
        "externalReferences": [
            {
                "type": "vcs",
                "url": "https://github.com/feldera/feldera/pull/6652",
            }
        ],
        "properties": _properties(
            **{
                "pgviewkit:full-provenance-commit-applied": "false",
                "pgviewkit:inventory": "embedded-overlay-build-input",
                "pgviewkit:patch-order": "1",
                "pgviewkit:provenance": "unmerged-classifier-hunk-only",
            }
        ),
    }
    completion_patch_component = {
        "type": "file",
        "bom-ref": completion_patch_ref,
        "name": "postgres-cdc-atomic-completion.patch",
        "hashes": [{"alg": "SHA-256", "content": COMPLETION_PATCH_SHA256}],
        "properties": _properties(
            **{
                "pgviewkit:inventory": "embedded-overlay-build-input",
                "pgviewkit:patch-order": "2",
                "pgviewkit:provenance": "pgviewkit-local-unsubmitted-diagnostic",
                "pgviewkit:production-eligible": "false",
            }
        ),
    }

    cargo_components: list[dict[str, Any]] = []
    cargo_refs: list[str] = []
    for package in observation["cargo_dependency_inventory"]["packages"]:
        identity = {
            "name": package["name"],
            "version": package["version"],
            "source": package["source"],
            "checksum": package["checksum"],
        }
        fingerprint = sha256_bytes(canonical_json_bytes(identity))
        component_ref = (
            f"cargo:{quote(package['name'], safe='')}:{quote(package['version'], safe='')}:"
            f"{fingerprint}"
        )
        cargo_refs.append(component_ref)
        component: dict[str, Any] = {
            "type": "library",
            "bom-ref": component_ref,
            "name": package["name"],
            "version": package["version"],
            "purl": package["purl"],
            "properties": _properties(
                **{
                    "pgviewkit:cargo-dependency-count": str(len(package["dependencies"])),
                    "pgviewkit:inventory": "cargo-lock",
                    "pgviewkit:source": package["source"] or "workspace-or-path",
                }
            ),
        }
        checksum = package["checksum"]
        if checksum is not None:
            if not re.fullmatch(r"[0-9a-f]{64}", checksum):
                raise AttestationError(
                    f"Cargo package {package['name']!r} has a non-SHA-256 checksum"
                )
            component["hashes"] = [{"alg": "SHA-256", "content": checksum}]
        cargo_components.append(component)

    deb_components: list[dict[str, Any]] = []
    deb_refs: list[str] = []
    for package in deb_packages:
        component_ref = package["purl"]
        deb_refs.append(component_ref)
        deb_components.append(
            {
                "type": "library",
                "bom-ref": component_ref,
                "name": package["name"],
                "version": package["version"],
                "purl": package["purl"],
                "properties": _properties(
                    **{
                        "pgviewkit:architecture": package["architecture"],
                        "pgviewkit:inventory": "image-dpkg-status",
                    }
                ),
            }
        )

    components = [
        os_component,
        application_component,
        archive_component,
        classifier_patch_component,
        completion_patch_component,
        *cargo_components,
        *deb_components,
    ]
    components.sort(key=lambda item: str(item["bom-ref"]))
    if len({str(item["bom-ref"]) for item in components}) != len(components):
        raise AttestationError("generated CycloneDX components have duplicate bom-ref values")

    image_name = image.rsplit("/", 1)[-1].split("@", 1)[0].split(":", 1)[0]
    container_component = {
        "type": "container",
        "bom-ref": container_ref,
        "name": image_name,
        "version": manifest_digest,
        "purl": (
            f"pkg:oci/{quote(image_name, safe='')}@{quote(manifest_digest, safe='')}"
            "?arch=arm64&os=linux"
        ),
        "hashes": [{"alg": "SHA-256", "content": manifest_hex}],
        "properties": _properties(
            **{
                "pgviewkit:config-digest": config_digest,
                "pgviewkit:image-reference": image,
                "pgviewkit:inventory": "podman-oci-image",
                "pgviewkit:manifest-digest": manifest_digest,
                "pgviewkit:platform": image_observation["platform"],
                "pgviewkit:production-eligible": "false",
            }
        ),
    }
    serial = uuid.uuid5(uuid.NAMESPACE_URL, f"oci:{manifest_digest}")
    return {
        "$schema": "http://cyclonedx.org/schema/bom-1.6.schema.json",
        "bomFormat": "CycloneDX",
        "specVersion": CYCLONEDX_SPEC_VERSION,
        "serialNumber": f"urn:uuid:{serial}",
        "version": 1,
        "metadata": {
            "component": container_component,
            "properties": _properties(
                **{
                    "pgviewkit:cargo-component-count": str(len(cargo_components)),
                    "pgviewkit:deb-component-count": str(len(deb_components)),
                    "pgviewkit:generator": "attest-overlay.py",
                    "pgviewkit:inventory-scope": (
                        "oci-manifest,os-release,dpkg-status,runtime-binary,cargo-lock,"
                        "embedded-postgresql,overlay-patches"
                    ),
                }
            ),
        },
        "components": components,
        "dependencies": [
            {"ref": container_ref, "dependsOn": [application_ref, os_ref]},
            {
                "ref": application_ref,
                "dependsOn": sorted(
                    [archive_ref, classifier_patch_ref, completion_patch_ref, *cargo_refs]
                ),
            },
            {"ref": os_ref, "dependsOn": sorted(deb_refs)},
        ],
    }


def compare_observation(expected: Any, actual: Any, path: str = "observation") -> None:
    if expected == actual:
        return
    if isinstance(expected, dict) and isinstance(actual, dict):
        keys = sorted(set(expected) | set(actual))
        for key in keys:
            if key not in expected:
                raise AttestationError(f"{path}.{key}: unexpected observed field")
            if key not in actual:
                raise AttestationError(f"{path}.{key}: observed field is missing")
            compare_observation(expected[key], actual[key], f"{path}.{key}")
        return
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            raise AttestationError(
                f"{path}: expected list length {len(expected)}, got {len(actual)}"
            )
        for index, (expected_item, actual_item) in enumerate(zip(expected, actual, strict=True)):
            compare_observation(expected_item, actual_item, f"{path}[{index}]")
        return
    raise AttestationError(f"{path}: expected {expected!r}, got {actual!r}")


def sbom_evidence(
    sbom_path: Path,
    expected: dict[str, Any],
    manifest_digest: str,
) -> dict[str, Any]:
    if not sbom_path.is_file():
        raise AttestationError(f"SBOM does not exist: {sbom_path}")
    raw = sbom_path.read_bytes()
    document = load_json(raw)
    if not isinstance(document, dict):
        raise AttestationError("SBOM root is not an object")
    compare_observation(expected, document, "sbom")
    component = document.get("metadata", {}).get("component", {})
    properties = {
        item.get("name"): item.get("value")
        for item in component.get("properties", [])
        if isinstance(item, dict)
    }
    if properties.get("pgviewkit:manifest-digest") != manifest_digest:
        raise AttestationError("SBOM is not bound to the observed image manifest")
    return {
        "format": "CycloneDX",
        "spec_version": CYCLONEDX_SPEC_VERSION,
        "document_name": sbom_path.name,
        "document_sha256": sha256_bytes(raw),
        "serial_number": document["serialNumber"],
        "subject_manifest_digest": manifest_digest,
        "component_count": len(document["components"]) + 1,
        "inventory_scope": (
            "oci-manifest,os-release,dpkg-status,runtime-binary,cargo-lock,"
            "embedded-postgresql,overlay-patches"
        ),
    }


def _local_name(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def _required_junit_count(element: ET.Element, name: str, location: str) -> int:
    value = element.get(name)
    if value is None or re.fullmatch(r"[0-9]+", value) is None:
        raise AttestationError(f"{location} has no valid non-negative {name!r} count")
    return int(value)


def _junit_suite_counts(
    suite: ET.Element,
    location: str,
) -> tuple[dict[str, int], int]:
    if _local_name(suite) != "testsuite":
        raise AttestationError(f"{location} is not a testsuite")
    counts = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    suite_count = 1
    for index, child in enumerate(suite):
        child_name = _local_name(child)
        if child_name == "testcase":
            counts["tests"] += 1
            outcomes = [
                _local_name(outcome)
                for outcome in child
                if _local_name(outcome) in {"failure", "error", "skipped"}
            ]
            if len(outcomes) > 1:
                raise AttestationError(
                    f"{location}.testcase[{index}] has multiple terminal outcomes"
                )
            if outcomes:
                outcome = outcomes[0]
                outcome_count = {
                    "failure": "failures",
                    "error": "errors",
                    "skipped": "skipped",
                }[outcome]
                counts[outcome_count] += 1
        elif child_name == "testsuite":
            child_counts, child_suite_count = _junit_suite_counts(
                child, f"{location}.testsuite[{index}]"
            )
            for name in counts:
                counts[name] += child_counts[name]
            suite_count += child_suite_count
    declared = {
        name: _required_junit_count(suite, name, location)
        for name in ("tests", "failures", "errors", "skipped")
    }
    if declared != counts:
        raise AttestationError(
            f"{location} declared counts {declared!r} do not match test cases {counts!r}"
        )
    return counts, suite_count


def junit_evidence(report_path: Path, *, require_passed: bool) -> dict[str, Any]:
    if not report_path.is_file():
        raise AttestationError(f"test report does not exist: {report_path}")
    size = report_path.stat().st_size
    if size == 0:
        raise AttestationError("JUnit report is empty")
    if size > MAX_JUNIT_BYTES:
        raise AttestationError(f"JUnit report exceeds the {MAX_JUNIT_BYTES}-byte validation limit")
    raw = report_path.read_bytes()
    lowered = raw.lower()
    if b"<!doctype" in lowered or b"<!entity" in lowered:
        raise AttestationError("JUnit report must not contain DTD or entity declarations")
    root = ET.fromstring(raw)
    root_name = _local_name(root)
    if root_name == "testsuite":
        counts, suite_count = _junit_suite_counts(root, "junit.testsuite")
    elif root_name == "testsuites":
        counts = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
        suite_count = 0
        direct_suites = [child for child in root if _local_name(child) == "testsuite"]
        if not direct_suites:
            raise AttestationError("JUnit testsuites root has no testsuite")
        for index, suite in enumerate(direct_suites):
            child_counts, child_suite_count = _junit_suite_counts(
                suite, f"junit.testsuites[{index}]"
            )
            for name in counts:
                counts[name] += child_counts[name]
            suite_count += child_suite_count
        count_names = ("tests", "failures", "errors", "skipped")
        present_counts = [name for name in count_names if root.get(name) is not None]
        if present_counts:
            if len(present_counts) != len(count_names):
                raise AttestationError(
                    "junit.testsuites must declare all aggregate counts or none of them"
                )
            declared = {
                name: _required_junit_count(root, name, "junit.testsuites") for name in count_names
            }
            if declared != counts:
                raise AttestationError(
                    f"junit.testsuites declared counts {declared!r} do not match suites {counts!r}"
                )
    else:
        raise AttestationError(f"JUnit root must be testsuite or testsuites, got {root_name!r}")

    executed = counts["tests"] - counts["skipped"]
    passed = executed - counts["failures"] - counts["errors"]
    if counts["tests"] < 1:
        raise AttestationError("JUnit report contains no tests")
    if require_passed:
        if counts["failures"] or counts["errors"]:
            raise AttestationError("passed evidence has JUnit failures or errors")
        if executed < 1:
            raise AttestationError("passed evidence cannot be based on an all-skipped report")
    return {
        "format": "junit-xml",
        "complete": True,
        "suite_count": suite_count,
        **counts,
        "executed": executed,
        "passed": passed,
    }


def test_evidence(args: argparse.Namespace) -> dict[str, Any]:
    if (
        not isinstance(args.test_command, str)
        or not args.test_command.strip()
        or "\0" in args.test_command
        or len(args.test_command) > 4096
    ):
        raise AttestationError("test command must be a non-empty string of at most 4096 characters")
    report_sha256 = None
    report_name = None
    junit = None
    if args.test_report:
        report_path = Path(args.test_report).resolve()
        junit = junit_evidence(report_path, require_passed=args.test_result == "passed")
        report_sha256 = sha256_bytes(report_path.read_bytes())
        report_name = report_path.name
    elif args.test_result == "passed":
        raise AttestationError("a passed attestation requires a complete JUnit report")
    return {
        "result": args.test_result,
        "command": args.test_command,
        "report_name": report_name,
        "report_sha256": report_sha256,
        "junit": junit,
        "claim_basis": (
            "operator-result-bound-to-complete-junit"
            if report_sha256
            else "operator-assertion-without-report"
        ),
    }


def atomic_write_json(path: Path, value: dict[str, Any], force: bool) -> None:
    if path.exists() and not force:
        raise AttestationError(f"refusing to overwrite existing file: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = pretty_json_bytes(value)
    with tempfile.NamedTemporaryFile(
        dir=path.parent, prefix=f".{path.name}.", delete=False
    ) as temporary:
        temporary.write(payload)
        temporary.flush()
        os.fsync(temporary.fileno())
        temporary_path = Path(temporary.name)
    temporary_path.chmod(0o644)
    temporary_path.replace(path)
    print(f"wrote {path} (sha256:{sha256_bytes(payload)})")


def safe_evidence_output(
    workspace: Path,
    evidence_root: Path,
    configured: str,
    required_suffix: str,
) -> Path:
    if required_suffix not in {".json", ".xml"}:
        raise AttestationError(f"unsupported evidence suffix: {required_suffix!r}")
    workspace = workspace.resolve()
    if evidence_root.is_symlink():
        raise AttestationError(f"evidence root must not be a symlink: {evidence_root}")
    evidence_root = evidence_root.resolve()
    try:
        evidence_root.relative_to(workspace)
    except ValueError:
        raise AttestationError(
            f"evidence root must resolve below the workspace: {evidence_root}"
        ) from None

    candidate = Path(configured)
    if not candidate.is_absolute():
        candidate = workspace / candidate
    if candidate.is_symlink():
        raise AttestationError(f"evidence output must not be a symlink: {candidate}")
    resolved = candidate.resolve(strict=False)
    try:
        relative = resolved.relative_to(evidence_root)
    except ValueError:
        raise AttestationError(
            f"evidence output must resolve below {evidence_root}: {resolved}"
        ) from None
    if not relative.parts or resolved.suffix != required_suffix:
        raise AttestationError(
            f"evidence output must be a {required_suffix} file below {evidence_root}: {resolved}"
        )
    if resolved.exists() and not resolved.is_file():
        raise AttestationError(f"evidence output is not a regular file: {resolved}")
    return resolved


def resolve_output(args: argparse.Namespace) -> None:
    print(
        safe_evidence_output(
            Path(args.workspace),
            Path(args.evidence_root),
            args.path,
            args.suffix,
        )
    )


def applied_changes_evidence() -> list[dict[str, Any]]:
    return [
        {
            "order": 1,
            "scope": "postgres-cdc-input-classifier-hunk",
            "file": CLASSIFIER_SOURCE_PATH,
            "added_lines": 1,
            "deleted_lines": 0,
            "patch_sha256": f"sha256:{CLASSIFIER_PATCH_SHA256}",
            "classifier_hunk_provenance": {
                "pull_request": "https://github.com/feldera/feldera/pull/6652",
                "commit": CLASSIFIER_HUNK_PROVENANCE_COMMIT,
                "commit_changed_file_count": 8,
                "full_commit_applied": False,
                "status": "unmerged-red-ci-test-only",
            },
            "excluded_claims": [
                "the full provenance commit was applied",
                "upstream approval or production support",
            ],
        },
        {
            "order": 2,
            "scope": "postgres-cdc-atomic-completion-diagnostic",
            "file": COMPLETION_SOURCE_PATH,
            "added_lines": 551,
            "deleted_lines": 84,
            "patch_sha256": f"sha256:{COMPLETION_PATCH_SHA256}",
            "provenance": {
                "origin": "pgviewkit-local-diagnostic",
                "submitted_upstream": False,
                "upstream_pull_request": None,
                "upstream_commit": None,
                "upstream_supported": False,
            },
            "claimed_effects": [
                (
                    "one completion sender remains atomically owned across buffered "
                    "wakeup, queue flush, and watcher publication"
                ),
                "terminal and zero-row tails explicitly request a processing step",
                "shutdown wakes paused destinations and cancels unresolved senders",
            ],
            "excluded_claims": [
                "correct acknowledgement-frontier binding under output lag",
                "cross-table transaction atomicity",
                "exactly-once delivery or checkpoint recovery",
                "upstream acceptance or production eligibility",
            ],
        },
    ]


def limitations_evidence() -> list[str]:
    return [
        "Unsigned local observation; not publisher attestation.",
        "Cargo fetch and the bundled PostgreSQL archive download use the network.",
        (
            "Commit 19b8d33d8b9fc15049a4b78405e2877dc06cd235 is classifier-hunk "
            "provenance only; its other seven changed files are excluded."
        ),
        (
            "The completion patch is PgViewKit-local, unsubmitted, diagnostic, and "
            "not upstream-supported."
        ),
        (
            "Correct acknowledgement-frontier binding with concurrently lagging output "
            "connectors, and general output-lag durability, remain unproven; v2 is a "
            "known-incomplete diagnostic overlay."
        ),
        "Cross-table atomicity, exactly-once delivery, and checkpoint recovery are excluded.",
        "The SBOM inventories dpkg and Cargo metadata; it is not a vulnerability scan.",
        "Passing this verifier does not make the image production eligible.",
    ]


def write_sbom(args: argparse.Namespace) -> None:
    engine = select_engine(args.engine)
    observation = observe(engine, args.image, Path(args.context_dir).resolve())
    document = cyclonedx_sbom(engine, args.image, observation)
    atomic_write_json(Path(args.output).resolve(), document, args.force)


def generate(args: argparse.Namespace) -> None:
    engine = select_engine(args.engine)
    context_dir = Path(args.context_dir).resolve()
    observation = observe(engine, args.image, context_dir)
    manifest_digest = observation["image"]["manifest_digest"]
    sbom_document = cyclonedx_sbom(engine, args.image, observation)
    sbom = sbom_evidence(Path(args.sbom).resolve(), sbom_document, manifest_digest)
    statement = {
        "_type": "https://in-toto.io/Statement/v1",
        "subject": [
            {
                "name": args.image,
                "digest": {"sha256": manifest_digest.removeprefix("sha256:")},
            }
        ],
        "predicateType": PREDICATE_TYPE,
        "predicate": {
            "schema_version": PREDICATE_SCHEMA_VERSION,
            "generated_at": dt.datetime.now(dt.UTC).isoformat().replace("+00:00", "Z"),
            "build_id": BUILD_ID,
            "production_eligible": False,
            "patch_set": patch_set_evidence(),
            "applied_changes": applied_changes_evidence(),
            "observation": observation,
            "sbom": sbom,
            "test": test_evidence(args),
            "limitations": limitations_evidence(),
        },
    }
    atomic_write_json(Path(args.output).resolve(), statement, args.force)


def _verify_test_evidence(test: Any, args: argparse.Namespace) -> None:
    if not isinstance(test, dict):
        raise AttestationError("attestation test evidence is missing")
    result = test.get("result")
    if result not in {"passed", "failed", "error", "skipped"}:
        raise AttestationError(f"attestation has invalid test result: {result!r}")
    command = test.get("command")
    if (
        not isinstance(command, str)
        or not command.strip()
        or "\0" in command
        or len(command) > 4096
    ):
        raise AttestationError("attestation test command is invalid")
    if args.require_passed and result != "passed":
        raise AttestationError(f"test result is not passed: {result!r}")

    report_sha256 = test.get("report_sha256")
    junit = test.get("junit")
    expected_claim_basis = (
        "operator-result-bound-to-complete-junit"
        if report_sha256
        else "operator-assertion-without-report"
    )
    if test.get("claim_basis") != expected_claim_basis:
        raise AttestationError("attestation test claim basis is inconsistent")
    if result == "passed":
        if not report_sha256 or not isinstance(junit, dict) or junit.get("complete") is not True:
            raise AttestationError("passed attestation is not bound to complete JUnit evidence")
        if not args.test_report:
            raise AttestationError("--test-report is required to re-verify a passed attestation")
    if report_sha256:
        if (
            not isinstance(report_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", report_sha256) is None
        ):
            raise AttestationError("test report SHA-256 is invalid")
        report_name = test.get("report_name")
        if (
            not isinstance(report_name, str)
            or not report_name
            or Path(report_name).name != report_name
        ):
            raise AttestationError("test report name is invalid")
        if not args.test_report:
            raise AttestationError(
                "--test-report is required to re-verify the recorded report hash"
            )
        report_path = Path(args.test_report).resolve()
        actual_report_sha256 = sha256_bytes(report_path.read_bytes())
        if actual_report_sha256 != report_sha256:
            raise AttestationError("test report SHA-256 does not match")
        actual_junit = junit_evidence(report_path, require_passed=result == "passed")
        compare_observation(junit, actual_junit, "test.junit")
    else:
        if junit is not None or test.get("report_name") is not None:
            raise AttestationError("report metadata exists without a report hash")
        if args.test_report:
            raise AttestationError("a report was supplied, but the attestation has no report hash")


def verify(args: argparse.Namespace) -> None:
    attestation_path = Path(args.attestation).resolve()
    statement = load_json(attestation_path.read_bytes())
    if not isinstance(statement, dict):
        raise AttestationError("attestation root is not an object")
    if statement.get("_type") != "https://in-toto.io/Statement/v1":
        raise AttestationError("unsupported statement type")
    if statement.get("predicateType") != PREDICATE_TYPE:
        raise AttestationError("unsupported predicate type")
    predicate = statement.get("predicate", {})
    if not isinstance(predicate, dict):
        raise AttestationError("attestation predicate is missing")
    if predicate.get("schema_version") != PREDICATE_SCHEMA_VERSION:
        raise AttestationError("unsupported predicate schema version")
    if predicate.get("build_id") != BUILD_ID:
        raise AttestationError("unexpected build ID")
    if predicate.get("production_eligible") is not False:
        raise AttestationError("attestation must remain production-ineligible")
    compare_observation(
        limitations_evidence(),
        predicate.get("limitations"),
        "predicate.limitations",
    )
    compare_observation(
        patch_set_evidence(),
        predicate.get("patch_set"),
        "predicate.patch_set",
    )
    compare_observation(
        applied_changes_evidence(),
        predicate.get("applied_changes"),
        "predicate.applied_changes",
    )

    recorded = predicate.get("observation")
    if not isinstance(recorded, dict):
        raise AttestationError("attestation observation is missing")
    recorded_reference = recorded.get("image", {}).get("reference")
    image = args.image or recorded_reference
    if not image:
        raise AttestationError("image reference is missing")
    engine = select_engine(args.engine)
    actual = observe(engine, image, Path(args.context_dir).resolve())
    if args.image:
        recorded = copy.deepcopy(recorded)
        recorded["image"]["reference"] = args.image
    compare_observation(recorded, actual)

    expected_subject = [
        {
            "name": recorded_reference,
            "digest": {"sha256": actual["image"]["manifest_digest"].removeprefix("sha256:")},
        }
    ]
    compare_observation(expected_subject, statement.get("subject"), "subject")

    expected_sbom = cyclonedx_sbom(engine, image, actual)
    actual_sbom_evidence = sbom_evidence(
        Path(args.sbom).resolve(),
        expected_sbom,
        actual["image"]["manifest_digest"],
    )
    compare_observation(predicate.get("sbom"), actual_sbom_evidence, "predicate.sbom")

    test = predicate.get("test")
    _verify_test_evidence(test, args)
    print(
        "attestation verified: "
        f"manifest={actual['image']['manifest_digest']} "
        f"config={actual['image']['config_digest']} "
        f"binary=sha256:{actual['runtime_binary']['sha256']} "
        f"sbom=sha256:{actual_sbom_evidence['document_sha256']} "
        f"test={test.get('result')}"
    )


def validate_junit(args: argparse.Namespace) -> None:
    evidence = junit_evidence(
        Path(args.test_report).resolve(),
        require_passed=args.require_passed,
    )
    print(
        "JUnit verified: "
        f"tests={evidence['tests']} passed={evidence['passed']} "
        f"skipped={evidence['skipped']} failures={evidence['failures']} "
        f"errors={evidence['errors']}"
    )


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    subcommands = root.add_subparsers(dest="command", required=True)

    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("--engine", help="container engine; only Podman is accepted")
    shared.add_argument(
        "--context-dir",
        default=str(Path(__file__).resolve().parent),
        help="overlay build-context directory",
    )

    sbom_parser = subcommands.add_parser(
        "sbom", parents=[shared], help="create a deterministic CycloneDX image SBOM"
    )
    sbom_parser.add_argument("--image", required=True)
    sbom_parser.add_argument("--output", required=True)
    sbom_parser.add_argument("--force", action="store_true")
    sbom_parser.set_defaults(function=write_sbom)

    generate_parser = subcommands.add_parser(
        "generate", parents=[shared], help="create an observed in-toto statement"
    )
    generate_parser.add_argument("--image", required=True)
    generate_parser.add_argument(
        "--test-result",
        required=True,
        choices=("passed", "failed", "error", "skipped"),
    )
    generate_parser.add_argument("--test-command", required=True)
    generate_parser.add_argument("--test-report")
    generate_parser.add_argument("--sbom", required=True)
    generate_parser.add_argument("--output", required=True)
    generate_parser.add_argument("--force", action="store_true")
    generate_parser.set_defaults(function=generate)

    verify_parser = subcommands.add_parser(
        "verify", parents=[shared], help="re-observe and compare an in-toto statement"
    )
    verify_parser.add_argument("--attestation", required=True)
    verify_parser.add_argument("--image", help="override the recorded image reference")
    verify_parser.add_argument("--test-report")
    verify_parser.add_argument("--sbom", required=True)
    verify_parser.add_argument("--require-passed", action="store_true")
    verify_parser.set_defaults(function=verify)

    junit_parser = subcommands.add_parser(
        "validate-junit", help="validate JUnit structure and aggregate counts"
    )
    junit_parser.add_argument("--test-report", required=True)
    junit_parser.add_argument("--require-passed", action="store_true")
    junit_parser.set_defaults(function=validate_junit)

    output_parser = subcommands.add_parser(
        "resolve-output",
        help="resolve and validate an evidence output below a workspace evidence root",
    )
    output_parser.add_argument("--workspace", required=True)
    output_parser.add_argument("--evidence-root", required=True)
    output_parser.add_argument("--path", required=True)
    output_parser.add_argument("--suffix", required=True, choices=(".json", ".xml"))
    output_parser.set_defaults(function=resolve_output)
    return root


def main() -> int:
    args = parser().parse_args()
    try:
        args.function(args)
    except (
        AttestationError,
        ET.ParseError,
        json.JSONDecodeError,
        OSError,
        tomllib.TOMLDecodeError,
        UnicodeDecodeError,
    ) as error:
        print(f"attestation error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
