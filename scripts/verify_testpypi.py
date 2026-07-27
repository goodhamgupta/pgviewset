"""Verify that TestPyPI has an exact, non-yanked copy of local release artifacts."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import re
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen

PROJECT_NAME = "pgviewkit"
TEST_PYPI_API = "https://test.pypi.org/pypi"
TEST_PYPI_FILE_HOST = "test-files.pythonhosted.org"
USER_AGENT = "pgviewkit-testpypi-verifier/1"
SHA256 = re.compile(r"[0-9a-f]{64}")


class VerificationError(RuntimeError):
    """Raised when the local or remote release set is not exact."""


@dataclass(frozen=True)
class LocalDistribution:
    """Local artifact facts that must match TestPyPI."""

    filename: str
    path: Path
    packagetype: str
    python_version: str
    sha256: str
    size: int
    version: str


def _canonicalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _expected_files(version: str) -> dict[str, tuple[str, str]]:
    return {
        f"{PROJECT_NAME}-{version}-py3-none-any.whl": ("bdist_wheel", "py3"),
        f"{PROJECT_NAME}-{version}.tar.gz": ("sdist", "source"),
    }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as artifact:
        for block in iter(lambda: artifact.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def discover_distributions(
    dist: Path,
    versions: Sequence[str],
) -> dict[str, tuple[LocalDistribution, ...]]:
    """Validate and describe the complete local release inventory."""
    if not versions:
        raise VerificationError("at least one expected version is required")
    if len(set(versions)) != len(versions):
        raise VerificationError("expected versions must be unique")
    if dist.is_symlink() or not dist.is_dir():
        raise VerificationError(f"distribution path is not a real directory: {dist}")

    expected: dict[str, tuple[str, str, str]] = {}
    for version in versions:
        if not version or "/" in version or "\\" in version:
            raise VerificationError(f"invalid expected version: {version!r}")
        for filename, (packagetype, python_version) in _expected_files(version).items():
            expected[filename] = (version, packagetype, python_version)

    entries = list(dist.iterdir())
    actual_names = {entry.name for entry in entries}
    if len(actual_names) != len(entries):
        raise VerificationError("distribution directory contains duplicate names")
    expected_names = set(expected)
    if actual_names != expected_names:
        missing = sorted(expected_names - actual_names)
        extra = sorted(actual_names - expected_names)
        raise VerificationError(
            f"distribution inventory mismatch; missing={missing!r}, extra={extra!r}"
        )

    releases: dict[str, list[LocalDistribution]] = {version: [] for version in versions}
    for filename in sorted(expected):
        path = dist / filename
        if path.is_symlink() or not path.is_file():
            raise VerificationError(f"distribution is not a real regular file: {filename}")
        version, packagetype, python_version = expected[filename]
        releases[version].append(
            LocalDistribution(
                filename=filename,
                path=path,
                packagetype=packagetype,
                python_version=python_version,
                sha256=_sha256(path),
                size=path.stat().st_size,
                version=version,
            )
        )
    return {version: tuple(artifacts) for version, artifacts in releases.items()}


def release_url(version: str) -> str:
    """Return the only registry endpoint this verifier may query."""
    return f"{TEST_PYPI_API}/{quote(PROJECT_NAME, safe='')}/{quote(version, safe='')}/json"


def _fetch_release(version: str, timeout_seconds: float) -> Mapping[str, Any]:
    request = Request(
        release_url(version),
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
    )
    with urlopen(request, timeout=timeout_seconds) as response:
        payload = json.load(response)
    if not isinstance(payload, Mapping):
        raise VerificationError(f"{version}: TestPyPI returned a non-object JSON document")
    return payload


def _require_mapping(value: object, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise VerificationError(f"{label} must be an object")
    return value


def _require_release_file_url(value: object, filename: str) -> str:
    if not isinstance(value, str):
        raise VerificationError(f"{filename}: url must be a string")
    parsed = urlparse(value)
    if (
        parsed.scheme != "https"
        or parsed.hostname != TEST_PYPI_FILE_HOST
        or not parsed.path.endswith(f"/{quote(filename)}")
        or parsed.params
        or parsed.query
        or parsed.fragment
    ):
        raise VerificationError(f"{filename}: unexpected TestPyPI file URL")
    return value


def verify_release(
    payload: Mapping[str, Any],
    *,
    version: str,
    local: Sequence[LocalDistribution],
) -> dict[str, str]:
    """Require one TestPyPI release to match its two local artifacts exactly."""
    info = _require_mapping(payload.get("info"), f"{version}: info")
    remote_name = info.get("name")
    if not isinstance(remote_name, str) or _canonicalize_name(remote_name) != PROJECT_NAME:
        raise VerificationError(f"{version}: unexpected project name")
    if info.get("version") != version:
        raise VerificationError(f"{version}: release metadata has the wrong version")
    if info.get("yanked") is not False:
        raise VerificationError(f"{version}: release is yanked or has no yanked status")

    urls = payload.get("urls")
    if not isinstance(urls, list):
        raise VerificationError(f"{version}: urls must be a list")
    if len(urls) != len(local):
        raise VerificationError(
            f"{version}: expected {len(local)} remote files, observed {len(urls)}"
        )

    remote_by_filename: dict[str, Mapping[str, Any]] = {}
    for index, value in enumerate(urls):
        remote = _require_mapping(value, f"{version}: urls[{index}]")
        filename = remote.get("filename")
        if not isinstance(filename, str):
            raise VerificationError(f"{version}: urls[{index}].filename must be a string")
        if filename in remote_by_filename:
            raise VerificationError(f"{version}: duplicate remote filename: {filename}")
        remote_by_filename[filename] = remote

    local_by_filename = {artifact.filename: artifact for artifact in local}
    if set(remote_by_filename) != set(local_by_filename):
        raise VerificationError(f"{version}: remote filename inventory does not match local")

    remote_urls: dict[str, str] = {}
    for filename, artifact in local_by_filename.items():
        remote = remote_by_filename[filename]
        if remote.get("packagetype") != artifact.packagetype:
            raise VerificationError(f"{filename}: unexpected package type")
        if remote.get("python_version") != artifact.python_version:
            raise VerificationError(f"{filename}: unexpected Python version marker")
        if remote.get("yanked") is not False:
            raise VerificationError(f"{filename}: file is yanked or has no yanked status")
        size = remote.get("size")
        if isinstance(size, bool) or not isinstance(size, int) or size != artifact.size:
            raise VerificationError(f"{filename}: remote size does not match local")
        digests = _require_mapping(remote.get("digests"), f"{filename}: digests")
        sha256 = digests.get("sha256")
        if not isinstance(sha256, str) or SHA256.fullmatch(sha256) is None:
            raise VerificationError(f"{filename}: malformed SHA-256 digest")
        if not hmac.compare_digest(sha256, artifact.sha256):
            raise VerificationError(f"{filename}: remote SHA-256 does not match local")
        remote_urls[filename] = _require_release_file_url(remote.get("url"), filename)
    return remote_urls


def verify_testpypi(
    releases: Mapping[str, Sequence[LocalDistribution]],
    *,
    attempts: int,
    delay_seconds: float,
    timeout_seconds: float,
    fetch: Callable[[str, float], Mapping[str, Any]] = _fetch_release,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, dict[str, str]]:
    """Retry boundedly until every requested release is exact on TestPyPI."""
    if attempts < 1:
        raise VerificationError("attempts must be at least one")
    if delay_seconds < 0:
        raise VerificationError("delay seconds must not be negative")
    if timeout_seconds <= 0:
        raise VerificationError("timeout seconds must be positive")

    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            remote_urls: dict[str, dict[str, str]] = {}
            for version, local in releases.items():
                remote_urls[version] = verify_release(
                    fetch(version, timeout_seconds),
                    version=version,
                    local=local,
                )
            return remote_urls
        except (
            HTTPError,
            URLError,
            TimeoutError,
            json.JSONDecodeError,
            VerificationError,
        ) as error:
            last_error = error
            if attempt == attempts:
                break
            print(
                f"TestPyPI verification attempt {attempt}/{attempts} is not ready: {error}",
                file=sys.stderr,
            )
            sleep(delay_seconds)
    raise VerificationError(
        f"TestPyPI did not expose the exact release set after {attempts} attempts: {last_error}"
    )


def _download_distribution(
    artifact: LocalDistribution,
    url: str,
    destination: Path,
    *,
    timeout_seconds: float,
) -> None:
    request = Request(
        url,
        headers={"Accept": "application/octet-stream", "User-Agent": USER_AGENT},
    )
    temporary_path: Path | None = None
    try:
        with (
            urlopen(request, timeout=timeout_seconds) as response,
            tempfile.NamedTemporaryFile(
                dir=destination,
                prefix=f".{artifact.filename}.",
                delete=False,
            ) as downloaded,
        ):
            temporary_path = Path(downloaded.name)
            _require_release_file_url(response.geturl(), artifact.filename)
            digest = hashlib.sha256()
            size = 0
            while block := response.read(1024 * 1024):
                size += len(block)
                if size > artifact.size:
                    raise VerificationError(
                        f"{artifact.filename}: downloaded file exceeds expected size"
                    )
                digest.update(block)
                downloaded.write(block)
        if size != artifact.size:
            raise VerificationError(f"{artifact.filename}: downloaded size does not match local")
        if not hmac.compare_digest(digest.hexdigest(), artifact.sha256):
            raise VerificationError(f"{artifact.filename}: downloaded SHA-256 does not match local")
        target = destination / artifact.filename
        if target.exists() or target.is_symlink():
            raise VerificationError(f"{artifact.filename}: download target already exists")
        temporary_path.replace(target)
        temporary_path = None
    except (HTTPError, URLError, TimeoutError) as error:
        raise VerificationError(f"{artifact.filename}: download failed: {error}") from error
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def download_distributions(
    releases: Mapping[str, Sequence[LocalDistribution]],
    remote_urls: Mapping[str, Mapping[str, str]],
    destination: Path,
    *,
    timeout_seconds: float,
) -> None:
    """Download and hash-check every verified TestPyPI distribution."""
    if destination.is_symlink():
        raise VerificationError(f"download path is a symlink: {destination}")
    if destination.exists():
        if not destination.is_dir():
            raise VerificationError(f"download path is not a real directory: {destination}")
        if any(destination.iterdir()):
            raise VerificationError(f"download directory is not empty: {destination}")
    else:
        destination.mkdir()

    if set(remote_urls) != set(releases):
        raise VerificationError("remote download version inventory does not match local")
    for version, artifacts in releases.items():
        version_urls = remote_urls[version]
        expected_names = {artifact.filename for artifact in artifacts}
        if set(version_urls) != expected_names:
            raise VerificationError(f"{version}: remote download inventory does not match local")
        for artifact in artifacts:
            _download_distribution(
                artifact,
                version_urls[artifact.filename],
                destination,
                timeout_seconds=timeout_seconds,
            )


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least one")
    return parsed


def _nonnegative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return parsed


def _positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def _print_inventory(releases: Mapping[str, Sequence[LocalDistribution]]) -> None:
    for version in releases:
        for artifact in releases[version]:
            print(f"{artifact.sha256}  {artifact.filename}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dist", type=Path)
    parser.add_argument(
        "--version",
        action="append",
        required=True,
        dest="versions",
        help="expected release version; repeat for the complete release set",
    )
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--download-dir", type=Path)
    parser.add_argument("--attempts", type=_positive_int, default=18)
    parser.add_argument("--delay-seconds", type=_nonnegative_float, default=5.0)
    parser.add_argument("--timeout-seconds", type=_positive_float, default=15.0)
    args = parser.parse_args()

    try:
        releases = discover_distributions(args.dist, args.versions)
        _print_inventory(releases)
        if args.local_only:
            if args.download_dir is not None:
                raise VerificationError("--download-dir cannot be used with --local-only")
            print(f"validated complete local release set for {PROJECT_NAME}")
            return
        remote_urls = verify_testpypi(
            releases,
            attempts=args.attempts,
            delay_seconds=args.delay_seconds,
            timeout_seconds=args.timeout_seconds,
        )
        if args.download_dir is not None:
            download_distributions(
                releases,
                remote_urls,
                args.download_dir,
                timeout_seconds=args.timeout_seconds,
            )
    except VerificationError as error:
        raise SystemExit(str(error)) from error
    versions = ", ".join(args.versions)
    print(f"verified {PROJECT_NAME} releases on TestPyPI: {versions}")


if __name__ == "__main__":
    main()
