"""Build, validate, and byte-compare two reproducible release artifact sets."""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from scripts import check_dist

SOURCE_DATE_EPOCH = "1784937600"
ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_NAMES = (
    check_dist.EXPECTED_WHEEL_FILENAME,
    check_dist.EXPECTED_SDIST_FILENAME,
)
DIST = ROOT / "dist"
BUILD_CONSTRAINTS = ROOT / "build-constraints.txt"
CHECKER = ROOT / "scripts" / "check_dist.py"


def _run(command: list[str]) -> None:
    subprocess.run(command, cwd=ROOT, env=_build_environment(), check=True)


def _build_environment() -> dict[str, str]:
    environment = os.environ.copy()
    requested_epoch = environment.get("SOURCE_DATE_EPOCH", SOURCE_DATE_EPOCH)
    if requested_epoch != SOURCE_DATE_EPOCH:
        raise RuntimeError(
            f"SOURCE_DATE_EPOCH must be {SOURCE_DATE_EPOCH}, got {requested_epoch!r}"
        )
    environment["SOURCE_DATE_EPOCH"] = SOURCE_DATE_EPOCH
    return environment


def _build(output: Path) -> None:
    _run(
        [
            "uv",
            "build",
            "--clear",
            "--out-dir",
            str(output),
            "--build-constraint",
            str(BUILD_CONSTRAINTS),
            "--require-hashes",
        ]
    )
    _run([sys.executable, str(CHECKER), str(output), "--source-root", str(ROOT)])


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def main() -> None:
    if not BUILD_CONSTRAINTS.is_file():
        raise SystemExit(f"missing build constraints: {BUILD_CONSTRAINTS}")

    _build(DIST)
    with tempfile.TemporaryDirectory(prefix="pgviewkit-repro-") as directory:
        comparison = Path(directory)
        _build(comparison)
        for name in ARTIFACT_NAMES:
            release = DIST / name
            rebuilt = comparison / name
            if release.read_bytes() != rebuilt.read_bytes():
                raise SystemExit(f"non-reproducible artifact: {name}")
            print(f"{_sha256(release)}  {release.relative_to(ROOT)}")

    print(f"reproducible release verified with SOURCE_DATE_EPOCH={SOURCE_DATE_EPOCH}")


if __name__ == "__main__":
    main()
