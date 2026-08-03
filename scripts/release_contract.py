"""Validate source, tag, and artifact identity for release workflows."""

from __future__ import annotations

import argparse
import re
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

STABLE_VERSION = re.compile(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)")


class ReleaseContractError(RuntimeError):
    """Raised when release identity or inventory is unsafe."""


@dataclass(frozen=True)
class ReleaseIdentity:
    name: str
    version: str

    @property
    def tag(self) -> str:
        return f"v{self.version}"

    @property
    def wheel(self) -> str:
        normalized = self.name.replace("-", "_")
        return f"{normalized}-{self.version}-py3-none-any.whl"

    @property
    def sdist(self) -> str:
        return f"{self.name}-{self.version}.tar.gz"


def read_identity(root: Path) -> ReleaseIdentity:
    with (root / "pyproject.toml").open("rb") as file:
        configuration = tomllib.load(file)
    project = configuration.get("project")
    if not isinstance(project, dict):
        raise ReleaseContractError("pyproject.toml must contain a project table")
    name = project.get("name")
    version = project.get("version")
    if not isinstance(name, str) or not name:
        raise ReleaseContractError("project.name must be a non-empty string")
    if not isinstance(version, str) or not version:
        raise ReleaseContractError("project.version must be a non-empty string")
    return ReleaseIdentity(name=name, version=version)


def validate_tag(identity: ReleaseIdentity, tag: str, *, require_stable: bool) -> None:
    if tag != identity.tag:
        raise ReleaseContractError(f"release tag must be {identity.tag!r}, got {tag!r}")
    if require_stable and STABLE_VERSION.fullmatch(identity.version) is None:
        raise ReleaseContractError(
            f"production PyPI publication requires a stable X.Y.Z version, got {identity.version!r}"
        )


def validate_dist(identity: ReleaseIdentity, dist: Path) -> tuple[Path, Path]:
    if dist.is_symlink() or not dist.is_dir():
        raise ReleaseContractError(f"distribution path must be a real directory: {dist}")
    expected = {identity.wheel, identity.sdist}
    entries = list(dist.iterdir())
    actual = {entry.name for entry in entries}
    if actual != expected:
        message = (
            f"distribution inventory mismatch; expected={sorted(expected)!r}, "
            f"actual={sorted(actual)!r}"
        )
        raise ReleaseContractError(message)
    for entry in entries:
        if entry.is_symlink() or not entry.is_file():
            raise ReleaseContractError(f"distribution must be a real file: {entry}")
    return dist / identity.wheel, dist / identity.sdist


def write_github_output(path: Path, identity: ReleaseIdentity) -> None:
    values = {
        "name": identity.name,
        "version": identity.version,
        "tag": identity.tag,
        "wheel": identity.wheel,
        "sdist": identity.sdist,
    }
    with path.open("a", encoding="utf-8") as output:
        for key, value in values.items():
            if "\n" in value or "\r" in value:
                raise ReleaseContractError(f"unsafe GitHub output value for {key}")
            output.write(f"{key}={value}\n")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    subparsers = parser.add_subparsers(dest="command", required=True)

    tag = subparsers.add_parser("validate-tag")
    tag.add_argument("--tag", required=True)
    tag.add_argument("--require-stable", action="store_true")
    tag.add_argument("--github-output", type=Path)

    dist = subparsers.add_parser("validate-dist")
    dist.add_argument("dist", type=Path)

    subparsers.add_parser("version")
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    arguments = _parser().parse_args(argv)
    identity = read_identity(arguments.root.resolve())
    if arguments.command == "validate-tag":
        validate_tag(identity, arguments.tag, require_stable=arguments.require_stable)
        if arguments.github_output is not None:
            write_github_output(arguments.github_output, identity)
        print(f"validated release tag {identity.tag}")
    elif arguments.command == "validate-dist":
        validate_dist(identity, arguments.dist.resolve())
        print(f"validated {identity.wheel} and {identity.sdist}")
    else:
        print(identity.version)


if __name__ == "__main__":
    main()
