"""Print the source-tree package version for release automation."""

from __future__ import annotations

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def project_version(root: Path = ROOT) -> str:
    with (root / "pyproject.toml").open("rb") as file:
        configuration = tomllib.load(file)
    project = configuration.get("project")
    if not isinstance(project, dict):
        raise ValueError("pyproject.toml must contain a project table")
    version = project.get("version")
    if not isinstance(version, str) or not version:
        raise ValueError("pyproject.toml project.version must be a non-empty string")
    return version


if __name__ == "__main__":
    print(project_version())
