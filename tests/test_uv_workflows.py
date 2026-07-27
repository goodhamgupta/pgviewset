from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON_TOKEN = re.compile(r"(?<![\w-])python(?:3(?:\.\d+)*)?(?![\w-])")
PIP_TOKEN = re.compile(r"(?<![\w-])pip(?:3)?(?![\w-])")
DIRECT_VENV_PYTHON = re.compile(r"(?:^|[\s\"'])(?:\.[^/\s\"']*/)?bin/python(?:3(?:\.\d+)*)?")
UV_TOKEN = re.compile(r"(?:^|[\s;|&])uv(?:[\s]|$)")
COMMAND_BOUNDARY = re.compile(r"(?:&&|\|\||[;|&])")
WORKFLOW_RUN = re.compile(r"^\s*(?:-\s+)?run:\s*(.*)$")


def _command_surfaces() -> list[Path]:
    surfaces = [ROOT / "Makefile"]
    surfaces.extend(sorted((ROOT / ".github" / "workflows").glob("*.yml")))
    surfaces.extend(sorted((ROOT / ".github" / "workflows").glob("*.yaml")))
    surfaces.extend(sorted((ROOT / "scripts").rglob("*.sh")))
    surfaces.extend(sorted((ROOT / "tests" / "infra").rglob("*.sh")))
    surfaces.extend(sorted(ROOT.glob("compose*.yml")))
    surfaces.extend(sorted(ROOT.glob("compose*.yaml")))
    return surfaces


def _python_script_surfaces() -> list[Path]:
    surfaces = list((ROOT / "scripts").rglob("*.py"))
    surfaces.extend((ROOT / "tests" / "infra").rglob("*.py"))
    return sorted(surfaces)


def _command_lines(path: Path) -> Iterator[tuple[int, str]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    if path.parent != ROOT / ".github" / "workflows":
        yield from enumerate(lines, start=1)
        return

    block_indent: int | None = None
    for line_number, line in enumerate(lines, start=1):
        indentation = len(line) - len(line.lstrip())
        if block_indent is not None:
            if not line.strip() or indentation > block_indent:
                yield line_number, line
                continue
            block_indent = None

        match = WORKFLOW_RUN.match(line)
        if match is None:
            continue
        command = match.group(1)
        if command in {"|", "|-", ">", ">-"}:
            block_indent = indentation
        else:
            yield line_number, command


def _uv_precedes(line: str, start: int) -> bool:
    command_segment = COMMAND_BOUNDARY.split(line[:start])[-1]
    return UV_TOKEN.search(command_segment) is not None


def test_executable_workflows_use_uv_for_python_tooling() -> None:
    violations: list[str] = []

    for path in _command_surfaces():
        for line_number, line in _command_lines(path):
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: raw Python: {line}"
                for match in PYTHON_TOKEN.finditer(line)
                if not _uv_precedes(line, match.start())
            )
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: raw pip: {line}"
                for match in PIP_TOKEN.finditer(line)
                if not _uv_precedes(line, match.start())
            )
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: direct venv Python: {line}"
                for _match in DIRECT_VENV_PYTHON.finditer(line)
            )

    for path in _python_script_surfaces():
        first_line = path.read_text(encoding="utf-8").partition("\n")[0]
        if first_line.startswith("#!") and PYTHON_TOKEN.search(first_line):
            violations.append(f"{path.relative_to(ROOT)}:1: Python shebang: {first_line}")

    assert not violations, "\n".join(violations)


def test_testpypi_publish_workflow_is_pinned_and_secret_isolated() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    publish_job = workflow.split("\n  publish:\n", maxsplit=1)[1].split(
        "\n  verify:\n", maxsplit=1
    )[0]

    assert "permissions: {}" in workflow
    assert publish_job.count("permissions: {}") == 1
    assert workflow.count("${{ secrets.TEST_PYPI_TOKEN }}") == 1
    assert "UV_PUBLISH_TOKEN: ${{ secrets.TEST_PYPI_TOKEN }}" in publish_job
    assert "actions/checkout@" not in publish_job
    assert publish_job.index("Validate complete release set and hashes") < publish_job.index(
        "UV_PUBLISH_TOKEN"
    )
    assert publish_job.index("UV_PUBLISH_TOKEN") < publish_job.index("uv publish")
    assert "--publish-url https://test.pypi.org/legacy/" in publish_job
    assert "--check-url https://test.pypi.org/simple/" in publish_job
    assert "--trusted-publishing never" in publish_job
    assert "--no-attestations" in publish_job
    assert "--no-config" in publish_job
    assert "upload.pypi.org" not in workflow
    assert "--download-dir testpypi-dist" in workflow
    assert workflow.count("--default-index https://pypi.org/simple/") == 6

    action_references = re.findall(r"uses:\s+[^@\s]+@([^\s]+)", workflow)
    assert action_references
    assert all(re.fullmatch(r"[0-9a-f]{40}", reference) for reference in action_references)


def test_testpypi_publish_workflow_releases_every_declared_version() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    releases = {
        "0.1.0a1": (
            "1f5450f4ee7bc6710fc0dcedf154c597d94ea2da",
            "4d903f13a7bc1b1d798cd933487f39992ae8e8a79e0a9bb038ca6b7bad43fd38",
            "a83c113f51c549fb521d630f559981d918a3d565dbfe436a13718ba2ae478477",
        ),
        "0.2.0a1": (
            "1a1bf5336a254581d258879ccaf58acbf5446a57",
            "7773a97fe3195f8447c4685a0d9ed2b61c96e2e43af3377fc2888482ab6b3e89",
            "f823f64627425198ed4f188b2b1e0eca44d77ee09fb55abbffcd310237418012",
        ),
        "0.3.0a1": (
            "21b6e89b9ea0c5e6c74b688022d35513dcf25636",
            "4209e5ddc1cc47bbafbf532c39a72ca73e3c38143cae5fa8cc74cc43e2a0c1d3",
            "9ebd4336969a9ed4c6f470f20a5a5090261e1083a8086a5c84c30c84205ddf73",
        ),
    }

    for version, (revision, wheel_sha256, sdist_sha256) in releases.items():
        assert f"version: {version}" in workflow
        assert f"revision: {revision}" in workflow
        assert f"dist/pgviewkit-{version}-py3-none-any.whl" in workflow
        assert f"dist/pgviewkit-{version}.tar.gz" in workflow
        assert wheel_sha256 in workflow
        assert sdist_sha256 in workflow

    assert workflow.count("if: github.ref == 'refs/heads/main'") == 3
    assert "persist-credentials: false" in workflow
