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
