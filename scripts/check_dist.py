"""Fail closed on malformed or incomplete pgviewkit wheel/sdist artifacts."""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import re
import stat
import struct
import tarfile
import tomllib
import zipfile
from collections import Counter, defaultdict
from datetime import UTC, datetime
from email.parser import BytesParser
from pathlib import Path, PurePosixPath

DEFAULT_SOURCE_ROOT = Path(__file__).resolve().parents[1]


def _release_identity(source_root: Path) -> tuple[str, str]:
    with (source_root / "pyproject.toml").open("rb") as file:
        configuration = tomllib.load(file)
    project = configuration.get("project")
    if not isinstance(project, dict):
        raise ValueError("pyproject.toml must contain a project table")
    name = project.get("name")
    version = project.get("version")
    if not isinstance(name, str) or not name:
        raise ValueError("pyproject.toml project.name must be a non-empty string")
    if not isinstance(version, str) or not version:
        raise ValueError("pyproject.toml project.version must be a non-empty string")
    return name, version


EXPECTED_NAME, EXPECTED_VERSION = _release_identity(DEFAULT_SOURCE_ROOT)
EXPECTED_SOURCE_DATE_EPOCH = 1_784_937_600
EXPECTED_SDIST_ROOT = f"{EXPECTED_NAME}-{EXPECTED_VERSION}"
EXPECTED_SDIST_FILENAME = f"{EXPECTED_SDIST_ROOT}.tar.gz"
EXPECTED_WHEEL_FILENAME = f"{EXPECTED_SDIST_ROOT}-py3-none-any.whl"
EXPECTED_DIST_INFO = f"{EXPECTED_SDIST_ROOT}.dist-info"
EXPECTED_ZIP_DATETIME = datetime.fromtimestamp(EXPECTED_SOURCE_DATE_EPOCH, tz=UTC).timetuple()[:6]
SDIST_ROOT_FILES = frozenset(
    {
        ".gitignore",
        "CHANGELOG.md",
        "CONTRIBUTING.md",
        "LICENSE",
        "Makefile",
        "README.md",
        "SECURITY.md",
        "build-constraints.in",
        "build-constraints.txt",
        "compose.e2e.yaml",
        "compose.production-e2e.yaml",
        "compose.verified-e2e.yaml",
        "pyproject.toml",
        "uv.lock",
    }
)
SDIST_SOURCE_TREES = (
    Path(".github"),
    Path("docs"),
    Path("examples"),
    Path("python"),
    Path("scripts"),
    Path("spec"),
    Path("tests"),
)
IGNORED_SOURCE_PARTS = frozenset(
    {
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "__pycache__",
        "generated",
        "traces",
    }
)
REQUIREMENT_PATTERN = re.compile(
    r"(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)"
    r"(?P<extras>\[[A-Za-z0-9._,-]+\])?"
    r"(?P<specifiers>[<>=!~].*)?"
)


def _project_configuration(source_root: Path) -> dict[str, object]:
    with (source_root / "pyproject.toml").open("rb") as file:
        configuration = tomllib.load(file)
    project = configuration.get("project")
    build_system = configuration.get("build-system")
    if not isinstance(project, dict) or not isinstance(build_system, dict):
        raise ValueError("pyproject.toml must contain project and build-system tables")
    if project.get("name") != EXPECTED_NAME or project.get("version") != EXPECTED_VERSION:
        raise ValueError("pyproject.toml project identity does not match the release contract")
    return configuration


def _string_list(value: object, *, field: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError(f"pyproject.toml {field} must be a list of strings")
    return value


def _normalize_specifiers(value: str, *, field: str) -> str:
    parts = [part.strip() for part in value.split(",")]
    if not parts or any(
        not part or not re.fullmatch(r"(?:===|==|~=|!=|<=|>=|<|>)[^,]+", part) for part in parts
    ):
        raise ValueError(f"pyproject.toml {field} contains unsupported specifiers: {value!r}")
    return ",".join(sorted(parts))


def _canonical_requirement(value: str, *, field: str) -> str:
    if any(character.isspace() for character in value) or ";" in value or "@" in value:
        raise ValueError(f"pyproject.toml {field} contains an unsupported requirement: {value!r}")
    match = REQUIREMENT_PATTERN.fullmatch(value)
    if match is None:
        raise ValueError(f"pyproject.toml {field} contains an invalid requirement: {value!r}")
    specifiers = match.group("specifiers")
    normalized = _normalize_specifiers(specifiers, field=field) if specifiers is not None else ""
    return f"{match.group('name')}{match.group('extras') or ''}{normalized}"


def _expected_metadata(source_root: Path) -> dict[str, list[str]]:
    configuration = _project_configuration(source_root)
    project = configuration["project"]
    assert isinstance(project, dict)

    readme = project.get("readme")
    license_expression = project.get("license")
    requires_python = project.get("requires-python")
    authors = project.get("authors")
    optional = project.get("optional-dependencies")
    urls = project.get("urls")
    if readme != "README.md":
        raise ValueError("pyproject.toml project.readme must be README.md")
    if not isinstance(license_expression, str) or not isinstance(requires_python, str):
        raise ValueError("pyproject.toml license and requires-python must be strings")
    if (
        not isinstance(authors, list)
        or len(authors) != 1
        or not isinstance(authors[0], dict)
        or set(authors[0]) != {"name"}
        or not isinstance(authors[0]["name"], str)
    ):
        raise ValueError("release metadata requires exactly one named author")
    if not isinstance(optional, dict):
        raise ValueError("pyproject.toml optional-dependencies must be a table")
    if (
        not isinstance(urls, dict)
        or not urls
        or not all(
            isinstance(label, str)
            and label
            and "," not in label
            and isinstance(url, str)
            and url.startswith("https://")
            for label, url in urls.items()
        )
    ):
        raise ValueError("pyproject.toml project.urls must be a non-empty HTTPS URL table")

    dependencies = [
        _canonical_requirement(item, field="project.dependencies")
        for item in _string_list(project.get("dependencies"), field="project.dependencies")
    ]
    extras: list[str] = []
    for extra in sorted(optional):
        requirements = optional[extra]
        if not isinstance(extra, str) or not re.fullmatch(r"[a-z0-9-]+", extra):
            raise ValueError(f"unsupported optional-dependency name: {extra!r}")
        extras.append(extra)
        dependencies.extend(
            (
                f"{_canonical_requirement(requirement, field=f'optional {extra}')}; "
                f"extra == '{extra}'"
            )
            for requirement in _string_list(
                requirements, field=f"project.optional-dependencies.{extra}"
            )
        )

    expected = {
        "Metadata-Version": ["2.4"],
        "Name": [EXPECTED_NAME],
        "Version": [EXPECTED_VERSION],
        "Summary": [str(project.get("description"))],
        "Author": [authors[0]["name"]],
        "License-Expression": [license_expression],
        "License-File": _string_list(project.get("license-files"), field="project.license-files"),
        "Keywords": [",".join(_string_list(project.get("keywords"), field="project.keywords"))],
        "Classifier": _string_list(project.get("classifiers"), field="project.classifiers"),
        "Requires-Python": [
            _normalize_specifiers(requires_python, field="project.requires-python")
        ],
        "Requires-Dist": dependencies,
        "Provides-Extra": extras,
        "Project-URL": [f"{label}, {url}" for label, url in urls.items()],
        "Description-Content-Type": ["text/markdown"],
    }
    if not isinstance(project.get("description"), str):
        raise ValueError("pyproject.toml project.description must be a string")
    return expected


def _message_fields(raw: bytes, *, source: str) -> dict[str, list[str]]:
    message = BytesParser().parsebytes(raw)
    if message.defects:
        raise ValueError(f"{source}: malformed metadata: {message.defects}")
    fields: defaultdict[str, list[str]] = defaultdict(list)
    for name, value in message.raw_items():
        fields[name].append(str(value))
    return dict(fields)


def _metadata(raw: bytes, *, source: str, source_root: Path) -> None:
    actual = _message_fields(raw, source=source)
    expected = _expected_metadata(source_root)
    if set(actual) != set(expected):
        missing = sorted(set(expected) - set(actual))
        unexpected = sorted(set(actual) - set(expected))
        raise ValueError(
            f"{source}: metadata field mismatch; missing={missing}, extra={unexpected}"
        )
    for field in expected:
        if Counter(actual[field]) != Counter(expected[field]):
            raise ValueError(
                f"{source}: {field} is {actual[field]!r}, expected {expected[field]!r}"
            )

    _, separator, description = raw.partition(b"\n\n")
    if not separator:
        raise ValueError(f"{source}: metadata has no description body")
    expected_description = (source_root / "README.md").read_bytes()
    if description != expected_description:
        raise ValueError(f"{source}: embedded project description differs from source README.md")


def _safe_member(name: str, *, source: str) -> PurePosixPath:
    raw_parts = name.split("/")
    path = PurePosixPath(name)
    if (
        not name
        or "\\" in name
        or path.is_absolute()
        or any(part in {"", ".", ".."} for part in raw_parts)
    ):
        raise ValueError(f"{source}: unsafe archive member {name!r}")
    return path


def _source_files(root: Path, trees: tuple[Path, ...]) -> dict[str, Path]:
    files: dict[str, Path] = {}
    for tree in trees:
        source_tree = root / tree
        if not source_tree.is_dir():
            raise ValueError(f"source tree is missing: {source_tree}")
        for item in source_tree.rglob("*"):
            relative = item.relative_to(root)
            if (
                item.is_file()
                and not any(part in IGNORED_SOURCE_PARTS for part in relative.parts)
                and item.suffix not in {".pyc", ".pyo"}
                and item.name != ".DS_Store"
            ):
                files[relative.as_posix()] = item
    return files


def _assert_equal_to_source(*, payload: bytes, source: Path, archive_name: str) -> None:
    if payload != source.read_bytes():
        raise ValueError(f"{archive_name}: packaged {source.name!r} differs from source {source}")


def _source_mode(source: Path) -> int:
    mode = source.stat().st_mode & 0o777
    if mode not in {0o644, 0o755}:
        raise ValueError(f"source file {source} has unsupported mode {mode:#o}")
    return mode


def _hatchling_version(source_root: Path) -> str:
    configuration = _project_configuration(source_root)
    build_system = configuration["build-system"]
    assert isinstance(build_system, dict)
    requirements = _string_list(build_system.get("requires"), field="build-system.requires")
    matches = [
        requirement.removeprefix("hatchling==")
        for requirement in requirements
        if requirement.startswith("hatchling==")
    ]
    if len(matches) != 1 or not matches[0]:
        raise ValueError("build-system.requires must pin exactly one Hatchling version")
    return matches[0]


def _check_wheel(path: Path, *, source_root: Path) -> bytes:
    if path.name != EXPECTED_WHEEL_FILENAME:
        raise ValueError(f"wheel filename is {path.name!r}, expected {EXPECTED_WHEEL_FILENAME!r}")
    package_root = source_root / "python" / EXPECTED_NAME
    source_package = _source_files(source_root, (package_root.relative_to(source_root),))
    expected_package = {
        PurePosixPath(relative).relative_to("python").as_posix(): source
        for relative, source in source_package.items()
    }
    configuration = _project_configuration(source_root)
    project = configuration["project"]
    assert isinstance(project, dict)
    license_files = _string_list(project.get("license-files"), field="project.license-files")
    expected_licenses = {
        f"{EXPECTED_DIST_INFO}/licenses/{relative}": source_root / relative
        for relative in license_files
    }
    metadata_name = f"{EXPECTED_DIST_INFO}/METADATA"
    wheel_name = f"{EXPECTED_DIST_INFO}/WHEEL"
    record_name = f"{EXPECTED_DIST_INFO}/RECORD"
    expected_members = (
        set(expected_package) | set(expected_licenses) | {metadata_name, wheel_name, record_name}
    )
    expected_modes = {
        **{
            member: stat.S_IFREG | _source_mode(source)
            for member, source in expected_package.items()
        },
        **dict.fromkeys(expected_licenses, 0o644),
        metadata_name: 0o644,
        wheel_name: 0o644,
        record_name: 0o644,
    }

    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        names = [entry.filename for entry in entries]
        if len(names) != len(set(names)):
            raise ValueError(f"{path.name}: duplicate archive members")
        if set(names) != expected_members:
            missing = sorted(expected_members - set(names))
            unexpected = sorted(set(names) - expected_members)
            raise ValueError(
                f"{path.name}: wheel/source inventory mismatch; "
                f"missing={missing}, extra={unexpected}"
            )
        for entry in entries:
            _safe_member(entry.filename, source=path.name)
            if entry.date_time != EXPECTED_ZIP_DATETIME:
                raise ValueError(
                    f"{path.name}: {entry.filename!r} timestamp is {entry.date_time!r}, "
                    f"expected {EXPECTED_ZIP_DATETIME!r}"
                )
            mode = entry.external_attr >> 16
            expected_mode = expected_modes[entry.filename]
            if mode != expected_mode:
                raise ValueError(
                    f"{path.name}: {entry.filename!r} mode is {mode:#o}, "
                    f"expected {expected_mode:#o}"
                )

        metadata = archive.read(metadata_name)
        _metadata(metadata, source=path.name, source_root=source_root)
        wheel_fields = _message_fields(archive.read(wheel_name), source=f"{path.name}:WHEEL")
        expected_wheel_fields = {
            "Wheel-Version": ["1.0"],
            "Generator": [f"hatchling {_hatchling_version(source_root)}"],
            "Root-Is-Purelib": ["true"],
            "Tag": ["py3-none-any"],
        }
        if wheel_fields != expected_wheel_fields:
            raise ValueError(
                f"{path.name}: WHEEL fields are {wheel_fields!r}, "
                f"expected {expected_wheel_fields!r}"
            )

        rows = csv.reader(io.StringIO(archive.read(record_name).decode("utf-8")))
        recorded: set[str] = set()
        for row in rows:
            if len(row) != 3:
                raise ValueError(f"{path.name}: malformed RECORD row: {row!r}")
            member, encoded_hash, size_text = row
            if member in recorded:
                raise ValueError(f"{path.name}: duplicate RECORD row for {member!r}")
            _safe_member(member, source=f"{path.name}:RECORD")
            recorded.add(member)
            if member == record_name:
                if encoded_hash or size_text:
                    raise ValueError(f"{path.name}: RECORD must not hash itself")
                continue
            if member not in names:
                raise ValueError(f"{path.name}: RECORD references missing {member!r}")
            payload = archive.read(member)
            if size_text != str(len(payload)):
                raise ValueError(f"{path.name}: incorrect size for {member!r}")
            algorithm, separator, digest = encoded_hash.partition("=")
            if algorithm != "sha256" or separator != "=":
                raise ValueError(f"{path.name}: unsupported RECORD hash for {member!r}")
            actual = (
                base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode()
            )
            if digest != actual:
                raise ValueError(f"{path.name}: incorrect hash for {member!r}")
        if recorded != set(names):
            missing = sorted(set(names) - recorded)
            raise ValueError(f"{path.name}: unrecorded wheel members: {missing}")

        for member, source in expected_package.items():
            _assert_equal_to_source(
                payload=archive.read(member),
                source=source,
                archive_name=f"{path.name}:{member}",
            )
        for member, source in expected_licenses.items():
            _assert_equal_to_source(
                payload=archive.read(member),
                source=source,
                archive_name=f"{path.name}:{member}",
            )
        return metadata


def _check_sdist(path: Path, *, source_root: Path) -> bytes:
    if path.name != EXPECTED_SDIST_FILENAME:
        raise ValueError(f"sdist filename is {path.name!r}, expected {EXPECTED_SDIST_FILENAME!r}")
    with path.open("rb") as file:
        gzip_header = file.read(10)
    if len(gzip_header) != 10 or gzip_header[:3] != b"\x1f\x8b\x08":
        raise ValueError(f"{path.name}: not a gzip-compressed tar archive")
    gzip_timestamp = struct.unpack("<I", gzip_header[4:8])[0]
    if gzip_timestamp != EXPECTED_SOURCE_DATE_EPOCH:
        raise ValueError(
            f"{path.name}: gzip timestamp is {gzip_timestamp}, "
            f"expected {EXPECTED_SOURCE_DATE_EPOCH}"
        )

    source_files = _source_files(source_root, SDIST_SOURCE_TREES)
    for relative in SDIST_ROOT_FILES:
        source = source_root / relative
        if not source.is_file():
            raise ValueError(f"source file is missing: {source}")
        source_files[relative] = source

    with tarfile.open(path, mode="r:gz") as archive:
        members = archive.getmembers()
        paths = [_safe_member(member.name, source=path.name) for member in members]
        if len(paths) != len(set(paths)):
            raise ValueError(f"{path.name}: duplicate archive members")
        invalid = [member.name for member in members if not member.isfile()]
        if invalid:
            raise ValueError(f"{path.name}: unsupported archive members: {invalid}")
        wrong_timestamps = [
            member.name for member in members if member.mtime != EXPECTED_SOURCE_DATE_EPOCH
        ]
        if wrong_timestamps:
            raise ValueError(
                f"{path.name}: members have non-reproducible timestamps: {wrong_timestamps}"
            )
        roots = {item.parts[0] for item in paths if item.parts}
        if roots != {EXPECTED_SDIST_ROOT}:
            raise ValueError(
                f"{path.name}: expected archive root {EXPECTED_SDIST_ROOT!r}, got {sorted(roots)}"
            )
        root = next(iter(roots))
        required = {
            "LICENSE",
            "Makefile",
            "PKG-INFO",
            "README.md",
            "build-constraints.in",
            "build-constraints.txt",
            "compose.e2e.yaml",
            "compose.verified-e2e.yaml",
            "pyproject.toml",
            "tests/data/LICENSE.chinook",
            "uv.lock",
            ".github/workflows/ci.yml",
            ".github/workflows/verified-positive.yml",
        }
        relative = {
            str(PurePosixPath(*item.parts[1:]))
            for item in paths
            if item.parts and item.parts[0] == root
        }
        missing = sorted(required - relative)
        if missing:
            raise ValueError(f"{path.name}: missing required files: {missing}")
        pkg_info = archive.extractfile(f"{root}/PKG-INFO")
        if pkg_info is None:
            raise ValueError(f"{path.name}: PKG-INFO is not a regular file")
        pkg_info_member = archive.getmember(f"{root}/PKG-INFO")
        if pkg_info_member.mode != 0o644:
            raise ValueError(
                f"{path.name}: {pkg_info_member.name!r} mode is {pkg_info_member.mode:#o}, "
                "expected 0o644"
            )
        metadata = pkg_info.read()
        _metadata(metadata, source=path.name, source_root=source_root)

        packaged_members = {
            PurePosixPath(*item.parts[1:]).as_posix(): member
            for item, member in zip(paths, members, strict=True)
            if member.isfile() and PurePosixPath(*item.parts[1:]).as_posix() != "PKG-INFO"
        }
        if set(packaged_members) != set(source_files):
            absent = sorted(set(source_files) - set(packaged_members))
            unexpected = sorted(set(packaged_members) - set(source_files))
            raise ValueError(
                f"{path.name}: sdist/source inventory mismatch; "
                f"missing={absent}, extra={unexpected}"
            )
        for relative, member in packaged_members.items():
            expected_mode = _source_mode(source_files[relative])
            if member.mode != expected_mode:
                raise ValueError(
                    f"{path.name}: {member.name!r} mode is {member.mode:#o}, "
                    f"expected {expected_mode:#o}"
                )
            packaged_file = archive.extractfile(member)
            if packaged_file is None:
                raise ValueError(f"{path.name}: {relative!r} is not a regular file")
            _assert_equal_to_source(
                payload=packaged_file.read(),
                source=source_files[relative],
                archive_name=f"{path.name}:{relative}",
            )
        return metadata


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dist", type=Path)
    parser.add_argument(
        "--source-root",
        type=Path,
        default=Path.cwd(),
        help="workspace source root to compare against (default: current directory)",
    )
    args = parser.parse_args()
    source_root = args.source_root.resolve()
    if not (source_root / "pyproject.toml").is_file():
        raise SystemExit(f"not a pgviewkit source root: {source_root}")
    wheels = sorted(args.dist.glob("*.whl"))
    sdists = sorted(args.dist.glob("*.tar.gz"))
    if len(wheels) != 1 or len(sdists) != 1:
        raise SystemExit("expected exactly one wheel and one .tar.gz sdist")
    wheel_metadata = _check_wheel(wheels[0], source_root=source_root)
    sdist_metadata = _check_sdist(sdists[0], source_root=source_root)
    if wheel_metadata != sdist_metadata:
        raise ValueError("wheel METADATA differs byte-for-byte from sdist PKG-INFO")
    print(f"validated {wheels[0].name} and {sdists[0].name}")


if __name__ == "__main__":
    main()
