from __future__ import annotations

import base64
import copy
import csv
import gzip
import hashlib
import io
import shutil
import struct
import subprocess
import sys
import tarfile
import zipfile
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from scripts import check_dist

ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "scripts" / "check_dist.py"
WHEEL_NAME = "pgviewkit-0.4.0a1-py3-none-any.whl"
SDIST_NAME = "pgviewkit-0.4.0a1.tar.gz"
DIST_INFO = "pgviewkit-0.4.0a1.dist-info"
RECORD_NAME = f"{DIST_INFO}/RECORD"
SDIST_ROOT = "pgviewkit-0.4.0a1"


@dataclass(frozen=True)
class TarEntry:
    name: str
    payload: bytes
    mode: int
    mtime: int


def _metadata() -> bytes:
    fields = check_dist._expected_metadata(ROOT)
    headers = "".join(
        f"{name}: {value}\n" for name, values in fields.items() for value in values
    ).encode()
    return headers + b"\n" + (ROOT / "README.md").read_bytes()


def _zip_info(
    name: str,
    *,
    mode: int,
    timestamp: tuple[int, int, int, int, int, int] = check_dist.EXPECTED_ZIP_DATETIME,
) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(name, timestamp)
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = mode << 16
    return info


def _record(payloads: dict[str, bytes]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    for name in sorted(payloads):
        if name == RECORD_NAME:
            continue
        payload = payloads[name]
        digest = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode()
        writer.writerow((name, f"sha256={digest}", str(len(payload))))
    writer.writerow((RECORD_NAME, "", ""))
    return output.getvalue().encode()


def _write_wheel(path: Path, entries: dict[str, tuple[zipfile.ZipInfo, bytes]]) -> None:
    temporary = path.with_suffix(".writing")
    with zipfile.ZipFile(temporary, mode="w") as archive:
        for name in sorted(entries):
            info, payload = entries[name]
            archive.writestr(info, payload)
    temporary.replace(path)


def _wheel_entries(path: Path) -> dict[str, tuple[zipfile.ZipInfo, bytes]]:
    with zipfile.ZipFile(path) as archive:
        return {
            info.filename: (copy.copy(info), archive.read(info.filename))
            for info in archive.infolist()
        }


def _refresh_record(entries: dict[str, tuple[zipfile.ZipInfo, bytes]]) -> None:
    info, _ = entries[RECORD_NAME]
    entries[RECORD_NAME] = (
        info,
        _record({name: payload for name, (_, payload) in entries.items()}),
    )


def _build_wheel(path: Path) -> None:
    package = check_dist._source_files(ROOT, (Path("python/pgviewkit"),))
    payloads = {
        Path(relative).relative_to("python").as_posix(): source.read_bytes()
        for relative, source in package.items()
    }
    configuration = check_dist._project_configuration(ROOT)
    project = configuration["project"]
    assert isinstance(project, dict)
    license_files = check_dist._string_list(project["license-files"], field="license-files")
    payloads.update(
        {
            f"{DIST_INFO}/licenses/{relative}": (ROOT / relative).read_bytes()
            for relative in license_files
        }
    )
    payloads[f"{DIST_INFO}/METADATA"] = _metadata()
    payloads[f"{DIST_INFO}/WHEEL"] = (
        b"Wheel-Version: 1.0\n"
        b"Generator: hatchling 1.27.0\n"
        b"Root-Is-Purelib: true\n"
        b"Tag: py3-none-any\n"
    )
    payloads[RECORD_NAME] = _record(payloads)

    entries: dict[str, tuple[zipfile.ZipInfo, bytes]] = {}
    for name, payload in payloads.items():
        mode = 0o100644 if name.startswith("pgviewkit/") else 0o644
        entries[name] = (_zip_info(name, mode=mode), payload)
    _write_wheel(path, entries)


def _write_sdist(
    path: Path,
    entries: list[TarEntry],
    *,
    gzip_mtime: int = check_dist.EXPECTED_SOURCE_DATE_EPOCH,
) -> None:
    tar_payload = io.BytesIO()
    with tarfile.open(fileobj=tar_payload, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for entry in entries:
            info = tarfile.TarInfo(entry.name)
            info.size = len(entry.payload)
            info.mode = entry.mode
            info.mtime = entry.mtime
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            archive.addfile(info, io.BytesIO(entry.payload))
    with (
        path.open("wb") as output,
        gzip.GzipFile(
            filename="",
            mode="wb",
            fileobj=output,
            mtime=gzip_mtime,
        ) as compressed,
    ):
        compressed.write(tar_payload.getvalue())


def _sdist_entries(path: Path) -> list[TarEntry]:
    with tarfile.open(path, mode="r:gz") as archive:
        entries = []
        for member in archive.getmembers():
            extracted = archive.extractfile(member)
            assert extracted is not None
            entries.append(
                TarEntry(
                    name=member.name,
                    payload=extracted.read(),
                    mode=member.mode,
                    mtime=member.mtime,
                )
            )
        return entries


def _build_sdist(path: Path) -> None:
    source_files = check_dist._source_files(ROOT, check_dist.SDIST_SOURCE_TREES)
    for relative in check_dist.SDIST_ROOT_FILES:
        source_files[relative] = ROOT / relative
    entries = [
        TarEntry(
            name=f"{SDIST_ROOT}/{relative}",
            payload=source.read_bytes(),
            mode=source.stat().st_mode & 0o777,
            mtime=check_dist.EXPECTED_SOURCE_DATE_EPOCH,
        )
        for relative, source in source_files.items()
    ]
    entries.append(
        TarEntry(
            name=f"{SDIST_ROOT}/PKG-INFO",
            payload=_metadata(),
            mode=0o644,
            mtime=check_dist.EXPECTED_SOURCE_DATE_EPOCH,
        )
    )
    _write_sdist(path, entries)


@pytest.fixture(scope="session")
def baseline_dist(tmp_path_factory: pytest.TempPathFactory) -> Path:
    output = tmp_path_factory.mktemp("check-dist-baseline")
    _build_wheel(output / WHEEL_NAME)
    _build_sdist(output / SDIST_NAME)
    completed = _run_checker(output)
    assert completed.returncode == 0, completed.stderr
    return output


def _copy_dist(baseline_dist: Path, tmp_path: Path) -> Path:
    output = tmp_path / "dist"
    shutil.copytree(baseline_dist, output)
    return output


def _run_checker(dist: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            str(CHECKER),
            str(dist),
            "--source-root",
            str(ROOT),
        ],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


def _assert_rejected(result: subprocess.CompletedProcess[str], message: str) -> None:
    assert result.returncode != 0
    assert message in result.stderr


def test_accepts_canonical_archives(baseline_dist: Path) -> None:
    completed = _run_checker(baseline_dist)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == f"validated {WHEEL_NAME} and {SDIST_NAME}\n"


@pytest.mark.parametrize("mutation", ["missing", "extra"])
def test_rejects_wheel_inventory_mutations(
    baseline_dist: Path, tmp_path: Path, mutation: str
) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    if mutation == "missing":
        del entries["pgviewkit/__init__.py"]
    else:
        entries["unexpected.txt"] = (
            _zip_info("unexpected.txt", mode=0o100644),
            b"unexpected",
        )
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "wheel/source inventory mismatch")


@pytest.mark.parametrize("mutation", ["missing", "extra"])
def test_rejects_sdist_inventory_mutations(
    baseline_dist: Path, tmp_path: Path, mutation: str
) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    sdist = output / SDIST_NAME
    entries = _sdist_entries(sdist)
    if mutation == "missing":
        entries = [entry for entry in entries if entry.name != f"{SDIST_ROOT}/README.md"]
    else:
        entries.append(
            TarEntry(
                name=f"{SDIST_ROOT}/unexpected.txt",
                payload=b"unexpected",
                mode=0o644,
                mtime=check_dist.EXPECTED_SOURCE_DATE_EPOCH,
            )
        )
    _write_sdist(sdist, entries)

    expected = (
        "missing required files" if mutation == "missing" else "sdist/source inventory mismatch"
    )
    _assert_rejected(_run_checker(output), expected)


def test_rejects_unsafe_sdist_member(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    sdist = output / SDIST_NAME
    entries = _sdist_entries(sdist)
    entries[0] = replace(entries[0], name=f"{SDIST_ROOT}/../outside")
    _write_sdist(sdist, entries)

    _assert_rejected(_run_checker(output), "unsafe archive member")


def test_rejects_corrupt_record_hash(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    info, record = entries[RECORD_NAME]
    rows = list(csv.reader(io.StringIO(record.decode())))
    rows[0][1] = "sha256=AAAAAAAA"
    rewritten = io.StringIO(newline="")
    csv.writer(rewritten, lineterminator="\n").writerows(rows)
    entries[RECORD_NAME] = (info, rewritten.getvalue().encode())
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "incorrect hash")


def test_rejects_unrecorded_wheel_member(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    info, record = entries[RECORD_NAME]
    rows = list(csv.reader(io.StringIO(record.decode())))
    rows.pop(0)
    rewritten = io.StringIO(newline="")
    csv.writer(rewritten, lineterminator="\n").writerows(rows)
    entries[RECORD_NAME] = (info, rewritten.getvalue().encode())
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "unrecorded wheel members")


def test_rejects_wheel_timestamp_mutation(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    _, payload = entries["pgviewkit/__init__.py"]
    entries["pgviewkit/__init__.py"] = (
        _zip_info("pgviewkit/__init__.py", mode=0o100644, timestamp=(2024, 1, 1, 0, 0, 0)),
        payload,
    )
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "timestamp is")


def test_rejects_sdist_member_timestamp_mutation(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    sdist = output / SDIST_NAME
    entries = _sdist_entries(sdist)
    entries[0] = replace(entries[0], mtime=check_dist.EXPECTED_SOURCE_DATE_EPOCH + 1)
    _write_sdist(sdist, entries)

    _assert_rejected(_run_checker(output), "members have non-reproducible timestamps")


def test_rejects_sdist_gzip_timestamp_mutation(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    sdist = output / SDIST_NAME
    archive = bytearray(sdist.read_bytes())
    archive[4:8] = struct.pack("<I", check_dist.EXPECTED_SOURCE_DATE_EPOCH + 1)
    sdist.write_bytes(archive)

    _assert_rejected(_run_checker(output), "gzip timestamp is")


def test_rejects_wheel_mode_mutation(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    info, payload = entries["pgviewkit/__init__.py"]
    info.external_attr = 0o100755 << 16
    entries["pgviewkit/__init__.py"] = (info, payload)
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "mode is")


def test_rejects_sdist_mode_mutation(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    sdist = output / SDIST_NAME
    entries = _sdist_entries(sdist)
    index = next(
        index for index, entry in enumerate(entries) if entry.name == f"{SDIST_ROOT}/README.md"
    )
    entries[index] = replace(entries[index], mode=0o777)
    _write_sdist(sdist, entries)

    _assert_rejected(_run_checker(output), "mode is")


def test_rejects_metadata_version_mismatch(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    wheel = output / WHEEL_NAME
    entries = _wheel_entries(wheel)
    name = f"{DIST_INFO}/METADATA"
    info, metadata = entries[name]
    mutated = metadata.replace(b"Version: 0.4.0a1\n", b"Version: 9.9.9\n", 1)
    assert mutated != metadata
    entries[name] = (info, mutated)
    _refresh_record(entries)
    _write_wheel(wheel, entries)

    _assert_rejected(_run_checker(output), "Version is ['9.9.9']")


def test_rejects_archive_filename_version_mismatch(baseline_dist: Path, tmp_path: Path) -> None:
    output = _copy_dist(baseline_dist, tmp_path)
    (output / WHEEL_NAME).rename(output / "pgviewkit-9.9.9-py3-none-any.whl")

    _assert_rejected(_run_checker(output), "wheel filename is")
