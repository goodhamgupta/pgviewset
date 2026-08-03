from __future__ import annotations

import copy
import hashlib
import io
from pathlib import Path
from typing import Any
from urllib.error import HTTPError

import pytest
from scripts import verify_testpypi

VERSIONS = ("0.1.0a1", "0.2.0a1", "0.3.0a1", "0.4.0a1")


def _make_dist(tmp_path: Path, versions: tuple[str, ...] = VERSIONS) -> Path:
    dist = tmp_path / "dist"
    dist.mkdir()
    for version in versions:
        (dist / f"pgviewkit-{version}-py3-none-any.whl").write_bytes(f"wheel:{version}".encode())
        (dist / f"pgviewkit-{version}.tar.gz").write_bytes(f"sdist:{version}".encode())
    return dist


def _payload(
    version: str,
    local: tuple[verify_testpypi.LocalDistribution, ...],
) -> dict[str, Any]:
    return {
        "info": {"name": "pgviewkit", "version": version, "yanked": False},
        "urls": [
            {
                "filename": artifact.filename,
                "packagetype": artifact.packagetype,
                "python_version": artifact.python_version,
                "yanked": False,
                "size": artifact.size,
                "digests": {"sha256": artifact.sha256},
                "url": (f"https://test-files.pythonhosted.org/packages/aa/bb/{artifact.filename}"),
            }
            for artifact in reversed(local)
        ],
    }


def test_discovers_complete_release_set(tmp_path: Path) -> None:
    releases = verify_testpypi.discover_distributions(_make_dist(tmp_path), VERSIONS)

    assert tuple(releases) == VERSIONS
    for version, artifacts in releases.items():
        assert {artifact.version for artifact in artifacts} == {version}
        assert {artifact.packagetype for artifact in artifacts} == {"bdist_wheel", "sdist"}
        for artifact in artifacts:
            assert artifact.size == artifact.path.stat().st_size
            assert artifact.sha256 == hashlib.sha256(artifact.path.read_bytes()).hexdigest()


@pytest.mark.parametrize("mutation", ["missing", "extra", "symlink"])
def test_rejects_inexact_local_inventory(tmp_path: Path, mutation: str) -> None:
    dist = _make_dist(tmp_path, ("0.3.0a1",))
    wheel = dist / "pgviewkit-0.3.0a1-py3-none-any.whl"
    if mutation == "missing":
        wheel.unlink()
    elif mutation == "extra":
        (dist / "unexpected.txt").write_text("unexpected", encoding="utf-8")
    else:
        wheel.unlink()
        wheel.symlink_to(dist / "pgviewkit-0.3.0a1.tar.gz")

    with pytest.raises(verify_testpypi.VerificationError):
        verify_testpypi.discover_distributions(dist, ("0.3.0a1",))


def test_verifies_exact_release_independent_of_remote_order(tmp_path: Path) -> None:
    local = verify_testpypi.discover_distributions(
        _make_dist(tmp_path, ("0.3.0a1",)),
        ("0.3.0a1",),
    )["0.3.0a1"]

    verify_testpypi.verify_release(
        _payload("0.3.0a1", local),
        version="0.3.0a1",
        local=local,
    )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("name", "project name"),
        ("version", "wrong version"),
        ("release-yanked", "release is yanked"),
        ("missing", "expected 2 remote files"),
        ("duplicate", "duplicate remote filename"),
        ("filename", "filename inventory"),
        ("type", "package type"),
        ("python-version", "Python version marker"),
        ("file-yanked", "file is yanked"),
        ("size", "size does not match"),
        ("digest", "SHA-256 does not match"),
        ("malformed-digest", "malformed SHA-256"),
        ("url", "unexpected TestPyPI file URL"),
    ],
)
def test_rejects_inexact_remote_release(
    tmp_path: Path,
    mutation: str,
    message: str,
) -> None:
    local = verify_testpypi.discover_distributions(
        _make_dist(tmp_path, ("0.3.0a1",)),
        ("0.3.0a1",),
    )["0.3.0a1"]
    payload = _payload("0.3.0a1", local)
    if mutation == "name":
        payload["info"]["name"] = "other"
    elif mutation == "version":
        payload["info"]["version"] = "9.9"
    elif mutation == "release-yanked":
        payload["info"]["yanked"] = True
    elif mutation == "missing":
        payload["urls"].pop()
    elif mutation == "duplicate":
        payload["urls"][1] = copy.deepcopy(payload["urls"][0])
    elif mutation == "filename":
        payload["urls"][0]["filename"] = "other.whl"
    elif mutation == "type":
        wheel = next(remote for remote in payload["urls"] if remote["filename"].endswith(".whl"))
        wheel["packagetype"] = "sdist"
    elif mutation == "python-version":
        wheel = next(remote for remote in payload["urls"] if remote["filename"].endswith(".whl"))
        wheel["python_version"] = "source"
    elif mutation == "file-yanked":
        payload["urls"][0]["yanked"] = True
    elif mutation == "size":
        payload["urls"][0]["size"] += 1
    elif mutation == "digest":
        payload["urls"][0]["digests"]["sha256"] = "0" * 64
    elif mutation == "malformed-digest":
        payload["urls"][0]["digests"]["sha256"] = "not-a-digest"
    else:
        payload["urls"][0]["url"] = "https://files.pythonhosted.org/other.whl"

    with pytest.raises(verify_testpypi.VerificationError, match=message):
        verify_testpypi.verify_release(payload, version="0.3.0a1", local=local)


def test_retries_transient_registry_failure(tmp_path: Path) -> None:
    releases = verify_testpypi.discover_distributions(
        _make_dist(tmp_path, ("0.3.0a1",)),
        ("0.3.0a1",),
    )
    attempts = 0
    delays: list[float] = []

    def fetch(
        version: str,
        _timeout_seconds: float,
    ) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise HTTPError(verify_testpypi.release_url(version), 404, "not found", None, None)
        return _payload(version, releases[version])

    verify_testpypi.verify_testpypi(
        releases,
        attempts=2,
        delay_seconds=0.25,
        timeout_seconds=1.0,
        fetch=fetch,
        sleep=delays.append,
    )

    assert attempts == 2
    assert delays == [0.25]


def test_downloads_and_hash_checks_verified_distributions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    releases = verify_testpypi.discover_distributions(
        _make_dist(tmp_path, ("0.3.0a1",)),
        ("0.3.0a1",),
    )
    payload = _payload("0.3.0a1", releases["0.3.0a1"])
    remote_urls = {"0.3.0a1": {remote["filename"]: remote["url"] for remote in payload["urls"]}}
    contents = {artifact.filename: artifact.path.read_bytes() for artifact in releases["0.3.0a1"]}

    class Response(io.BytesIO):
        def __init__(self, content: bytes, url: str) -> None:
            super().__init__(content)
            self._url = url

        def geturl(self) -> str:
            return self._url

    def open_remote(
        request: Any,
        *,
        timeout: float,
    ) -> Response:
        assert timeout == 1.0
        filename = request.full_url.rsplit("/", maxsplit=1)[1]
        return Response(contents[filename], request.full_url)

    monkeypatch.setattr(verify_testpypi, "urlopen", open_remote)
    download_dir = tmp_path / "downloaded"

    verify_testpypi.download_distributions(
        releases,
        remote_urls,
        download_dir,
        timeout_seconds=1.0,
    )

    assert {path.name: path.read_bytes() for path in download_dir.iterdir()} == contents


def test_rejects_download_with_wrong_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    releases = verify_testpypi.discover_distributions(
        _make_dist(tmp_path, ("0.3.0a1",)),
        ("0.3.0a1",),
    )
    payload = _payload("0.3.0a1", releases["0.3.0a1"])
    remote_urls = {"0.3.0a1": {remote["filename"]: remote["url"] for remote in payload["urls"]}}

    class Response(io.BytesIO):
        def __init__(self, url: str) -> None:
            super().__init__(b"x")
            self._url = url

        def geturl(self) -> str:
            return self._url

    monkeypatch.setattr(
        verify_testpypi,
        "urlopen",
        lambda request, *, timeout: Response(request.full_url),
    )
    download_dir = tmp_path / "downloaded"

    with pytest.raises(verify_testpypi.VerificationError, match="downloaded"):
        verify_testpypi.download_distributions(
            releases,
            remote_urls,
            download_dir,
            timeout_seconds=1.0,
        )

    assert not any(download_dir.iterdir())


def test_release_url_is_pinned_to_testpypi() -> None:
    assert (
        verify_testpypi.release_url("0.3.0a1")
        == "https://test.pypi.org/pypi/pgviewkit/0.3.0a1/json"
    )
