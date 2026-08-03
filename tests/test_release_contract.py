from __future__ import annotations

from pathlib import Path

import pytest
from scripts.release_contract import (
    ReleaseContractError,
    ReleaseIdentity,
    read_identity,
    validate_dist,
    validate_tag,
    write_github_output,
)

ROOT = Path(__file__).resolve().parents[1]


def test_source_identity_matches_project() -> None:
    identity = read_identity(ROOT)

    assert identity == ReleaseIdentity(name="pgviewkit", version="0.4.0a1")
    assert identity.wheel == "pgviewkit-0.4.0a1-py3-none-any.whl"
    assert identity.sdist == "pgviewkit-0.4.0a1.tar.gz"


def test_stable_release_rejects_prerelease() -> None:
    identity = read_identity(ROOT)

    with pytest.raises(ReleaseContractError, match=r"stable X\.Y\.Z"):
        validate_tag(identity, identity.tag, require_stable=True)


def test_stable_release_accepts_exact_stable_tag() -> None:
    identity = ReleaseIdentity(name="pgviewkit", version="1.2.3")

    validate_tag(identity, "v1.2.3", require_stable=True)

    with pytest.raises(ReleaseContractError, match="release tag"):
        validate_tag(identity, "v1.2.4", require_stable=True)


def test_distribution_inventory_is_exact_and_real(tmp_path: Path) -> None:
    identity = ReleaseIdentity(name="pgviewkit", version="1.2.3")
    wheel = tmp_path / identity.wheel
    sdist = tmp_path / identity.sdist
    wheel.write_bytes(b"wheel")
    sdist.write_bytes(b"sdist")

    assert validate_dist(identity, tmp_path) == (wheel, sdist)

    (tmp_path / "unexpected").write_bytes(b"extra")
    with pytest.raises(ReleaseContractError, match="inventory mismatch"):
        validate_dist(identity, tmp_path)


def test_github_output_contains_bounded_release_identity(tmp_path: Path) -> None:
    output = tmp_path / "github-output"
    identity = ReleaseIdentity(name="pgviewkit", version="1.2.3")

    write_github_output(output, identity)

    assert output.read_text(encoding="utf-8").splitlines() == [
        "name=pgviewkit",
        "version=1.2.3",
        "tag=v1.2.3",
        "wheel=pgviewkit-1.2.3-py3-none-any.whl",
        "sdist=pgviewkit-1.2.3.tar.gz",
    ]
