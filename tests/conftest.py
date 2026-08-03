from __future__ import annotations

import pytest

import pgviewkit.capabilities as capabilities_module

# Exact synthetic identities used only by non-E2E controller/facade tests. The
# production 0.4.0a1 registry remains empty; modules must opt into this fixture.
_SYNTHETIC_QUALIFIED_RUNTIME_IDENTITIES = frozenset(
    {
        (
            "0.324.0",
            "test-revision",
            "feldera-test-build",
            "linux/arm64",
            f"sha256:{'0' * 64}",
        ),
        (
            "0.324.0",
            "test-revision",
            "test-build",
            "linux/arm64",
            f"sha256:{'0' * 64}",
        ),
        (
            "0.324.0",
            "test-revision",
            "test-build",
            "linux/arm64",
            f"sha256:{'a' * 64}",
        ),
        (
            "0.324.0",
            "async-test",
            "async-test-build",
            "linux/arm64",
            f"sha256:{'b' * 64}",
        ),
        (
            "0.324.0",
            "async-facade-test",
            "async-facade-test-build",
            "linux/arm64",
            f"sha256:{'c' * 64}",
        ),
        (
            "0.324.0",
            "live-async-surface",
            "live-async-surface-build",
            "linux/amd64",
            f"sha256:{'d' * 64}",
        ),
    }
)


@pytest.fixture
def synthetic_qualified_runtime_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Qualify only explicit fake identities for an opted-in test module."""

    assert frozenset() == capabilities_module._QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES
    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        _SYNTHETIC_QUALIFIED_RUNTIME_IDENTITIES,
    )
