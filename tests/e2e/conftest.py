"""Pytest-private policy fixtures for live Feldera diagnostics.

The shipped qualification registry deliberately admits no native PostgreSQL CDC
runtime.  The source-controlled, provenance-checked atomic-completion overlay
remains known-broken and production-ineligible while it is exercised by
diagnostic workloads, so these tests temporarily replace the two private
immutable policy sets for that one exact runtime identity.  No capability
report is forged, and the patch is undone when the E2E module finishes.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

import pgviewkit.capabilities as capability_policy
from pgviewkit import NativePostgresCdcCapability, RuntimeIdentity


@pytest.fixture(scope="module")
def diagnostic_overlay_qualification(runtime_expectation: Any) -> Iterator[None]:
    """Qualify only the provenance-checked overlay selected by this test module."""

    profile = getattr(runtime_expectation, "profile", None)
    if profile == "stock-negative":
        yield
        return
    if profile != "verified-positive":
        raise AssertionError(
            "diagnostic overlay qualification requires an explicit verified-positive profile"
        )

    identity = RuntimeIdentity(
        version=runtime_expectation.version,
        revision=runtime_expectation.revision,
        build_id=runtime_expectation.build_id,
        platform=runtime_expectation.platform,
        image_digest=runtime_expectation.image_digest,
    )
    digest = identity.image_digest
    assert digest is not None

    qualified = capability_policy._QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES
    known_broken = capability_policy._KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS
    assert digest in known_broken, "diagnostic fixture may only admit a registered-broken image"

    identity_key = (
        identity.version,
        identity.revision,
        identity.build_id,
        identity.platform,
        digest,
    )
    patch = pytest.MonkeyPatch()
    patch.setattr(
        capability_policy,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        qualified | {identity_key},
    )
    patch.setattr(
        capability_policy,
        "_KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS",
        known_broken - {digest},
    )
    try:
        assert (
            capability_policy.qualify_native_postgres_cdc_runtime(
                identity,
                NativePostgresCdcCapability.VERIFIED,
            )
            is None
        )
        yield
    finally:
        patch.undo()
