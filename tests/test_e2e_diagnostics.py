from __future__ import annotations

import time
from types import SimpleNamespace
from typing import Any

import pytest

import pgviewkit.capabilities as capability_policy
from pgviewkit import NativePostgresCdcCapability, RuntimeIdentity
from pgviewkit._async import BoundedSyncRunner
from tests.e2e import conftest as e2e_conftest
from tests.e2e import test_dbsp_tutorial


def test_diagnostic_overlay_policy_requires_explicit_profile_and_restores_registry() -> None:
    fixture_function = e2e_conftest.diagnostic_overlay_qualification.__wrapped__

    missing_profile = SimpleNamespace(
        version="0.324.0",
        revision="revision",
        build_id="build",
        platform="linux/arm64",
        image_digest=f"sha256:{'e' * 64}",
    )
    with pytest.raises(AssertionError, match="explicit verified-positive profile"):
        next(fixture_function(missing_profile))

    overlay = SimpleNamespace(
        profile="verified-positive",
        version="0.324.0",
        revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214",
        build_id="pgviewkit-test-postgres-cdc-atomic-completion-v2",
        platform="linux/arm64",
        image_digest=("sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042"),
    )
    original_qualified = capability_policy._QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES
    original_known_broken = capability_policy._KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS
    policy = fixture_function(overlay)
    try:
        next(policy)
        identity = RuntimeIdentity(
            version=overlay.version,
            revision=overlay.revision,
            build_id=overlay.build_id,
            platform=overlay.platform,
            image_digest=overlay.image_digest,
        )
        assert (
            capability_policy.qualify_native_postgres_cdc_runtime(
                identity,
                NativePostgresCdcCapability.VERIFIED,
            )
            is None
        )
    finally:
        policy.close()

    assert capability_policy._QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES is original_qualified
    assert capability_policy._KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS is original_known_broken


@pytest.mark.asyncio
async def test_recursive_snapshot_waiter_honors_its_absolute_deadline() -> None:
    class BlockingObservationBackend:
        def deployed_program_observation(self, *_args: Any, **_kwargs: Any) -> object:
            time.sleep(1.0)
            return object()

        def query(self, *_args: Any, **_kwargs: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("query dispatched after the snapshot deadline")

    runner = BoundedSyncRunner(1)
    started = time.monotonic()
    try:
        with pytest.raises(AssertionError, match="did not converge") as raised:
            await test_dbsp_tutorial._await_experimental_rows(
                runner,
                BlockingObservationBackend(),  # type: ignore[arg-type]
                SimpleNamespace(name="deadline_fixture"),
                "0" * 64,
                "recursive_view",
                ("key",),
                {(1,)},
                timeout_s=0.05,
                poll_interval_s=0,
            )
        elapsed = time.monotonic() - started

        assert elapsed < 0.5
        assert raised.value.__cause__ is not None
        assert type(raised.value.__cause__).__name__ == "AsyncExecutionTimeoutError"
        message = str(raised.value)
        assert '"attempts": 1' in message
        assert '"expected_count": 1' in message
        assert '"observed_count": 0' in message
        assert '"last_error_type": "AsyncExecutionTimeoutError"' in message
    finally:
        await runner.aclose(timeout_s=2)
