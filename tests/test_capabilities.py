from __future__ import annotations

import pytest
from pydantic import ValidationError

import pgviewkit.capabilities as capabilities_module
from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
    qualify_native_postgres_cdc_runtime,
)

_STOCK_INDEX_DIGEST = "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
_STOCK_PLATFORM_DIGEST = "sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5"
_CLASSIFIER_OVERLAY_DIGEST = (
    "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2"
)
_ATOMIC_COMPLETION_OVERLAY_DIGEST = (
    "sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042"
)
_UPSTREAM_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
_STOCK_BUILD_ID = "feldera-official-0.324.0-arm64"
_CLASSIFIER_OVERLAY_BUILD_ID = "pgviewkit-test-postgres-cdc-classifier-v1"
_ATOMIC_COMPLETION_OVERLAY_BUILD_ID = "pgviewkit-test-postgres-cdc-atomic-completion-v2"


def _identity(*, image_digest: str | None = f"sha256:{'f' * 64}") -> RuntimeIdentity:
    return RuntimeIdentity(
        version="0.324.0",
        revision="revision",
        build_id="build",
        platform="linux/arm64",
        image_digest=image_digest,
    )


def _report(
    *,
    identity: RuntimeIdentity | None = None,
    probe: NativePostgresCdcCapability = NativePostgresCdcCapability.VERIFIED,
) -> RuntimeCapabilityReport:
    return RuntimeCapabilityReport(
        identity=identity or _identity(),
        native_postgres_cdc=probe,
        reason="probe compiled",
    )


def test_alpha_qualified_runtime_registry_is_exactly_empty() -> None:
    assert frozenset() == capabilities_module._QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES


@pytest.mark.parametrize(
    "qualification_reason",
    [None, RuntimeQualificationReason.KNOWN_BROKEN],
)
def test_capability_report_rejects_caller_supplied_qualification(
    qualification_reason: RuntimeQualificationReason | None,
) -> None:
    with pytest.raises(ValidationError, match="qualification_reason"):
        RuntimeCapabilityReport(
            identity=_identity(),
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            qualification_reason=qualification_reason,  # type: ignore[call-arg]
            reason="probe compiled",
        )


def test_verified_report_is_unqualified_when_alpha_registry_is_empty() -> None:
    report = _report()

    assert report.qualification_reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME
    assert report.deployment_eligible is False
    decision = evaluate_native_postgres_cdc_admission(
        report,
        expected_identity=report.identity,
    )
    assert decision.deployment_eligible is False
    assert decision.reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME


def test_source_controlled_exact_identity_can_be_qualified_for_future_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identity = _identity()
    identity_key = (
        identity.version,
        identity.revision,
        identity.build_id,
        identity.platform,
        identity.image_digest,
    )
    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset({identity_key}),
    )
    report = _report(identity=identity)

    assert report.qualification_reason is None
    assert report.deployment_eligible is True
    decision = evaluate_native_postgres_cdc_admission(report, expected_identity=identity)
    assert decision.deployment_eligible is True
    assert decision.reason is None


@pytest.mark.parametrize(
    ("build_id", "digest"),
    [
        (_STOCK_BUILD_ID, _STOCK_INDEX_DIGEST),
        (_STOCK_BUILD_ID, _STOCK_PLATFORM_DIGEST),
        (_CLASSIFIER_OVERLAY_BUILD_ID, _CLASSIFIER_OVERLAY_DIGEST),
        (_ATOMIC_COMPLETION_OVERLAY_BUILD_ID, _ATOMIC_COMPLETION_OVERLAY_DIGEST),
    ],
)
def test_known_broken_artifacts_are_rejected_even_when_the_probe_compiles(
    build_id: str,
    digest: str,
) -> None:
    identity = RuntimeIdentity(
        version="0.324.0",
        revision=_UPSTREAM_REVISION,
        build_id=build_id,
        platform="linux/arm64",
        image_digest=digest,
    )

    reason = qualify_native_postgres_cdc_runtime(
        identity,
        NativePostgresCdcCapability.VERIFIED,
    )

    assert reason is RuntimeQualificationReason.KNOWN_BROKEN
    report = _report(identity=identity)
    assert report.qualification_reason is reason
    assert report.deployment_eligible is False


@pytest.mark.parametrize(
    "digest",
    [
        _CLASSIFIER_OVERLAY_DIGEST,
        _ATOMIC_COMPLETION_OVERLAY_DIGEST,
        f"sha256:{'f' * 64}",
    ],
)
def test_constructor_and_model_copy_cannot_forge_runtime_qualification(digest: str) -> None:
    identity = _identity(image_digest=digest)
    report = _report(identity=identity)
    expected_reason = qualify_native_postgres_cdc_runtime(
        identity,
        NativePostgresCdcCapability.VERIFIED,
    )
    assert expected_reason is not None

    forged = report.model_copy(
        update={
            "qualification_reason": None,
            "deployment_eligible": True,
        }
    )
    decision = evaluate_native_postgres_cdc_admission(
        forged,
        expected_identity=identity,
    )

    assert forged.qualification_reason is expected_reason
    assert forged.deployment_eligible is False
    assert decision.deployment_eligible is False
    assert decision.reason is expected_reason


def test_verified_unknown_and_unqualified_artifacts_are_rejected() -> None:
    assert (
        qualify_native_postgres_cdc_runtime(
            _identity(image_digest=None),
            NativePostgresCdcCapability.VERIFIED,
        )
        is RuntimeQualificationReason.UNKNOWN_RUNTIME
    )
    assert (
        qualify_native_postgres_cdc_runtime(
            _identity(),
            NativePostgresCdcCapability.VERIFIED,
        )
        is RuntimeQualificationReason.UNQUALIFIED_RUNTIME
    )


@pytest.mark.parametrize(
    "probe",
    [
        NativePostgresCdcCapability.UNSUPPORTED,
        NativePostgresCdcCapability.UNKNOWN,
        NativePostgresCdcCapability.AUTH_FAILED,
    ],
)
def test_failed_probe_is_rejected_before_unqualified_runtime_classification(
    probe: NativePostgresCdcCapability,
) -> None:
    assert (
        qualify_native_postgres_cdc_runtime(_identity(), probe)
        is RuntimeQualificationReason.PROBE_FAILED
    )


def test_expected_identity_mismatch_overrides_intrinsic_qualification_reason() -> None:
    report = _report()
    expected = report.identity.model_copy(update={"build_id": "different-build"})

    decision = evaluate_native_postgres_cdc_admission(
        report,
        expected_identity=expected,
    )

    assert decision.deployment_eligible is False
    assert decision.reason is RuntimeQualificationReason.IDENTITY_MISMATCH


def test_expected_identity_without_digest_retains_existing_wildcard_semantics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _report()
    identity = report.identity
    monkeypatch.setattr(
        capabilities_module,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        frozenset(
            {
                (
                    identity.version,
                    identity.revision,
                    identity.build_id,
                    identity.platform,
                    identity.image_digest,
                )
            }
        ),
    )
    expected = report.identity.model_copy(update={"image_digest": None})

    decision = evaluate_native_postgres_cdc_admission(
        report,
        expected_identity=expected,
    )

    assert decision.deployment_eligible is True
    assert decision.reason is None
