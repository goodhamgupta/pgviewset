"""Fail-closed runtime capability discovery.

Feldera connector configuration can be syntactically valid while the selected
server build cannot generate the corresponding endpoint.  PgViewKit therefore
probes connector generation before applying a native PostgreSQL CDC manifest.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, computed_field, field_validator, model_validator

_OCI_DIGEST = re.compile(r"^[a-z0-9][a-z0-9+._-]*:[0-9a-f]{32,}$")
_OCI_PLATFORM = re.compile(
    r"^[a-z0-9]+(?:[._-][a-z0-9]+)*/"
    r"[a-z0-9]+(?:[._-][a-z0-9]+)*"
    r"(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)?$"
)


class NativePostgresCdcCapability(StrEnum):
    """Observed native PostgreSQL CDC support in one Feldera runtime."""

    VERIFIED = "verified"
    UNSUPPORTED = "unsupported"
    UNKNOWN = "unknown"
    AUTH_FAILED = "auth_failed"


class RuntimeQualificationReason(StrEnum):
    """Stable reason why an exact runtime cannot admit managed deployment."""

    KNOWN_BROKEN = "KNOWN_BROKEN"
    UNQUALIFIED_RUNTIME = "UNQUALIFIED_RUNTIME"
    UNKNOWN_RUNTIME = "UNKNOWN_RUNTIME"
    PROBE_FAILED = "PROBE_FAILED"
    IDENTITY_MISMATCH = "IDENTITY_MISMATCH"


class RuntimeIdentity(BaseModel):
    """Exact non-secret runtime identity bound into a deployment manifest.

    ``image_digest``, ``build_id``, and ``platform`` are operator-supplied local
    consistency metadata. ``image_digest`` means the immutable image/manifest
    digest reported by the local container engine for the exact runnable image;
    it is not a registry multi-platform index digest. PgViewKit does not
    remotely attest the running image, build provenance, or platform.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    version: str
    revision: str
    build_id: str
    platform: str
    image_digest: str | None = None

    @field_validator("version", "revision", "build_id")
    @classmethod
    def _identity_text(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("runtime identity fields must not be empty")
        if len(normalized) > 512:
            raise ValueError("runtime identity fields must be at most 512 characters")
        return normalized

    @field_validator("platform")
    @classmethod
    def _platform(cls, value: str) -> str:
        normalized = value.strip()
        if not _OCI_PLATFORM.fullmatch(normalized):
            raise ValueError("platform must be a canonical lowercase OCI os/architecture[/variant]")
        return normalized

    @field_validator("image_digest")
    @classmethod
    def _image_digest(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip()
        if not _OCI_DIGEST.fullmatch(normalized):
            raise ValueError("image_digest must be an OCI algorithm:hex digest")
        return normalized


# Qualification is exact and source controlled.  An entry may be added only
# after that complete runtime identity has passed the release qualification
# policy.  The alpha release intentionally qualifies no runtime.
_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES: frozenset[tuple[str, str, str, str, str]] = frozenset()

# These immutable artifacts are diagnostic or proven-negative targets.  Both
# stock digests are retained because existing deployments may bind either the
# registry index or the linux/arm64 platform manifest.  The third digest is the
# historical GHCR classifier-only overlay.  The fourth is the atomic-completion
# v2 diagnostic overlay used by the Tutorial 08 liveness suite.  Neither overlay
# has the general durability and output-lag proof required for qualification.
_KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS = frozenset(
    {
        "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48",
        "sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5",
        "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2",
        "sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042",
    }
)


def qualify_native_postgres_cdc_runtime(
    identity: RuntimeIdentity,
    probe: NativePostgresCdcCapability,
) -> RuntimeQualificationReason | None:
    """Classify an observed artifact against the source-controlled registry.

    This function has no override parameter.  A runtime becomes eligible only
    through an exact entry in ``_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES`` and
    a successful live probe.
    """

    if identity.image_digest in _KNOWN_BROKEN_NATIVE_POSTGRES_CDC_DIGESTS:
        return RuntimeQualificationReason.KNOWN_BROKEN
    if probe is not NativePostgresCdcCapability.VERIFIED:
        return RuntimeQualificationReason.PROBE_FAILED
    if identity.image_digest is None:
        return RuntimeQualificationReason.UNKNOWN_RUNTIME
    identity_key = (
        identity.version,
        identity.revision,
        identity.build_id,
        identity.platform,
        identity.image_digest,
    )
    if identity_key in _QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES:
        return None
    return RuntimeQualificationReason.UNQUALIFIED_RUNTIME


class RuntimeCapabilityReport(BaseModel):
    """Probe observation plus qualification of the exact runtime artifact.

    ``native_postgres_cdc`` records only the non-mutating connector-generation
    probe. It is intentionally insufficient for managed deployment.
    ``qualification_reason`` is computed from the exact identity, probe, and
    private source-controlled registry. Callers cannot provide or override it.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    identity: RuntimeIdentity
    native_postgres_cdc: NativePostgresCdcCapability
    reason: str = Field(min_length=1, max_length=1_024)
    observed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("reason")
    @classmethod
    def _reason(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("capability reason must not be empty")
        return normalized

    @computed_field  # type: ignore[prop-decorator]
    @property
    def qualification_reason(self) -> RuntimeQualificationReason | None:
        """Source-controlled qualification for this exact observation."""

        return qualify_native_postgres_cdc_runtime(
            self.identity,
            self.native_postgres_cdc,
        )

    @property
    def deployment_eligible(self) -> bool:
        """Whether this exact runtime may admit managed native CDC deployment."""

        return (
            self.native_postgres_cdc is NativePostgresCdcCapability.VERIFIED
            and self.qualification_reason is None
        )


class RuntimeAdmissionDecision(BaseModel):
    """Fail-closed managed-deployment decision for one capability report."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    deployment_eligible: bool
    reason: RuntimeQualificationReason | None

    @model_validator(mode="after")
    def _decision_is_consistent(self) -> RuntimeAdmissionDecision:
        if self.deployment_eligible != (self.reason is None):
            raise ValueError("eligible runtime decisions must have no rejection reason")
        return self


def runtime_identity_matches(
    expected: RuntimeIdentity,
    observed: RuntimeIdentity,
) -> bool:
    """Match an observed runtime, treating an omitted expected digest as a wildcard."""

    return (
        observed.version == expected.version
        and observed.revision == expected.revision
        and observed.build_id == expected.build_id
        and observed.platform == expected.platform
        and (expected.image_digest is None or observed.image_digest == expected.image_digest)
    )


def evaluate_native_postgres_cdc_admission(
    report: RuntimeCapabilityReport,
    *,
    expected_identity: RuntimeIdentity | None = None,
) -> RuntimeAdmissionDecision:
    """Combine probe, qualification, and optional identity matching once.

    The expected identity comes from the deployment manifest.  A mismatch is
    reported before the runtime's intrinsic qualification reason because the
    report then describes a different artifact than the requested deployment.
    """

    if expected_identity is not None and not runtime_identity_matches(
        expected_identity,
        report.identity,
    ):
        return RuntimeAdmissionDecision(
            deployment_eligible=False,
            reason=RuntimeQualificationReason.IDENTITY_MISMATCH,
        )
    qualification_reason = qualify_native_postgres_cdc_runtime(
        report.identity,
        report.native_postgres_cdc,
    )
    return RuntimeAdmissionDecision(
        deployment_eligible=qualification_reason is None,
        reason=qualification_reason,
    )


# The host is deliberately invalid. Program validation compiles connector
# configuration but never starts it, so no network or PostgreSQL mutation occurs.
NATIVE_POSTGRES_CDC_PROBE_SQL = """
CREATE TABLE pgviewkit_capability_probe (
    id BIGINT NOT NULL PRIMARY KEY
) WITH (
    'connectors' = '[{
        "name": "pgviewkit-native-postgres-cdc-probe",
        "transport": {
            "name": "postgres_cdc_input",
            "config": {
                "uri": "postgresql://probe:probe@invalid.invalid:5432/probe",
                "publication": "pgviewkit_probe",
                "source_table": "public.pgviewkit_probe"
            }
        }
    }]'
);
""".strip()


__all__ = [
    "NATIVE_POSTGRES_CDC_PROBE_SQL",
    "NativePostgresCdcCapability",
    "RuntimeAdmissionDecision",
    "RuntimeCapabilityReport",
    "RuntimeIdentity",
    "RuntimeQualificationReason",
    "evaluate_native_postgres_cdc_admission",
    "qualify_native_postgres_cdc_runtime",
    "runtime_identity_matches",
]
