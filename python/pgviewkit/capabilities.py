"""Fail-closed runtime capability discovery.

Feldera connector configuration can be syntactically valid while the selected
server build cannot generate the corresponding endpoint.  PgViewKit therefore
probes connector generation before applying a native PostgreSQL CDC manifest.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator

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


class RuntimeCapabilityReport(BaseModel):
    """Point-in-time result of a non-mutating connector-generation probe."""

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
    "RuntimeCapabilityReport",
    "RuntimeIdentity",
    "runtime_identity_matches",
]
