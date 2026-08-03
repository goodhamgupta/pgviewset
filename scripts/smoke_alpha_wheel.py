"""Smoke-test the installed 0.4.0a1 wheel outside the source tree.

This script is intentionally not part of the package.  The TestPyPI workflow
runs it from a temporary directory in an isolated ``uv`` environment whose
only PgViewKit installation is the exact wheel being considered for upload.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import sys
from pathlib import Path

EXPECTED_VERSION = "0.4.0a1"
UPSTREAM_VERSION = "0.324.0"
UPSTREAM_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
RUNTIME_PLATFORM = "linux/arm64"
STOCK_BUILD_ID = "feldera-official-0.324.0-arm64"
OVERLAY_BUILD_ID = "pgviewkit-test-postgres-cdc-classifier-v1"

# These are the exact stock and overlay tuples documented by the alpha release.
# The stock index is retained alongside its resolved platform manifest because
# the package rejects either digest when a deployment has bound it historically.
KNOWN_BROKEN_IDENTITIES = (
    (
        "stock-index",
        STOCK_BUILD_ID,
        "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48",
    ),
    (
        "stock-linux-arm64",
        STOCK_BUILD_ID,
        "sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5",
    ),
    (
        "classifier-overlay",
        OVERLAY_BUILD_ID,
        "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2",
    ),
)
UNQUALIFIED_DIGEST = "sha256:" + ("a" * 64)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _assert_wheel_import(pgviewkit: object) -> None:
    repository_root = Path(__file__).resolve().parents[1]
    source_package = repository_root / "python" / "pgviewkit"
    distribution = importlib.metadata.distribution("pgviewkit")
    distribution_root = Path(distribution.locate_file("")).resolve()

    module_file_value = getattr(pgviewkit, "__file__", None)
    _require(isinstance(module_file_value, str), "pgviewkit has no importable module file")
    module_file = Path(module_file_value).resolve()

    _require(Path.cwd() != repository_root, "wheel smoke ran from the repository root")
    _require(
        not module_file.is_relative_to(repository_root),
        f"pgviewkit was imported from the checkout: {module_file}",
    )
    _require(
        not module_file.is_relative_to(source_package),
        f"pgviewkit was imported from package sources: {module_file}",
    )
    _require(
        module_file.is_relative_to(distribution_root),
        f"pgviewkit module is outside its installed distribution: {module_file}",
    )

    checkout_modules: list[str] = []
    for name, module in sys.modules.items():
        if name != "pgviewkit" and not name.startswith("pgviewkit."):
            continue
        loaded_file = getattr(module, "__file__", None)
        if isinstance(loaded_file, str) and Path(loaded_file).resolve().is_relative_to(
            repository_root
        ):
            checkout_modules.append(f"{name}={Path(loaded_file).resolve()}")
    _require(
        not checkout_modules,
        "pgviewkit modules were imported from the checkout: " + ", ".join(checkout_modules),
    )

    installed_version = distribution.version
    public_version = getattr(pgviewkit, "__version__", None)
    _require(
        installed_version == EXPECTED_VERSION,
        f"installed distribution is {installed_version!r}, expected {EXPECTED_VERSION!r}",
    )
    _require(
        public_version == EXPECTED_VERSION,
        f"public package version is {public_version!r}, expected {EXPECTED_VERSION!r}",
    )


def _identity(pgviewkit: object, *, digest: str, build_id: str) -> object:
    return pgviewkit.RuntimeIdentity(  # type: ignore[attr-defined, no-any-return]
        version=UPSTREAM_VERSION,
        revision=UPSTREAM_REVISION,
        build_id=build_id,
        platform=RUNTIME_PLATFORM,
        image_digest=digest,
    )


def _assert_rejected(
    pgviewkit: object,
    *,
    label: str,
    digest: str,
    build_id: str,
    expected_reason: object,
) -> None:
    identity = _identity(pgviewkit, digest=digest, build_id=build_id)
    identity_description = f"{label} ({build_id})"
    probe = pgviewkit.NativePostgresCdcCapability.VERIFIED  # type: ignore[attr-defined]
    qualification = pgviewkit.qualify_native_postgres_cdc_runtime(  # type: ignore[attr-defined]
        identity,
        probe,
    )
    _require(
        qualification is expected_reason,
        f"{identity_description} qualification was {qualification!r}, expected {expected_reason!r}",
    )

    report = pgviewkit.RuntimeCapabilityReport(  # type: ignore[attr-defined]
        identity=identity,
        native_postgres_cdc=probe,
        reason=f"wheel smoke observation for {identity_description}",
    )
    decision = pgviewkit.evaluate_native_postgres_cdc_admission(report)  # type: ignore[attr-defined]
    _require(
        not report.deployment_eligible,
        f"{identity_description} report admitted deployment",
    )
    _require(
        not decision.deployment_eligible,
        f"{identity_description} decision admitted deployment",
    )
    _require(
        decision.reason is expected_reason,
        f"{identity_description} rejection was {decision.reason!r}, expected {expected_reason!r}",
    )

    try:
        pgviewkit.RuntimeCapabilityReport(  # type: ignore[attr-defined]
            identity=identity,
            native_postgres_cdc=probe,
            qualification_reason=None,
            reason=f"attempted constructor forgery for {identity_description}",
        )
    except Exception as error:
        _require(
            type(error).__name__ == "ValidationError",
            f"{identity_description} constructor forgery raised unexpected {type(error).__name__}",
        )
    else:
        raise RuntimeError(f"{identity_description} constructor forged runtime qualification")

    forged = report.model_copy(
        update={
            "qualification_reason": None,
            "deployment_eligible": True,
        }
    )
    forged_decision = pgviewkit.evaluate_native_postgres_cdc_admission(  # type: ignore[attr-defined]
        forged
    )
    _require(
        forged.qualification_reason is expected_reason,
        f"{identity_description} model_copy forged qualification",
    )
    _require(
        not forged.deployment_eligible,
        f"{identity_description} model_copy forged report admission",
    )
    _require(
        not forged_decision.deployment_eligible,
        f"{identity_description} model_copy forged decision admission",
    )
    _require(
        forged_decision.reason is expected_reason,
        f"{identity_description} forged rejection was {forged_decision.reason!r}",
    )


def main() -> None:
    import pgviewkit

    _assert_wheel_import(pgviewkit)
    capabilities = importlib.import_module("pgviewkit.capabilities")
    qualified_registry = getattr(
        capabilities,
        "_QUALIFIED_NATIVE_POSTGRES_CDC_IDENTITIES",
        None,
    )
    _require(
        isinstance(qualified_registry, frozenset) and qualified_registry == frozenset(),
        "pgviewkit 0.4.0a1 qualified runtime registry is not exactly empty",
    )

    known_broken = pgviewkit.RuntimeQualificationReason.KNOWN_BROKEN
    for label, build_id, digest in KNOWN_BROKEN_IDENTITIES:
        _assert_rejected(
            pgviewkit,
            label=label,
            digest=digest,
            build_id=build_id,
            expected_reason=known_broken,
        )

    _assert_rejected(
        pgviewkit,
        label="verified-but-unqualified",
        digest=UNQUALIFIED_DIGEST,
        build_id="verified-but-unqualified",
        expected_reason=pgviewkit.RuntimeQualificationReason.UNQUALIFIED_RUNTIME,
    )
    print(f"validated installed pgviewkit {EXPECTED_VERSION} alpha wheel contract")


if __name__ == "__main__":
    main()
