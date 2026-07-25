from __future__ import annotations

import importlib
from collections.abc import Sequence
from types import ModuleType

import pytest

import pgviewkit

PUBLIC_MODULE_EXPORTS: dict[str, tuple[str, ...]] = {
    "pgviewkit.backend": ("Backend",),
    "pgviewkit.compiler": (
        "PipelineCompiler",
        "canonical_json",
        "compile_pipeline",
        "quote_identifier",
        "quote_sql_string",
        "sha256_json",
        "source_schema_fingerprint",
    ),
    "pgviewkit.errors": (
        "BackendAuthenticationError",
        "BackendError",
        "BackendTimeoutError",
        "BackendUnavailableError",
        "CompilationError",
        "InvalidPipelineStateError",
        "PGViewKitError",
        "PipelineConflictError",
        "PipelineNotFoundError",
        "QueryExecutionError",
        "SpecificationError",
        "SubscriptionError",
        "SubscriptionOverflowError",
        "UnsupportedRuntimeCapabilityError",
        "UnsupportedSDKVersionError",
    ),
    "pgviewkit.feldera_backend": ("FelderaBackend",),
    "pgviewkit.models": (
        "ChangeBatch",
        "ChangeEvent",
        "ChangeOperation",
        "ColumnSpec",
        "CompilationProfile",
        "CompiledConnector",
        "CompiledProgram",
        "CompiledSourceProvenance",
        "CompiledView",
        "ConnectorConfig",
        "DeletionResult",
        "DeploymentResult",
        "FrozenJSONMap",
        "FrozenModel",
        "ImmutableJSONMap",
        "IndexSpec",
        "LifecycleAction",
        "LifecycleResult",
        "MaterializedView",
        "PipelineSpec",
        "PipelineState",
        "PipelineStatus",
        "ProgramState",
        "QueryResult",
        "RelationKind",
        "SourceTable",
        "SubscriptionBatch",
        "SubscriptionMessageKind",
        "is_finite_json_number",
        "thaw_json",
    ),
}


def test_package_root_exports_are_unique_and_resolve() -> None:
    assert len(pgviewkit.__all__) == len(set(pgviewkit.__all__))
    assert all(not name.startswith("_") or name == "__version__" for name in pgviewkit.__all__)
    assert all(getattr(pgviewkit, name) is not None for name in pgviewkit.__all__)


@pytest.mark.parametrize(
    ("module_name", "expected"),
    PUBLIC_MODULE_EXPORTS.items(),
)
def test_public_submodule_exports_are_explicit_and_resolve(
    module_name: str,
    expected: Sequence[str],
) -> None:
    module: ModuleType = importlib.import_module(module_name)

    assert tuple(module.__all__) == tuple(expected)
    assert len(module.__all__) == len(set(module.__all__))
    assert all(not name.startswith("_") for name in module.__all__)
    assert all(getattr(module, name) is not None for name in module.__all__)
