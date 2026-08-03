from __future__ import annotations

import importlib
from collections.abc import Sequence
from types import ModuleType

import pytest

import pgviewkit

PUBLIC_MODULE_EXPORTS: dict[str, tuple[str, ...]] = {
    "pgviewkit.execution": (
        "AsyncExecutionClosedError",
        "AsyncExecutionPool",
        "AsyncExecutionState",
        "AsyncExecutionTimeoutError",
    ),
    "pgviewkit.async_controller": (
        "AsyncControllerLock",
        "AsyncDeploymentController",
        "AsyncDeploymentLedger",
    ),
    "pgviewkit.async_inspection": (
        "AsyncDeploymentInspector",
        "AsyncPostgresDeploymentLedgerReader",
        "AsyncReadableDeploymentLedger",
    ),
    "pgviewkit.async_pipeline": (
        "AsyncPostgresConnectionResolver",
        "AsyncPreparedNativePostgresPipeline",
        "plan_native_postgres_pipeline_async",
        "prepare_native_postgres_pipeline_async",
    ),
    "pgviewkit.async_postgres": (
        "AsyncPostgresAdvisoryLock",
        "AsyncPostgresConnectable",
        "AsyncPostgresDeploymentLedger",
    ),
    "pgviewkit.backend": ("Backend", "BackendPipelineIdentity"),
    "pgviewkit.capabilities": (
        "NATIVE_POSTGRES_CDC_PROBE_SQL",
        "NativePostgresCdcCapability",
        "RuntimeAdmissionDecision",
        "RuntimeCapabilityReport",
        "RuntimeIdentity",
        "RuntimeQualificationReason",
        "evaluate_native_postgres_cdc_admission",
        "qualify_native_postgres_cdc_runtime",
        "runtime_identity_matches",
    ),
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
        "ServiceLifecycleError",
        "SpecificationError",
        "StreamingWorkerOwnershipError",
        "SubscriptionError",
        "SubscriptionOverflowError",
        "UnsupportedRuntimeCapabilityError",
        "UnsupportedSDKVersionError",
    ),
    "pgviewkit.controller": (
        "ControllerCompatibilityError",
        "ControllerDriftError",
        "ControllerLock",
        "ControllerOwnershipError",
        "DeploymentAdmission",
        "DeploymentCheckpoint",
        "DeploymentCompletionReceipt",
        "DeploymentController",
        "DeploymentGenerationConflictError",
        "DeploymentLedger",
        "DeploymentLedgerError",
        "DeploymentManifest",
        "DeploymentOperationKind",
        "DeploymentPhase",
        "DeploymentTransition",
        "PostgresAdvisoryLock",
        "PostgresDeploymentLedger",
        "PostgresPreflightEvidence",
        "PostgresPreflightFact",
        "PostgresResnapshotToken",
        "StaleDeploymentGenerationError",
    ),
    "pgviewkit.fastapi": (
        "HealthResponse",
        "ViewsResponse",
        "create_lifespan",
        "create_router",
    ),
    "pgviewkit.feldera_backend": ("FelderaBackend",),
    "pgviewkit.inspection": (
        "BackendInspection",
        "DeploymentDisposition",
        "DeploymentInspection",
        "DeploymentInspector",
        "DeploymentLedgerObservation",
        "DeploymentLedgerRecord",
        "InspectionReason",
        "LedgerObservationState",
        "PostgresCDCOwnershipRecord",
        "PostgresDeploymentLedgerReader",
        "PreflightInspection",
        "ReadableDeploymentLedger",
        "runtime_identity_fingerprint",
    ),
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
    "pgviewkit.observer": (
        "NullOperationObserver",
        "ObserverCallback",
        "OperationAction",
        "OperationEvent",
        "OperationObserver",
        "OperationOutcome",
        "OperationSpan",
        "emit_operation_event",
        "observe_operation",
    ),
    "pgviewkit.pipeline": (
        "NativePostgresPipeline",
        "NativePostgresPlan",
        "NativePostgresPreparationReport",
        "NativePostgresSourceBinding",
        "PipelinePreparationError",
        "PostgresConnectionResolver",
        "PreparationBlocker",
        "PreparationPreflightSummary",
        "PreparedNativePostgresPipeline",
        "SetupPlanSummary",
        "StateStoreSetupSummary",
    ),
    "pgviewkit.postgres": (
        "PostgresCDCConfig",
        "PostgresCDCObservedIdentity",
        "PostgresCDCSourceIdentity",
        "PostgresConfigurationError",
        "PostgresSetupPlan",
        "PostgresStateStoreSetupPlan",
        "ReplicationCheck",
        "ReplicationPreconditionError",
        "ReplicationValidationError",
        "ReplicationValidationReport",
        "build_postgres_cdc_connector",
        "format_postgres_relation",
        "generate_postgres_setup",
        "generate_postgres_state_store_setup",
        "generate_postgres_truncate_guard",
        "normalize_postgres_relation",
        "postgres_cdc_pipeline_id",
        "postgres_cdc_source_identity",
        "postgres_cdc_state_is_reset",
        "postgres_cdc_state_is_reset_async",
        "quote_postgres_identifier",
        "redact_connector_secrets",
        "redact_postgres_uri",
        "reset_postgres_cdc_state",
        "reset_postgres_cdc_state_async",
        "validate_logical_replication",
        "validate_logical_replication_async",
    ),
    "pgviewkit.service": (
        "PGViewService",
        "PGViewServiceState",
        "StreamingWorkerOwnership",
    ),
    "pgviewkit.schema": (
        "FelderaField",
        "FelderaSqlType",
        "FelderaType",
        "OutputSchema",
        "ViewKey",
    ),
    "pgviewkit.sql": ("AdHocSql", "ProgramSql"),
    "pgviewkit.source_contract": (
        "CompiledSourceContract",
        "ContractColumn",
        "ContractCompatibility",
        "SourceChangeKind",
        "SourceContractChange",
        "SourceContractDiff",
        "compile_source_contracts",
        "diff_source_contracts",
        "source_contract_fingerprint",
    ),
    "pgviewkit.sqlalchemy": (
        "FelderaColumn",
        "SQLAlchemyIntegrationError",
        "SQLAlchemyTableRegistration",
        "SchemaDiagnostic",
        "SchemaMappingError",
        "UnsupportedPostgresTypeError",
        "create_table_ddl",
        "postgresql_type_to_feldera",
        "quote_feldera_identifier",
        "reflect_metadata",
        "reflect_metadata_async",
        "reflect_table",
        "reflect_table_async",
        "register_metadata",
        "register_table",
    ),
}


def test_package_root_exports_are_unique_and_resolve() -> None:
    assert len(pgviewkit.__all__) == len(set(pgviewkit.__all__))
    assert all(not name.startswith("_") or name == "__version__" for name in pgviewkit.__all__)
    assert all(getattr(pgviewkit, name) is not None for name in pgviewkit.__all__)
    assert "AsyncDeploymentController" not in pgviewkit.__all__
    assert "AsyncDeploymentInspector" not in pgviewkit.__all__


def test_runtime_qualification_is_a_computed_read_only_public_field() -> None:
    fields = pgviewkit.RuntimeCapabilityReport.model_fields
    schema = pgviewkit.RuntimeCapabilityReport.model_json_schema(mode="serialization")

    assert "qualification_reason" not in fields
    assert schema["properties"]["qualification_reason"]["readOnly"] is True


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
