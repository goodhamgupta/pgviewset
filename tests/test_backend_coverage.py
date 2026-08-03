from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from types import SimpleNamespace
from typing import Any

import pytest

import pgviewkit.compiler as compiler
import pgviewkit.feldera_backend as feldera
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendError,
    BackendTimeoutError,
    BackendUnavailableError,
    CompilationError,
    InvalidPipelineStateError,
    PGViewKitError,
    PipelineConflictError,
    PipelineNotFoundError,
    QueryExecutionError,
    SubscriptionError,
    UnsupportedRuntimeCapabilityError,
)
from pgviewkit.schema import (
    FelderaField,
    FelderaOutputRelation,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
    ViewKey,
    parse_program_info_outputs,
)
from pgviewkit.source_contract import (
    CompiledSourceContract,
    ContractColumn,
    ContractCompatibility,
    SourceChangeKind,
    diff_source_contracts,
)


@pytest.mark.parametrize(
    ("config", "message"),
    [
        ([], "runtime_config must be an object"),
        ({"future_option": True}, "outside the pinned Feldera schema"),
        ({"resources": []}, "resources must be an object"),
        ({"resources": {"gpu": 1}}, "resources contains fields outside"),
        ({"storage": {"future_option": True}}, "storage contains fields outside"),
        ({"storage": {"backend": []}}, "storage.backend does not match"),
        (
            {"storage": {"backend": {"name": "default", "config": {}}}},
            "default storage backend does not accept config",
        ),
        (
            {"storage": {"backend": {"name": "file", "config": {"future": True}}}},
            "file storage backend config does not match",
        ),
        (
            {"storage": {"backend": {"name": "file", "config": {"sync": []}}}},
            "file storage sync config does not match",
        ),
        (
            {
                "storage": {
                    "backend": {
                        "name": "file",
                        "config": {
                            "sync": {
                                "bucket": "checkpoints",
                                "start_from_checkpoint": 7,
                            }
                        },
                    }
                }
            },
            "start_from_checkpoint must be a UUID or 'latest'",
        ),
        (
            {
                "storage": {
                    "backend": {
                        "name": "file",
                        "config": {
                            "sync": {
                                "bucket": "checkpoints",
                                "start_from_checkpoint": "not-a-uuid",
                            }
                        },
                    }
                }
            },
            "start_from_checkpoint must be a UUID or 'latest'",
        ),
        (
            {"storage": {"backend": {"name": "object", "config": {"url": 3}}}},
            "object storage backend config does not match",
        ),
        (
            {"storage": {"backend": {"name": "future", "config": {}}}},
            "unknown pinned Feldera storage backend",
        ),
        ({"storage": "disk"}, "storage must be an object, boolean, or null"),
        ({"fault_tolerance": "future"}, "fault_tolerance does not match"),
        ({"fault_tolerance": []}, "fault_tolerance does not match"),
        ({"fault_tolerance": {"model": "future"}}, "fault_tolerance.model does not match"),
        ({"env": []}, "runtime_config.env must be an object"),
        ({"env": {"PORT": 8080}}, "runtime_config.env must map strings to strings"),
        ({"dev_tweaks": []}, "runtime_config.dev_tweaks must be an object"),
        (
            {"dev_tweaks": {"now_offset": 3}},
            "runtime_config.dev_tweaks.now_offset must be RFC 3339",
        ),
        (
            {"dev_tweaks": {"now_offset": "2026-01-02T03:04:05.1234567890Z"}},
            "runtime_config.dev_tweaks.now_offset must be RFC 3339",
        ),
        (
            {"dev_tweaks": {"now_offset": "2026-01-02T03:04:05"}},
            "runtime_config.dev_tweaks.now_offset must be RFC 3339",
        ),
        (
            {"pipeline_template_configmap": {"key": "template"}},
            "pipeline_template_configmap does not match the pinned schema",
        ),
        (
            {"pipeline_template_configmap": "template"},
            "pipeline_template_configmap must be an object or null",
        ),
    ],
)
def test_runtime_config_rejects_values_outside_the_pinned_wire_schema(
    config: Any,
    message: str,
) -> None:
    with pytest.raises(ValueError, match=re.escape(message)):
        feldera._normalized_runtime_config_0_324(config)


def test_runtime_config_normalizes_all_nested_server_shapes() -> None:
    normalized = feldera._normalized_runtime_config_0_324(
        {
            "resources": {"cpu_cores_max": 4},
            "storage": {
                "backend": {
                    "name": "file",
                    "config": {
                        "async_threads": 2,
                        "sync": {
                            "bucket": "checkpoints",
                            "start_from_checkpoint": "latest",
                        },
                    },
                },
                "compression": "snappy",
            },
            "fault_tolerance": {"model": "at_least_once", "checkpoint_interval_secs": 9},
            "env": {"RUST_LOG": "info"},
            "pipeline_template_configmap": {"name": "pipelines"},
        }
    )

    assert normalized["resources"]["cpu_cores_max"] == 4
    assert normalized["resources"]["memory_mb_max"] is None
    assert normalized["storage"]["backend"]["config"]["async_threads"] == 2
    assert normalized["storage"]["backend"]["config"]["sync"]["start_from_checkpoint"] == "latest"
    assert normalized["storage"]["compression"] == "snappy"
    assert normalized["fault_tolerance"] == {
        "model": "at_least_once",
        "checkpoint_interval_secs": 9,
    }
    assert normalized["env"] == {"RUST_LOG": "info"}
    assert normalized["pipeline_template_configmap"] == {
        "key": "pipelineTemplate",
        "name": "pipelines",
    }


@pytest.mark.parametrize(
    ("authored", "expected"),
    [
        ({"storage": False}, None),
        ({"storage": None}, None),
        ({"storage": True}, {"backend": {"name": "default"}}),
        (
            {"storage": {"backend": {"name": "default"}}},
            {"backend": {"name": "default"}},
        ),
        (
            {"storage": {"backend": {"name": "object", "config": {"url": "s3://bucket"}}}},
            {"backend": {"name": "object", "config": {"url": "s3://bucket"}}},
        ),
    ],
)
def test_runtime_config_preserves_explicit_storage_semantics(
    authored: Mapping[str, Any],
    expected: Any,
) -> None:
    normalized = feldera._normalized_runtime_config_0_324(authored)

    if expected is None:
        assert normalized["storage"] is None
    else:
        assert normalized["storage"]["backend"] == expected["backend"]


@pytest.mark.parametrize(
    ("authored", "expected"),
    [
        (None, {"checkpoint_interval_secs": 60, "model": "none"}),
        ("initial_state", {"checkpoint_interval_secs": 60, "model": "exactly_once"}),
        ({}, {"checkpoint_interval_secs": 60, "model": "exactly_once"}),
        ({"model": None}, {"checkpoint_interval_secs": 60, "model": "none"}),
        ({"model": "NONE"}, {"checkpoint_interval_secs": 60, "model": "none"}),
    ],
)
def test_runtime_config_normalizes_fault_tolerance_compatibility_forms(
    authored: Any,
    expected: dict[str, Any],
) -> None:
    assert (
        feldera._normalized_runtime_config_0_324({"fault_tolerance": authored})["fault_tolerance"]
        == expected
    )


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        ("2026-01-02T03:04:05Z", "2026-01-02T03:04:05Z"),
        ("2026-01-02T03:04:05.123Z", "2026-01-02T03:04:05.123Z"),
        ("2026-01-02T03:04:05.123456Z", "2026-01-02T03:04:05.123456Z"),
        ("2026-01-02T03:04:05.123456789Z", "2026-01-02T03:04:05.123456789Z"),
    ],
)
def test_runtime_config_canonicalizes_each_supported_timestamp_precision(
    offset: str,
    expected: str,
) -> None:
    normalized = feldera._normalized_runtime_config_0_324({"dev_tweaks": {"now_offset": offset}})

    assert normalized["dev_tweaks"]["now_offset"] == expected


class _APIError(Exception):
    def __init__(self, status_code: int, *, details: Any = None) -> None:
        super().__init__("sdk failure with postgres://admin:password@database/app")
        self.message = str(self)
        self.status_code = status_code
        self.error_code = "postgres://admin:password@database/app"
        self.details = details


class _CommunicationError(Exception):
    pass


class _RequestError(Exception):
    pass


class _TimeoutError(Exception):
    pass


class _RequestTimeoutError(Exception):
    pass


def _translation_backend() -> feldera.FelderaBackend:
    backend = object.__new__(feldera.FelderaBackend)
    backend._sdk = SimpleNamespace(
        api_error_type=_APIError,
        communication_error_type=_CommunicationError,
        request_error_type=_RequestError,
        timeout_error_type=_TimeoutError,
        request_timeout_error_type=_RequestTimeoutError,
    )
    return backend


@pytest.mark.parametrize(
    ("sdk_error", "operation", "expected_type", "retryable"),
    [
        (_TimeoutError(), "status", BackendTimeoutError, True),
        (_RequestTimeoutError(), "status", BackendTimeoutError, True),
        (_CommunicationError(), "status", BackendUnavailableError, True),
        (_RequestError(), "status", BackendUnavailableError, True),
        (_APIError(401), "status", BackendAuthenticationError, False),
        (_APIError(403), "status", BackendAuthenticationError, False),
        (_APIError(404), "status", PipelineNotFoundError, False),
        (_APIError(409), "deploy", PipelineConflictError, False),
        (_APIError(429), "status", BackendUnavailableError, True),
        (_APIError(501), "status", UnsupportedRuntimeCapabilityError, False),
        (
            _APIError(422, details={"line": 3, "message": "invalid"}),
            "deploy",
            CompilationError,
            False,
        ),
        (_APIError(418), "query", QueryExecutionError, False),
        (_APIError(418), "subscribe", SubscriptionError, False),
        (_APIError(400), "start", InvalidPipelineStateError, False),
        (_APIError(500), "status", BackendError, False),
        (RuntimeError("pipeline already exists"), "deploy", PipelineConflictError, False),
        (RuntimeError("compiler crashed"), "deploy", CompilationError, False),
        (RuntimeError("wrong state"), "start", InvalidPipelineStateError, False),
        (ValueError("query failed"), "query", QueryExecutionError, False),
        (ValueError("stream failed"), "subscribe", SubscriptionError, False),
        (ValueError("unknown"), "status", BackendError, False),
    ],
)
def test_backend_normalizes_sdk_errors_without_leaking_sdk_messages(
    sdk_error: Exception,
    operation: str,
    expected_type: type[PGViewKitError],
    retryable: bool,
) -> None:
    translated = _translation_backend()._translated_error(
        sdk_error,
        operation=operation,
        pipeline_name="orders",
    )

    assert type(translated) is expected_type
    assert "password" not in str(translated)
    assert "orders" in str(translated)
    if isinstance(translated, BackendError):
        assert translated.retryable is retryable
        assert translated.operation == operation


def test_backend_preserves_already_normalized_public_errors() -> None:
    original = CompilationError("already safe", pipeline_name="orders")

    assert (
        _translation_backend()._translated_error(
            original,
            operation="deploy",
            pipeline_name="orders",
        )
        is original
    )


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT ';' -- a separator inside a line comment\n",
        'SELECT "a"";"',
        "SELECT $body$;$body$",
        "SELECT /* outer /* nested; */ comment */ 1",
    ],
)
def test_compiler_statement_scanner_ignores_separators_in_quoted_regions(
    statement: str,
) -> None:
    assert compiler._normalize_statement(statement).endswith(";")


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        (";;;", "empty SQL statement"),
        ("SELECT 1; SELECT 2", "exactly one statement"),
        ("SELECT 'unterminated", "unterminated quote or block comment"),
        ("SELECT $body$unterminated", "unterminated quote or block comment"),
        ("SELECT /* unterminated", "unterminated quote or block comment"),
    ],
)
def test_compiler_statement_scanner_rejects_ambiguous_program_text(
    statement: str,
    message: str,
) -> None:
    with pytest.raises(CompilationError, match=message):
        compiler._normalize_statement(statement)


def test_compiler_rejects_non_pipeline_objects_at_the_public_boundary() -> None:
    with pytest.raises(CompilationError, match="validated PipelineSpec"):
        compiler.compile_pipeline({"name": "orders"})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("operation", "message"),
    [
        (lambda: FelderaType.from_compiler_json([]), "column type must be an object"),
        (
            lambda: FelderaType.from_compiler_json({"nullable": False}),
            "column type is missing type",
        ),
        (
            lambda: FelderaType.from_compiler_json({"type": "INTEGER"}),
            "column type is missing nullable",
        ),
        (
            lambda: FelderaType.from_compiler_json(
                {
                    "type": "STRUCT",
                    "nullable": False,
                    "fields": {"nullable": True, "fields": []},
                }
            ),
            "nested STRUCT nullability is inconsistent",
        ),
        (
            lambda: FelderaType.from_compiler_json(
                {"type": "STRUCT", "nullable": False, "fields": "id"}
            ),
            "STRUCT fields must be a list",
        ),
        (
            lambda: FelderaType.from_compiler_json(
                {"type": "ARRAY", "nullable": False, "component": "INTEGER"}
            ),
            "component type must be an object",
        ),
        (lambda: FelderaField.from_compiler_json([]), "field must be an object"),
        (
            lambda: FelderaField.from_compiler_json(
                {"name": 3, "case_sensitive": False, "type": "INTEGER", "nullable": False}
            ),
            "field identity is invalid",
        ),
        (
            lambda: FelderaField.from_compiler_json(
                {"name": "id", "case_sensitive": False, "columntype": "INTEGER"}
            ),
            "field type is invalid",
        ),
        (lambda: FelderaOutputRelation.from_compiler_json([]), "relation must be an object"),
        (
            lambda: FelderaOutputRelation.from_compiler_json(
                {"name": "orders", "materialized": True, "fields": "id"}
            ),
            "output relation is malformed",
        ),
        (lambda: parse_program_info_outputs([]), "program_info must be an object"),
        (lambda: parse_program_info_outputs({}), "program_info is missing schema"),
        (
            lambda: parse_program_info_outputs({"schema": {"outputs": "orders"}}),
            "program_info schema is missing outputs",
        ),
    ],
)
def test_compiler_schema_parser_rejects_malformed_causal_metadata(
    operation: Callable[[], object],
    message: str,
) -> None:
    with pytest.raises((TypeError, ValueError), match=message):
        operation()


def test_output_schema_rejects_two_key_names_that_resolve_to_one_column() -> None:
    schema = OutputSchema(
        columns=(
            FelderaField(
                name="ID",
                data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
            ),
        )
    )

    with pytest.raises(ValueError, match="resolves to duplicate output columns"):
        schema.validate_key(ViewKey(("ID", "id")))


def _source_contract(
    source_name: str,
    *,
    column_name: str = "id",
) -> CompiledSourceContract:
    return CompiledSourceContract(
        source_name=source_name,
        connector_name="orders_cdc",
        endpoint_fingerprint="a" * 64,
        database="app",
        schema_name="public",
        table="orders",
        publication="pgviewkit_publication",
        materialized=True,
        columns=(
            ContractColumn(
                name=column_name,
                sql_type="BIGINT",
                nullable=False,
                primary_key_position=0,
                has_default=False,
            ),
        ),
    )


def test_source_contract_diff_treats_case_changes_as_explicit_destructive_changes() -> None:
    difference = diff_source_contracts(
        (_source_contract("Orders", column_name="ID"),),
        (_source_contract("orders", column_name="id"),),
    )

    assert difference.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert {change.kind for change in difference.changes} == {
        SourceChangeKind.SOURCE_NAME_CHANGED,
        SourceChangeKind.COLUMN_REMOVED,
        SourceChangeKind.COLUMN_ADDED,
    }


def test_source_contract_diff_rejects_duplicate_casefolded_inputs() -> None:
    duplicates = (_source_contract("orders"), _source_contract("ORDERS"))

    with pytest.raises(ValueError, match="names must be unique ignoring case"):
        diff_source_contracts(duplicates, ())
