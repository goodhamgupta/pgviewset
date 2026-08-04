from __future__ import annotations

import time
import traceback
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from threading import Lock
from types import SimpleNamespace
from typing import Any

import pytest
import sqlalchemy as sa

import pgviewkit
import pgviewkit.feldera_backend as adapter
from pgviewkit.backend import Backend, BackendPipelineIdentity
from pgviewkit.capabilities import (
    NATIVE_POSTGRES_CDC_PROBE_SQL,
    NativePostgresCdcCapability,
    RuntimeQualificationReason,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendTimeoutError,
    BackendUnavailableError,
    CompilationError,
    InvalidPipelineStateError,
    PipelineConflictError,
    PipelineNotFoundError,
    QueryExecutionError,
    SubscriptionError,
    UnsupportedRuntimeCapabilityError,
    UnsupportedSDKVersionError,
)
from pgviewkit.models import (
    ChangeOperation,
    CompilationProfile,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    ProgramState,
    SubscriptionMessageKind,
)
from pgviewkit.schema import FelderaField, FelderaSqlType, FelderaType, OutputSchema, ViewKey
from pgviewkit.sql import ProgramSql

_TEST_BUILD_ID = "feldera-test-build"
_TEST_PLATFORM = "linux/arm64"


def _backend(*args: Any, **kwargs: Any) -> adapter.FelderaBackend:
    return adapter.FelderaBackend(
        *args,
        build_id=_TEST_BUILD_ID,
        platform=_TEST_PLATFORM,
        **kwargs,
    )


class _APIError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        error_code: str = "test_error",
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.error_code = error_code
        self.details = details


class _CommunicationError(Exception):
    pass


class _TimeoutError(Exception):
    pass


class _RequestError(Exception):
    pass


class _RequestTimeoutError(_RequestError):
    pass


class _RuntimeConfig:
    @staticmethod
    def default() -> dict[str, object]:
        return {"default": True}

    @staticmethod
    def from_dict(value: dict[str, object]) -> dict[str, object]:
        return dict(value)


class _CompilationProfile:
    SERVER_DEFAULT = "server-default"
    DEV = "dev"
    UNOPTIMIZED = "unoptimized"
    OPTIMIZED = "optimized"
    OPTIMIZED_SYMBOLS = "optimized-symbols"


@dataclass(frozen=True)
class _RetryConfig:
    max_retries: int = 3


class _Stream:
    def __init__(
        self,
        chunks: list[Any],
        *,
        iteration_error: Exception | None = None,
        close_error: Exception | None = None,
    ):
        self.chunks = chunks
        self.iteration_error = iteration_error
        self.close_error = close_error
        self.closed = False
        self._index = 0
        self._iteration_error_raised = False

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        if self._index < len(self.chunks):
            chunk = self.chunks[self._index]
            self._index += 1
            return chunk
        if self.iteration_error is not None and not self._iteration_error_raised:
            self._iteration_error_raised = True
            raise self.iteration_error
        raise StopIteration

    def close(self) -> None:
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


@dataclass
class _Pipeline:
    id: str = "11111111-1111-4111-8111-111111111111"
    version: int = 1
    program_version: int = 1
    state: str = "STOPPED"
    program_state: str = "SUCCESS"
    error_details: Any = None
    rows: list[Any] = field(default_factory=lambda: [{"id": 1}, {"name": "second"}])
    query_error: Exception | None = None
    pipeline_tags: list[str] = field(default_factory=list)
    program_code: str = ""
    udf_rust: str = ""
    udf_toml: str = ""
    program_config: dict[str, Any] = field(default_factory=dict)
    runtime_config: dict[str, Any] = field(default_factory=dict)
    program_info_data: dict[str, Any] = field(default_factory=lambda: {"schema": {"outputs": []}})
    program_info_calls: int = 0
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)

    @classmethod
    def get(cls, pipeline_name: str, client: _Client) -> _Pipeline:
        if client.get_error is not None:
            raise client.get_error
        try:
            return client.pipelines[pipeline_name]
        except KeyError:
            raise _APIError("missing", status_code=404) from None

    def status(self) -> str:
        return self.state

    def program_status(self) -> str:
        return self.program_state

    def errors(self) -> Any:
        return self.error_details

    def tags(self) -> list[str]:
        return list(self.pipeline_tags)

    def program_info(self) -> dict[str, Any]:
        self.program_info_calls += 1
        return self.program_info_data

    def start(self, *, wait: bool, timeout_s: float | None = None) -> None:
        self.calls.append(("start", {"wait": wait, "timeout_s": timeout_s}))
        self.state = "RUNNING"

    def start_paused(self, *, wait: bool, timeout_s: float | None = None) -> None:
        self.calls.append(("start_paused", {"wait": wait, "timeout_s": timeout_s}))
        self.state = "PAUSED"

    def resume(self, *, wait: bool, timeout_s: float | None = None) -> None:
        self.calls.append(("resume", {"wait": wait, "timeout_s": timeout_s}))
        self.state = "RUNNING"

    def pause(self, *, wait: bool, timeout_s: float | None = None) -> None:
        self.calls.append(("pause", {"wait": wait, "timeout_s": timeout_s}))
        self.state = "PAUSED"

    def stop(
        self,
        *,
        force: bool,
        wait: bool,
        timeout_s: float | None = None,
    ) -> None:
        self.calls.append(("stop", {"force": force, "wait": wait, "timeout_s": timeout_s}))
        self.state = "STOPPED"

    def delete(self, *, clear_storage: bool) -> None:
        self.calls.append(("delete", {"clear_storage": clear_storage}))

    def query_arrow_dicts(self, sql: str) -> Iterator[Any]:
        self.calls.append(("query", {"sql": sql}))
        if self.query_error is not None:
            raise self.query_error
        return iter(self.rows)


@dataclass
class _Client:
    pipelines: dict[str, _Pipeline] = field(default_factory=dict)
    chunks: list[Any] = field(default_factory=list)
    get_error: Exception | None = None
    listen_error: Exception | None = None
    config_response: object = field(
        default_factory=lambda: SimpleNamespace(version="0.324.0", revision="test-revision")
    )
    validation_response: object = field(default_factory=lambda: {"Success": {}})
    listener_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = field(default_factory=list)
    validation_calls: list[str] = field(default_factory=list)
    get_config_calls: int = 0
    last_stream: _Stream | None = None
    last_builder: _Builder | None = None
    put_calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    compilation_waits: list[tuple[str, int, float | None]] = field(default_factory=list)
    stream_iteration_error: Exception | None = None
    stream_close_error: Exception | None = None
    program_info_data: dict[str, Any] = field(default_factory=lambda: {"schema": {"outputs": []}})
    config: object = field(
        default_factory=lambda: SimpleNamespace(
            timeout=30.0,
            connection_timeout=10.0,
            retry_config=_RetryConfig(max_retries=0),
        )
    )

    def get_config(self) -> object:
        self.get_config_calls += 1
        if isinstance(self.config_response, Exception):
            raise self.config_response
        return self.config_response

    @property
    def http(self) -> _Client:
        return self

    def put(self, *, path: str, body: dict[str, Any]) -> dict[str, Any]:
        self.put_calls.append((path, body))
        pipeline_name = path.removeprefix("/pipelines/")
        pipeline = self.pipelines[pipeline_name]
        pipeline.program_code = body["program_code"]
        pipeline.udf_rust = body["udf_rust"]
        pipeline.udf_toml = body["udf_toml"]
        pipeline.program_config = dict(body["program_config"])
        pipeline.runtime_config = dict(body["runtime_config"])
        pipeline.pipeline_tags = list(body["tags"])
        return {
            "id": pipeline.id,
            "version": pipeline.version,
            "program_version": pipeline.program_version,
        }

    def _wait_for_compilation(
        self,
        name: str,
        *,
        expected_program_version: int,
        timeout_s: float | None = None,
    ) -> _Pipeline:
        self.compilation_waits.append((name, expected_program_version, timeout_s))
        pipeline = self.pipelines[name]
        assert pipeline.program_version == expected_program_version
        return pipeline

    def validate_program(self, sql: str) -> object:
        self.validation_calls.append(sql)
        if isinstance(self.validation_response, Exception):
            raise self.validation_response
        return self.validation_response

    def listen_to_pipeline(
        self,
        pipeline_name: str,
        relation_name: str,
        format_name: str,
        *,
        backpressure: bool,
        array: bool,
        timeout: float | None = None,
        send_snapshot: bool = False,
        case_sensitive: bool = False,
    ) -> Any:
        self.listener_calls.append(
            (
                (pipeline_name, relation_name, format_name),
                {
                    "backpressure": backpressure,
                    "array": array,
                    "timeout": timeout,
                    "send_snapshot": send_snapshot,
                    "case_sensitive": case_sensitive,
                },
            )
        )
        if self.listen_error is not None:
            raise self.listen_error
        self.last_stream = _Stream(
            self.chunks,
            iteration_error=self.stream_iteration_error,
            close_error=self.stream_close_error,
        )

        def generator_factory() -> Iterator[Any]:
            assert self.last_stream is not None
            return self.last_stream

        return generator_factory


class _Builder:
    create_error: Exception | None = None

    def __init__(
        self,
        *,
        client: _Client,
        name: str,
        sql: str,
        udf_rust: str,
        udf_toml: str,
        description: str,
        tags: list[str],
        compilation_profile: object,
        runtime_config: object,
    ) -> None:
        self.client = client
        self.name = name
        self.tags = list(tags)
        self.compilation_profile = compilation_profile
        self.runtime_config = runtime_config
        self.kwargs = {
            "sql": sql,
            "udf_rust": udf_rust,
            "udf_toml": udf_toml,
            "description": description,
            "tags": tags,
            "compilation_profile": compilation_profile,
            "runtime_config": runtime_config,
        }
        client.last_builder = self

    def _deployed_pipeline(self) -> _Pipeline:
        runtime = self.kwargs["runtime_config"]
        runtime_payload = dict(runtime) if isinstance(runtime, dict) else runtime.to_dict()
        previous = self.client.pipelines.get(self.name)
        return _Pipeline(
            id=("11111111-1111-4111-8111-111111111111" if previous is None else previous.id),
            version=1 if previous is None else previous.version + 1,
            program_version=1 if previous is None else previous.program_version + 1,
            pipeline_tags=self.tags,
            program_code=str(self.kwargs["sql"]).strip(),
            udf_rust=str(self.kwargs["udf_rust"]),
            udf_toml=str(self.kwargs["udf_toml"]),
            program_config={
                "cache": True,
                "profile": self.kwargs["compilation_profile"],
                "runtime_version": None,
                "use_platform_compiler": False,
            },
            runtime_config=runtime_payload,
            program_info_data=self.client.program_info_data,
        )

    def create_or_replace(self, *, wait: bool) -> _Pipeline:
        if self.create_error is not None:
            raise self.create_error
        self.client.pipelines[self.name] = self._deployed_pipeline()
        self.kwargs["wait"] = wait
        return self.client.pipelines[self.name]

    def create(self, *, wait: bool) -> _Pipeline:
        if self.create_error is not None:
            raise self.create_error
        if self.name in self.client.pipelines:
            raise _APIError("already exists", status_code=409)
        self.client.pipelines[self.name] = self._deployed_pipeline()
        self.kwargs["wait"] = wait
        return self.client.pipelines[self.name]


def _bindings(*, client_type: type[Any] = _Client) -> adapter._SDKBindings:
    return adapter._SDKBindings(
        client_type=client_type,
        retry_config_type=_RetryConfig,
        builder_type=_Builder,
        pipeline_type=_Pipeline,
        runtime_config_type=_RuntimeConfig,
        compilation_profile_type=_CompilationProfile,
        api_error_type=_APIError,
        communication_error_type=_CommunicationError,
        timeout_error_type=_TimeoutError,
        request_error_type=_RequestError,
        request_timeout_error_type=_RequestTimeoutError,
        version="0.324.0",
    )


@pytest.fixture(autouse=True)
def _fake_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    _Builder.create_error = None
    monkeypatch.setattr(adapter, "_load_sdk_bindings", _bindings)


def _program(
    *,
    runtime_config: dict[str, object] | None = None,
    output_contract: bool = False,
):
    schema = OutputSchema(
        columns=(
            FelderaField(
                name="total",
                data_type=FelderaType.scalar(FelderaSqlType.BIGINT, nullable=False),
            ),
        )
    )
    return compile_pipeline(
        PipelineSpec(
            name="orders",
            views=(
                MaterializedView(
                    name="totals",
                    query="SELECT CAST(1 AS BIGINT) AS total",
                    key=ViewKey(("total",)) if output_contract else None,
                    output_schema=schema if output_contract else None,
                ),
            ),
            description="order totals",
            compilation_profile=CompilationProfile.OPTIMIZED,
            runtime_config=runtime_config or {},
        )
    )


def _matching_program_info(*, nullable: bool = False) -> dict[str, Any]:
    return {
        "schema": {
            "outputs": [
                {
                    "name": "totals",
                    "case_sensitive": False,
                    "materialized": True,
                    "fields": [
                        {
                            "name": "total",
                            "case_sensitive": False,
                            "columntype": {
                                "type": "BIGINT",
                                "nullable": nullable,
                            },
                        }
                    ],
                }
            ]
        }
    }


def test_status_normalizes_pipeline_program_and_failure_diagnostics() -> None:
    pipeline = _Pipeline(
        state="CONCURRENT_BOOTSTRAPPING",
        program_state="COMPILING_RUST",
    )
    client = _Client(pipelines={"orders": pipeline})
    backend = _backend(client=client)

    status = backend.status("orders")
    assert status.state is PipelineState.CONCURRENT_BOOTSTRAPPING
    assert status.program_state is ProgramState.COMPILING_RUST
    assert status.raw_state == "CONCURRENT_BOOTSTRAPPING"

    pipeline.state = "FAILED"
    pipeline.program_state = "SQL_ERROR"
    pipeline.error_details = [{"message": "bad SQL"}]
    failed = backend.status("orders")
    assert failed.state is PipelineState.FAILED
    assert failed.program_state is ProgramState.SQL_ERROR
    assert failed.error == "backend reported pipeline errors (details redacted)"

    assert backend.status("missing").state is PipelineState.NOT_FOUND


def test_capabilities_success_is_verified_but_unqualified_and_non_mutating() -> None:
    existing = _Pipeline(state="RUNNING")
    client = _Client(
        pipelines={"existing": existing},
        config_response=SimpleNamespace(version="0.324.7", revision=20260725),
        validation_response={"Success": {"program": "accepted"}},
    )
    backend = _backend(
        client=client,
        image_digest=f"sha256:{'0' * 64}",
    )
    pipelines_before = dict(client.pipelines)

    report = backend.capabilities()

    assert report.native_postgres_cdc is NativePostgresCdcCapability.VERIFIED
    assert report.qualification_reason is RuntimeQualificationReason.UNQUALIFIED_RUNTIME
    assert report.deployment_eligible is False
    assert report.reason == (
        "Feldera validate_program generated the postgres_cdc_input endpoint; "
        "compile/start were not probed"
    )
    assert report.identity.version == "0.324.7"
    assert report.identity.revision == "20260725"
    assert report.identity.build_id == _TEST_BUILD_ID
    assert report.identity.platform == _TEST_PLATFORM
    assert report.identity.image_digest == f"sha256:{'0' * 64}"
    assert client.get_config_calls == 1
    assert client.validation_calls == [NATIVE_POSTGRES_CDC_PROBE_SQL]
    assert client.pipelines == pipelines_before
    assert client.pipelines["existing"] is existing
    assert client.last_builder is None
    assert client.listener_calls == []


def test_capabilities_exact_stock_connector_generation_error_is_unsupported() -> None:
    client = _Client(
        validation_response={
            "SqlError": {
                "info": {
                    "messages": [
                        {
                            "error_type": "ConnectorGenerationError",
                            "message": (
                                "Invalid connector transport postgres_cdc_input: "
                                "expected an input variant, but found PostgresCdcInput"
                            ),
                        }
                    ]
                }
            }
        }
    )

    report = _backend(
        client=client,
        image_digest=("sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"),
    ).capabilities()

    assert report.native_postgres_cdc is NativePostgresCdcCapability.UNSUPPORTED
    assert report.qualification_reason is RuntimeQualificationReason.KNOWN_BROKEN
    assert report.deployment_eligible is False
    assert report.reason == ("runtime cannot generate an input endpoint for postgres_cdc_input")
    assert report.identity.version == "0.324.0"
    assert report.identity.revision == "test-revision"
    assert report.identity.build_id == _TEST_BUILD_ID
    assert report.identity.platform == _TEST_PLATFORM
    assert report.identity.image_digest == (
        "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
    )
    assert client.validation_calls == [NATIVE_POSTGRES_CDC_PROBE_SQL]
    assert client.pipelines == {}
    assert client.last_builder is None


@pytest.mark.parametrize(
    "validation_response",
    [
        {
            "SqlError": {
                "info": {
                    "messages": [
                        {
                            "error_type": "ConnectorGenerationError",
                            "message": "publication name is invalid",
                        }
                    ]
                }
            }
        },
        {
            "SqlError": {
                "info": {
                    "messages": [
                        {
                            "error_type": "SqlParseError",
                            "message": "unexpected token",
                        }
                    ]
                }
            }
        },
        {"Unexpected": "response"},
    ],
)
def test_capabilities_unrelated_validation_failure_is_unknown(
    validation_response: object,
) -> None:
    client = _Client(validation_response=validation_response)

    report = _backend(client=client).capabilities()

    assert report.native_postgres_cdc is NativePostgresCdcCapability.UNKNOWN
    assert report.qualification_reason is RuntimeQualificationReason.PROBE_FAILED
    assert report.deployment_eligible is False
    assert report.reason == (
        "feldera_validate_program_postgres_cdc_endpoint_generation failed for another reason"
    )
    assert client.validation_calls == [NATIVE_POSTGRES_CDC_PROBE_SQL]
    assert client.pipelines == {}


def test_sdk_calls_are_serialized_around_shared_http_header_state() -> None:
    class _ConcurrentClient(_Client):
        def __init__(self) -> None:
            super().__init__()
            self.guard = Lock()
            self.active = 0
            self.max_active = 0

        def validate_program(self, sql: str) -> object:
            with self.guard:
                self.active += 1
                self.max_active = max(self.max_active, self.active)
            try:
                time.sleep(0.02)
                return super().validate_program(sql)
            finally:
                with self.guard:
                    self.active -= 1

    client = _ConcurrentClient()
    backend = _backend(client=client)
    with ThreadPoolExecutor(max_workers=2) as executor:
        reports = tuple(executor.map(lambda _value: backend.capabilities(), range(2)))

    assert all(
        report.native_postgres_cdc is NativePostgresCdcCapability.VERIFIED for report in reports
    )
    assert all(
        report.qualification_reason is RuntimeQualificationReason.UNKNOWN_RUNTIME
        for report in reports
    )
    assert all(report.deployment_eligible is False for report in reports)
    assert client.max_active == 1


@pytest.mark.parametrize(
    ("build_id", "digest"),
    [
        (
            "pgviewkit-test-postgres-cdc-classifier-v1",
            "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2",
        ),
        (
            "pgviewkit-test-postgres-cdc-atomic-completion-v2",
            "sha256:ab44b200f4f6075602636851a0fb2fb0925f05a8dc6a3ecd6514daa69b9a0042",
        ),
    ],
)
def test_capabilities_diagnostic_overlay_probe_success_remains_known_broken(
    build_id: str,
    digest: str,
) -> None:
    client = _Client(validation_response={"Success": {"program": "accepted"}})
    backend = adapter.FelderaBackend(
        client=client,
        build_id=build_id,
        platform=_TEST_PLATFORM,
        image_digest=digest,
    )

    report = backend.capabilities()

    assert report.native_postgres_cdc is NativePostgresCdcCapability.VERIFIED
    assert report.qualification_reason is RuntimeQualificationReason.KNOWN_BROKEN
    assert report.deployment_eligible is False
    assert report.identity.build_id == build_id
    assert report.identity.image_digest == digest
    assert client.validation_calls == [NATIVE_POSTGRES_CDC_PROBE_SQL]
    assert client.pipelines == {}


def test_deploy_passes_typed_configuration_and_reports_create_or_replace() -> None:
    client = _Client()
    backend = _backend(client=client, compilation_timeout=12.5)
    program = _program(runtime_config={"workers": 2})
    deployment_identity = "d" * 64

    created = backend.deploy(
        program,
        deployment_identity=deployment_identity,
        replace=True,
        wait=False,
    )

    assert created.replaced is False
    assert created.status.state is PipelineState.STOPPED
    assert created.deployment_identity == deployment_identity
    assert client.last_builder is not None
    assert client.last_builder.kwargs == {
        "sql": program.sql,
        "udf_rust": "",
        "udf_toml": "",
        "description": "order totals",
        "tags": [
            f"pgviewkit.di1.{deployment_identity[:32]}",
            f"pgviewkit.di2.{deployment_identity[32:]}",
        ],
        "compilation_profile": "optimized",
        "runtime_config": adapter._normalized_runtime_config_0_324({"workers": 2}),
        "wait": False,
    }

    replaced = backend.deploy(
        program,
        deployment_identity=deployment_identity,
        replace=True,
    )
    assert replaced.replaced is True
    assert client.compilation_waits == [("orders", 2, 12.5)]
    assert backend.deployed_program_identity("orders") == deployment_identity
    assert backend.deployed_program_matches("orders", program) is True

    # Tags are replayable metadata.  An out-of-band SQL patch that preserves
    # both identity tags must not pass live executable-content verification.
    client.pipelines["orders"].program_code = "CREATE MATERIALIZED VIEW totals AS SELECT 2"
    assert backend.deployed_program_identity("orders") == deployment_identity
    assert backend.deployed_program_matches("orders", program) is False


def test_deploy_verifies_declared_output_contract_against_causal_compiler_info() -> None:
    client = _Client(program_info_data=_matching_program_info())
    backend = _backend(client=client)
    program = _program(output_contract=True)

    backend.deploy(program, deployment_identity="d" * 64, wait=True)

    assert client.pipelines["orders"].program_info_calls == 1


def test_deploy_accepts_causal_rest_pipeline_program_info_attribute() -> None:
    @dataclass
    class _RestCompilationResult:
        program_info: dict[str, Any]

    class _RestWaitClient(_Client):
        def _wait_for_compilation(
            self,
            name: str,
            *,
            expected_program_version: int,
            timeout_s: float | None = None,
        ) -> object:
            pipeline = super()._wait_for_compilation(
                name,
                expected_program_version=expected_program_version,
                timeout_s=timeout_s,
            )
            return _RestCompilationResult(program_info=pipeline.program_info_data)

    client = _RestWaitClient(program_info_data=_matching_program_info())
    backend = _backend(client=client)

    result = backend.deploy(
        _program(output_contract=True),
        deployment_identity="d" * 64,
        wait=True,
    )

    assert result.status.state is PipelineState.STOPPED
    assert client.compilation_waits[0][:2] == ("orders", 1)


def test_deploy_rejects_unverified_or_mismatched_output_contract() -> None:
    client = _Client(program_info_data=_matching_program_info(nullable=True))
    backend = _backend(client=client)
    program = _program(output_contract=True)

    with pytest.raises(CompilationError, match="schema/key contract"):
        backend.deploy(program, deployment_identity="d" * 64, wait=True)

    untouched = _Client(program_info_data=_matching_program_info())
    backend = _backend(client=untouched)
    with pytest.raises(CompilationError, match=r"require deploy\(wait=True\)"):
        backend.deploy(program, deployment_identity="d" * 64, wait=False)
    assert untouched.pipelines == {}
    assert untouched.put_calls == []


def test_causal_put_retains_explicit_runtime_nulls_dropped_by_sdk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class DroppingSDKRuntimeConfig:
        def __init__(self, value: dict[str, object]) -> None:
            self.value = value

        def to_dict(self) -> dict[str, object]:
            return {key: item for key, item in self.value.items() if item is not None}

    monkeypatch.setattr(
        _RuntimeConfig,
        "from_dict",
        staticmethod(lambda value: DroppingSDKRuntimeConfig(dict(value))),
    )
    client = _Client()
    backend = _backend(client=client)
    program = _program(
        runtime_config={
            "storage": False,
            "clock_resolution_usecs": None,
        }
    )

    backend.deploy(
        program,
        deployment_identity="d" * 64,
        wait=False,
    )

    causal_runtime = client.put_calls[-1][1]["runtime_config"]
    assert "storage" in causal_runtime
    assert causal_runtime["storage"] is None
    assert "clock_resolution_usecs" in causal_runtime
    assert causal_runtime["clock_resolution_usecs"] is None
    assert backend.deployed_program_matches(program.name, program) is True


def test_deployed_program_identity_requires_one_exact_valid_tag() -> None:
    digest = "a" * 64
    pipeline = _Pipeline(
        pipeline_tags=[
            "unrelated",
            f"pgviewkit.di1.{digest[:32]}|00ff00",
            f"pgviewkit.di2.{digest[32:]}|0000ff",
        ]
    )
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    assert backend.deployed_program_identity("orders") == digest
    pipeline.pipeline_tags = []
    assert backend.deployed_program_identity("orders") is None
    pipeline.pipeline_tags = [
        f"pgviewkit.di1.{digest[:32]}",
        f"pgviewkit.di1.{'b' * 32}",
        f"pgviewkit.di2.{digest[32:]}",
    ]
    assert backend.deployed_program_identity("orders") is None
    pipeline.pipeline_tags = [
        f"pgviewkit.di1.{digest[:32]}",
        "pgviewkit.di2.not-a-digest",
    ]
    assert backend.deployed_program_identity("orders") is None
    pipeline.pipeline_tags = [
        f"pgviewkit.ph1.{digest[:32]}",
        f"pgviewkit.ph2.{digest[32:]}",
    ]
    assert backend.deployed_program_identity("orders") is None
    assert backend.deployed_program_identity("missing") is None


def test_deployed_pipeline_identity_is_one_raw_physical_version_read() -> None:
    pipeline = _Pipeline(
        id="01983f1e-7b2a-7c4d-8e9f-0123456789ab",
        version=17,
    )
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    assert backend.deployed_pipeline_identity("orders") == BackendPipelineIdentity(
        "01983f1e-7b2a-7c4d-8e9f-0123456789ab",
        17,
    )
    assert backend.deployed_pipeline_identity("missing") is None


def test_deployed_program_content_verification_covers_every_executable_input() -> None:
    client = _Client()
    backend = _backend(client=client)
    program = _program(runtime_config={"workers": 2})
    backend.deploy(program, deployment_identity="a" * 64)
    pipeline = client.pipelines["orders"]

    mutations = (
        ("program_code", "SELECT 2"),
        ("udf_rust", "fn changed() {}"),
        ("udf_toml", "[dependencies]\nchanged = '1'"),
        ("program_config", {"profile": "dev"}),
        ("runtime_config", {"workers": 3}),
    )
    for attribute, value in mutations:
        original = getattr(pipeline, attribute)
        setattr(pipeline, attribute, value)
        assert backend.deployed_program_matches("orders", program) is False
        setattr(pipeline, attribute, original)

    pipeline.runtime_config = {
        **pipeline.runtime_config,
        "server_expanded_default": True,
    }
    assert backend.deployed_program_matches("orders", program) is False
    pipeline.runtime_config = adapter._normalized_runtime_config_0_324({"workers": 2})
    pipeline.runtime_config["dev_tweaks"] = {"now_http_driven": True}
    assert backend.deployed_program_matches("orders", program) is False
    pipeline.runtime_config["dev_tweaks"] = {}
    pipeline.program_config["cache"] = False
    assert backend.deployed_program_matches("orders", program) is False
    pipeline.program_config["cache"] = True
    assert backend.deployed_program_matches("different", program) is False


@pytest.mark.parametrize(
    ("authored", "expected"),
    [
        (
            {"fault_tolerance": None},
            {"model": "none", "checkpoint_interval_secs": 60},
        ),
        (
            {"fault_tolerance": "initial_state"},
            {"model": "exactly_once", "checkpoint_interval_secs": 60},
        ),
        (
            {"fault_tolerance": "latest_checkpoint"},
            {"model": "exactly_once", "checkpoint_interval_secs": 60},
        ),
        (
            {"fault_tolerance": {"model": None}},
            {"model": "none", "checkpoint_interval_secs": 60},
        ),
        (
            {"fault_tolerance": {"model": "NoNe"}},
            {"model": "none", "checkpoint_interval_secs": 60},
        ),
    ],
)
def test_pinned_runtime_normalization_matches_fault_tolerance_serde(
    authored: dict[str, object],
    expected: dict[str, object],
) -> None:
    normalized = adapter._normalized_runtime_config_0_324(authored)

    assert normalized["fault_tolerance"] == expected


def test_pinned_runtime_normalization_matches_dev_tweak_option_serde() -> None:
    normalized = adapter._normalized_runtime_config_0_324(
        {
            "dev_tweaks": {
                "fetch_join": None,
                "now_http_driven": True,
                "now_offset": "2026-07-25T23:30:00.123456789+08:00",
                "future_custom_tweak": None,
            }
        }
    )

    assert normalized["dev_tweaks"] == {
        "now_http_driven": True,
        "now_offset": "2026-07-25T15:30:00.123456789Z",
        "future_custom_tweak": None,
    }


def test_pinned_runtime_normalization_canonicalizes_checkpoint_uuid() -> None:
    normalized = adapter._normalized_runtime_config_0_324(
        {
            "storage": {
                "backend": {
                    "name": "file",
                    "config": {
                        "sync": {
                            "bucket": "checkpoints",
                            "start_from_checkpoint": ("01983F1E-7B2A-7C4D-8E9F-0123456789AB"),
                        }
                    },
                }
            }
        }
    )

    assert (
        normalized["storage"]["backend"]["config"]["sync"]["start_from_checkpoint"]
        == "01983f1e-7b2a-7c4d-8e9f-0123456789ab"
    )


@pytest.mark.parametrize(
    "deployment_identity",
    ["", "A" * 64, "a" * 63, "g" * 64],
)
def test_deploy_rejects_noncanonical_deployment_identity(
    deployment_identity: str,
) -> None:
    client = _Client()
    backend = _backend(client=client)

    with pytest.raises(ValueError, match="lowercase 64-hex"):
        backend.deploy(
            _program(),
            deployment_identity=deployment_identity,
        )

    assert client.last_builder is None


def test_deploy_translates_compiler_diagnostics_and_conflicts() -> None:
    client = _Client()
    backend = _backend(client=client)
    _Builder.create_error = _APIError(
        "SQL rejected",
        status_code=400,
        details=[{"line": 1, "message": "syntax"}],
    )

    with pytest.raises(CompilationError) as raised:
        backend.deploy(_program(), deployment_identity="d" * 64)
    assert raised.value.pipeline_name == "orders"
    assert raised.value.diagnostics == ({"line": 1, "message": "syntax"},)

    _Builder.create_error = None
    client.pipelines["orders"] = _Pipeline()
    with pytest.raises(PipelineConflictError) as conflict:
        backend.deploy(
            _program(),
            deployment_identity="d" * 64,
            replace=False,
        )
    assert conflict.value.status_code == 409


def test_lifecycle_delete_and_missing_pipeline_contract() -> None:
    pipeline = _Pipeline(state="STOPPED")
    client = _Client(pipelines={"orders": pipeline})
    backend = _backend(client=client)

    started = backend.start("orders", paused=True, wait=False, timeout_s=2)
    assert started.previous_state is PipelineState.STOPPED
    assert started.state is PipelineState.PAUSED
    assert started.changed is True
    backend.resume("orders", timeout_s=3)
    backend.pause("orders")
    stopped = backend.shutdown("orders", force=True, timeout_s=4)
    assert stopped.state is PipelineState.STOPPED
    assert pipeline.calls[:4] == [
        ("start_paused", {"wait": False, "timeout_s": 2}),
        ("resume", {"wait": True, "timeout_s": 3}),
        ("pause", {"wait": True, "timeout_s": None}),
        ("stop", {"force": True, "wait": True, "timeout_s": 4}),
    ]

    deleted = backend.delete("orders", clear_storage=False)
    assert deleted.existed is True
    assert deleted.storage_cleared is False
    assert pipeline.calls[-1] == ("delete", {"clear_storage": False})
    assert backend.delete("missing", missing_ok=True).existed is False
    with pytest.raises(PipelineNotFoundError):
        backend.start("missing")


def test_exact_delete_fences_physical_identity_and_stopped_state() -> None:
    pipeline = _Pipeline(state="STOPPED")
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))
    exact = BackendPipelineIdentity(
        pipeline_id=pipeline.id,
        pipeline_version=pipeline.version,
    )

    deleted = backend.delete_exact(
        "orders",
        expected_backend_identity=exact,
        clear_storage=False,
    )

    assert deleted.existed is True
    assert deleted.storage_cleared is False
    assert pipeline.calls == [("delete", {"clear_storage": False})]

    pipeline.calls.clear()
    with pytest.raises(BackendAuthenticationError, match="physical identity changed"):
        backend.delete_exact(
            "orders",
            expected_backend_identity=BackendPipelineIdentity(
                pipeline_id="22222222-2222-4222-8222-222222222222",
                pipeline_version=1,
            ),
        )
    assert pipeline.calls == []

    pipeline.state = "RUNNING"
    with pytest.raises(InvalidPipelineStateError, match="requires a stopped pipeline"):
        backend.delete_exact("orders", expected_backend_identity=exact)
    assert pipeline.calls == []


@pytest.mark.parametrize(
    ("operation", "initial_state", "target_state", "method_name"),
    [
        ("start", "STOPPED", "RUNNING", "start"),
        ("start_paused", "STOPPED", "PAUSED", "start_paused"),
        ("resume", "PAUSED", "RUNNING", "resume"),
        ("pause", "RUNNING", "PAUSED", "pause"),
        ("shutdown", "RUNNING", "STOPPED", "stop"),
    ],
)
def test_lifecycle_retry_reconciles_server_success_after_client_failure(
    operation: str,
    initial_state: str,
    target_state: str,
    method_name: str,
) -> None:
    pipeline = _Pipeline(state=initial_state)
    client = _Client(pipelines={"orders": pipeline})
    backend = _backend(client=client)
    method_calls = 0

    def uncertain_method(**kwargs: Any) -> None:
        nonlocal method_calls
        method_calls += 1
        pipeline.calls.append((method_name, kwargs))
        pipeline.state = target_state
        raise _CommunicationError("response lost after server mutation")

    setattr(pipeline, method_name, uncertain_method)

    def invoke() -> Any:
        if operation == "start":
            return backend.start("orders")
        if operation == "start_paused":
            return backend.start("orders", paused=True)
        if operation == "resume":
            return backend.resume("orders")
        if operation == "pause":
            return backend.pause("orders")
        return backend.shutdown("orders", force=True)

    with pytest.raises(BackendUnavailableError):
        invoke()

    retried = invoke()
    assert retried.previous_state is PipelineState(target_state.casefold())
    assert retried.state is PipelineState(target_state.casefold())
    assert retried.changed is False
    assert method_calls == 1


def test_lifecycle_translates_enterprise_only_operation_as_unsupported_capability() -> None:
    pipeline = _Pipeline(state="RUNNING")

    def enterprise_only_stop(
        *,
        force: bool,
        wait: bool,
        timeout_s: float | None = None,
    ) -> None:
        del force, wait, timeout_s
        raise _APIError(
            "Cannot use enterprise-only feature with postgresql://user:secret@db/app",
            status_code=501,
            error_code="EnterpriseFeature",
        )

    pipeline.stop = enterprise_only_stop  # type: ignore[method-assign]
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        backend.shutdown("orders", force=False)

    assert raised.value.operation == "stop"
    assert raised.value.pipeline_name == "orders"
    assert raised.value.status_code == 501
    assert raised.value.error_code == "EnterpriseFeature"
    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_query_preserves_mapping_types_and_column_discovery_order() -> None:
    pipeline = _Pipeline(state="RUNNING", rows=[{"id": 1}, {"name": "second", "id": 2}])
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    result = backend.query("orders", "  SELECT * FROM totals ORDER BY id ASC LIMIT 100  ")

    assert result.sql == "SELECT * FROM totals ORDER BY id ASC LIMIT 100"
    assert result.columns == ("id", "name")
    assert result.rows == ({"id": 1}, {"name": "second", "id": 2})
    assert result.row_count == 2
    assert result.observed_state is PipelineState.RUNNING
    assert result.elapsed_ms is not None
    with pytest.raises(QueryExecutionError, match="must not be empty"):
        backend.query("orders", " ")

    pipeline.rows = [1]
    with pytest.raises(UnsupportedSDKVersionError, match="not mappings"):
        backend.query("orders", "SELECT * FROM totals ORDER BY id ASC LIMIT 100")


@pytest.mark.parametrize(
    "sql",
    [
        ProgramSql("SELECT * FROM totals ORDER BY id LIMIT 1"),
        sa.select(sa.literal(1)),
    ],
)
def test_query_rejects_program_sql_and_sqlalchemy_expression_trees(sql: object) -> None:
    pipeline = _Pipeline(state="RUNNING")
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    with pytest.raises(QueryExecutionError):
        backend.query("orders", sql)  # type: ignore[arg-type]
    assert not any(call[0] == "query" for call in pipeline.calls)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("SELECT * FROM totals", "ORDER BY"),
        ("SELECT * FROM totals ORDER BY id LIMIT 10002", "between 1 and 10001"),
        ("SELECT * FROM totals ORDER BY id LIMIT 1 OFFSET 1", "OFFSET"),
        ("SELECT * FROM totals; DELETE FROM totals", "comments and statement separators"),
        ("SELECT * FROM totals -- hidden mutation\nORDER BY id LIMIT 1", "comments"),
        ("INSERT INTO totals VALUES (1)", "SELECT"),
        ("SELECT * FROM totals JOIN other ON TRUE ORDER BY id LIMIT 1", "JOIN"),
        ("SELECT * FROM external_table() ORDER BY id LIMIT 1", "alias or combine"),
        ("SELECT id FROM totals ORDER BY id LIMIT 1", "SELECT \\*"),
        ("SELECT * FROM totals t ORDER BY id LIMIT 1", "alias or combine"),
        (
            "SELECT * FROM totals WHERE id IN (SELECT id FROM other) ORDER BY id LIMIT 1",
            "nested or multiple SELECT",
        ),
    ],
)
def test_query_rejects_unsafe_or_unbounded_sql(sql: str, message: str) -> None:
    pipeline = _Pipeline(state="RUNNING")
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    with pytest.raises(QueryExecutionError, match=message):
        backend.query("orders", sql)
    assert not any(call[0] == "query" for call in pipeline.calls)


def test_query_requires_a_serving_pipeline_state() -> None:
    pipeline = _Pipeline(state="STOPPED")
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))

    with pytest.raises(InvalidPipelineStateError, match="running or paused"):
        backend.query("orders", "SELECT * FROM totals ORDER BY id LIMIT 1")
    assert not any(call[0] == "query" for call in pipeline.calls)


def test_query_and_transport_errors_are_translated_without_losing_retryability() -> None:
    pipeline = _Pipeline(
        query_error=_APIError(
            "denied with postgresql://reader:secret@db/chinook",
            status_code=401,
            error_code="Bearer error-code-secret",
            details={
                "dsn": "postgresql://reader:secret@db/chinook",
                "authorization": "Bearer secret",
                "ordinary": ("host=db user=reader password='detail secret' dbname=chinook"),
            },
        ),
    )
    backend = _backend(client=_Client(pipelines={"orders": pipeline}))
    with pytest.raises(BackendAuthenticationError) as denied:
        assert pipeline.query_error is not None
        backend._raise_translated(
            pipeline.query_error,
            operation="query",
            pipeline_name="orders",
        )
    assert denied.value.status_code == 401
    assert denied.value.retryable is False
    assert "secret" not in str(denied.value)
    assert denied.value.error_code == "Bearer <redacted>"
    assert denied.value.details == {
        "dsn": "<redacted>",
        "authorization": "<redacted>",
        "ordinary": "host=db user=reader password=<redacted> dbname=chinook",
    }
    assert denied.value.__cause__ is None
    assert denied.value.__context__ is None
    assert "secret" not in "".join(traceback.format_exception(denied.value))

    backend._client.get_error = _CommunicationError("offline Bearer transport-secret")
    with pytest.raises(BackendUnavailableError) as unavailable:
        backend.status("orders")
    assert unavailable.value.retryable is True
    assert unavailable.value.__cause__ is None
    assert unavailable.value.__context__ is None

    with pytest.raises(BackendTimeoutError) as timeout:
        backend._raise_translated(
            _TimeoutError("slow password=timeout-secret"),
            operation="status",
            pipeline_name="orders",
        )
    assert timeout.value.retryable is True
    assert timeout.value.__cause__ is None
    assert timeout.value.__context__ is None


def test_v1_backend_surface_does_not_expose_direct_ingress() -> None:
    assert "ingest" not in Backend.__dict__
    assert not hasattr(adapter.FelderaBackend, "ingest")
    assert not hasattr(pgviewkit, "IngestResult")


def test_subscription_forwards_backpressure_and_marks_unknown_snapshot_boundary() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            [],
            [{"insert": {"id": 1}}, {"delete": {"id": 2}}],
            {"update": {"id": 3}},
        ],
    )
    backend = _backend(client=client)

    batches = list(
        backend.subscribe(
            "orders",
            "totals",
            include_snapshot=True,
            backpressure=False,
            timeout_s=5,
            max_batches=1,
        )
    )

    assert len(batches) == 2
    assert batches[0].sequence == 0
    assert batches[0].kind is SubscriptionMessageKind.RESYNC_REQUIRED
    assert batches[0].events == ()
    assert batches[0].snapshot is False
    assert batches[0].lossless is False
    assert batches[1].sequence == 1
    assert batches[1].snapshot is None
    assert batches[1].lossless is False
    assert [event.operation for event in batches[1].events] == [
        ChangeOperation.INSERT,
        ChangeOperation.DELETE,
    ]
    assert client.listener_calls == [
        (
            ("orders", "totals", "json"),
            {
                "backpressure": False,
                "array": True,
                "timeout": 5,
                "send_snapshot": True,
                "case_sensitive": True,
            },
        )
    ]
    assert client.last_stream is not None
    assert client.last_stream.closed is True


def test_subscription_consumes_the_pinned_sdk_generator_factory_contract() -> None:
    feldera = pytest.importorskip("feldera")
    assert feldera.__version__ == "0.324.0"

    class _PinnedResponse:
        def __init__(self) -> None:
            self.iter_lines_calls: list[int] = []

        def iter_lines(self, *, chunk_size: int) -> Iterator[bytes]:
            self.iter_lines_calls.append(chunk_size)
            yield b'[{"insert":{"id":1}}]'

    class _PinnedContractClient(_Client):
        def __init__(self) -> None:
            super().__init__(pipelines={"orders": _Pipeline(state="RUNNING")})
            self.response = _PinnedResponse()
            self.post_calls: list[tuple[str, dict[str, str], bool]] = []

        def post(
            self,
            *,
            path: str,
            params: dict[str, str],
            stream: bool,
        ) -> _PinnedResponse:
            self.post_calls.append((path, dict(params), stream))
            return self.response

        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Any:
            pinned_listener = feldera.FelderaClient.listen_to_pipeline
            return pinned_listener(self, *args, **kwargs)

    client = _PinnedContractClient()
    batches = list(
        _backend(client=client).subscribe(
            "orders",
            "totals",
            backpressure=False,
        )
    )

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.RESYNC_REQUIRED,
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert batches[1].events[0].row == {"id": 1}
    assert client.response.iter_lines_calls == [50_000_000]
    assert client.post_calls == [
        (
            "/pipelines/orders/egress/%22totals%22",
            {
                "format": "json",
                "backpressure": "false",
                "array": "true",
            },
            True,
        )
    ]


def test_subscription_parses_feldera_chunk_frames_and_propagates_snapshot() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            {
                "sequence_number": 0,
                "snapshot": True,
                "json_data": [
                    {"insert": {"id": 1}},
                    {"delete": {"id": 2}},
                ],
            }
        ],
    )

    batches = list(
        _backend(client=client).subscribe(
            "orders",
            "totals",
            include_snapshot=True,
            max_batches=1,
        )
    )

    assert len(batches) == 1
    assert batches[0].kind is SubscriptionMessageKind.DATA
    assert batches[0].snapshot is True
    assert [event.operation for event in batches[0].events] == [
        ChangeOperation.INSERT,
        ChangeOperation.DELETE,
    ]
    assert [event.row for event in batches[0].events] == [{"id": 1}, {"id": 2}]


def test_subscription_emits_framed_heartbeats_without_counting_them_as_data() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            {"sequence_number": 10},
            {
                "sequence_number": 11,
                "snapshot": False,
                "json_data": [{"insert": {"id": 1}}],
            },
        ],
    )

    batches = list(
        _backend(client=client).subscribe(
            "orders",
            "totals",
            max_batches=1,
        )
    )

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.HEARTBEAT,
        SubscriptionMessageKind.DATA,
    ]
    assert [batch.sequence for batch in batches] == [0, 1]
    assert batches[0].events == ()
    assert batches[0].snapshot is False
    assert batches[1].events[0].row == {"id": 1}


def test_subscription_accepts_maximum_u64_upstream_sequence() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[{"sequence_number": (1 << 64) - 1}],
    )

    batches = list(_backend(client=client).subscribe("orders", "totals"))

    assert batches[0].kind is SubscriptionMessageKind.HEARTBEAT
    assert batches[1].kind is SubscriptionMessageKind.RESYNC_REQUIRED


def test_subscription_sequence_gap_with_backpressure_requires_resynchronization() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            {
                "sequence_number": 3,
                "json_data": [{"insert": {"id": 1}}],
            },
            {
                "sequence_number": 5,
                "json_data": [{"insert": {"id": 2}}],
            },
        ],
    )

    batches = list(_backend(client=client).subscribe("orders", "totals"))

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert batches[0].events[0].row == {"id": 1}
    assert batches[1].lossless is False


def test_best_effort_subscription_accepts_forward_sequence_gaps() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            {
                "sequence_number": 0,
                "json_data": [{"insert": {"id": 1}}],
            },
            {
                "sequence_number": 2,
                "json_data": [{"insert": {"id": 2}}],
            },
        ],
    )

    batches = list(
        _backend(client=client).subscribe(
            "orders",
            "totals",
            backpressure=False,
            max_batches=2,
        )
    )

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.RESYNC_REQUIRED,
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.DATA,
    ]
    assert [batch.lossless for batch in batches] == [False, False, False]
    assert [batch.events[0].row for batch in batches[1:]] == [{"id": 1}, {"id": 2}]


def test_best_effort_subscription_rejects_replayed_upstream_sequence() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[
            {"sequence_number": 5},
            {
                "sequence_number": 5,
                "json_data": [{"insert": {"id": 1}}],
            },
        ],
    )

    with pytest.raises(SubscriptionError) as raised:
        list(
            _backend(client=client).subscribe(
                "orders",
                "totals",
                backpressure=False,
            )
        )

    assert raised.value.details == {
        "previous_sequence": 5,
        "observed_sequence": 5,
    }


def test_subscription_deliberately_accepts_a_direct_iterator() -> None:
    class _DirectIteratorClient(_Client):
        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Iterator[Any]:
            factory = super().listen_to_pipeline(*args, **kwargs)
            return factory()

    client = _DirectIteratorClient(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[{"insert": {"id": 1}}],
    )

    batches = list(_backend(client=client).subscribe("orders", "totals"))

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert client.last_stream is not None
    assert client.last_stream.closed is True


def test_subscription_rejects_bad_listener_results_without_leaking_details() -> None:
    secret = "postgresql://reader:top-secret@db.internal/app"

    class _InvalidResult:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True
            raise _CommunicationError(secret)

    invalid_result = _InvalidResult()

    class _InvalidResultClient(_Client):
        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return lambda: invalid_result

    backend = _backend(
        client=_InvalidResultClient(
            pipelines={"orders": _Pipeline(state="RUNNING")},
        )
    )

    with pytest.raises(UnsupportedSDKVersionError) as raised:
        backend.subscribe("orders", "totals")

    assert invalid_result.closed is True
    assert "top-secret" not in str(raised.value)
    assert "reader" not in str(raised.value)
    assert "db.internal" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_subscription_rejects_a_factory_that_requires_arguments_without_calling_it() -> None:
    called = False

    def invalid_factory(required: object) -> Iterator[Any]:
        nonlocal called
        del required
        called = True
        return iter(())

    class _RequiredArgumentFactoryClient(_Client):
        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return invalid_factory

    backend = _backend(
        client=_RequiredArgumentFactoryClient(
            pipelines={"orders": _Pipeline(state="RUNNING")},
        )
    )

    with pytest.raises(UnsupportedSDKVersionError, match="zero-argument"):
        backend.subscribe("orders", "totals")

    assert called is False


def test_subscription_factory_open_failure_is_translated_and_redacted() -> None:
    secret = "Bearer factory-secret"

    def failing_factory() -> Iterator[Any]:
        raise _CommunicationError(secret)

    class _FailingFactoryClient(_Client):
        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return failing_factory

    backend = _backend(
        client=_FailingFactoryClient(
            pipelines={"orders": _Pipeline(state="RUNNING")},
        )
    )

    with pytest.raises(BackendUnavailableError) as raised:
        backend.subscribe("orders", "totals")

    assert "factory-secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_subscription_closes_factory_owner_after_iterator_close_failure() -> None:
    stream = _Stream(
        [{"insert": {"id": 1}}],
        close_error=_CommunicationError("password=stream-secret"),
    )

    class _ClosableFactory:
        def __init__(self) -> None:
            self.closed = False

        def __call__(self) -> Iterator[Any]:
            return stream

        def close(self) -> None:
            self.closed = True
            raise _APIError("password=factory-secret", status_code=422)

    factory = _ClosableFactory()

    class _ClosableFactoryClient(_Client):
        def listen_to_pipeline(self, *args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return factory

    backend = _backend(
        client=_ClosableFactoryClient(
            pipelines={"orders": _Pipeline(state="RUNNING")},
        )
    )

    with pytest.raises(BackendUnavailableError) as raised:
        list(backend.subscribe("orders", "totals"))

    assert stream.closed is True
    assert factory.closed is True
    assert "stream-secret" not in str(raised.value)
    assert "factory-secret" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize(
    "chunk",
    [
        "not an object",
        {"insert": {"id": 1}, "delete": {"id": 1}},
        {"insert": 1},
        {"unknown": {"id": 1}},
    ],
)
def test_subscription_rejects_malformed_change_envelopes(chunk: Any) -> None:
    backend = _backend(
        client=_Client(
            pipelines={"orders": _Pipeline(state="RUNNING")},
            chunks=[chunk],
        )
    )
    with pytest.raises(SubscriptionError) as raised:
        list(backend.subscribe("orders", "totals"))
    assert "'id'" not in repr(raised.value.details)


def test_malformed_subscription_errors_only_contain_structural_summaries() -> None:
    secret_dsn = "postgresql://reader:top-secret@db.internal/app"
    malformed_chunks = (
        (
            {
                "insert": {"id": 1, "dsn": secret_dsn},
                "delete": {"id": 1, "password": "top-secret"},
            },
            {
                "value_type": "dict",
                "key_count": 2,
                "recognized_envelopes": ("insert", "delete"),
            },
        ),
        (
            {"insert": secret_dsn},
            {
                "value_type": "dict",
                "key_count": 1,
                "envelope": "insert",
                "payload_type": "str",
            },
        ),
    )

    for chunk, expected_details in malformed_chunks:
        backend = _backend(
            client=_Client(
                pipelines={"orders": _Pipeline(state="RUNNING")},
                chunks=[chunk],
            )
        )
        with pytest.raises(SubscriptionError) as raised:
            list(backend.subscribe("orders", "totals"))
        assert raised.value.details == expected_details
        rendered = repr(raised.value.details)
        assert "top-secret" not in rendered
        assert "reader" not in rendered
        assert "db.internal" not in rendered
        assert "'id'" not in rendered

    first_chunk = malformed_chunks[0][0]
    assert isinstance(first_chunk["insert"], dict)
    assert first_chunk["insert"]["id"] == 1


@pytest.mark.parametrize(
    ("chunk", "expected_details"),
    [
        (
            {"json_data": []},
            {
                "key_count": 1,
                "sequence_number_present": False,
                "sequence_number_type": "NoneType",
            },
        ),
        (
            {"sequence_number": True},
            {
                "key_count": 1,
                "sequence_number_present": True,
                "sequence_number_type": "bool",
            },
        ),
        (
            {"sequence_number": -1},
            {
                "key_count": 1,
                "sequence_number_present": True,
                "sequence_number_type": "int",
            },
        ),
        (
            {"sequence_number": 1 << 64},
            {
                "key_count": 1,
                "sequence_number_present": True,
                "sequence_number_type": "int",
            },
        ),
        (
            {"sequence_number": 0, "snapshot": "top-secret"},
            {
                "key_count": 2,
                "snapshot_type": "str",
            },
        ),
        (
            {
                "sequence_number": 0,
                "json_data": {"password": "top-secret"},
            },
            {
                "key_count": 2,
                "json_data_type": "dict",
            },
        ),
        (
            {
                "sequence_number": 0,
                "json_data": [],
                "top-secret-field": "top-secret",
            },
            {
                "value_type": "dict",
                "key_count": 3,
                "unexpected_key_count": 1,
            },
        ),
    ],
)
def test_subscription_rejects_malformed_frames_with_structural_details(
    chunk: Any,
    expected_details: dict[str, Any],
) -> None:
    backend = _backend(
        client=_Client(
            pipelines={"orders": _Pipeline(state="RUNNING")},
            chunks=[chunk],
        )
    )

    with pytest.raises(SubscriptionError) as raised:
        list(backend.subscribe("orders", "totals"))

    assert raised.value.details == expected_details
    rendered = repr(raised.value.details)
    assert "top-secret" not in rendered
    assert "password" not in rendered


def test_subscription_close_failure_never_masks_an_earlier_stream_error() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        stream_iteration_error=_APIError("stream failed", status_code=422),
        stream_close_error=_CommunicationError("close also failed"),
    )
    backend = _backend(client=client)

    with pytest.raises(SubscriptionError) as raised:
        list(backend.subscribe("orders", "totals"))
    assert raised.value.status_code == 422
    assert client.last_stream is not None
    assert client.last_stream.closed is True


def test_unexpected_subscription_eof_requires_resynchronization() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[{"insert": {"id": 1}}],
    )
    backend = _backend(client=client)

    batches = list(backend.subscribe("orders", "totals", backpressure=True))

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert batches[-1].sequence == 1
    assert batches[-1].lossless is False


@pytest.mark.parametrize(
    "transport_error",
    [
        _CommunicationError("connection reset"),
        _TimeoutError("read timeout"),
        _RequestError("chunked response truncated"),
        _RequestTimeoutError("socket read timeout"),
    ],
)
def test_subscription_transport_failure_requires_resynchronization(
    transport_error: Exception,
) -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        chunks=[{"insert": {"id": 1}}],
        stream_iteration_error=transport_error,
    )
    backend = _backend(client=client)

    batches = list(backend.subscribe("orders", "totals", backpressure=True))

    assert [batch.kind for batch in batches] == [
        SubscriptionMessageKind.DATA,
        SubscriptionMessageKind.RESYNC_REQUIRED,
    ]
    assert batches[-1].sequence == 1
    assert batches[-1].lossless is False
    assert client.last_stream is not None
    assert client.last_stream.closed is True


def test_subscription_validates_bounds_and_sdk_capabilities() -> None:
    backend = _backend(client=_Client())
    with pytest.raises(ValueError, match="max_batches"):
        backend.subscribe("orders", "totals", max_batches=0)
    with pytest.raises(ValueError, match="timeout_s"):
        backend.subscribe("orders", "totals", timeout_s=0)

    class _LimitedClient:
        config = SimpleNamespace(
            timeout=30.0,
            connection_timeout=10.0,
            retry_config=_RetryConfig(max_retries=0),
        )

        def listen_to_pipeline(
            self,
            pipeline_name: str,
            relation_name: str,
            format_name: str,
            *,
            backpressure: bool,
            array: bool,
            case_sensitive: bool,
        ) -> _Stream:
            return _Stream([])

    limited = _backend(client=_LimitedClient())
    with pytest.raises(UnsupportedSDKVersionError, match="timeouts"):
        limited.subscribe("orders", "totals", timeout_s=1)
    with pytest.raises(UnsupportedSDKVersionError, match="snapshot"):
        limited.subscribe("orders", "totals", include_snapshot=True)


def test_listener_failures_become_subscription_errors() -> None:
    client = _Client(
        pipelines={"orders": _Pipeline(state="RUNNING")},
        listen_error=_APIError("bad relation", status_code=422),
    )
    backend = _backend(client=client)
    with pytest.raises(SubscriptionError) as raised:
        backend.subscribe("orders", "missing")
    assert raised.value.operation == "subscribe"


@pytest.mark.parametrize("state", ["STOPPED", "PAUSED", "INITIALIZING"])
def test_subscription_requires_running_pipeline_before_opening_listener(state: str) -> None:
    client = _Client(pipelines={"orders": _Pipeline(state=state)})
    backend = _backend(client=client)

    with pytest.raises(InvalidPipelineStateError, match="must be running") as raised:
        backend.subscribe("orders", "totals")

    assert raised.value.details == {"state": state.casefold()}
    assert client.listener_calls == []


def test_client_constructor_uses_tested_0324_requests_verify_spelling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ConstructedClient(_Client):
        last_kwargs: dict[str, Any] | None = None

        def __init__(
            self,
            *,
            url: str,
            api_key: str | None = None,
            timeout: float | None = None,
            connection_timeout: float | None = None,
            requests_verify: bool | str | None = None,
            retry_config: _RetryConfig | None = None,
        ) -> None:
            super().__init__()
            type(self).last_kwargs = {
                "url": url,
                "api_key": api_key,
                "timeout": timeout,
                "connection_timeout": connection_timeout,
                "requests_verify": requests_verify,
                "retry_config": retry_config,
            }

    monkeypatch.setattr(
        adapter,
        "_load_sdk_bindings",
        lambda: _bindings(client_type=_ConstructedClient),
    )

    backend = _backend(
        "https://feldera.example",
        api_key="token",
        timeout=10,
        connection_timeout=2,
        http_max_retries=2,
        verify="/certs/ca.pem",
    )

    assert backend.sdk_version == "0.324.0"
    assert _ConstructedClient.last_kwargs == {
        "url": "https://feldera.example",
        "api_key": "token",
        "timeout": 10,
        "connection_timeout": 2,
        "requests_verify": "/certs/ca.pem",
        "retry_config": _RetryConfig(max_retries=2),
    }


@pytest.mark.parametrize(
    ("keyword", "value"),
    [
        ("timeout", None),
        ("timeout", 0),
        ("timeout", float("inf")),
        ("connection_timeout", None),
        ("connection_timeout", -1),
        ("connection_timeout", float("nan")),
    ],
)
def test_client_constructor_rejects_unbounded_network_timeouts(
    keyword: str,
    value: Any,
) -> None:
    with pytest.raises(ValueError, match="positive finite"):
        _backend(**{keyword: value})


def test_client_constructor_has_finite_network_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ConstructedClient(_Client):
        last_kwargs: dict[str, Any] | None = None

        def __init__(
            self,
            *,
            url: str,
            api_key: str | None = None,
            timeout: float | None = None,
            connection_timeout: float | None = None,
            retry_config: _RetryConfig | None = None,
        ) -> None:
            super().__init__()
            type(self).last_kwargs = {
                "url": url,
                "api_key": api_key,
                "timeout": timeout,
                "connection_timeout": connection_timeout,
                "retry_config": retry_config,
            }

    monkeypatch.setattr(
        adapter,
        "_load_sdk_bindings",
        lambda: _bindings(client_type=_ConstructedClient),
    )

    _backend("https://feldera.example")

    assert _ConstructedClient.last_kwargs == {
        "url": "https://feldera.example",
        "api_key": None,
        "timeout": 30.0,
        "connection_timeout": 10.0,
        "retry_config": _RetryConfig(max_retries=0),
    }


@pytest.mark.parametrize("value", [-1, 4])
def test_client_constructor_rejects_out_of_range_http_retries(value: int) -> None:
    with pytest.raises(ValueError, match="between 0 and 3"):
        _backend(http_max_retries=value)


@pytest.mark.parametrize("value", [True, 1.0, "1", None])
def test_client_constructor_rejects_non_integer_http_retries(value: object) -> None:
    with pytest.raises(TypeError, match="must be an integer"):
        _backend(http_max_retries=value)  # type: ignore[arg-type]


def test_client_constructor_rejects_sdk_without_retry_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _NoRetryClient(_Client):
        def __init__(
            self,
            *,
            url: str,
            api_key: str | None = None,
            timeout: float | None = None,
            connection_timeout: float | None = None,
        ) -> None:
            del url, api_key, timeout, connection_timeout
            super().__init__()

    monkeypatch.setattr(
        adapter,
        "_load_sdk_bindings",
        lambda: _bindings(client_type=_NoRetryClient),
    )

    with pytest.raises(UnsupportedSDKVersionError, match="does not accept 'retry_config'"):
        _backend()


def test_injected_client_retry_policy_must_be_visible_and_match() -> None:
    missing = _Client()
    missing.config = SimpleNamespace(timeout=1.0, connection_timeout=1.0)
    with pytest.raises(UnsupportedSDKVersionError, match="bounded retry_config"):
        _backend(client=missing)

    mismatched = _Client()
    mismatched.config = SimpleNamespace(
        timeout=1.0,
        connection_timeout=1.0,
        retry_config=_RetryConfig(max_retries=1),
    )
    with pytest.raises(ValueError, match="must match http_max_retries"):
        _backend(client=mismatched)

    accepted = _Client()
    accepted.config = SimpleNamespace(
        timeout=1.0,
        connection_timeout=1.0,
        retry_config=_RetryConfig(max_retries=1),
    )
    assert _backend(client=accepted, http_max_retries=1).sdk_version == "0.324.0"


def test_installed_0324_sdk_exposes_the_adapter_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("feldera")
    monkeypatch.undo()

    bindings = adapter._load_sdk_bindings()

    assert bindings.version == "0.324.0"
    assert callable(bindings.client_type)
    assert callable(bindings.retry_config_type)
    assert bindings.retry_config_type(max_retries=0).max_retries == 0
    assert adapter._accepts_keyword(bindings.client_type, "retry_config")
    assert callable(bindings.builder_type)
    assert callable(bindings.pipeline_type.get)
    assert callable(bindings.pipeline_type.program_info)
    assert callable(bindings.pipeline_type.query_arrow_dicts)
