from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest

from pgviewkit.capabilities import (
    NativePostgresCdcCapability,
    RuntimeCapabilityReport,
    RuntimeIdentity,
)
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    ControllerCompatibilityError,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentController,
    DeploymentGenerationConflictError,
    DeploymentManifest,
    PostgresAdvisoryLock,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
    StaleDeploymentGenerationError,
)
from pgviewkit.errors import (
    BackendAuthenticationError,
    BackendError,
    BackendUnavailableError,
    UnsupportedRuntimeCapabilityError,
)
from pgviewkit.models import (
    ColumnSpec,
    ConnectorConfig,
    DeploymentResult,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    SourceTable,
)
from pgviewkit.postgres import PostgresCDCConfig, validate_logical_replication

_CDC_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:secret@db/orders",
    publication="orders_publication",
    source_table="public.orders",
)
_TEST_BUILD_ID = "feldera-test-build"
_TEST_PLATFORM = "linux/arm64"


def _healthy_preflight_row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "session_user_matches": True,
        "session_database_matches": True,
        "server_version_num": 170005,
        "wal_level": "logical",
        "max_replication_slots": 10,
        "max_wal_senders": 10,
        "free_replication_slots": 9,
        "free_wal_senders": 9,
        "has_replication": True,
        "state_store_ddl_ready": True,
        "source_exists": True,
        "source_is_table": True,
        "has_primary_key": True,
        "replica_identity": "f",
        "has_schema_usage": True,
        "has_table_select": True,
        "row_security_safe": True,
        "publication_exists": True,
        "publication_has_table": True,
        "publication_has_no_row_filter": True,
        "publication_includes_all_columns": True,
        "publication_all_tables": False,
        "publication_table_count": 1,
        "publishes_insert": True,
        "publishes_update": True,
        "publishes_delete": True,
    }
    values.update(overrides)
    return values


class _PreflightConnection:
    def __init__(self, row: dict[str, object] | None = None):
        self.row = row or _healthy_preflight_row()
        self.statements: list[str] = []

    def exec_driver_sql(self, sql: str) -> dict[str, object]:
        self.statements.append(sql)
        return self.row


@dataclass
class _PreflightResolver:
    connection: _PreflightConnection = field(default_factory=_PreflightConnection)
    configs: list[PostgresCDCConfig] = field(default_factory=list)

    def __call__(self, config: PostgresCDCConfig) -> _PreflightConnection:
        self.configs.append(config)
        return self.connection


def _default_preflight_resolver(_config: PostgresCDCConfig) -> _PreflightConnection:
    return _PreflightConnection()


def _program():
    return compile_pipeline(
        PipelineSpec(
            name="orders",
            views=(MaterializedView(name="order_totals", query="SELECT 1 AS total"),),
        )
    )


def _native_cdc_program(*, raw_ddl: bool = False):
    if raw_ddl:
        source = SourceTable(
            name="orders_input",
            ddl="""
                CREATE TABLE orders_input (
                    id BIGINT NOT NULL PRIMARY KEY
                ) WITH (
                    'connectors' = '[{
                        "transport": {
                            "name": "postgres_cdc_input",
                            "config": {
                                "uri": "postgresql://cdc:secret@db/orders",
                                "publication": "orders_publication",
                                "source_table": "public.orders"
                            }
                        }
                    }]'
                )
            """,
        )
    else:
        source = SourceTable(
            name="orders_input",
            columns=(
                ColumnSpec(
                    name="id",
                    sql_type="BIGINT",
                    nullable=False,
                    primary_key=True,
                ),
            ),
            connectors=(
                ConnectorConfig(
                    name="orders_input_cdc",
                    transport="postgres_cdc_input",
                    config={
                        "uri": "postgresql://cdc:secret@db/orders",
                        "publication": "orders_publication",
                        "source_table": "public.orders",
                    },
                ),
            ),
            postgres_source_schema="public",
            postgres_source_table="orders",
        )
    return compile_pipeline(PipelineSpec(name="orders_cdc", sources=(source,)))


def _native_preflight_evidence(
    *,
    row: dict[str, object] | None = None,
) -> tuple[PostgresPreflightEvidence, ...]:
    report = validate_logical_replication(
        _PreflightConnection(row),
        _CDC_CONFIG,
        raise_on_error=True,
    )
    return (
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_input_cdc",
            config=_CDC_CONFIG,
            report=report,
        ),
    )


def _capability(
    state: NativePostgresCdcCapability = NativePostgresCdcCapability.VERIFIED,
) -> RuntimeCapabilityReport:
    return RuntimeCapabilityReport(
        identity=RuntimeIdentity(
            version="0.324.0",
            revision="test-revision",
            build_id=_TEST_BUILD_ID,
            platform=_TEST_PLATFORM,
            image_digest=f"sha256:{'0' * 64}",
        ),
        native_postgres_cdc=state,
        reason=f"test capability is {state.value}",
    )


@dataclass
class _Lock:
    acquired: list[str] = field(default_factory=list)
    active: bool = False
    fail: bool = False

    @contextmanager
    def acquire(self, pipeline_name: str) -> Iterator[None]:
        self.acquired.append(pipeline_name)
        if self.fail:
            raise ControllerOwnershipError("already owned")
        assert self.active is False
        self.active = True
        try:
            yield
        finally:
            self.active = False


@dataclass
class _Ledger:
    lock: _Lock
    records: dict[str, tuple[int, str]] = field(default_factory=dict)
    admissions: list[tuple[str, int, str]] = field(default_factory=list)

    @contextmanager
    def admit(
        self,
        pipeline_name: str,
        generation: int,
        manifest_hash: str,
    ) -> Iterator[DeploymentAdmission]:
        assert self.lock.active, "ledger admission must occur under the controller lock"
        self.admissions.append((pipeline_name, generation, manifest_hash))
        current = self.records.get(pipeline_name)
        if current is not None and generation < current[0]:
            raise StaleDeploymentGenerationError("stale test generation")
        if current is not None and generation == current[0] and manifest_hash != current[1]:
            raise DeploymentGenerationConflictError("conflicting test generation")
        admission = DeploymentAdmission(
            apply_required=current is None or generation != current[0],
            current_generation=None if current is None else current[0],
            current_manifest_hash=None if current is None else current[1],
        )
        yield admission
        if admission.apply_required:
            self.records[pipeline_name] = (generation, manifest_hash)


@dataclass
class _Backend:
    lock: _Lock
    sdk_version: str = "0.324.0"
    capability_report: RuntimeCapabilityReport = field(default_factory=_capability)
    deploy_calls: list[tuple[Any, bool, bool]] = field(default_factory=list)
    status_calls: list[str] = field(default_factory=list)
    capability_calls: int = 0
    capability_error: BackendError | None = None
    identity_calls: int = 0
    pipeline_state: PipelineState = PipelineState.RUNNING
    deployed_hashes: dict[str, str] = field(default_factory=dict)
    hash_calls: list[str] = field(default_factory=list)

    def capabilities(self) -> RuntimeCapabilityReport:
        self.capability_calls += 1
        if self.capability_error is not None:
            raise self.capability_error
        return self.capability_report

    def runtime_identity(self) -> RuntimeIdentity:
        self.identity_calls += 1
        return self.capability_report.identity

    def status(self, pipeline_name: str) -> PipelineStatus:
        self.status_calls.append(pipeline_name)
        return PipelineStatus(pipeline_name=pipeline_name, state=self.pipeline_state)

    def deployed_program_hash(self, pipeline_name: str) -> str | None:
        self.hash_calls.append(pipeline_name)
        return self.deployed_hashes.get(pipeline_name)

    def deploy(self, program: Any, *, replace: bool, wait: bool) -> DeploymentResult:
        assert self.lock.active, "deployment must occur while the controller lock is held"
        self.deploy_calls.append((program, replace, wait))
        self.deployed_hashes[program.name] = program.program_hash
        return DeploymentResult(
            pipeline_name=program.name,
            program_hash=program.program_hash,
            replaced=replace,
            status=PipelineStatus(
                pipeline_name=program.name,
                state=PipelineState.STOPPED,
            ),
        )


def _manifest(**overrides: object) -> DeploymentManifest:
    values: dict[str, object] = {
        "generation": 1,
        "program": _program(),
        "runtime_identity": RuntimeIdentity(
            version="0.324.0",
            revision="test-revision",
            build_id=_TEST_BUILD_ID,
            platform=_TEST_PLATFORM,
            image_digest=f"sha256:{'0' * 64}",
        ),
        "sdk_version": "0.324.0",
        "alpha_accepted": True,
    }
    values.update(overrides)
    program = values["program"]
    if (
        "postgres_preflight_evidence" not in overrides
        and getattr(program, "connectors", ())
        and any(
            connector.config["transport"]["name"] == "postgres_cdc_input"
            for connector in program.connectors  # type: ignore[union-attr]
        )
    ):
        values["postgres_preflight_evidence"] = _native_preflight_evidence()
    return DeploymentManifest(**values)  # type: ignore[arg-type]


def _controller(
    backend: _Backend,
    lock: _Lock,
    ledger: _Ledger | None = None,
    *,
    source_schema_inspector: Callable[[DeploymentManifest], str] | None = None,
    postgres_preflight_connection_resolver: (
        Callable[[PostgresCDCConfig], Any] | None
    ) = _default_preflight_resolver,
) -> DeploymentController:
    return DeploymentController(
        backend,  # type: ignore[arg-type]
        lock,
        ledger or _Ledger(lock),
        expected_sdk_version="0.324.0",
        source_schema_inspector=source_schema_inspector
        or (lambda manifest: manifest.program.source_schema_fingerprint),
        postgres_preflight_connection_resolver=postgres_preflight_connection_resolver,
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", " "),
        ("revision", ""),
        ("build_id", "\t"),
        ("platform", " "),
        ("platform", "Linux/ARM64"),
        ("platform", "linux"),
        ("platform", "linux/arm64/"),
        ("image_digest", "sha256:not-hex"),
    ],
)
def test_runtime_identity_rejects_ambiguous_or_malformed_values(
    field: str,
    value: str,
) -> None:
    with pytest.raises(ValueError):
        RuntimeIdentity(
            version=value if field == "version" else "0.324.0",
            revision=value if field == "revision" else "test-revision",
            build_id=value if field == "build_id" else _TEST_BUILD_ID,
            platform=value if field == "platform" else _TEST_PLATFORM,
            image_digest=value if field == "image_digest" else None,
        )


def test_runtime_identity_normalizes_oci_platform_whitespace() -> None:
    identity = RuntimeIdentity(
        version="0.324.0",
        revision="test-revision",
        build_id=_TEST_BUILD_ID,
        platform=" linux/arm64 ",
    )

    assert identity.platform == "linux/arm64"


def test_manifest_hash_is_deterministic_and_covers_generation_and_compatibility() -> None:
    manifest = _manifest()

    assert manifest.manifest_hash == _manifest().manifest_hash
    assert manifest.manifest_hash != _manifest(generation=2).manifest_hash
    assert (
        manifest.manifest_hash
        != _manifest(
            runtime_identity=RuntimeIdentity(
                version="0.324.1",
                revision="other-revision",
                build_id="other-build",
                platform="linux/amd64",
            )
        ).manifest_hash
    )
    assert len(manifest.manifest_hash) == 64


def test_manifest_requires_explicit_literal_alpha_acceptance() -> None:
    values = _manifest().model_dump()
    values.pop("alpha_accepted")
    with pytest.raises(ValueError, match="alpha_accepted"):
        DeploymentManifest.model_validate(values)
    with pytest.raises(ValueError, match="alpha_accepted"):
        DeploymentManifest.model_validate({**values, "alpha_accepted": False})

    # Pydantic's model_copy is an explicitly unvalidated escape hatch. The
    # deployment boundary must still fail closed when handed such an instance.
    copied = _manifest().model_copy(update={"alpha_accepted": False})
    lock = _Lock()
    backend = _Backend(lock)
    with pytest.raises(ControllerCompatibilityError, match="alpha contract"):
        _controller(backend, lock).apply(copied)
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_native_manifest_requires_exact_hash_bound_successful_preflight_evidence() -> None:
    program = _native_cdc_program()
    evidence = _native_preflight_evidence()[0]
    manifest = _manifest(
        program=program,
        postgres_preflight_evidence=(evidence,),
    )

    assert manifest.postgres_preflight_evidence == (evidence,)
    without_evidence = manifest.model_dump(mode="json")
    without_evidence["postgres_preflight_evidence"] = []
    with pytest.raises(ValueError, match="cover every native"):
        DeploymentManifest.model_validate(without_evidence)

    tampered = evidence.model_dump(mode="json")
    tampered["database"] = "another_database"
    with pytest.raises(ValueError, match="identity fingerprint"):
        PostgresPreflightEvidence.model_validate(tampered)

    capacity_warning = _native_preflight_evidence(
        row=_healthy_preflight_row(free_replication_slots=0)
    )[0]
    warning_manifest = _manifest(
        program=program,
        postgres_preflight_evidence=(capacity_warning,),
    )
    assert capacity_warning.strict_fingerprint == evidence.strict_fingerprint
    assert capacity_warning.report_fingerprint != evidence.report_fingerprint
    assert warning_manifest.manifest_hash != manifest.manifest_hash
    assert "secret" not in evidence.model_dump_json()

    copied_without_evidence = manifest.model_copy(update={"postgres_preflight_evidence": ()})
    lock = _Lock()
    backend = _Backend(lock)
    with pytest.raises(ControllerCompatibilityError, match="preflight-evidence"):
        _controller(backend, lock).apply(copied_without_evidence)
    assert backend.capability_calls == 0
    assert lock.acquired == []


def test_native_manifest_rejects_evidence_for_another_database_or_table() -> None:
    program = _native_cdc_program()
    other_config = PostgresCDCConfig(
        uri="postgresql://cdc:secret@db/other",
        publication="orders_publication",
        source_table="archive.orders",
    )
    report = validate_logical_replication(
        _PreflightConnection(),
        other_config,
        raise_on_error=True,
    )
    other_evidence = PostgresPreflightEvidence.from_report(
        source_name="orders_input",
        connector_name="orders_input_cdc",
        config=other_config,
        report=report,
    )

    with pytest.raises(ValueError, match="cover every native"):
        _manifest(
            program=program,
            postgres_preflight_evidence=(other_evidence,),
        )


def test_manifest_detects_structured_and_raw_native_postgres_cdc() -> None:
    structured = _manifest(program=_native_cdc_program())
    ordinary = _manifest()

    assert structured.requires_native_postgres_cdc is True
    assert structured.has_structured_native_postgres_cdc is True
    assert structured.program.source_schema_inspectable is True
    assert ordinary.requires_native_postgres_cdc is False


def test_raw_native_cdc_ddl_fails_at_manifest_construction() -> None:
    lock = _Lock()
    backend = _Backend(lock)

    with pytest.raises(ValueError, match="structured source"):
        _manifest(program=_native_cdc_program(raw_ddl=True))

    assert backend.capability_calls == 0
    assert backend.deploy_calls == []
    assert lock.acquired == []


@pytest.mark.parametrize(
    "program",
    [
        compile_pipeline(
            PipelineSpec(
                name="raw_source",
                sources=(
                    SourceTable(
                        name="orders_input",
                        ddl=(
                            "CREATE TABLE orders_input (id BIGINT) WITH "
                            '(\'connectors\' = \'[{"transport":{"name":'
                            '"postgres\\u005fcdc_input","config":{}}}]\')'
                        ),
                    ),
                ),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="raw_view",
                views=(
                    MaterializedView(
                        name="order_totals",
                        ddl="CREATE MATERIALIZED VIEW order_totals AS SELECT 1 AS total",
                    ),
                ),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="prelude",
                prelude_sql=("CREATE TABLE hidden_relation (id BIGINT)",),
            )
        ),
        compile_pipeline(
            PipelineSpec(
                name="epilogue",
                epilogue_sql=("CREATE MATERIALIZED VIEW hidden_view AS SELECT 1",),
            )
        ),
    ],
)
def test_v1_manifest_rejects_all_opaque_relation_escape_hatches(program: Any) -> None:
    with pytest.raises(ValueError, match="v1 deployment"):
        _manifest(program=program)


def _source_with_connectors(*connectors: ConnectorConfig) -> SourceTable:
    return SourceTable(
        name="orders_input",
        columns=(
            ColumnSpec(
                name="id",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
        connectors=connectors,
        postgres_source_schema="public",
        postgres_source_table="orders",
    )


def test_v1_manifest_rejects_duplicate_mixed_and_non_postgres_source_connectors() -> None:
    postgres_one = ConnectorConfig(
        name="orders_cdc_one",
        transport="postgres_cdc_input",
        config={
            "uri": _CDC_CONFIG.uri,
            "publication": _CDC_CONFIG.publication,
            "source_table": _CDC_CONFIG.source_table,
        },
    )
    postgres_two = postgres_one.model_copy(update={"name": "orders_cdc_two"})
    non_postgres = ConnectorConfig(
        name="orders_kafka",
        transport="kafka_input",
        config={"topics": ["orders"]},
    )

    for connectors in (
        (postgres_one, postgres_two),
        (postgres_one, non_postgres),
        (non_postgres,),
    ):
        program = compile_pipeline(
            PipelineSpec(
                name="invalid_connectors",
                sources=(_source_with_connectors(*connectors),),
            )
        )
        with pytest.raises(ValueError, match="v1"):
            _manifest(program=program)


def test_v1_manifest_rejects_view_connectors_and_duplicate_connector_names() -> None:
    output_program = compile_pipeline(
        PipelineSpec(
            name="output_connector",
            views=(
                MaterializedView(
                    name="order_totals",
                    query="SELECT 1 AS total",
                    connectors=(
                        ConnectorConfig(
                            name="totals_output",
                            transport="kafka_output",
                            config={"topic": "totals"},
                        ),
                    ),
                ),
            ),
        )
    )
    with pytest.raises(ValueError, match="view or output"):
        _manifest(program=output_program)

    first = _source_with_connectors(
        ConnectorConfig(
            name="shared_cdc",
            transport="postgres_cdc_input",
            config={
                "uri": _CDC_CONFIG.uri,
                "publication": _CDC_CONFIG.publication,
                "source_table": _CDC_CONFIG.source_table,
            },
        )
    )
    second = first.model_copy(
        update={
            "name": "orders_copy",
            "postgres_source_table": "orders",
        }
    )
    duplicate_names = compile_pipeline(
        PipelineSpec(name="duplicate_names", sources=(first, second))
    )
    with pytest.raises(ValueError, match="connector names"):
        _manifest(program=duplicate_names)


@pytest.mark.parametrize("overrides", [{"sdk_version": "0.323.0"}])
def test_manifest_compatibility_fails_before_lock_or_deployment(
    overrides: dict[str, object],
) -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(backend, lock)

    with pytest.raises(ControllerCompatibilityError):
        controller.apply(_manifest(**overrides))

    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_installed_sdk_mismatch_fails_closed() -> None:
    lock = _Lock()
    backend = _Backend(lock, sdk_version="0.325.0")

    with pytest.raises(ControllerCompatibilityError, match="installed SDK"):
        _controller(backend, lock).validate_manifest(_manifest())


def test_controller_applies_exact_program_under_single_owner_lock() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(backend, lock)
    manifest = _manifest()

    result = controller.apply(manifest)

    assert result.pipeline_name == "orders"
    assert result.program_hash == manifest.program.program_hash
    assert result.applied is True
    assert result.generation == 1
    assert lock.acquired == ["orders"]
    assert lock.active is False
    assert backend.deploy_calls == [(manifest.program, True, True)]
    assert backend.capability_calls == 0
    assert backend.identity_calls == 1
    assert controller.status("orders").state is PipelineState.RUNNING
    assert backend.status_calls == ["orders"]


def test_manifest_may_omit_the_operator_asserted_image_digest() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    manifest_identity = backend.capability_report.identity.model_copy(update={"image_digest": None})

    result = _controller(backend, lock).apply(_manifest(runtime_identity=manifest_identity))

    assert result.applied is True
    assert backend.identity_calls == 1


@pytest.mark.parametrize(
    ("replace", "wait"),
    [(False, True), (True, False), (False, False)],
)
def test_controller_rejects_non_replacing_or_non_waiting_deployments_before_observation(
    replace: bool,
    wait: bool,
) -> None:
    lock = _Lock()
    backend = _Backend(lock)
    inspector_calls: list[str] = []
    controller = _controller(
        backend,
        lock,
        source_schema_inspector=lambda manifest: (
            inspector_calls.append(manifest.program.name)
            or manifest.program.source_schema_fingerprint
        ),
    )

    with pytest.raises(ControllerCompatibilityError, match="replace=True and wait=True"):
        controller.apply(_manifest(), replace=replace, wait=wait)

    assert backend.identity_calls == 0
    assert inspector_calls == []
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_controller_reobserves_schema_inside_lock_before_opening_ledger() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    observations: list[str] = []

    def inspect(manifest: DeploymentManifest) -> str:
        assert lock.active
        assert len(ledger.admissions) == len(observations)
        observations.append(manifest.program.name)
        return manifest.program.source_schema_fingerprint

    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=inspect,
    )
    manifest = _manifest()

    assert controller.apply(manifest).applied is True
    assert controller.apply(manifest).applied is False
    assert observations == ["orders", "orders"]
    assert len(backend.deploy_calls) == 1


def test_source_schema_drift_aborts_backend_and_ledger_mutation() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        ledger,
        source_schema_inspector=lambda _manifest: "f" * 64,
    )

    with pytest.raises(ControllerCompatibilityError, match="source schema"):
        controller.apply(_manifest())

    assert lock.active is False
    assert backend.deploy_calls == []
    assert ledger.admissions == []
    assert ledger.records == {}


def test_generation_ledger_is_idempotent_and_rejects_stale_or_conflicting_reuse() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    generation_one = _manifest()

    first = controller.apply(generation_one)
    retry = controller.apply(generation_one)

    assert first.applied is True
    assert retry.applied is False
    assert retry.generation == 1
    assert len(backend.deploy_calls) == 1
    assert backend.status_calls == ["orders"]
    assert ledger.records["orders"] == (1, generation_one.manifest_hash)

    generation_two = _manifest(generation=2)
    advanced = controller.apply(generation_two)
    assert advanced.applied is True
    assert advanced.generation == 2
    assert ledger.records["orders"] == (2, generation_two.manifest_hash)

    with pytest.raises(StaleDeploymentGenerationError):
        controller.apply(generation_one)
    with pytest.raises(DeploymentGenerationConflictError):
        controller.apply(
            _manifest(
                generation=2,
                program=compile_pipeline(
                    PipelineSpec(
                        name="orders",
                        views=(
                            MaterializedView(
                                name="order_totals",
                                query="SELECT 2 AS total",
                            ),
                        ),
                    )
                ),
            )
        )
    assert len(backend.deploy_calls) == 2


@pytest.mark.parametrize(
    "drift",
    ["deleted", "hash_mismatch", "failed"],
)
def test_idempotent_ledger_hit_fails_closed_on_backend_drift(drift: str) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    controller = _controller(backend, lock, ledger)
    manifest = _manifest()
    controller.apply(manifest)

    if drift == "deleted":
        backend.pipeline_state = PipelineState.NOT_FOUND
    elif drift == "hash_mismatch":
        backend.deployed_hashes[manifest.program.name] = "f" * 64
    else:
        backend.pipeline_state = PipelineState.FAILED

    with pytest.raises(ControllerDriftError) as raised:
        controller.apply(manifest)
    assert str(raised.value) == ("deployment ledger/backend drift detected (details redacted)")
    assert manifest.program.program_hash not in str(raised.value)
    assert len(backend.deploy_calls) == 1


def test_postgres_ledger_setup_is_explicit_schema_qualified_and_constrained() -> None:
    ledger = PostgresDeploymentLedger(object(), schema="Control Schema", table="Deployments")

    assert ledger.qualified_table == '"Control Schema"."Deployments"'
    assert ledger.setup_statements[0] == 'CREATE SCHEMA IF NOT EXISTS "Control Schema";'
    assert "generation > 0" in ledger.setup_sql
    assert "manifest_hash ~ '^[0-9a-f]{64}$'" in ledger.setup_sql
    assert "pipeline_name TEXT PRIMARY KEY" in ledger.setup_sql


@pytest.mark.parametrize(
    "state",
    [
        NativePostgresCdcCapability.UNSUPPORTED,
        NativePostgresCdcCapability.UNKNOWN,
    ],
)
def test_native_cdc_capability_failure_is_stable_and_precedes_creation(
    state: NativePostgresCdcCapability,
) -> None:
    lock = _Lock()
    backend = _Backend(lock, capability_report=_capability(state))
    controller = _controller(backend, lock)
    manifest = _manifest(program=_native_cdc_program())

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        controller.apply(manifest)

    error = raised.value
    assert error.operation == "deploy"
    assert error.pipeline_name == "orders_cdc"
    assert error.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert error.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": state.value,
        "runtime": {
            "version": "0.324.0",
            "revision": "test-revision",
            "build_id": _TEST_BUILD_ID,
            "platform": _TEST_PLATFORM,
            "image_digest": f"sha256:{'0' * 64}",
        },
    }
    assert backend.capability_calls == 1
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_verified_native_cdc_capability_allows_normal_validation_and_apply() -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(
        lock,
        capability_report=_capability(NativePostgresCdcCapability.VERIFIED),
    )
    preflight = _PreflightResolver()

    def resolve(config: PostgresCDCConfig) -> _PreflightConnection:
        assert lock.active
        assert ledger.admissions == []
        return preflight(config)

    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolve,
    )
    manifest = _manifest(program=_native_cdc_program())

    controller.validate_manifest(manifest)
    result = controller.apply(manifest)

    assert result.pipeline_name == "orders_cdc"
    assert backend.capability_calls == 2
    assert lock.acquired == ["orders_cdc"]
    assert backend.deploy_calls == [(manifest.program, True, True)]
    assert preflight.configs == [_CDC_CONFIG]
    assert len(preflight.connection.statements) == 1


def test_native_cdc_requires_trusted_preflight_resolver_before_locking() -> None:
    lock = _Lock()
    backend = _Backend(lock)
    controller = _controller(
        backend,
        lock,
        postgres_preflight_connection_resolver=None,
    )

    with pytest.raises(ControllerCompatibilityError, match="preflight connection resolver"):
        controller.apply(_manifest(program=_native_cdc_program()))

    assert backend.capability_calls == 0
    assert lock.acquired == []
    assert backend.deploy_calls == []


@pytest.mark.parametrize(
    "failed_fact",
    [
        {"session_user_matches": False},
        {"session_database_matches": False},
        {"replica_identity": "d"},
        {"publication_table_count": 2},
        {"state_store_ddl_ready": False},
    ],
)
def test_native_cdc_reruns_strict_preflight_and_fails_before_ledger(
    failed_fact: dict[str, object],
) -> None:
    lock = _Lock()
    ledger = _Ledger(lock)
    backend = _Backend(lock)
    connection = _PreflightConnection(_healthy_preflight_row(**failed_fact))
    resolver = _PreflightResolver(connection=connection)
    controller = _controller(
        backend,
        lock,
        ledger,
        postgres_preflight_connection_resolver=resolver,
    )

    with pytest.raises(ControllerCompatibilityError, match="revalidation failed"):
        controller.apply(_manifest(program=_native_cdc_program()))

    assert lock.acquired == ["orders_cdc"]
    assert len(connection.statements) == 1
    assert ledger.admissions == []
    assert backend.deploy_calls == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", "0.325.0"),
        ("revision", "different-runtime"),
        ("build_id", "different-build"),
        ("platform", "linux/amd64"),
        ("image_digest", f"sha256:{'1' * 64}"),
    ],
)
def test_verified_native_cdc_requires_the_exact_manifest_runtime_identity(
    field: str,
    value: str,
) -> None:
    lock = _Lock()
    observed_values = _manifest().runtime_identity.model_dump(mode="python")
    observed_values[field] = value
    backend = _Backend(
        lock,
        capability_report=RuntimeCapabilityReport(
            identity=RuntimeIdentity.model_validate(observed_values),
            native_postgres_cdc=NativePostgresCdcCapability.VERIFIED,
            reason="connector generation succeeded",
        ),
    )

    with pytest.raises(ControllerCompatibilityError, match="runtime identity"):
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_capability_transport_failure_is_normalized_to_stable_unknown_error() -> None:
    lock = _Lock()
    backend = _Backend(
        lock,
        capability_error=BackendUnavailableError(
            "upstream details must not escape",
            operation="capabilities",
            retryable=True,
        ),
    )

    with pytest.raises(UnsupportedRuntimeCapabilityError) as raised:
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert raised.value.error_code == "PGVK_RUNTIME_CAPABILITY_MISSING"
    assert raised.value.retryable is True
    assert raised.value.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": "unknown",
    }
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_capability_authentication_failure_remains_distinct_and_blocks_deploy() -> None:
    lock = _Lock()
    backend = _Backend(
        lock,
        capability_error=BackendAuthenticationError(
            "credentials rejected",
            operation="capabilities",
        ),
    )

    with pytest.raises(BackendAuthenticationError) as raised:
        _controller(backend, lock).apply(_manifest(program=_native_cdc_program()))

    assert raised.value.error_code == "PGVK_RUNTIME_AUTH_FAILED"
    assert raised.value.details == {
        "capability": "feldera_validate_program_postgres_cdc_endpoint_generation",
        "state": "auth_failed",
    }
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert lock.acquired == []
    assert backend.deploy_calls == []


def test_controller_never_deploys_when_another_owner_holds_the_lock() -> None:
    lock = _Lock(fail=True)
    backend = _Backend(lock)

    with pytest.raises(ControllerOwnershipError):
        _controller(backend, lock).apply(_manifest())

    assert backend.deploy_calls == []


class _Scalar:
    def __init__(self, value: bool):
        self.value = value

    def scalar_one(self) -> bool:
        return self.value


class _AdvisoryConnection:
    def __init__(self, acquired: bool):
        self.acquired = acquired
        self.calls: list[tuple[str, dict[str, int]]] = []

    def __enter__(self) -> _AdvisoryConnection:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, statement: object, parameters: dict[str, int]) -> _Scalar:
        sql = str(statement)
        self.calls.append((sql, parameters))
        return _Scalar(self.acquired if "pg_try_advisory_lock" in sql else True)


class _Connectable:
    def __init__(self, connection: _AdvisoryConnection):
        self.connection = connection

    def connect(self) -> _AdvisoryConnection:
        return self.connection


def test_postgres_advisory_lock_uses_stable_scoped_key_and_always_unlocks() -> None:
    connection = _AdvisoryConnection(acquired=True)
    lock = PostgresAdvisoryLock(_Connectable(connection))

    key = lock._key("orders")
    assert key == lock._key("orders")
    assert key != lock._key("customers")
    assert -(2**63) <= key < 2**63

    with pytest.raises(RuntimeError, match="deployment failed"), lock.acquire("orders"):
        raise RuntimeError("deployment failed")

    assert [sql for sql, _ in connection.calls] == [
        "SELECT pg_try_advisory_lock(:key)",
        "SELECT pg_advisory_unlock(:key)",
    ]
    assert connection.calls[0][1] == {"key": key}
    assert connection.calls[1][1] == {"key": key}


def test_postgres_advisory_lock_reports_ownership_without_unlocking_unowned_key() -> None:
    connection = _AdvisoryConnection(acquired=False)
    lock = PostgresAdvisoryLock(_Connectable(connection))

    with (
        pytest.raises(ControllerOwnershipError, match="another controller"),
        lock.acquire("orders"),
    ):
        pytest.fail("unreachable")

    assert len(connection.calls) == 1
    assert "pg_try_advisory_lock" in connection.calls[0][0]
