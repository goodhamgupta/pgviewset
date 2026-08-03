from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel, ValidationError

import pgviewkit.controller as controller_module
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    ControllerCompatibilityError,
    DeploymentAdmission,
    DeploymentController,
    DeploymentLedgerError,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
    PostgresAdvisoryLock,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
    PostgresPreflightFact,
    PostgresResnapshotToken,
)
from pgviewkit.inspection import (
    BackendInspection,
    DeploymentDisposition,
    DeploymentInspector,
    DeploymentLedgerObservation,
    DeploymentLedgerRecord,
    InspectionReason,
    LedgerObservationState,
    PostgresCDCOwnershipRecord,
    PostgresDeploymentLedgerReader,
)
from pgviewkit.models import (
    ColumnSpec,
    DeploymentResult,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
    ProgramState,
    RelationKind,
    SourceTable,
    thaw_json,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    PostgresCDCObservedIdentity,
    ReplicationCheck,
    ReplicationPreconditionError,
    ReplicationValidationReport,
)

_DEPLOYMENT_KEY = b"controller-coverage-deployment-key-v1"
_OPERATION_ID = "018f47f0-8b2c-7a5e-8f4d-0123456789ab"
_BACKEND_ID = "018f47f0-8b2c-7a5e-8f4d-1123456789ab"
_OTHER_BACKEND_ID = "018f47f0-8b2c-7a5e-8f4d-2123456789ab"
_RUNTIME_IDENTITY = controller_module.RuntimeIdentity(
    version="0.324.0",
    revision="test-revision",
    build_id="test-build",
    platform="linux/arm64",
)
_CDC_CONFIG = PostgresCDCConfig(
    uri="postgresql://cdc:secret@db/orders",
    publication="orders_publication",
    source_table="public.orders",
)


def _plain_program(name: str = "orders") -> Any:
    return compile_pipeline(
        PipelineSpec(
            name=name,
            views=(MaterializedView(name="rows", query="SELECT 1 AS id"),),
        )
    )


def _manifest(*, generation: int = 1, name: str = "orders") -> DeploymentManifest:
    return DeploymentManifest.create(
        deployment_identity_key=_DEPLOYMENT_KEY,
        generation=generation,
        program=_plain_program(name),
        runtime_identity=_RUNTIME_IDENTITY,
        sdk_version="0.324.0",
        alpha_accepted=True,
    )


def _native_source(
    *,
    name: str = "orders_input",
    connector_name: str = "orders_cdc",
) -> SourceTable:
    return SourceTable(
        name=name,
        columns=(
            ColumnSpec(
                name="id",
                sql_type="BIGINT",
                nullable=False,
                primary_key=True,
            ),
        ),
        connectors=(_CDC_CONFIG.to_connector_config(name=connector_name),),
        postgres_source_schema="public",
        postgres_source_table="orders",
    )


def _native_program(*sources: SourceTable) -> Any:
    return compile_pipeline(
        PipelineSpec(
            name="orders",
            sources=sources or (_native_source(),),
        )
    )


def _observed_identity() -> PostgresCDCObservedIdentity:
    return PostgresCDCObservedIdentity(
        system_identifier=7_203_817_239_100_000_001,
        timeline_id=1,
        database_oid=16_384,
        table_oid=16_385,
        table_relfilenode=24_576,
        table_reltablespace=0,
        table_relpersistence="p",
        publication_oid=16_386,
        publication_membership_oid=16_387,
        publication_publishes_truncate=False,
        truncate_guard_trigger_oid=16_388,
        truncate_guard_function_oid=16_389,
        truncate_guard_fingerprint="a" * 64,
    )


def _preflight_report() -> ReplicationValidationReport:
    return ReplicationValidationReport(
        source_table=_CDC_CONFIG.normalized_source_table,
        publication=_CDC_CONFIG.publication,
        server_version_num=170_005,
        wal_level="logical",
        observed_identity=_observed_identity(),
        checks=tuple(
            ReplicationCheck(
                code=code,
                passed=True,
                severity=severity,
                message="check passed",
            )
            for code, severity in controller_module._PREFLIGHT_CHECKS
        ),
    )


def _preflight_evidence() -> PostgresPreflightEvidence:
    return PostgresPreflightEvidence.from_report(
        source_name="orders_input",
        connector_name="orders_cdc",
        config=_CDC_CONFIG,
        report=_preflight_report(),
    )


def _deployment_result(
    *,
    operation_id: str = _OPERATION_ID,
    deployment_identity: str = "a" * 64,
    applied: bool = True,
    replaced: bool = False,
) -> DeploymentResult:
    return DeploymentResult(
        pipeline_name="orders",
        operation_id=operation_id,
        deployment_identity=deployment_identity,
        backend_pipeline_id=_BACKEND_ID,
        backend_pipeline_version=1,
        replaced=replaced,
        applied=applied,
        generation=1,
        status=PipelineStatus(
            pipeline_name="orders",
            state=PipelineState.STOPPED,
            program_state=ProgramState.SUCCESS,
        ),
    )


class _CleanupConnection:
    def __init__(self, *, rollback_error: bool = False, has_rollback: bool = True) -> None:
        self.active = True
        self.invalidated = False
        self.rollback_calls = 0
        self._rollback_error = rollback_error
        if not has_rollback:
            self.rollback = None  # type: ignore[method-assign]

    def in_transaction(self) -> bool:
        return self.active

    def rollback(self) -> None:
        self.rollback_calls += 1
        if self._rollback_error:
            raise RuntimeError("driver rollback exposed secret")
        self.active = False

    def invalidate(self) -> None:
        self.invalidated = True


def test_borrowed_connection_always_ends_autobegin_before_return() -> None:
    connection = _CleanupConnection()

    with controller_module._BorrowedSyncConnectable(connection).connect() as borrowed:
        assert borrowed is connection

    assert connection.rollback_calls == 1
    assert connection.active is False
    assert connection.invalidated is False


@pytest.mark.parametrize(
    "connection",
    [
        pytest.param(_CleanupConnection(has_rollback=False), id="missing-rollback"),
        pytest.param(_CleanupConnection(rollback_error=True), id="rollback-failed"),
    ],
)
def test_borrowed_connection_invalidates_when_cleanup_cannot_be_proven(
    connection: _CleanupConnection,
) -> None:
    with (
        pytest.raises(DeploymentLedgerError, match="cleanup failed") as raised,
        controller_module._BorrowedSyncConnectable(connection).connect(),
    ):
        pass

    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert connection.invalidated is True


def test_borrowed_connection_preserves_primary_error_over_cleanup_failure() -> None:
    connection = _CleanupConnection(rollback_error=True)
    primary = ValueError("primary application failure")

    with (
        pytest.raises(ValueError) as raised,
        controller_module._BorrowedSyncConnectable(connection).connect(),
    ):
        raise primary

    assert raised.value is primary
    assert raised.value.__cause__ is None
    assert connection.invalidated is True


def test_controller_scalar_validators_reject_ambiguous_durable_values() -> None:
    with pytest.raises(DeploymentLedgerError, match="operation id is invalid"):
        controller_module._validated_operation_id("not-a-uuid")
    with pytest.raises(ValueError, match="text literals"):
        controller_module._quote_postgres_literal("unsafe\x00value")
    with pytest.raises(ValueError, match="at least 32 bytes"):
        controller_module._validated_deployment_identity_key(b"too-short")

    generated = controller_module._new_operation_id()
    assert str(UUID(generated)) == generated
    assert controller_module._quote_postgres_literal("owner's row") == "'owner''s row'"


def _resnapshot_token(*, owner_epoch: int = 1, authority: object | None = None) -> Any:
    program = _plain_program()
    program_identity = controller_module._keyed_identity(
        _DEPLOYMENT_KEY,
        controller_module._PROGRAM_IDENTITY_DOMAIN,
        controller_module._program_identity_payload(program),
    )
    return PostgresResnapshotToken(
        operation_id=_OPERATION_ID,
        owner_epoch=owner_epoch,
        state_epoch=2,
        pipeline_name="orders",
        prior_generation=1,
        prior_manifest_hash="a" * 64,
        prior_pipeline_ids=(10, 20),
        prior_program_identity=program_identity,
        prior_program=program,
        target_generation=2,
        target_manifest_hash="b" * 64,
        target_pipeline_ids=(10, 30),
        target_program_identity="c" * 64,
        _authentication_key=_DEPLOYMENT_KEY,
        _authority=(
            controller_module._RESNAPSHOT_TOKEN_AUTHORITY if authority is None else authority
        ),
    )


def test_resnapshot_token_is_opaque_immutable_and_authenticates_all_fields() -> None:
    token = _resnapshot_token()

    assert token._is_authenticated(_DEPLOYMENT_KEY) is True
    assert token._is_authenticated(b"another-controller-deployment-key") is False
    assert "target_generation=2 opaque" in repr(token)
    assert "prior_manifest_hash" not in repr(token)
    with pytest.raises(AttributeError, match="immutable"):
        token._target_generation = 3


def test_resnapshot_token_rejects_forgery_and_malformed_epochs() -> None:
    with pytest.raises(TypeError, match="created only by DeploymentController"):
        _resnapshot_token(authority=object())
    with pytest.raises(TypeError, match="positive integers"):
        _resnapshot_token(owner_epoch=True)

    token = _resnapshot_token()
    object.__setattr__(token, "_prior_program", object())
    assert token._is_authenticated(_DEPLOYMENT_KEY) is False


class _DeferredResource:
    def __init__(self) -> None:
        self.cancelled = False
        self.closed = False

    def cancel(self) -> None:
        self.cancelled = True
        raise RuntimeError("cancel failed")

    def close(self) -> None:
        self.closed = True
        raise RuntimeError("close failed")


def test_deferred_read_disposal_attempts_cancel_and_close_without_masking() -> None:
    resource = _DeferredResource()

    controller_module._dispose_deferred_read_result(resource)

    assert resource.cancelled is True
    assert resource.closed is True


def test_preflight_evidence_rejects_incomplete_failed_and_replayed_facts() -> None:
    evidence = _preflight_evidence()
    assert evidence.source_identity.table == "orders"
    assert len(evidence.strict_fingerprint) == 64

    missing_check = evidence.model_dump(mode="python", round_trip=True)
    missing_check["checks"] = missing_check["checks"][:-1]
    with pytest.raises(ValidationError, match="exact strict check set"):
        PostgresPreflightEvidence.model_validate(missing_check)

    failed_check = evidence.model_dump(mode="python", round_trip=True)
    failed_check["checks"][0]["passed"] = False
    with pytest.raises(ValidationError, match="failed mandatory check"):
        PostgresPreflightEvidence.model_validate(failed_check)

    wrong_wal_level = evidence.model_dump(mode="python", round_trip=True)
    wrong_wal_level["wal_level"] = "replica"
    with pytest.raises(ValidationError, match="wal_level=logical"):
        PostgresPreflightEvidence.model_validate(wrong_wal_level)

    wrong_report_hash = evidence.model_dump(mode="python", round_trip=True)
    wrong_report_hash["report_fingerprint"] = "f" * 64
    with pytest.raises(ValidationError, match="report fingerprint"):
        PostgresPreflightEvidence.model_validate(wrong_report_hash)


def test_preflight_evidence_rejects_bad_fields_and_mismatched_report() -> None:
    with pytest.raises(ValidationError, match="must not be empty"):
        PostgresPreflightFact(code=" ", passed=True, severity="error")

    evidence = _preflight_evidence()
    for field, value, message in (
        ("source_name", "bad\x00name", "identity values"),
        ("connector_name", "", "connector_name"),
        ("identity_fingerprint", "ABC", "lowercase SHA-256"),
        ("endpoint_fingerprint", "ABC", "endpoint fingerprint"),
    ):
        payload = evidence.model_dump(mode="python", round_trip=True)
        payload[field] = value
        with pytest.raises(ValidationError, match=message):
            PostgresPreflightEvidence.model_validate(payload)

    mismatched = replace(_preflight_report(), source_table="public.other_orders")
    with pytest.raises(ValueError, match="does not match"):
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_cdc",
            config=_CDC_CONFIG,
            report=mismatched,
        )

    missing_identity = replace(_preflight_report(), observed_identity=None)
    with pytest.raises(ValueError, match="physical PostgreSQL identity"):
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_cdc",
            config=_CDC_CONFIG,
            report=missing_identity,
        )

    failed = replace(
        _preflight_report(),
        checks=(
            replace(_preflight_report().checks[0], passed=False),
            *_preflight_report().checks[1:],
        ),
    )
    with pytest.raises(ReplicationPreconditionError):
        PostgresPreflightEvidence.from_report(
            source_name="orders_input",
            connector_name="orders_cdc",
            config=_CDC_CONFIG,
            report=failed,
        )


def test_deployment_admission_binds_one_causal_backend_and_terminal_result() -> None:
    backend_identity = BackendPipelineIdentity(_BACKEND_ID, 1)
    admission = DeploymentAdmission(
        apply_required=True,
        operation_id=_OPERATION_ID,
        operation_kind=DeploymentOperationKind.APPLY,
    )

    admission.record_backend_identity(backend_identity)
    admission.record_backend_identity(backend_identity)
    admission.poison_if_aborted()
    result = _deployment_result()
    admission.record_terminal_result(result)
    admission.record_terminal_result(result)

    assert admission.target_backend_identity == backend_identity
    assert admission.terminal_result == result
    assert admission.idempotent_transition is None
    assert admission._poison_on_abort is True

    with pytest.raises(DeploymentLedgerError, match="unsupported type"):
        admission.record_backend_identity(object())  # type: ignore[arg-type]
    with pytest.raises(DeploymentLedgerError, match="more than once"):
        admission.record_backend_identity(BackendPipelineIdentity(_OTHER_BACKEND_ID, 1))
    with pytest.raises(DeploymentLedgerError, match="wrong operation"):
        admission.record_terminal_result(_deployment_result(operation_id=str(UUID(int=7))))
    with pytest.raises(DeploymentLedgerError, match="more than once"):
        admission.record_terminal_result(_deployment_result(deployment_identity="b" * 64))


def test_idempotent_admission_authenticates_transition_and_noop_result() -> None:
    backend_identity = BackendPipelineIdentity(_BACKEND_ID, 1)
    manifest_hash = "a" * 64
    admission = DeploymentAdmission(
        apply_required=False,
        current_generation=1,
        current_manifest_hash=manifest_hash,
        current_postgres_pipeline_ids=(11, 22),
        current_backend_identity=backend_identity,
    )
    transition = DeploymentTransition(
        operation_kind=DeploymentOperationKind.APPLY,
        phase=DeploymentPhase.SERVING,
        checkpoint=None,
        operation_id=_OPERATION_ID,
        owner_epoch=3,
        state_epoch=4,
        source_generation=1,
        source_manifest_hash=manifest_hash,
        source_postgres_pipeline_ids=(11, 22),
        target_generation=1,
        target_manifest_hash=manifest_hash,
        target_postgres_pipeline_ids=(11, 22),
        source_backend_identity=backend_identity,
        target_backend_identity=backend_identity,
    )
    result = _deployment_result(applied=False)

    admission.record_idempotent_terminal_result(transition, result)
    admission.record_idempotent_terminal_result(transition, result)

    assert admission.idempotent_transition == transition
    assert admission.terminal_result == result

    with pytest.raises(DeploymentLedgerError, match="inconsistent"):
        admission.record_idempotent_terminal_result(
            replace(transition, phase=DeploymentPhase.APPLYING),
            result,
        )
    with pytest.raises(DeploymentLedgerError, match="inconsistent"):
        DeploymentAdmission(
            apply_required=False,
            current_generation=1,
            current_manifest_hash=manifest_hash,
            current_postgres_pipeline_ids=(11, 22),
            current_backend_identity=backend_identity,
        ).record_idempotent_terminal_result(
            transition,
            _deployment_result(applied=True),
        )
    with pytest.raises(DeploymentLedgerError, match="more than once"):
        admission.record_idempotent_terminal_result(
            transition,
            _deployment_result(deployment_identity="b" * 64, applied=False),
        )


def test_inactive_admission_cannot_record_external_work() -> None:
    admission = DeploymentAdmission(apply_required=False)

    with pytest.raises(DeploymentLedgerError, match="idempotent admission"):
        admission.record_backend_identity(BackendPipelineIdentity(_BACKEND_ID, 1))
    with pytest.raises(DeploymentLedgerError, match="active apply admission"):
        admission.poison_if_aborted()
    with pytest.raises(DeploymentLedgerError, match="active apply admission"):
        admission.record_terminal_result(_deployment_result())


def _unchecked_program_with_connector(program: Any, **updates: Any) -> Any:
    connector = BaseModel.model_copy(program.connectors[0], update=updates)
    return BaseModel.model_copy(program, update={"connectors": (connector,)})


def _connector_payload(**config_updates: Any) -> dict[str, Any]:
    config = {
        "uri": _CDC_CONFIG.uri,
        "publication": _CDC_CONFIG.publication,
        "source_table": _CDC_CONFIG.normalized_source_table,
    }
    config.update(config_updates)
    return {
        "name": "orders_cdc",
        "transport": {"name": "postgres_cdc_input", "config": config},
    }


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (
            {"name": "orders_cdc", "transport": {"name": "postgres_cdc_input", "config": []}},
            "config is not an object",
        ),
        (_connector_payload(source_table=None), "identity is incomplete"),
        (
            {**_connector_payload(), "name": 7},
            "connector name is invalid",
        ),
        (_connector_payload(ssl_ca_pem=7), "TLS configuration is invalid"),
        (_connector_payload(ssl_ca_location=7), "TLS configuration is invalid"),
        (
            _connector_payload(uri="postgresql://user:secret@db/orders?sslmode=require"),
            "configuration is invalid",
        ),
    ],
)
def test_native_connector_trust_boundary_rejects_unvalidated_payloads(
    payload: dict[str, Any],
    message: str,
) -> None:
    program = _native_program()
    malformed = _unchecked_program_with_connector(program, config=payload)

    with pytest.raises(ValueError, match=message) as raised:
        controller_module._native_postgres_bindings(malformed)

    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None


def test_native_connector_must_be_attached_to_a_source_relation() -> None:
    malformed = _unchecked_program_with_connector(
        _native_program(),
        relation_kind=RelationKind.VIEW,
    )

    with pytest.raises(ValueError, match="source tables"):
        controller_module._native_postgres_bindings(malformed)


def test_v1_program_admission_rechecks_unvalidated_provenance_and_bindings() -> None:
    program = _native_program()

    uninspectable = BaseModel.model_copy(program, update={"source_schema_inspectable": False})
    with pytest.raises(ValueError, match="inspectable source metadata"):
        controller_module._v1_native_postgres_bindings(uninspectable)

    unbound = _unchecked_program_with_connector(program, relation_name="other_input")
    with pytest.raises(ValueError, match="not bound to a declared source"):
        controller_module._v1_native_postgres_bindings(unbound)

    payload = thaw_json(program.connectors[0].config)
    payload["name"] = ""
    unnamed = _unchecked_program_with_connector(program, config=payload)
    with pytest.raises(ValueError, match="non-empty name"):
        controller_module._v1_native_postgres_bindings(unnamed)

    disconnected = BaseModel.model_copy(program, update={"connectors": ()})
    with pytest.raises(ValueError, match="exactly one source connector"):
        controller_module._v1_native_postgres_bindings(disconnected)

    changed_source = BaseModel.model_copy(
        program.sources[0],
        update={"postgres_source_table": "other_orders"},
    )
    mismatched = BaseModel.model_copy(program, update={"sources": (changed_source,)})
    with pytest.raises(ValueError, match="provenance does not match"):
        controller_module._v1_native_postgres_bindings(mismatched)


def test_v1_program_admission_rejects_duplicate_physical_cdc_identity() -> None:
    program = _native_program(
        _native_source(),
        _native_source(name="orders_copy", connector_name="orders_copy_cdc"),
    )

    with pytest.raises(ValueError, match="distinct Feldera ETL pipeline identities"):
        controller_module._v1_native_postgres_bindings(program)


class _ScalarResult:
    def __init__(self, value: bool) -> None:
        self.value = value

    def scalar_one(self) -> bool:
        return self.value


class _AdvisoryConnection:
    def __init__(self) -> None:
        self.transaction = False
        self.commits = 0
        self.rollbacks = 0
        self.statements: list[str] = []

    def in_transaction(self) -> bool:
        return self.transaction

    def execute(self, statement: Any, _parameters: dict[str, int]) -> _ScalarResult:
        self.statements.append(str(statement))
        return _ScalarResult(True)

    def commit(self) -> None:
        self.commits += 1
        self.transaction = False

    def rollback(self) -> None:
        self.rollbacks += 1
        self.transaction = False


class _Connectable:
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    @contextmanager
    def connect(self) -> Any:
        yield self.connection


def test_advisory_lock_returns_idle_connection_and_cleans_body_transaction() -> None:
    connection = _AdvisoryConnection()
    lock = PostgresAdvisoryLock(_Connectable(connection))

    with lock.acquire_connection("orders") as locked:
        assert locked is connection
        connection.transaction = True

    assert connection.rollbacks == 1
    assert connection.commits == 2
    assert "pg_try_advisory_lock" in connection.statements[0]
    assert "pg_advisory_unlock" in connection.statements[1]


def test_advisory_lock_invalidation_is_best_effort() -> None:
    class _BrokenInvalidation:
        def invalidate(self) -> None:
            raise RuntimeError("driver invalidation failed")

    PostgresAdvisoryLock._invalidate_connection(_BrokenInvalidation())


def test_postgres_ledger_binding_and_names_preserve_custom_control_schema() -> None:
    ledger = PostgresDeploymentLedger(
        object(),
        schema="control plane",
        table="heads",
        ownership_table="owners",
        operations_table="operations",
        receipts_table="receipts",
        metadata_table="metadata",
    )
    connection = _CleanupConnection()
    connection.active = False

    bound = ledger._bound_to_connection(connection)

    assert ledger.schema_version == controller_module.CONTROL_SCHEMA_VERSION
    assert ledger.qualified_table == '"control plane"."heads"'
    assert ledger.qualified_ownership_table == '"control plane"."owners"'
    assert ledger.qualified_operations_table == '"control plane"."operations"'
    assert ledger.qualified_receipts_table == '"control plane"."receipts"'
    assert ledger.qualified_metadata_table == '"control plane"."metadata"'
    assert ledger.qualified_revisions_table == '"control plane"."heads_revisions"'
    assert isinstance(bound.connectable, controller_module._BorrowedSyncConnectable)
    assert bound.schema == ledger.schema
    assert bound.ownership_table == ledger.ownership_table

    connection.active = True
    with pytest.raises(DeploymentLedgerError, match="idle connection"):
        ledger._bound_to_connection(connection)


@contextmanager
def _lease() -> Any:
    yield


class _MinimalLock:
    def acquire(self, _pipeline_name: str) -> Any:
        return _lease()

    def acquire_shared(self, _pipeline_name: str) -> Any:
        return _lease()


class _TransitionLedger:
    def __init__(self, transition: DeploymentTransition | None = None) -> None:
        self.transition = transition

    def inspect_transition(self, _pipeline_name: str) -> DeploymentTransition | None:
        return self.transition


def _controller(
    *,
    lock: Any | None = None,
    ledger: Any | None = None,
    resolver: Any | None = None,
    backend: Any | None = None,
) -> DeploymentController:
    return DeploymentController(
        backend=object() if backend is None else backend,
        lock=_MinimalLock() if lock is None else lock,
        ledger=_TransitionLedger() if ledger is None else ledger,
        expected_sdk_version="0.324.0",
        deployment_identity_key=_DEPLOYMENT_KEY,
        source_schema_inspector=lambda manifest: manifest.program.source_schema_fingerprint,
        postgres_preflight_connection_resolver=resolver,
    )


def test_controller_recovery_read_rejects_invalid_name_and_inactive_authority() -> None:
    controller = _controller()
    with pytest.raises(ControllerCompatibilityError, match=r"1\.\.255"):
        controller.inspect_transition("bad\nname")

    inactive = DeploymentTransition(
        operation_kind=DeploymentOperationKind.APPLY,
        phase=DeploymentPhase.SERVING,
        checkpoint=None,
        operation_id=_OPERATION_ID,
        owner_epoch=1,
        state_epoch=1,
        source_generation=1,
        source_manifest_hash="a" * 64,
        source_postgres_pipeline_ids=(),
        target_generation=1,
        target_manifest_hash="a" * 64,
        target_postgres_pipeline_ids=(),
        source_backend_identity=BackendPipelineIdentity(_BACKEND_ID, 1),
    )
    controller = _controller(ledger=_TransitionLedger(inactive))
    with pytest.raises(controller_module.ControllerDriftError, match="invalid recovery authority"):
        controller.inspect_transition("orders")


def test_controller_rejects_deferred_reads_before_any_backend_access() -> None:
    def lazy_rows() -> Any:
        yield {"id": 1}

    with pytest.raises(ControllerCompatibilityError, match="synchronous"):
        _controller().execute_for_manifest(_manifest(), lazy_rows)


def test_controller_requires_bound_control_methods_for_shared_connectable() -> None:
    marker = object()

    class _SameLock(_MinimalLock):
        connectable = marker

    class _SameLedger(_TransitionLedger):
        connectable = marker

    controller = _controller(lock=_SameLock(), ledger=_SameLedger())
    with (
        pytest.raises(ControllerCompatibilityError, match="connection-bound lock"),
        controller._exclusive_lock("orders"),
    ):
        pass

    with pytest.raises(ControllerCompatibilityError, match="does not expose missing"):
        controller._ledger_method("missing", None)


def test_controller_groups_connector_state_and_redacts_resolver_failures() -> None:
    assert _controller()._postgres_state_groups_for_configs(()) == ()
    with pytest.raises(ControllerCompatibilityError, match="trusted connection resolver"):
        _controller()._postgres_state_groups_for_configs((_CDC_CONFIG,))

    def fail_with_secret(_config: PostgresCDCConfig) -> Any:
        raise RuntimeError("postgresql://admin:secret@db/orders")

    with pytest.raises(ControllerCompatibilityError) as raised:
        _controller(resolver=fail_with_secret)._postgres_state_groups_for_configs((_CDC_CONFIG,))
    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None


def test_manifest_and_result_models_reject_incomplete_compatibility_identity() -> None:
    with pytest.raises(ValidationError, match="compatibility versions"):
        DeploymentManifest.create(
            deployment_identity_key=_DEPLOYMENT_KEY,
            generation=1,
            program=_plain_program(),
            runtime_identity=_RUNTIME_IDENTITY,
            sdk_version=" ",
            alpha_accepted=True,
        )

    payload = _deployment_result().model_dump(mode="python", round_trip=True)
    payload["backend_pipeline_version"] = None
    with pytest.raises(ValidationError, match="provided together"):
        DeploymentResult.model_validate(payload)


class _MappingRows:
    def __init__(self, *, one: Any = None, all_rows: tuple[Any, ...] = ()) -> None:
        self._one = one
        self._all = all_rows

    def mappings(self) -> _MappingRows:
        return self

    def one_or_none(self) -> Any:
        return self._one

    def all(self) -> tuple[Any, ...]:
        return self._all


class _LedgerReadConnection:
    def __init__(self, *, row: Any, ownership: tuple[Any, ...] = ()) -> None:
        self._results = iter(
            (
                _MappingRows(one=row),
                _MappingRows(all_rows=ownership),
            )
        )

    def execute(self, _statement: Any, _parameters: dict[str, str]) -> _MappingRows:
        return next(self._results)


def test_readable_ledger_reports_absence_missing_identity_and_decommission() -> None:
    ownership = ({"pipeline_id": 7, "generation": 1, "manifest_hash": "a" * 64},)
    absent = PostgresDeploymentLedgerReader(
        _Connectable(_LedgerReadConnection(row=None, ownership=ownership))
    ).read("orders")
    assert absent.state is LedgerObservationState.ABSENT
    assert absent.postgres_ownership[0].pipeline_id == 7

    missing_identity = PostgresDeploymentLedgerReader(
        _Connectable(
            _LedgerReadConnection(
                row={
                    "generation": 1,
                    "manifest_hash": "a" * 64,
                    "backend_pipeline_id": None,
                    "backend_pipeline_version": None,
                    "decommissioned": False,
                    "applied_at": datetime.now(UTC),
                }
            )
        )
    ).read("orders")
    assert missing_identity.state is LedgerObservationState.UNAVAILABLE
    assert missing_identity.reason_code == "LEDGER_BACKEND_IDENTITY_MISSING"

    complete_row = {
        "generation": 1,
        "manifest_hash": "a" * 64,
        "backend_pipeline_id": _BACKEND_ID,
        "backend_pipeline_version": 1,
        "decommissioned": True,
        "applied_at": datetime.now(UTC),
    }
    decommissioned = PostgresDeploymentLedgerReader(
        _Connectable(_LedgerReadConnection(row=complete_row))
    ).read("orders")
    assert decommissioned.state is LedgerObservationState.DECOMMISSIONED
    assert decommissioned.record is not None
    assert decommissioned.record.backend_pipeline_id == _BACKEND_ID


def test_readable_ledger_normalizes_database_failure() -> None:
    class _FailingConnectable:
        @contextmanager
        def connect(self) -> Any:
            raise RuntimeError("postgresql://admin:secret@db/orders")
            yield

    observation = PostgresDeploymentLedgerReader(_FailingConnectable()).read("orders")

    assert observation.state is LedgerObservationState.UNAVAILABLE
    assert observation.reason_code == "LEDGER_READ_FAILED"
    assert "secret" not in repr(observation)


def _record(
    manifest: DeploymentManifest,
    *,
    generation: int | None = None,
    manifest_hash: str | None = None,
    backend_id: str = _BACKEND_ID,
    backend_version: int = 1,
) -> DeploymentLedgerRecord:
    return DeploymentLedgerRecord(
        generation=manifest.generation if generation is None else generation,
        manifest_hash=manifest.manifest_hash if manifest_hash is None else manifest_hash,
        backend_pipeline_id=backend_id,
        backend_pipeline_version=backend_version,
        applied_at=datetime.now(UTC),
    )


def _backend_observation(
    manifest: DeploymentManifest,
    *,
    exists: bool = True,
    state: PipelineState = PipelineState.STOPPED,
    program_state: ProgramState | None = ProgramState.SUCCESS,
    program_hash: str | None = None,
    backend_id: str = _BACKEND_ID,
    backend_version: int = 1,
    has_error: bool = False,
) -> BackendInspection:
    return BackendInspection(
        exists=exists,
        state=state,
        program_state=program_state,
        program_hash=manifest.program_identity if program_hash is None else program_hash,
        backend_pipeline_id=backend_id,
        backend_pipeline_version=backend_version,
        has_error=has_error,
    )


def _reconcile(
    manifest: DeploymentManifest,
    ledger: DeploymentLedgerObservation,
    backend: BackendInspection | None,
) -> tuple[DeploymentDisposition, list[InspectionReason]]:
    reasons: list[InspectionReason] = []
    disposition = DeploymentInspector._reconcile(
        manifest,
        ledger=ledger,
        backend=backend,
        reasons=reasons,
    )
    return disposition, reasons


def test_reconciliation_handles_absent_unavailable_and_decommissioned_state() -> None:
    manifest = _manifest()
    absent = DeploymentLedgerObservation(state=LedgerObservationState.ABSENT)

    assert _reconcile(manifest, absent, None) == (
        DeploymentDisposition.BLOCKED,
        [InspectionReason.BACKEND_UNAVAILABLE],
    )
    assert _reconcile(manifest, absent, BackendInspection(exists=False)) == (
        DeploymentDisposition.APPLY,
        [InspectionReason.APPLY_ABSENT],
    )
    assert _reconcile(manifest, absent, _backend_observation(manifest)) == (
        DeploymentDisposition.DRIFT,
        [InspectionReason.BACKEND_UNTRACKED],
    )

    orphaned = DeploymentLedgerObservation(
        state=LedgerObservationState.ABSENT,
        postgres_ownership=(
            PostgresCDCOwnershipRecord(
                pipeline_id=7,
                generation=1,
                manifest_hash=manifest.manifest_hash,
            ),
        ),
    )
    assert _reconcile(manifest, orphaned, BackendInspection(exists=False))[0] is (
        DeploymentDisposition.DRIFT
    )

    unavailable = DeploymentLedgerObservation(
        state=LedgerObservationState.UNAVAILABLE,
        reason_code="LEDGER_READ_FAILED",
    )
    assert _reconcile(manifest, unavailable, _backend_observation(manifest))[0] is (
        DeploymentDisposition.BLOCKED
    )

    decommissioned = DeploymentLedgerObservation(
        state=LedgerObservationState.DECOMMISSIONED,
        record=_record(manifest),
    )
    assert _reconcile(manifest, decommissioned, BackendInspection(exists=False)) == (
        DeploymentDisposition.STALE,
        [InspectionReason.PIPELINE_DECOMMISSIONED],
    )


def test_reconciliation_rejects_ownership_generation_and_backend_drift() -> None:
    manifest = _manifest()
    record = _record(manifest)
    backend = _backend_observation(manifest)

    inconsistent_ownership = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=record,
        postgres_ownership=(
            PostgresCDCOwnershipRecord(
                pipeline_id=7,
                generation=2,
                manifest_hash=record.manifest_hash,
            ),
        ),
    )
    assert _reconcile(manifest, inconsistent_ownership, backend)[1] == [
        InspectionReason.CDC_OWNERSHIP_DRIFT
    ]

    expected_mismatch = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=record,
        postgres_ownership=(
            PostgresCDCOwnershipRecord(
                pipeline_id=7,
                generation=record.generation,
                manifest_hash=record.manifest_hash,
            ),
        ),
    )
    assert _reconcile(manifest, expected_mismatch, backend)[1] == [
        InspectionReason.CDC_OWNERSHIP_DRIFT
    ]

    conflict = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=_record(manifest, manifest_hash="f" * 64),
    )
    assert _reconcile(manifest, conflict, backend)[0] is DeploymentDisposition.CONFLICT

    stale = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=_record(manifest, generation=2, manifest_hash="f" * 64),
    )
    assert _reconcile(manifest, stale, backend)[0] is DeploymentDisposition.STALE

    exact_ledger = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=record,
    )
    assert _reconcile(manifest, exact_ledger, BackendInspection(exists=False))[1] == [
        InspectionReason.BACKEND_MISSING
    ]
    assert _reconcile(
        manifest,
        exact_ledger,
        _backend_observation(manifest, state=PipelineState.FAILED),
    )[1] == [InspectionReason.BACKEND_STATE_UNUSABLE]
    assert _reconcile(
        manifest,
        exact_ledger,
        _backend_observation(manifest, program_hash="f" * 64),
    )[1] == [InspectionReason.BACKEND_PROGRAM_DRIFT]
    assert _reconcile(
        manifest,
        exact_ledger,
        _backend_observation(manifest, backend_version=2),
    )[1] == [InspectionReason.LEDGER_BACKEND_DRIFT]
    assert _reconcile(manifest, exact_ledger, backend) == (
        DeploymentDisposition.NOOP,
        [InspectionReason.EXACT_DEPLOYMENT],
    )


def test_reconciliation_new_generation_accepts_only_causally_reassertable_backend() -> None:
    desired = _manifest(generation=2)
    previous = _manifest(generation=1)
    ledger = DeploymentLedgerObservation(
        state=LedgerObservationState.PRESENT,
        record=_record(previous),
    )

    unchanged = _backend_observation(desired, program_hash=previous.program_identity)
    assert _reconcile(desired, ledger, unchanged) == (
        DeploymentDisposition.APPLY,
        [InspectionReason.APPLY_ABSENT],
    )

    exact_uncertain_target = _backend_observation(desired, backend_version=2)
    assert _reconcile(desired, ledger, exact_uncertain_target)[0] is DeploymentDisposition.APPLY

    unrelated = _backend_observation(
        desired,
        program_hash="f" * 64,
        backend_id=_OTHER_BACKEND_ID,
        backend_version=2,
    )
    assert _reconcile(desired, ledger, unrelated) == (
        DeploymentDisposition.DRIFT,
        [InspectionReason.LEDGER_BACKEND_DRIFT],
    )
