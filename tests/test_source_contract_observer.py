from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import pytest
from pydantic import ValidationError

import pgviewkit.observer as observer_module
from pgviewkit.models import ColumnSpec, ConnectorConfig, SourceTable
from pgviewkit.observer import (
    NullOperationObserver,
    OperationAction,
    OperationEvent,
    OperationOutcome,
    OperationSpan,
    emit_operation_event,
    observe_operation,
)
from pgviewkit.source_contract import (
    CompiledSourceContract,
    ContractColumn,
    ContractCompatibility,
    SourceChangeKind,
    compile_source_contracts,
    diff_source_contracts,
    source_contract_fingerprint,
)

_PASSWORD = "transport-password-do-not-retain"
_HOST = "source-db.internal.example"
_ROLE = "replication_role_do_not_retain"
_QUERY_SECRET = "query-value-do-not-retain"
_PEM = "-----BEGIN CERTIFICATE-----\nTLS-MATERIAL-DO-NOT-RETAIN\n-----END CERTIFICATE-----"
_TLS_PATH = "/secret/tls/ca-do-not-retain.pem"
_RAW_DEFAULT = "'default-value-do-not-retain'"
_EXTRA_SECRET = "extra-config-value-do-not-retain"
_SECRET_FRAGMENTS = (
    _PASSWORD,
    _HOST,
    _ROLE,
    _QUERY_SECRET,
    _PEM,
    "TLS-MATERIAL-DO-NOT-RETAIN",
    _TLS_PATH,
    _RAW_DEFAULT,
    _EXTRA_SECRET,
    "postgresql://",
)


def _connector(
    *,
    name: str = "customer_cdc",
    database: str = "music",
    schema: str = "public",
    table: str = "customer",
    publication: str = "customer_publication",
    password: str = _PASSWORD,
    host: str = _HOST,
    role: str = _ROLE,
    pem: str = _PEM,
    tls_path: str = _TLS_PATH,
) -> ConnectorConfig:
    return ConnectorConfig(
        name=name,
        transport="postgres_cdc_input",
        config={
            "uri": f"postgresql://{role}:{password}@{host}/{database}",
            "publication": publication,
            "source_table": f"{schema}.{table}",
            "ssl_ca_pem": pem,
            "ssl_ca_location": tls_path,
            "client_secret": _EXTRA_SECRET,
        },
    )


def _source(
    *,
    name: str = "Customer",
    database: str = "music",
    schema: str = "public",
    table: str = "customer",
    publication: str = "customer_publication",
    connector_name: str = "customer_cdc",
    columns: tuple[ColumnSpec, ...] | None = None,
    primary_key: tuple[str, ...] = ("id",),
    materialized: bool = True,
    connector: ConnectorConfig | None = None,
) -> SourceTable:
    return SourceTable(
        name=name,
        columns=columns
        or (
            ColumnSpec(name="id", sql_type="BIGINT", nullable=False),
            ColumnSpec(
                name="display_name",
                sql_type="VARCHAR(80)",
                nullable=False,
                default_sql=_RAW_DEFAULT,
            ),
            ColumnSpec(name="region", sql_type="VARCHAR(20)", nullable=True),
        ),
        primary_key=primary_key,
        connectors=(
            connector
            or _connector(
                name=connector_name,
                database=database,
                schema=schema,
                table=table,
                publication=publication,
            ),
        ),
        materialized=materialized,
        postgres_source_schema=schema,
        postgres_source_table=table,
        description="description-value-do-not-retain",
    )


def _contract(**source_kwargs: Any) -> CompiledSourceContract:
    return compile_source_contracts((_source(**source_kwargs),))[0]


def _copy_contract(
    contract: CompiledSourceContract,
    **updates: Any,
) -> CompiledSourceContract:
    payload = contract.model_dump(
        mode="python",
        exclude={"fingerprint"},
        round_trip=True,
    )
    payload.update(updates)
    return CompiledSourceContract.model_validate(payload)


def _copy_column(column: ContractColumn, **updates: Any) -> ContractColumn:
    payload = column.model_dump(mode="python", round_trip=True)
    payload.update(updates)
    return ContractColumn.model_validate(payload)


def _replace_column(
    contract: CompiledSourceContract,
    name: str,
    **updates: Any,
) -> CompiledSourceContract:
    columns = tuple(
        _copy_column(column, **updates) if column.name == name else column
        for column in contract.columns
    )
    return _copy_contract(contract, columns=columns)


def _change_kinds(
    before: tuple[CompiledSourceContract, ...],
    after: tuple[CompiledSourceContract, ...],
) -> tuple[SourceChangeKind, ...]:
    return tuple(change.kind for change in diff_source_contracts(before, after).changes)


def _event(**updates: Any) -> OperationEvent:
    values: dict[str, Any] = {
        "pipeline_name": "customer_pipeline",
        "generation": 3,
        "action": OperationAction.INSPECT,
        "outcome": OperationOutcome.SUCCEEDED,
        "duration_ms": 4,
        "state": "running",
        "disposition": "noop",
        "reason_code": "EXACT_DEPLOYMENT",
        "runtime_identity_fingerprint": "a" * 64,
    }
    values.update(updates)
    return OperationEvent(**values)


def test_contract_is_deterministic_immutable_and_contains_only_safe_identity() -> None:
    first = _contract()
    second = _contract()

    assert first == second
    assert first.fingerprint == second.fingerprint
    assert first.source_name == "Customer"
    assert first.connector_name == "customer_cdc"
    assert first.database == "music"
    assert first.schema_name == "public"
    assert first.table == "customer"
    assert first.publication == "customer_publication"
    assert len(first.endpoint_fingerprint) == 64
    assert first.columns[0].primary_key_position == 0
    assert first.columns[1].has_default is True
    assert not hasattr(first.columns[1], "default_fingerprint")

    with pytest.raises(ValidationError, match="frozen"):
        first.database = "other"

    exposed = repr(first) + first.model_dump_json()
    for secret in _SECRET_FRAGMENTS:
        assert secret not in exposed


def test_contract_fingerprint_excludes_every_executable_connector_secret() -> None:
    first = _contract()
    changed_transport = _source(
        connector=_connector(
            password="different-password",
            role="different_role",
            pem="-----BEGIN CERTIFICATE-----\nDIFFERENT\n-----END CERTIFICATE-----",
            tls_path="/another/private/ca.pem",
        )
    )
    second = compile_source_contracts((changed_transport,))[0]

    assert second == first
    assert second.fingerprint == first.fingerprint
    assert source_contract_fingerprint((second,)) == source_contract_fingerprint((first,))


def test_contract_tracks_only_default_presence_not_default_expression() -> None:
    before = _contract()
    changed_expression_columns = (
        ColumnSpec(name="id", sql_type="BIGINT", nullable=False),
        ColumnSpec(
            name="display_name",
            sql_type="VARCHAR(80)",
            nullable=False,
            default_sql="'another-raw-default-do-not-retain'",
        ),
        ColumnSpec(name="region", sql_type="VARCHAR(20)", nullable=True),
    )
    changed_expression = _contract(columns=changed_expression_columns)
    removed_default_columns = (
        ColumnSpec(name="id", sql_type="BIGINT", nullable=False),
        ColumnSpec(
            name="display_name",
            sql_type="VARCHAR(80)",
            nullable=False,
        ),
        ColumnSpec(name="region", sql_type="VARCHAR(20)", nullable=True),
    )
    removed_default = _contract(columns=removed_default_columns)
    diff = diff_source_contracts((before,), (removed_default,))

    assert changed_expression == before
    assert changed_expression.fingerprint == before.fingerprint
    assert before.fingerprint != removed_default.fingerprint
    assert _change_kinds((before,), (removed_default,)) == (
        SourceChangeKind.COLUMN_DEFAULT_CHANGED,
    )
    assert diff.compatibility is ContractCompatibility.RECOMPILE
    exposed = (
        before.model_dump_json()
        + changed_expression.model_dump_json()
        + removed_default.model_dump_json()
        + diff.model_dump_json()
    )
    assert _RAW_DEFAULT not in exposed
    assert "another-raw-default-do-not-retain" not in exposed


def test_contract_collection_order_does_not_affect_order_or_fingerprint() -> None:
    alpha_source = _source(name="Alpha", table="alpha", connector_name="alpha_cdc")
    beta_source = _source(name="beta", table="beta", connector_name="beta_cdc")

    forward = compile_source_contracts((beta_source, alpha_source))
    reverse = compile_source_contracts((alpha_source, beta_source))

    assert tuple(item.source_name for item in forward) == ("Alpha", "beta")
    assert forward == reverse
    assert source_contract_fingerprint(forward) == source_contract_fingerprint(reverse)
    assert diff_source_contracts(forward, reverse).changes == ()


@pytest.mark.parametrize(
    ("column", "message"),
    [
        (
            {
                "name": "id",
                "sql_type": "BIGINT",
                "nullable": False,
                "primary_key_position": None,
                "has_default": True,
                "default_fingerprint": None,
            },
            "Extra inputs are not permitted",
        ),
        (
            {
                "name": "id",
                "sql_type": "BIGINT",
                "nullable": True,
                "primary_key_position": 0,
                "has_default": False,
            },
            "cannot be nullable",
        ),
    ],
)
def test_contract_column_rejects_inconsistent_shapes(
    column: dict[str, Any],
    message: str,
) -> None:
    with pytest.raises(ValidationError, match=message):
        ContractColumn(**column)


def test_contract_rejects_duplicate_columns_and_invalid_key_positions() -> None:
    base = _contract()
    duplicate = _copy_column(base.columns[0], name="ID")
    with pytest.raises(ValidationError, match="unique ignoring case"):
        _copy_contract(base, columns=(base.columns[0], duplicate))

    misplaced = _copy_column(base.columns[0], primary_key_position=1)
    with pytest.raises(ValidationError, match="unique and contiguous"):
        _copy_contract(base, columns=(misplaced, *base.columns[1:]))


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (
            SourceTable(name="Opaque", ddl='CREATE TABLE "Opaque" ("id" BIGINT)'),
            "structured source",
        ),
        (
            SourceTable(
                name="NoIdentity",
                columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
                primary_key=("id",),
                connectors=(_connector(),),
            ),
            "missing its PostgreSQL relation identity",
        ),
        (
            SourceTable(
                name="NoConnector",
                columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
                primary_key=("id",),
                postgres_source_schema="public",
                postgres_source_table="customer",
            ),
            "exactly one",
        ),
        (
            SourceTable(
                name="UnnamedConnector",
                columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
                primary_key=("id",),
                connectors=(
                    ConnectorConfig(
                        transport="postgres_cdc_input",
                        config=_connector().config,
                    ),
                ),
                postgres_source_schema="public",
                postgres_source_table="customer",
            ),
            "explicit name",
        ),
        (
            SourceTable(
                name="OtherTransport",
                columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
                primary_key=("id",),
                connectors=(
                    ConnectorConfig(
                        name="other",
                        transport="unsupported_input",
                    ),
                ),
                postgres_source_schema="public",
                postgres_source_table="customer",
            ),
            "native PostgreSQL CDC only",
        ),
        (
            SourceTable(
                name="MixedConnectors",
                columns=(ColumnSpec(name="id", sql_type="BIGINT", nullable=False),),
                primary_key=("id",),
                connectors=(
                    _connector(),
                    ConnectorConfig(
                        name="other",
                        transport="unsupported_input",
                        config={"private_value": _EXTRA_SECRET},
                    ),
                ),
                postgres_source_schema="public",
                postgres_source_table="customer",
            ),
            "exactly one",
        ),
    ],
)
def test_contract_fails_closed_for_opaque_or_non_native_sources(
    source: SourceTable,
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message) as error:
        compile_source_contracts((source,))

    exposed = str(error.value) + repr(error.value)
    for secret in _SECRET_FRAGMENTS:
        assert secret not in exposed


def test_contract_invalid_connector_error_is_redacted() -> None:
    secret_uri = (
        f"not-a-valid-uri:{_ROLE}:{_PASSWORD}@{_HOST}/{_QUERY_SECRET}?private={_EXTRA_SECRET}"
    )
    source = _source(
        connector=ConnectorConfig(
            name="customer_cdc",
            transport="postgres_cdc_input",
            config={
                "uri": secret_uri,
                "publication": "customer_publication",
                "source_table": "public.customer",
                "ssl_ca_pem": _PEM,
            },
        )
    )

    with pytest.raises(ValueError, match="details redacted") as error:
        compile_source_contracts((source,))

    exposed = str(error.value) + repr(error.value)
    assert secret_uri not in exposed
    for secret in _SECRET_FRAGMENTS:
        assert secret not in exposed


@pytest.mark.parametrize(
    "uri",
    [
        (f"postgresql://{_ROLE}:{_PASSWORD}@{_HOST}/music?application_name={_QUERY_SECRET}"),
        f"postgresql://replication%5Frole:{_PASSWORD}@{_HOST}/music",
        f"postgresql://{_ROLE}:transport%2Dpassword@{_HOST}/music",
    ],
)
def test_contract_rejects_noncanonical_or_query_bearing_connector_uris(
    uri: str,
) -> None:
    source = _source(
        connector=ConnectorConfig(
            name="customer_cdc",
            transport="postgres_cdc_input",
            config={
                "uri": uri,
                "publication": "customer_publication",
                "source_table": "public.customer",
            },
        )
    )

    with pytest.raises(ValueError, match="details redacted") as error:
        compile_source_contracts((source,))

    assert uri not in str(error.value) + repr(error.value)


def test_relation_identity_mismatch_error_contains_no_connector_details() -> None:
    source = _source(
        connector=_connector(table="other_table"),
    )

    with pytest.raises(ValueError, match="registered source relation differs") as error:
        compile_source_contracts((source,))

    exposed = str(error.value) + repr(error.value)
    for secret in _SECRET_FRAGMENTS:
        assert secret not in exposed


def test_identical_contracts_require_no_generation_or_rebuild() -> None:
    contract = _contract()
    diff = diff_source_contracts((contract,), (contract,))

    assert diff.changes == ()
    assert diff.before_fingerprint == diff.after_fingerprint
    assert diff.compatibility is ContractCompatibility.IDENTICAL
    assert diff.requires_new_generation is False


@pytest.mark.parametrize(
    ("field", "value", "kind"),
    [
        ("connector_name", "customer_cdc_v2", SourceChangeKind.CONNECTOR_NAME_CHANGED),
        ("endpoint_fingerprint", "b" * 64, SourceChangeKind.ENDPOINT_CHANGED),
        ("database", "music_v2", SourceChangeKind.DATABASE_CHANGED),
        ("schema_name", "catalog", SourceChangeKind.SCHEMA_CHANGED),
        ("table", "customer_v2", SourceChangeKind.TABLE_CHANGED),
        ("publication", "customer_publication_v2", SourceChangeKind.PUBLICATION_CHANGED),
        ("materialized", False, SourceChangeKind.MATERIALIZATION_CHANGED),
    ],
)
def test_binding_mutations_require_rebuild_and_resnapshot(
    field: str,
    value: str | bool,
    kind: SourceChangeKind,
) -> None:
    before = _contract()
    after = _copy_contract(before, **{field: value})
    diff = diff_source_contracts((before,), (after,))

    assert _change_kinds((before,), (after,)) == (kind,)
    assert diff.changes[0].compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert diff.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert diff.requires_new_generation is True


def test_physical_endpoint_change_requires_rebuild_without_exposing_host() -> None:
    before = _contract()
    changed_source = _source(
        connector=_connector(host="other-db.internal.example"),
    )
    after = compile_source_contracts((changed_source,))[0]
    diff = diff_source_contracts((before,), (after,))

    assert tuple(item.kind for item in diff.changes) == (SourceChangeKind.ENDPOINT_CHANGED,)
    assert diff.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert _HOST not in diff.model_dump_json()
    assert "other-db.internal.example" not in diff.model_dump_json()


def test_source_add_remove_and_case_change_are_explicit() -> None:
    before = _contract()
    case_changed = _copy_contract(before, source_name="customer")

    added = diff_source_contracts((), (before,))
    removed = diff_source_contracts((before,), ())
    changed = diff_source_contracts((before,), (case_changed,))

    assert tuple(item.kind for item in added.changes) == (SourceChangeKind.SOURCE_ADDED,)
    assert added.compatibility is ContractCompatibility.RECOMPILE
    assert tuple(item.kind for item in removed.changes) == (SourceChangeKind.SOURCE_REMOVED,)
    assert removed.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert tuple(item.kind for item in changed.changes) == (SourceChangeKind.SOURCE_NAME_CHANGED,)
    assert changed.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT


def test_source_and_column_renames_are_never_inferred() -> None:
    before = _contract()
    renamed_source = _copy_contract(before, source_name="Account")
    renamed_column = _copy_contract(
        before,
        columns=tuple(
            _copy_column(column, name="label") if column.name == "display_name" else column
            for column in before.columns
        ),
    )

    source_kinds = _change_kinds((before,), (renamed_source,))
    column_kinds = _change_kinds((before,), (renamed_column,))

    assert source_kinds == (
        SourceChangeKind.SOURCE_ADDED,
        SourceChangeKind.SOURCE_REMOVED,
    )
    assert SourceChangeKind.SOURCE_NAME_CHANGED not in source_kinds
    assert column_kinds == (
        SourceChangeKind.COLUMN_REMOVED,
        SourceChangeKind.COLUMN_ADDED,
    )


def test_column_add_and_default_change_require_a_new_generation() -> None:
    before = _contract()
    added_column = ContractColumn(
        name="email",
        sql_type="VARCHAR(120)",
        nullable=True,
        has_default=False,
    )
    after_add = _copy_contract(before, columns=(*before.columns, added_column))
    changed_default = _replace_column(
        before,
        "region",
        has_default=True,
    )

    for after, expected_kind in (
        (after_add, SourceChangeKind.COLUMN_ADDED),
        (changed_default, SourceChangeKind.COLUMN_DEFAULT_CHANGED),
    ):
        diff = diff_source_contracts((before,), (after,))
        assert tuple(change.kind for change in diff.changes) == (expected_kind,)
        assert diff.compatibility is ContractCompatibility.RECOMPILE
        assert diff.requires_new_generation is True


@pytest.mark.parametrize(
    ("mutate", "kind"),
    [
        (
            lambda contract: _copy_contract(
                contract,
                columns=tuple(column for column in contract.columns if column.name != "region"),
            ),
            SourceChangeKind.COLUMN_REMOVED,
        ),
        (
            lambda contract: _replace_column(
                contract,
                "region",
                sql_type="VARCHAR(40)",
            ),
            SourceChangeKind.COLUMN_TYPE_CHANGED,
        ),
        (
            lambda contract: _replace_column(
                contract,
                "region",
                nullable=False,
            ),
            SourceChangeKind.COLUMN_NULLABILITY_CHANGED,
        ),
        (
            lambda contract: _replace_column(
                contract,
                "id",
                primary_key_position=None,
            ),
            SourceChangeKind.COLUMN_KEY_CHANGED,
        ),
        (
            lambda contract: _copy_contract(
                contract,
                columns=(contract.columns[0], contract.columns[2], contract.columns[1]),
            ),
            SourceChangeKind.COLUMN_REORDERED,
        ),
    ],
)
def test_destructive_column_mutations_require_rebuild_and_resnapshot(
    mutate: Callable[[CompiledSourceContract], CompiledSourceContract],
    kind: SourceChangeKind,
) -> None:
    before = _contract()
    after = mutate(before)
    diff = diff_source_contracts((before,), (after,))

    assert tuple(change.kind for change in diff.changes) == (kind,)
    assert diff.changes[0].compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert diff.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT


def test_adding_a_primary_key_column_requires_rebuild_and_resnapshot() -> None:
    before = _contract()
    keyed_column = ContractColumn(
        name="tenant_id",
        sql_type="BIGINT",
        nullable=False,
        primary_key_position=1,
        has_default=False,
    )
    after = _copy_contract(before, columns=(*before.columns, keyed_column))
    diff = diff_source_contracts((before,), (after,))

    assert tuple(change.kind for change in diff.changes) == (SourceChangeKind.COLUMN_ADDED,)
    assert diff.changes[0].compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
    assert diff.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT


def test_primary_key_order_change_is_explicit_and_destructive() -> None:
    before = CompiledSourceContract(
        source_name="Customer",
        connector_name="customer_cdc",
        endpoint_fingerprint="a" * 64,
        database="music",
        schema_name="public",
        table="customer",
        publication="customer_publication",
        materialized=True,
        columns=(
            ContractColumn(
                name="tenant_id",
                sql_type="BIGINT",
                nullable=False,
                primary_key_position=0,
                has_default=False,
            ),
            ContractColumn(
                name="id",
                sql_type="BIGINT",
                nullable=False,
                primary_key_position=1,
                has_default=False,
            ),
        ),
    )
    after = _copy_contract(
        before,
        columns=(
            _copy_column(before.columns[0], primary_key_position=1),
            _copy_column(before.columns[1], primary_key_position=0),
        ),
    )
    diff = diff_source_contracts((before,), (after,))

    assert tuple(change.kind for change in diff.changes) == (
        SourceChangeKind.COLUMN_KEY_CHANGED,
        SourceChangeKind.COLUMN_KEY_CHANGED,
        SourceChangeKind.PRIMARY_KEY_ORDER_CHANGED,
    )
    assert all(
        change.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT for change in diff.changes
    )
    assert diff.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT


def test_diff_output_and_change_order_are_deterministic() -> None:
    alpha_before = _contract(name="Alpha", table="alpha", connector_name="alpha_cdc")
    beta_before = _contract(name="beta", table="beta", connector_name="beta_cdc")
    alpha_after = _copy_contract(alpha_before, publication="alpha_publication_v2")
    beta_after = _replace_column(beta_before, "region", sql_type="VARCHAR(40)")

    first = diff_source_contracts(
        (beta_before, alpha_before),
        (alpha_after, beta_after),
    )
    second = diff_source_contracts(
        (alpha_before, beta_before),
        (beta_after, alpha_after),
    )

    assert first == second
    assert first.model_dump_json() == second.model_dump_json()
    assert tuple((item.source_name, item.kind) for item in first.changes) == (
        ("Alpha", SourceChangeKind.PUBLICATION_CHANGED),
        ("beta", SourceChangeKind.COLUMN_TYPE_CHANGED),
    )


def test_every_declared_change_kind_has_a_regression_scenario() -> None:
    covered = {
        SourceChangeKind.SOURCE_ADDED,
        SourceChangeKind.SOURCE_REMOVED,
        SourceChangeKind.SOURCE_NAME_CHANGED,
        SourceChangeKind.CONNECTOR_NAME_CHANGED,
        SourceChangeKind.ENDPOINT_CHANGED,
        SourceChangeKind.DATABASE_CHANGED,
        SourceChangeKind.SCHEMA_CHANGED,
        SourceChangeKind.TABLE_CHANGED,
        SourceChangeKind.PUBLICATION_CHANGED,
        SourceChangeKind.MATERIALIZATION_CHANGED,
        SourceChangeKind.COLUMN_ADDED,
        SourceChangeKind.COLUMN_REMOVED,
        SourceChangeKind.COLUMN_REORDERED,
        SourceChangeKind.COLUMN_TYPE_CHANGED,
        SourceChangeKind.COLUMN_NULLABILITY_CHANGED,
        SourceChangeKind.COLUMN_DEFAULT_CHANGED,
        SourceChangeKind.COLUMN_KEY_CHANGED,
        SourceChangeKind.PRIMARY_KEY_ORDER_CHANGED,
    }
    assert covered == set(SourceChangeKind)


def test_operation_event_is_immutable_bounded_and_forbids_payload_fields() -> None:
    event = _event()

    assert json.loads(event.model_dump_json()) == event.model_dump(mode="json")
    with pytest.raises(ValidationError, match="frozen"):
        event.duration_ms = 5
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        OperationEvent(
            pipeline_name="p",
            action=OperationAction.QUERY,
            outcome=OperationOutcome.SUCCEEDED,
            duration_ms=0,
            sql="SELECT value",  # type: ignore[call-arg]
        )
    with pytest.raises(ValidationError, match="less than or equal to 86400000"):
        _event(duration_ms=86_400_001)


def test_null_and_none_observers_have_no_side_effects() -> None:
    event = _event()

    emit_operation_event(None, event)
    emit_operation_event(NullOperationObserver(), event)
    with observe_operation(
        None,
        pipeline_name="customer_pipeline",
        action=OperationAction.STATUS,
    ):
        pass


def test_observer_supports_callbacks_and_protocol_objects() -> None:
    callback_events: list[OperationEvent] = []
    protocol_events: list[OperationEvent] = []

    class Recorder:
        def observe(self, event: OperationEvent) -> None:
            protocol_events.append(event)

    event = _event()
    emit_operation_event(callback_events.append, event)
    emit_operation_event(Recorder(), event)

    assert callback_events == [event]
    assert protocol_events == [event]


@pytest.mark.parametrize(
    "failure",
    [
        KeyboardInterrupt(),
        SystemExit(2),
        GeneratorExit(),
        BaseException("observer callback failure"),
    ],
)
def test_observer_callback_base_exceptions_are_isolated(failure: BaseException) -> None:
    def fail(_event: OperationEvent) -> None:
        raise failure

    emit_operation_event(fail, _event())


def test_operation_span_emits_success_with_bounded_annotations_and_timing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ticks = iter((1_000_000_000, 1_003_999_999))
    monkeypatch.setattr(observer_module, "monotonic_ns", lambda: next(ticks))
    events: list[OperationEvent] = []

    with observe_operation(
        events.append,
        pipeline_name="customer_pipeline",
        generation=7,
        action=OperationAction.APPLY,
        runtime_identity_fingerprint="c" * 64,
    ) as span:
        span.annotate(
            state="running",
            disposition="apply",
            reason_code="APPLY_ABSENT",
        )

    assert events == [
        OperationEvent(
            pipeline_name="customer_pipeline",
            generation=7,
            action=OperationAction.APPLY,
            outcome=OperationOutcome.SUCCEEDED,
            duration_ms=3,
            state="running",
            disposition="apply",
            reason_code="APPLY_ABSENT",
            runtime_identity_fingerprint="c" * 64,
        )
    ]


def test_operation_failure_is_re_raised_without_exception_text_in_event() -> None:
    events: list[OperationEvent] = []
    failure = RuntimeError(
        f"raw failure {_PASSWORD} postgresql://{_ROLE}@{_HOST}/music SELECT private_value"
    )

    with (
        pytest.raises(RuntimeError) as error,
        observe_operation(
            events.append,
            pipeline_name="customer_pipeline",
            action=OperationAction.QUERY,
        ),
    ):
        raise failure

    assert error.value is failure
    assert len(events) == 1
    assert events[0].outcome is OperationOutcome.FAILED
    exposed = repr(events[0]) + events[0].model_dump_json()
    assert _PASSWORD not in exposed
    assert _HOST not in exposed
    assert "SELECT private_value" not in exposed
    assert str(failure) not in exposed


@pytest.mark.parametrize("failure", [asyncio.CancelledError(), GeneratorExit()])
def test_operation_cancellation_is_re_raised_and_classified(
    failure: BaseException,
) -> None:
    events: list[OperationEvent] = []

    with (
        pytest.raises(type(failure)) as error,
        observe_operation(
            events.append,
            pipeline_name="customer_pipeline",
            action=OperationAction.SUBSCRIBE,
        ),
    ):
        raise failure

    assert error.value is failure
    assert len(events) == 1
    assert events[0].outcome is OperationOutcome.CANCELLED


def test_observer_failure_cannot_mask_operation_success_or_failure() -> None:
    def fail(_event: OperationEvent) -> None:
        raise KeyboardInterrupt("instrumentation failure")

    with observe_operation(
        fail,
        pipeline_name="customer_pipeline",
        action=OperationAction.STATUS,
    ):
        pass

    operation_failure = LookupError("operation failure")
    with (
        pytest.raises(LookupError) as error,
        observe_operation(
            fail,
            pipeline_name="customer_pipeline",
            action=OperationAction.STATUS,
        ),
    ):
        raise operation_failure
    assert error.value is operation_failure


def test_span_redacts_invalid_metadata_without_leaking_or_altering_control_flow() -> None:
    events: list[OperationEvent] = []
    secret_text = f"postgresql://{_ROLE}:{_PASSWORD}@{_HOST}/music SELECT private_value"

    with observe_operation(
        events.append,
        pipeline_name=secret_text,
        generation=0,
        action=OperationAction.PREPARE,
        runtime_identity_fingerprint=secret_text,
    ) as span:
        span.annotate(
            state=secret_text,
            disposition=secret_text,
            reason_code=secret_text,
        )

    assert len(events) == 1
    assert events[0].pipeline_name == "redacted"
    assert events[0].generation is None
    assert events[0].state == "redacted"
    assert events[0].disposition == "redacted"
    assert events[0].reason_code == "OBSERVATION_REDACTED"
    assert events[0].runtime_identity_fingerprint is None
    exposed = repr(events[0]) + events[0].model_dump_json()
    assert secret_text not in exposed
    assert _PASSWORD not in exposed
    assert _HOST not in exposed


def test_operation_span_finish_is_idempotent() -> None:
    events: list[OperationEvent] = []
    span = OperationSpan(
        events.append,
        pipeline_name="customer_pipeline",
        action=OperationAction.STATUS,
    )

    span.finish(OperationOutcome.SUCCEEDED)
    span.finish(OperationOutcome.FAILED)

    assert len(events) == 1
    assert events[0].outcome is OperationOutcome.SUCCEEDED


def test_event_validation_failure_is_isolated_from_operation_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[OperationEvent] = []

    def reject_event(**_values: Any) -> OperationEvent:
        raise ValidationError.from_exception_data("OperationEvent", [])

    monkeypatch.setattr(observer_module, "OperationEvent", reject_event)

    with observe_operation(
        events.append,
        pipeline_name="customer_pipeline",
        action=OperationAction.STATUS,
    ):
        pass
    assert events == []
