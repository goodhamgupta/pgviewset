from __future__ import annotations

from typing import Any

import pytest

import pgviewkit
import pgviewkit.postgres as postgres_module
from pgviewkit.postgres import (
    PostgresCDCConfig,
    PostgresConfigurationError,
    ReplicationPreconditionError,
    ReplicationValidationError,
    build_postgres_cdc_connector,
    format_postgres_relation,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    generate_postgres_truncate_guard,
    normalize_postgres_relation,
    postgres_cdc_pipeline_id,
    postgres_cdc_state_is_reset,
    quote_postgres_identifier,
    redact_connector_secrets,
    redact_postgres_uri,
    reset_postgres_cdc_state,
    validate_logical_replication,
    validate_logical_replication_async,
)

URI = "postgresql://cdc:supersecret@db.internal:5433/chinook"


def _config(**overrides: object) -> PostgresCDCConfig:
    values: dict[str, object] = {
        "uri": URI,
        "publication": "chinook_publication",
        "source_table": '"public"."Invoice"',
    }
    values.update(overrides)
    return PostgresCDCConfig(**values)  # type: ignore[arg-type]


def _healthy_row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "session_user_matches": True,
        "session_database_matches": True,
        "can_read_control_system": True,
        "can_read_control_checkpoint": True,
        "system_identifier": 7_203_817_239_100_000_001,
        "timeline_id": 1,
        "database_oid": 16_384,
        "source_table_oid": 16_385,
        "source_relfilenode": 24_576,
        "source_reltablespace": 0,
        "source_relpersistence": "p",
        "publication_oid": 16_386,
        "publication_membership_oid": 16_387,
        "truncate_guard_source_owner_oid": 10_001,
        "truncate_guard_trigger_oid": 16_388,
        "truncate_guard_trigger_relid": 16_385,
        "truncate_guard_trigger_name": "pgviewkit_no_truncate_c297dbe584e2",
        "truncate_guard_trigger_function_oid": 16_389,
        "truncate_guard_trigger_type": 34,
        "truncate_guard_trigger_enabled": "A",
        "truncate_guard_trigger_is_internal": False,
        "truncate_guard_trigger_argument_count": 0,
        "truncate_guard_trigger_qualifier": None,
        "truncate_guard_trigger_definition": "CREATE TRIGGER exact_guard",
        "truncate_guard_trigger_exact_shape": True,
        "truncate_guard_trigger_function_dependency_count": 1,
        "truncate_guard_function_oid": 16_389,
        "truncate_guard_function_namespace_oid": 2_200,
        "truncate_guard_function_owner_oid": 10_001,
        "truncate_guard_function_namespace": "public",
        "truncate_guard_function_name": "pgviewkit_forbid_truncate_c297dbe584e2",
        "truncate_guard_function_identity_arguments": "",
        "truncate_guard_function_result_type": "trigger",
        "truncate_guard_function_language": "plpgsql",
        "truncate_guard_function_security_definer": False,
        "truncate_guard_function_config": ["search_path=pg_catalog"],
        "truncate_guard_function_body": (
            "BEGIN\n"
            "    RAISE EXCEPTION 'TRUNCATE is forbidden for a pgviewkit CDC source'\n"
            "        USING ERRCODE = 'object_not_in_prerequisite_state';\n"
            "END"
        ),
        "truncate_guard_function_definition": "CREATE OR REPLACE FUNCTION exact_guard",
        "truncate_guard_function_exact_shape": True,
        "truncate_guard_function_dependent_trigger_count": 1,
        "truncate_guard_function_same_name_count": 1,
        "truncate_guard_function_extension_dependency_count": 0,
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
        "publication_schema_count": 0,
        "publishes_insert": True,
        "publishes_update": True,
        "publishes_delete": True,
        "publishes_truncate": False,
    }
    values.update(overrides)
    if "source_table_oid" in overrides and "truncate_guard_trigger_relid" not in overrides:
        values["truncate_guard_trigger_relid"] = overrides["source_table_oid"]
    if (
        "truncate_guard_function_oid" in overrides
        and "truncate_guard_trigger_function_oid" not in overrides
    ):
        values["truncate_guard_trigger_function_oid"] = overrides["truncate_guard_function_oid"]
    return values


class _Connection:
    def __init__(self, row: dict[str, object] | None = None, error: Exception | None = None):
        self.row = row
        self.error = error
        self.statements: list[str] = []

    def exec_driver_sql(self, sql: str) -> dict[str, object]:
        self.statements.append(sql)
        if self.error is not None:
            raise self.error
        assert self.row is not None
        return self.row


class _AsyncConnection:
    def __init__(self, row: dict[str, object]):
        self.row = row
        self.statements: list[str] = []

    async def fetchrow(self, sql: str) -> dict[str, object]:
        self.statements.append(sql)
        return self.row


def test_relation_parser_folds_unquoted_and_preserves_quoted_identifiers() -> None:
    assert normalize_postgres_relation("Invoice") == ("public", "invoice")
    assert normalize_postgres_relation("Billing.Invoice") == ("billing", "invoice")
    assert normalize_postgres_relation('"Billing"."Invoice.Items"') == (
        "Billing",
        "Invoice.Items",
    )
    assert format_postgres_relation('"Billing"."Invoice.Items"') == ('"Billing"."Invoice.Items"')
    assert quote_postgres_identifier('a"b') == '"a""b"'


@pytest.mark.parametrize(
    "relation",
    [
        "",
        "public.",
        "a.b.c",
        "public.orders; DROP TABLE users",
        '"unterminated',
        "123orders",
        "public..orders",
    ],
)
def test_relation_parser_rejects_expressions_and_malformed_names(relation: str) -> None:
    with pytest.raises(PostgresConfigurationError):
        normalize_postgres_relation(relation)


@pytest.mark.parametrize(
    "uri",
    [
        "",
        "mysql://cdc@db/app",
        "postgresql://db/app",
        "postgresql://cdc@/app",
        "postgresql://cdc@db/",
        "postgresql://cdc@db/app#fragment",
        "postgresql://cdc@db:99999/app",
    ],
)
def test_cdc_config_rejects_unsafe_or_incomplete_uris(uri: str) -> None:
    with pytest.raises(PostgresConfigurationError):
        _config(uri=uri)


def test_cdc_config_builds_the_exact_table_scoped_input_connector() -> None:
    config = _config(
        source_table='"Sales"."Invoice"',
        ssl_ca_pem="certificate",
        ssl_ca_location="/certs/ca.pem",
    )

    assert config.normalized_source_table == '"Sales"."Invoice"'
    assert build_postgres_cdc_connector(config, name="invoice_cdc") == {
        "name": "invoice_cdc",
        "transport": {
            "name": "postgres_cdc_input",
            "config": {
                "uri": URI,
                "publication": "chinook_publication",
                "source_table": '"Sales"."Invoice"',
                "ssl_ca_pem": "certificate",
                "ssl_ca_location": "/certs/ca.pem",
            },
        },
    }
    core = config.to_connector_config(name="invoice_cdc")
    assert core.transport == "postgres_cdc_input"
    assert core.config["source_table"] == '"Sales"."Invoice"'


def test_public_v1_surface_contains_no_postgres_sink() -> None:
    assert not hasattr(pgviewkit, "PostgresSinkConfig")
    assert not hasattr(pgviewkit, "build_postgres_sink_connector")
    assert all("sink" not in name.casefold() for name in postgres_module.__all__)
    assert all(
        "postgres_output" not in str(value)
        for name, value in vars(postgres_module).items()
        if not name.startswith("__")
    )


def test_secret_redaction_is_recursive_detached_and_does_not_leak_userinfo() -> None:
    original: dict[str, Any] = {
        "transport": {
            "config": {
                "uri": URI,
                "api_key": "abc",
                "ssl_ca_pem": "pem",
                "dsn": URI,
                "connection-string": URI,
                "authorization": "Bearer top-secret",
                "service_url": "https://reader:password@example.test/private",
                "driver_message": (
                    "connection failed for "
                    "postgresql://reader:embedded-secret@db.internal/chinook"
                    "?sslmode=require"
                ),
                "nested": [{"password": "pw", "safe": True}],
            }
        }
    }

    redacted = redact_connector_secrets(original)

    assert redacted == {
        "transport": {
            "config": {
                "uri": "postgresql://***@db.internal:5433/chinook",
                "api_key": "<redacted>",
                "ssl_ca_pem": "<redacted>",
                "dsn": "<redacted>",
                "connection-string": "<redacted>",
                "authorization": "<redacted>",
                "service_url": "<redacted>",
                "driver_message": "connection failed for <redacted-postgres-uri>",
                "nested": [{"password": "<redacted>", "safe": True}],
            }
        }
    }
    assert original["transport"]["config"]["api_key"] == "abc"
    assert "supers" not in redact_postgres_uri(URI)
    assert "sslmode" not in redact_postgres_uri(URI)
    assert (
        redact_connector_secrets("prefix postgres://reader:another-secret@db/app suffix")
        == "prefix <redacted-postgres-uri> suffix"
    )
    assert redact_connector_secrets(
        {"failure at postgresql://reader:key-secret@db/app": "safe"}
    ) == {"failure at <redacted-postgres-uri>": "<redacted>"}


def test_secret_redaction_scrubs_credentials_inside_arbitrary_keys_and_strings() -> None:
    original = {
        "ordinary_message": (
            r"libpq failed: host=db.internal user=reader password='space p\'ass' "
            "dbname=chinook"
        ),
        "another_message": (
            "request rejected; Authorization: Bearer header-secret\n"
            "retry credential Bearer standalone-secret, later"
        ),
        "driver host=db password=key-secret dbname=app": {
            "safe": r"sslkey='/private/client key.pem' access_token=access-secret"
        },
        "sequence": (
            "client_secret=client-secret; host=db",
            'API-KEY = "quoted key"',
            "token=plain-token credentials='credential secret'",
        ),
    }

    redacted = redact_connector_secrets(original)
    rendered = repr(redacted)

    assert "space p" not in rendered
    assert "header-secret" not in rendered
    assert "standalone-secret" not in rendered
    assert "key-secret" not in rendered
    assert "client key.pem" not in rendered
    assert "access-secret" not in rendered
    assert "client-secret" not in rendered
    assert "quoted key" not in rendered
    assert "plain-token" not in rendered
    assert "credential secret" not in rendered
    assert redacted["ordinary_message"] == (
        "libpq failed: host=db.internal user=reader password=<redacted> dbname=chinook"
    )
    assert redacted["another_message"] == (
        "request rejected; Authorization: <redacted>\nretry credential Bearer <redacted>, later"
    )
    assert "password=<redacted>" in next(
        key for key in redacted if isinstance(key, str) and key.startswith("driver host=")
    )
    assert original["sequence"][0] == "client_secret=client-secret; host=db"


def test_secret_redaction_covers_sqlalchemy_driver_qualified_postgres_uris() -> None:
    sqlalchemy_uri = (
        "postgresql+psycopg://reader:driver-secret@db.internal:5432/chinook?sslmode=require"
    )

    assert redact_postgres_uri(sqlalchemy_uri) == (
        "postgresql+psycopg://***@db.internal:5432/chinook"
    )
    assert redact_connector_secrets(f"driver failed for {sqlalchemy_uri}") == (
        "driver failed for <redacted-postgres-uri>"
    )
    assert redact_connector_secrets({"uri": sqlalchemy_uri}) == {"uri": "<redacted>"}


def test_secret_redaction_is_bounded_and_cycle_safe_on_exception_payloads() -> None:
    cyclic_mapping: dict[str, Any] = {"password": "cycle-secret"}
    cyclic_mapping["self"] = cyclic_mapping
    cyclic_list: list[Any] = ["Bearer list-secret"]
    cyclic_list.append(cyclic_list)

    mapping_result = redact_connector_secrets(cyclic_mapping)
    list_result = redact_connector_secrets(cyclic_list)

    assert mapping_result == {
        "password": "<redacted>",
        "self": "<redacted-cyclic-reference>",
    }
    assert list_result == ["Bearer <redacted>", "<redacted-cyclic-reference>"]
    assert "cycle-secret" not in repr(mapping_result)
    assert "list-secret" not in repr(list_result)

    deeply_nested: Any = "safe"
    for _ in range(80):
        deeply_nested = [deeply_nested]
    bounded = redact_connector_secrets(deeply_nested)
    assert "<redacted-container-limit>" in repr(bounded)

    class _BrokenDeepCopy:
        def __deepcopy__(self, _memo: dict[int, Any]) -> Any:
            raise RuntimeError("copy failed with secret-copy-value")

    assert redact_connector_secrets(_BrokenDeepCopy()) == ("<redacted-unrepresentable-value>")


def test_preflight_runs_read_only_catalog_queries_and_returns_secret_free_report() -> None:
    connection = _Connection(_healthy_row())
    config = _config()

    report = validate_logical_replication(connection, config, raise_on_error=True)

    assert report.ok is True
    assert report.errors == ()
    assert report.warnings == ()
    assert report.source_table == 'public."Invoice"'
    assert report.publication == "chinook_publication"
    assert report.observed_identity is not None
    observed = report.observed_identity.as_dict()
    membership_fingerprint = observed.pop("publication_membership_fingerprint")
    guard_fingerprint = observed.pop("truncate_guard_fingerprint")
    assert observed == {
        "system_identifier": 7_203_817_239_100_000_001,
        "timeline_id": 1,
        "database_oid": 16_384,
        "table_oid": 16_385,
        "table_relfilenode": 24_576,
        "table_reltablespace": 0,
        "table_relpersistence": "p",
        "publication_oid": 16_386,
        "publication_membership_oid": 16_387,
        "publication_publishes_truncate": False,
        "truncate_guard_trigger_oid": 16_388,
        "truncate_guard_function_oid": 16_389,
    }
    assert membership_fingerprint == report.observed_identity.publication_membership_fingerprint
    assert len(str(membership_fingerprint)) == 64
    assert guard_fingerprint == report.observed_identity.truncate_guard_fingerprint
    assert len(str(guard_fingerprint)) == 64
    assert URI not in repr(report.observed_identity.as_dict())
    rebound_report = validate_logical_replication(
        _Connection(_healthy_row(publication_membership_oid=26_387)),
        config,
        raise_on_error=True,
    )
    assert rebound_report.observed_identity is not None
    assert (
        rebound_report.observed_identity.publication_membership_fingerprint
        != membership_fingerprint
    )
    assert tuple(check.code for check in report.checks[-10:]) == (
        "publication_exists",
        "publication_has_table",
        "publication_no_row_filter",
        "publication_all_columns",
        "publication_is_dedicated",
        "publication_insert",
        "publication_update",
        "publication_delete",
        "publication_truncate_disabled",
        "truncate_guard_exact",
    )
    assert len(connection.statements) == 2
    sql = "\n".join(connection.statements)
    assert "pg_catalog.pg_replication_slots" in sql
    assert "pg_catalog.pg_control_system()" in sql
    assert "pg_catalog.pg_control_checkpoint()" in sql
    assert "pg_catalog.pg_publication_namespace" in sql
    assert "c.relfilenode" in sql
    assert "c.reltablespace" in sql
    assert "c.relpersistence::text" in sql
    assert "pr.oid AS membership_oid" in sql
    assert "p.pubtruncate" in sql
    assert "pg_catalog.pg_trigger" in sql
    assert "pg_catalog.pg_proc" in sql
    assert "pg_catalog.pg_get_functiondef" in sql
    assert "pg_catalog.pg_get_triggerdef" in sql
    assert "function.prosecdef" not in sql
    assert "guard_proc.prosecdef" in sql
    assert "guard_proc.proowner = (SELECT relowner FROM source_relation)" in sql
    assert "pg_catalog.pg_depend" in sql
    assert "state_store_ddl_ready" in sql
    assert "pg_has_role" in sql
    assert "'USAGE, CREATE'" not in sql
    assert "e.oid,\n                                    'USAGE'" in sql
    assert "e.oid,\n                                    'CREATE'" in sql
    assert "relkind = 'r'" in sql
    assert "pg_catalog.to_jsonb(pr) ->> 'prqual'" in sql
    assert "pg_catalog.to_jsonb(pr) ->> 'prattrs'" in sql
    assert "CREATE " not in sql
    assert "ALTER " not in sql
    assert URI not in sql


def test_preflight_distinguishes_hard_failures_from_capacity_warnings() -> None:
    connection = _Connection(
        _healthy_row(
            free_replication_slots=0,
            free_wal_senders=0,
            replica_identity="d",
        )
    )

    report = validate_logical_replication(connection, _config())

    assert report.ok is False
    assert {check.code for check in report.warnings} == {
        "replication_slot_capacity",
        "wal_sender_capacity",
    }
    assert {check.code for check in report.errors} == {"replica_identity_full"}

    hard_failure = _Connection(
        _healthy_row(
            wal_level="replica",
            has_primary_key=False,
            replica_identity="n",
            publication_has_table=False,
        )
    )
    failed = validate_logical_replication(hard_failure, _config())
    assert failed.ok is False
    assert {
        "wal_level_logical",
        "source_primary_key",
        "replica_identity_full",
        "publication_has_table",
    }.issubset({check.code for check in failed.errors})
    with pytest.raises(ReplicationPreconditionError) as raised:
        failed.raise_for_errors()
    assert raised.value.report is failed


@pytest.mark.parametrize(
    ("row_override", "expected_code"),
    [
        (
            {"can_read_control_system": False, "system_identifier": None},
            "control_system_identity",
        ),
        (
            {"can_read_control_checkpoint": False, "timeline_id": None},
            "control_checkpoint_identity",
        ),
        ({"database_oid": None}, "database_oid_identity"),
        ({"source_table_oid": None}, "source_table_oid_identity"),
        ({"source_relfilenode": None}, "source_relfilenode_identity"),
        ({"source_reltablespace": None}, "source_reltablespace_identity"),
        ({"source_relpersistence": None}, "source_persistence_identity"),
        ({"publication_oid": None}, "publication_oid_identity"),
        ({"publication_membership_oid": None}, "publication_membership_identity"),
        ({"publishes_truncate": None}, "publication_truncate_disabled"),
    ],
)
def test_preflight_fails_closed_when_physical_identity_is_not_observable(
    row_override: dict[str, object],
    expected_code: str,
) -> None:
    report = validate_logical_replication(
        _Connection(_healthy_row(**row_override)),
        _config(),
    )

    assert report.ok is False
    assert report.observed_identity is None
    check = next(item for item in report.errors if item.code == expected_code)
    assert check.hint is not None
    if expected_code.startswith("control_"):
        assert "grant execute on function pg_catalog.pg_control_" in check.hint.casefold()


def test_preflight_fails_when_connector_state_store_cannot_be_created_or_migrated() -> None:
    report = validate_logical_replication(
        _Connection(_healthy_row(state_store_ddl_ready=False)),
        _config(),
    )

    assert report.ok is False
    assert {check.code for check in report.errors} == {"state_store_ddl"}
    assert "etl" in report.errors[0].hint


@pytest.mark.parametrize(
    ("row_override", "expected_code"),
    [
        ({"source_is_table": False}, "source_is_table"),
        ({"source_relpersistence": "u"}, "source_persistence_identity"),
        (
            {"publication_has_no_row_filter": False},
            "publication_no_row_filter",
        ),
        (
            {"publication_includes_all_columns": False},
            "publication_all_columns",
        ),
        (
            {"publication_schema_count": 1},
            "publication_is_dedicated",
        ),
    ],
)
def test_preflight_rejects_partitioned_or_restricted_publication_sources(
    row_override: dict[str, object],
    expected_code: str,
) -> None:
    report = validate_logical_replication(
        _Connection(_healthy_row(**row_override)),
        _config(),
    )

    assert report.ok is False
    assert {check.code for check in report.errors} == {expected_code}


def test_preflight_fails_for_wrong_session_identity_or_shared_publication() -> None:
    report = validate_logical_replication(
        _Connection(
            _healthy_row(
                session_user_matches=False,
                session_database_matches=False,
                publication_table_count=2,
            )
        ),
        _config(),
    )

    assert report.ok is False
    assert {check.code for check in report.errors} == {
        "session_user_matches_uri",
        "session_database_matches_uri",
        "publication_is_dedicated",
    }


def test_preflight_rejects_publications_that_emit_ignored_truncates() -> None:
    report = validate_logical_replication(
        _Connection(_healthy_row(publishes_truncate=True)),
        _config(),
    )

    assert report.ok is False
    assert {check.code for check in report.errors} == {"publication_truncate_disabled"}
    check = report.errors[0]
    assert "ignored by the pinned adapter" in check.message
    assert "insert, update, delete" in str(check.hint)
    assert URI not in repr(check)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("truncate_guard_trigger_relid", 99_001),
        ("truncate_guard_trigger_name", "renamed_guard"),
        ("truncate_guard_trigger_function_oid", 99_002),
        ("truncate_guard_trigger_type", 32),
        ("truncate_guard_trigger_enabled", "D"),
        ("truncate_guard_trigger_is_internal", True),
        ("truncate_guard_trigger_argument_count", 1),
        ("truncate_guard_trigger_qualifier", "true"),
        ("truncate_guard_trigger_exact_shape", False),
        ("truncate_guard_trigger_function_dependency_count", 2),
        ("truncate_guard_source_owner_oid", 10_002),
        ("truncate_guard_function_owner_oid", 10_002),
        ("truncate_guard_function_namespace", "other"),
        ("truncate_guard_function_name", "renamed_guard_function"),
        ("truncate_guard_function_identity_arguments", "ignored integer"),
        ("truncate_guard_function_result_type", "boolean"),
        ("truncate_guard_function_language", "internal"),
        ("truncate_guard_function_security_definer", True),
        ("truncate_guard_function_config", ["search_path=public"]),
        ("truncate_guard_function_body", "BEGIN RETURN NULL; END"),
        ("truncate_guard_function_exact_shape", False),
        ("truncate_guard_function_dependent_trigger_count", 2),
        ("truncate_guard_function_same_name_count", 2),
        ("truncate_guard_function_extension_dependency_count", 1),
    ],
)
def test_preflight_rejects_every_truncate_guard_shape_or_dependency_change(
    field: str,
    value: object,
) -> None:
    baseline = validate_logical_replication(
        _Connection(_healthy_row()),
        _config(),
        raise_on_error=True,
    )
    changed = validate_logical_replication(
        _Connection(_healthy_row(**{field: value})),
        _config(),
    )

    assert baseline.observed_identity is not None
    assert changed.observed_identity is not None
    assert {check.code for check in changed.errors} == {"truncate_guard_exact"}
    assert (
        changed.observed_identity.truncate_guard_fingerprint
        != baseline.observed_identity.truncate_guard_fingerprint
    )


@pytest.mark.parametrize(
    "missing_field",
    [
        "truncate_guard_trigger_oid",
        "truncate_guard_trigger_definition",
        "truncate_guard_source_owner_oid",
        "truncate_guard_function_oid",
        "truncate_guard_function_owner_oid",
        "truncate_guard_function_definition",
    ],
)
def test_preflight_fails_closed_when_guard_evidence_is_missing(missing_field: str) -> None:
    report = validate_logical_replication(
        _Connection(_healthy_row(**{missing_field: None})),
        _config(),
    )

    assert report.observed_identity is None
    assert {check.code for check in report.errors} == {"truncate_guard_exact"}


def test_guard_fingerprint_binds_a_coordinated_source_and_function_owner_change() -> None:
    baseline = validate_logical_replication(
        _Connection(_healthy_row()),
        _config(),
        raise_on_error=True,
    )
    changed = validate_logical_replication(
        _Connection(
            _healthy_row(
                truncate_guard_source_owner_oid=10_002,
                truncate_guard_function_owner_oid=10_002,
            )
        ),
        _config(),
        raise_on_error=True,
    )

    assert baseline.observed_identity is not None
    assert changed.observed_identity is not None
    assert changed.observed_identity.truncate_guard_fingerprint != (
        baseline.observed_identity.truncate_guard_fingerprint
    )


def test_preflight_redacts_driver_failures_and_can_raise_automatically() -> None:
    connection = _Connection(error=RuntimeError(f"could not connect with {URI}"))
    with pytest.raises(ReplicationValidationError, match="details redacted") as raised:
        validate_logical_replication(connection, _config())
    assert URI not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True

    connection = _Connection(_healthy_row(wal_level="replica"))
    with pytest.raises(ReplicationPreconditionError):
        validate_logical_replication(connection, _config(), raise_on_error=True)

    inaccessible = _Connection(
        error=RuntimeError(f"permission denied for function pg_control_system while using {URI}")
    )
    with pytest.raises(ReplicationValidationError, match="details redacted") as denied:
        validate_logical_replication(inaccessible, _config())
    assert URI not in str(denied.value)
    assert denied.value.__cause__ is None
    assert denied.value.__context__ is None


@pytest.mark.asyncio
async def test_async_preflight_has_the_same_contract() -> None:
    connection = _AsyncConnection(_healthy_row())

    report = await validate_logical_replication_async(
        connection,
        _config(),
        raise_on_error=True,
    )

    assert report.ok is True
    assert len(connection.statements) == 2
    assert all(URI not in statement for statement in connection.statements)
    assert "c.relreplident::text AS relreplident" in connection.statements[1]

    changed = await validate_logical_replication_async(
        _AsyncConnection(_healthy_row(truncate_guard_function_security_definer=True)),
        _config(),
    )
    assert changed.ok is False
    assert {check.code for check in changed.errors} == {"truncate_guard_exact"}


def test_setup_generation_is_reviewable_idempotent_sql_and_never_contains_credentials() -> None:
    plan = generate_postgres_setup(_config())

    assert plan.publication == "chinook_publication"
    assert plan.source_table == 'public."Invoice"'
    assert len(plan.statements) == 4
    assert "source_kind <> 'r'" in plan.statements[0]
    assert "ordinary non-partitioned source table" in plan.statements[0]
    assert 'ALTER TABLE ONLY "public"."Invoice" REPLICA IDENTITY FULL;' in plan.sql
    assert 'CREATE PUBLICATION "chinook_publication" FOR TABLE "public"."Invoice"' in plan.sql
    assert 'ALTER PUBLICATION "chinook_publication" ADD TABLE "public"."Invoice"' in plan.sql
    assert "publish = ''insert, update, delete''" in plan.sql
    assert "one dedicated publication per CDC source table" in plan.sql
    assert "p.puballtables" in plan.sql
    assert "ENABLE ALWAYS TRIGGER" in plan.sql
    assert "IF NOT EXISTS" in plan.sql
    assert URI not in plan.sql
    assert "supersëcret" not in repr(plan)
    assert any("Review and execute" in note for note in plan.notes)
    assert any("non-partitioned" in note for note in plan.notes)
    assert any("MUST NOT be truncated" in note for note in plan.notes)

    without_identity = generate_postgres_setup(
        _config(),
        include_replica_identity=False,
    )
    assert "REPLICA IDENTITY" not in without_identity.sql


def test_state_store_setup_is_race_safe_fail_closed_and_public() -> None:
    plan = generate_postgres_state_store_setup()

    assert plan.schema == "etl"
    assert len(plan.statements) == 1
    assert "pg_advisory_xact_lock" in plan.sql
    assert "hashtextextended('pgviewkit:feldera:etl-state-store', 0)" in plan.sql
    assert "'CREATE SCHEMA etl AUTHORIZATION '" in plan.sql
    assert "quote_ident(current_user)" in plan.sql
    assert "has_schema_privilege(current_user, 'etl', 'USAGE')" in plan.sql
    assert "has_schema_privilege(current_user, 'etl', 'CREATE')" in plan.sql
    assert "insufficient_privilege" in plan.sql
    assert URI not in plan.sql
    assert any("exact Feldera PostgreSQL connector login" in note for note in plan.notes)
    assert pgviewkit.generate_postgres_state_store_setup is generate_postgres_state_store_setup
    assert pgviewkit.PostgresStateStoreSetupPlan is postgres_module.PostgresStateStoreSetupPlan


def test_default_truncate_guard_is_exact_table_trigger_and_can_be_explicitly_omitted() -> None:
    config = _config()
    guard = generate_postgres_truncate_guard(config)
    guarded_plan = generate_postgres_setup(config)
    unguarded_plan = generate_postgres_setup(config, include_truncate_guard=False)

    assert "RETURNS trigger" in guard
    assert guard.startswith("DO ")
    assert guard.count("CREATE OR REPLACE FUNCTION") == 1
    assert "BEFORE TRUNCATE ON" in guard
    assert "CREATE EVENT TRIGGER" not in guard
    assert "pg_catalog.pg_trigger" in guard
    assert "existing_tgfoid" in guard
    assert "existing_tgtype <> 34" in guard
    assert "SECURITY INVOKER" in guard
    assert "SET search_path = pg_catalog" in guard
    assert "existing_tgnargs <> 0" in guard
    assert "NOT existing_tgqual_is_null" in guard
    assert "unexpected trigger dependencies" in guard
    assert "owner does not match source table owner" in guard
    assert "must be created by the source table owner" in guard
    assert "ENABLE ALWAYS TRIGGER" in guard
    assert "pg_catalog.to_regprocedure" in guard
    assert "does not enforce the expected contract" in guard
    assert guard in guarded_plan.statements
    assert len(guarded_plan.statements) == 4
    assert guard not in unguarded_plan.statements
    assert len(unguarded_plan.statements) == 3
    assert URI not in guard


@pytest.mark.parametrize(
    "uri",
    [
        "postgresql://cdc@db/app?sslmode=require",
        "postgresql://cdc@db/app?host=",
        "postgresql://cdc@db/app?host=a&host=b",
        "postgresql://cdc@db/app?dbname=",
        "postgresql://cdc@db/app?port=abc",
        "postgresql://cdc@db/app?port=0",
        "postgresql://cdc@db/app?port=65536",
        "postgresql://cdc@db/app?application_name=pgviewkit",
    ],
)
def test_uri_query_parameters_are_rejected_because_the_pinned_connector_ignores_them(
    uri: str,
) -> None:
    with pytest.raises(PostgresConfigurationError, match="query parameters are unsupported"):
        _config(uri=uri)


@pytest.mark.parametrize(
    "uri",
    [
        "postgresql://cdc%2Breader@db/chinook",
        "postgresql://cdc:pass%40word@db/chinook",
        "postgresql://cdc@db/chinook%20test",
        "postgresql://cdc@DB/chinook",
        "postgresql://cdc@[::1]/chinook",
        "postgresql://cdc@db:05432/chinook",
        "postgresql://cdc@db/.",
        "postgresql://cdc@db/..",
        "postgresql://cdc@127.1/chinook",
        "postgresql://cdc@0177.0.0.1/chinook",
        "postgresql://cdc@2130706433/chinook",
        "postgresql://cdc@db.1/chinook",
    ],
)
def test_uri_rejects_forms_without_cross_language_canonical_identity(uri: str) -> None:
    with pytest.raises(PostgresConfigurationError, match=r"canonical|unescaped"):
        _config(uri=uri)


def test_network_host_and_optional_tls_fields_are_validated() -> None:
    with pytest.raises(PostgresConfigurationError, match="include a host"):
        _config(uri="postgresql://cdc@/chinook")
    with pytest.raises(PostgresConfigurationError, match="ssl_ca_pem"):
        _config(ssl_ca_pem=" ")
    with pytest.raises(PostgresConfigurationError, match="ssl_ca_location"):
        _config(ssl_ca_location="")
    with pytest.raises(PostgresConfigurationError, match="63-byte"):
        _config(publication="p" * 64)

    config = _config(ssl_ca_pem="certificate", ssl_ca_location="/certs/root.pem")
    assert config.transport_config()["ssl_ca_pem"] == "certificate"
    assert config.transport_config()["ssl_ca_location"] == "/certs/root.pem"
    assert "name" not in build_postgres_cdc_connector(config)


class _ScalarResult:
    def __init__(self, value: object = None):
        self.value = value

    def scalar_one(self) -> object:
        return self.value


class _StateTransaction:
    def __init__(self, connection: _StateConnection):
        self.connection = connection
        self.rows_before = {relation: dict(rows) for relation, rows in connection.rows.items()}
        self.slots_before = dict(connection.slots)
        self.committed = False
        self.rolled_back = False

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.connection.rows = {relation: dict(rows) for relation, rows in self.rows_before.items()}
        # PostgreSQL replication-slot deletion is non-transactional: ROLLBACK
        # restores ETL rows but not slots already dropped in this transaction.
        self.rolled_back = True


class _StateConnection:
    def __init__(
        self,
        *,
        present_relations: set[str] | None = None,
        rows: dict[str, dict[int, int]] | None = None,
        slots: dict[str, bool] | None = None,
        fail_on_sql: str | None = None,
        ignore_delete_for: str | None = None,
    ) -> None:
        self.present_relations = (
            set(postgres_module._ETL_STATE_RELATIONS)
            if present_relations is None
            else set(present_relations)
        )
        self.rows = {
            relation: dict(relation_rows) for relation, relation_rows in (rows or {}).items()
        }
        self.slots = dict(slots or {})
        self.fail_on_sql = fail_on_sql
        self.ignore_delete_for = ignore_delete_for
        self.executions: list[tuple[str, dict[str, object]]] = []
        self.transactions: list[_StateTransaction] = []

    def begin(self) -> _StateTransaction:
        transaction = _StateTransaction(self)
        self.transactions.append(transaction)
        return transaction

    @staticmethod
    def _slot_prefix(escaped_pattern: object) -> str:
        pattern = str(escaped_pattern)
        assert pattern.endswith("%")
        return (
            pattern[:-1]
            .replace("\\\\", "\x00")
            .replace("\\_", "_")
            .replace("\\%", "%")
            .replace("\x00", "\\")
        )

    def _matching_slots(self, parameters: dict[str, object]) -> set[str]:
        apply_slot = str(parameters["apply_slot"])
        table_sync_prefix = self._slot_prefix(parameters["table_sync_pattern"])
        return {
            slot_name
            for slot_name in self.slots
            if slot_name == apply_slot or slot_name.startswith(table_sync_prefix)
        }

    def execute(
        self,
        statement: object,
        parameters: dict[str, object] | None = None,
    ) -> _ScalarResult:
        sql = str(statement)
        bound = dict(parameters or {})
        self.executions.append((sql, bound))
        if self.fail_on_sql is not None and self.fail_on_sql in sql:
            raise RuntimeError("synthetic database failure with password=not-leaked")

        if "to_regclass" in sql:
            return _ScalarResult(str(bound["relation"]) in self.present_relations)
        if "pg_advisory_xact_lock" in sql:
            return _ScalarResult(None)
        if "pg_drop_replication_slot" in sql:
            for slot_name in self._matching_slots(bound):
                self.slots.pop(slot_name)
            return _ScalarResult(None)
        if "pg_catalog.pg_replication_slots" in sql:
            matching = self._matching_slots(bound)
            if "AND active" in sql:
                matching = {slot_name for slot_name in matching if self.slots[slot_name]}
            return _ScalarResult(len(matching))

        for relation in postgres_module._ETL_STATE_RELATIONS:
            if f"FROM {relation}" not in sql:
                continue
            pipeline_id = int(bound["pipeline_id"])
            if sql.startswith("DELETE"):
                if relation != self.ignore_delete_for:
                    self.rows.setdefault(relation, {}).pop(pipeline_id, None)
                return _ScalarResult(None)
            return _ScalarResult(self.rows.get(relation, {}).get(pipeline_id, 0))
        raise AssertionError(f"unexpected state-store SQL: {sql}")


class _StateConnectionContext:
    def __init__(self, connection: _StateConnection):
        self.connection = connection

    def __enter__(self) -> _StateConnection:
        return self.connection

    def __exit__(self, *_args: object) -> None:
        return None


class _StateEngine:
    def __init__(self, connection: _StateConnection):
        self.connection = connection
        self.connect_count = 0

    def connect(self) -> _StateConnectionContext:
        self.connect_count += 1
        return _StateConnectionContext(self.connection)


def _signed_test_pipeline_id(config: PostgresCDCConfig) -> int:
    pipeline_id = postgres_cdc_pipeline_id(config)
    return pipeline_id if pipeline_id < 1 << 63 else pipeline_id - (1 << 64)


def _state_rows(
    pipeline_ids: list[int],
    *,
    count: int = 1,
) -> dict[str, dict[int, int]]:
    return {
        relation: dict.fromkeys(pipeline_ids, count)
        for relation in postgres_module._ETL_STATE_RELATIONS
    }


def test_postgres_cdc_pipeline_id_matches_the_pinned_feldera_identity() -> None:
    config = _config()

    assert postgres_cdc_pipeline_id(config) == 13_406_054_229_111_921_695
    assert _signed_test_pipeline_id(config) == -5_040_689_844_597_629_921
    assert postgres_cdc_pipeline_id(
        _config(uri="postgresql://other:new-password@db.internal:5433/chinook")
    ) == postgres_cdc_pipeline_id(config)
    assert postgres_cdc_pipeline_id(
        _config(uri="postgresql://cdc@db.internal/chinook")
    ) == postgres_cdc_pipeline_id(_config(uri="postgresql://cdc@db.internal:5432/chinook"))

    changed_configs = (
        _config(uri="postgresql://cdc@other.internal:5433/chinook"),
        _config(uri="postgresql://cdc@db.internal:5432/chinook"),
        _config(uri="postgresql://cdc@db.internal:5433/other"),
        _config(publication="other_publication"),
        _config(source_table="public.other_table"),
    )
    assert all(
        postgres_cdc_pipeline_id(changed) != postgres_cdc_pipeline_id(config)
        for changed in changed_configs
    )


@pytest.mark.parametrize("relation", postgres_module._ETL_STATE_RELATIONS)
def test_postgres_cdc_state_check_detects_every_state_relation(relation: str) -> None:
    config = _config()
    signed_id = _signed_test_pipeline_id(config)
    connection = _StateConnection(rows={relation: {signed_id: 1}})

    assert postgres_cdc_state_is_reset(connection, [config]) is False
    assert any(
        f"FROM {relation}" in sql and parameters["pipeline_id"] == signed_id
        for sql, parameters in connection.executions
    )


@pytest.mark.parametrize(
    "slot_name",
    [
        "supabase_etl_apply_13406054229111921695",
        "supabase_etl_table_sync_13406054229111921695_12345",
    ],
)
def test_postgres_cdc_state_check_detects_exact_connector_slots(slot_name: str) -> None:
    connection = _StateConnection(slots={slot_name: False})

    assert postgres_cdc_state_is_reset(connection, [_config()]) is False


def test_postgres_cdc_state_check_allows_absent_tables_and_unrelated_state() -> None:
    config = _config()
    pipeline_id = postgres_cdc_pipeline_id(config)
    unrelated_id = 42
    connection = _StateConnection(
        present_relations=set(),
        rows=_state_rows([unrelated_id]),
        slots={
            f"supabase_etl_apply_{unrelated_id}": True,
            f"supabase_etl_table_sync_{unrelated_id}_9": True,
            f"supabase_etl_table_sync_{pipeline_id}x_9": True,
        },
    )
    engine = _StateEngine(connection)

    assert postgres_cdc_state_is_reset(engine, [config]) is True
    assert engine.connect_count == 1
    assert connection.slots
    assert connection.rows


@pytest.mark.parametrize(
    "configs",
    [
        [],
        [_config(), _config(uri="postgresql://cdc@other.internal:5433/chinook")],
        [_config(), _config(uri="postgresql://other@db.internal:5433/chinook")],
        [_config(), _config(uri="postgresql://cdc@db.internal:5433/other")],
    ],
)
def test_postgres_cdc_state_operations_reject_empty_or_cross_database_groups(
    configs: list[PostgresCDCConfig],
) -> None:
    connection = _StateConnection()

    with pytest.raises(ValueError, match=r"at least one|one endpoint"):
        postgres_cdc_state_is_reset(connection, configs)
    assert connection.executions == []


def test_reset_postgres_cdc_state_requires_literal_ack_before_database_access() -> None:
    connection = _StateConnection()

    with pytest.raises(
        PostgresConfigurationError,
        match="destructive_acknowledged=True",
    ):
        reset_postgres_cdc_state(
            connection,
            [_config()],
            destructive_acknowledged=False,  # type: ignore[arg-type]
        )
    assert connection.executions == []
    assert connection.transactions == []


def test_reset_postgres_cdc_state_refuses_incomplete_store_and_rolls_back() -> None:
    config = _config()
    signed_id = _signed_test_pipeline_id(config)
    present = set(postgres_module._ETL_STATE_RELATIONS)
    present.remove("etl.replication_progress")
    connection = _StateConnection(
        present_relations=present,
        rows=_state_rows([signed_id]),
    )

    with pytest.raises(PostgresConfigurationError, match="state store is incomplete"):
        reset_postgres_cdc_state(
            connection,
            [config],
            destructive_acknowledged=True,
        )

    assert connection.transactions[0].rolled_back is True
    assert connection.transactions[0].committed is False
    assert connection.rows == _state_rows([signed_id])


@pytest.mark.parametrize(
    "slot_name",
    [
        "supabase_etl_apply_13406054229111921695",
        "supabase_etl_table_sync_13406054229111921695_54321",
    ],
)
def test_reset_postgres_cdc_state_refuses_active_slots_and_rolls_back(
    slot_name: str,
) -> None:
    config = _config()
    signed_id = _signed_test_pipeline_id(config)
    connection = _StateConnection(
        rows=_state_rows([signed_id]),
        slots={slot_name: True},
    )

    with pytest.raises(PostgresConfigurationError, match="slots are active"):
        reset_postgres_cdc_state(
            connection,
            [config],
            destructive_acknowledged=True,
        )

    assert connection.transactions[0].rolled_back is True
    assert connection.rows == _state_rows([signed_id])
    assert connection.slots == {slot_name: True}


def test_reset_postgres_cdc_state_is_exact_transactional_and_preserves_unrelated_state() -> None:
    invoice = _config()
    customer = _config(
        publication="customer_publication",
        source_table='"public"."Customer"',
    )
    target_unsigned_ids = {
        postgres_cdc_pipeline_id(invoice),
        postgres_cdc_pipeline_id(customer),
    }
    target_signed_ids = {
        _signed_test_pipeline_id(invoice),
        _signed_test_pipeline_id(customer),
    }
    unrelated_unsigned_id = 77
    unrelated_signed_id = 77
    rows = _state_rows([*target_signed_ids, unrelated_signed_id])
    slots = {
        **{f"supabase_etl_apply_{pipeline_id}": False for pipeline_id in target_unsigned_ids},
        **{
            f"supabase_etl_table_sync_{pipeline_id}_{index}": False
            for index, pipeline_id in enumerate(target_unsigned_ids, start=10)
        },
        f"supabase_etl_apply_{unrelated_unsigned_id}": False,
        f"supabase_etl_table_sync_{unrelated_unsigned_id}_88": False,
    }
    connection = _StateConnection(rows=rows, slots=slots)
    engine = _StateEngine(connection)

    reset_ids = reset_postgres_cdc_state(
        engine,
        [customer, invoice],
        destructive_acknowledged=True,
    )

    assert reset_ids == tuple(sorted(target_unsigned_ids))
    assert engine.connect_count == 2
    assert connection.transactions[0].committed is True
    assert connection.transactions[0].rolled_back is False
    assert all(
        target_id not in relation_rows
        for relation_rows in connection.rows.values()
        for target_id in target_signed_ids
    )
    assert all(
        relation_rows == {unrelated_signed_id: 1} for relation_rows in connection.rows.values()
    )
    assert connection.slots == {
        f"supabase_etl_apply_{unrelated_unsigned_id}": False,
        f"supabase_etl_table_sync_{unrelated_unsigned_id}_88": False,
    }
    assert postgres_cdc_state_is_reset(engine, [invoice, customer]) is True
    assert any("pg_advisory_xact_lock" in sql for sql, _ in connection.executions)
    assert any("pg_drop_replication_slot" in sql for sql, _ in connection.executions)


def test_reset_postgres_cdc_state_normalizes_partial_failure_and_restores_sql_rows() -> None:
    config = _config()
    unsigned_id = postgres_cdc_pipeline_id(config)
    signed_id = _signed_test_pipeline_id(config)
    rows = _state_rows([signed_id])
    slots = {
        f"supabase_etl_apply_{unsigned_id}": False,
        f"supabase_etl_table_sync_{unsigned_id}_17": False,
    }
    connection = _StateConnection(
        rows=rows,
        slots=slots,
        fail_on_sql="DELETE FROM etl.table_schemas",
    )

    with pytest.raises(PostgresConfigurationError, match="may be partial") as raised:
        reset_postgres_cdc_state(
            connection,
            [config],
            destructive_acknowledged=True,
        )

    assert connection.transactions[0].rolled_back is True
    assert connection.transactions[0].committed is False
    assert connection.rows == rows
    assert connection.slots == {}
    assert "password" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True


def test_reset_postgres_cdc_state_fails_closed_when_commit_cannot_be_verified() -> None:
    config = _config()
    signed_id = _signed_test_pipeline_id(config)
    connection = _StateConnection(
        rows=_state_rows([signed_id]),
        ignore_delete_for="etl.replication_state",
    )

    with pytest.raises(PostgresConfigurationError, match="could not be verified"):
        reset_postgres_cdc_state(
            connection,
            [config],
            destructive_acknowledged=True,
        )

    assert connection.transactions[0].committed is True
    assert connection.rows["etl.replication_state"] == {signed_id: 1}


def test_identifier_and_redaction_edge_cases_do_not_expose_input() -> None:
    with pytest.raises(PostgresConfigurationError, match="NUL"):
        quote_postgres_identifier("bad\x00name")
    with pytest.raises(PostgresConfigurationError, match="63-byte"):
        quote_postgres_identifier("é" * 32)
    with pytest.raises(PostgresConfigurationError, match="NUL"):
        normalize_postgres_relation('""')

    assert redact_postgres_uri("postgresql://db:not-a-port/app") == ("<redacted-postgres-uri>")
    value = ({"private_token": "secret"}, bytearray(b"safe"))
    redacted = redact_connector_secrets(value)
    assert redacted[0]["private_token"] == "<redacted>"
    assert redacted[1] == bytearray(b"safe")
    assert redacted[1] is not value[1]


class _MappingRows:
    def __init__(self, row: dict[str, object] | None):
        self.row = row

    def first(self) -> dict[str, object] | None:
        return self.row


class _MappingsResult:
    def __init__(self, row: dict[str, object] | None):
        self.row = row

    def mappings(self) -> _MappingRows:
        return _MappingRows(self.row)


class _MappedRow:
    def __init__(self, row: dict[str, object]):
        self._mapping = row


class _FirstResult:
    def __init__(self, row: dict[str, object] | None):
        self.row = row

    def first(self) -> _MappedRow | None:
        return None if self.row is None else _MappedRow(self.row)


class _ExecuteOnly:
    def __init__(self, result: object):
        self.result = result

    def execute(self, _sql: str) -> object:
        return self.result


class _ChildContext:
    def __init__(self, child: object):
        self.child = child

    def __enter__(self) -> object:
        return self.child

    def __exit__(self, *_args: object) -> None:
        return None


class _ConnectOnly:
    def __init__(self, child: object):
        self.child = child

    def connect(self) -> _ChildContext:
        return _ChildContext(self.child)


class _Description:
    def __init__(self, name: str):
        self.name = name

    def __getitem__(self, index: int) -> str:
        if index != 0:
            raise IndexError(index)
        return self.name


class _Cursor:
    def __init__(
        self,
        row: object,
        *,
        description: object = (),
        execute_error: Exception | None = None,
    ) -> None:
        self.row = row
        self.description = description
        self.execute_error = execute_error
        self.closed = False

    def execute(self, _sql: str) -> None:
        if self.execute_error is not None:
            raise self.execute_error

    def fetchone(self) -> object:
        return self.row

    def close(self) -> None:
        self.closed = True


class _DBAPIConnection:
    def __init__(self, cursor: _Cursor):
        self.value = cursor

    def cursor(self) -> _Cursor:
        return self.value


def test_sync_validator_supports_sqlalchemy_result_engine_execute_and_dbapi_shapes() -> None:
    healthy = _healthy_row()
    via_mappings = validate_logical_replication(
        _ExecuteOnly(_MappingsResult(healthy)),
        _config(),
        raise_on_error=True,
    )
    via_first = validate_logical_replication(
        _ExecuteOnly(_FirstResult(healthy)),
        _config(),
        raise_on_error=True,
    )
    via_engine = validate_logical_replication(
        _ConnectOnly(_ExecuteOnly(_MappingsResult(healthy))),
        _config(),
        raise_on_error=True,
    )
    names = [_Description(name) for name in healthy]
    cursor = _Cursor(tuple(healthy.values()), description=names)
    via_dbapi = validate_logical_replication(
        _DBAPIConnection(cursor),
        _config(),
        raise_on_error=True,
    )
    mapping_cursor = _Cursor(healthy)
    via_mapping_dbapi = validate_logical_replication(
        _DBAPIConnection(mapping_cursor),
        _config(),
        raise_on_error=True,
    )

    assert all(
        report.ok
        for report in (
            via_mappings,
            via_first,
            via_engine,
            via_dbapi,
            via_mapping_dbapi,
        )
    )
    assert cursor.closed is True
    assert mapping_cursor.closed is True


@pytest.mark.parametrize(
    "connection",
    [
        _ExecuteOnly(_MappingsResult(None)),
        _ExecuteOnly(_FirstResult(None)),
        _ExecuteOnly(object()),
        _DBAPIConnection(_Cursor(None)),
        _DBAPIConnection(_Cursor(tuple(_healthy_row().values()), description=None)),
        object(),
    ],
)
def test_sync_validator_rejects_empty_or_unmappable_driver_results(
    connection: object,
) -> None:
    with pytest.raises((ReplicationValidationError, TypeError)):
        validate_logical_replication(connection, _config())


class _AsyncCursor:
    def __init__(self, row: object, description: object):
        self.row = row
        self.description = description

    async def __aenter__(self) -> _AsyncCursor:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def execute(self, _sql: str) -> None:
        return None

    async def fetchone(self) -> object:
        return self.row


class _AsyncDBAPI:
    def __init__(self, cursor: _AsyncCursor):
        self.value = cursor

    async def cursor(self) -> _AsyncCursor:
        return self.value


class _AsyncExecute:
    def __init__(self, result: object):
        self.result = result

    async def execute(self, _sql: str) -> object:
        return self.result


class _TrackingAsyncExecute(_AsyncExecute):
    def __init__(self, result: object, *, active: bool = False):
        super().__init__(result)
        self.active = active
        self.rollback_count = 0

    def in_transaction(self) -> bool:
        return self.active

    async def execute(self, _sql: str) -> object:
        self.active = True
        return await super().execute(_sql)

    async def rollback(self) -> None:
        self.rollback_count += 1
        self.active = False


class _AsyncDriverSQL:
    def __init__(self, result: object):
        self.result = result

    async def exec_driver_sql(self, _sql: str) -> object:
        return self.result


class _AsyncContext:
    def __init__(self, child: object):
        self.child = child

    async def __aenter__(self) -> object:
        return self.child

    async def __aexit__(self, *_args: object) -> None:
        return None


class _AsyncConnect:
    def __init__(self, child: object):
        self.child = child
        self.connect_calls = 0

    async def connect(self) -> _AsyncContext:
        self.connect_calls += 1
        return _AsyncContext(self.child)


@pytest.mark.asyncio
async def test_async_validator_supports_driver_sql_execute_engine_and_dbapi_shapes() -> None:
    healthy = _healthy_row()
    names = [_Description(name) for name in healthy]
    inputs = (
        _AsyncDriverSQL(_MappingsResult(healthy)),
        _AsyncExecute(_FirstResult(healthy)),
        _AsyncConnect(_AsyncExecute(_MappingsResult(healthy))),
        _AsyncDBAPI(_AsyncCursor(tuple(healthy.values()), names)),
        _AsyncDBAPI(_AsyncCursor(healthy, None)),
    )

    reports = [
        await validate_logical_replication_async(value, _config(), raise_on_error=True)
        for value in inputs
    ]

    assert all(report.ok for report in reports)
    engine = inputs[2]
    assert isinstance(engine, _AsyncConnect)
    assert engine.connect_calls == 1


@pytest.mark.asyncio
async def test_async_validator_rejects_sync_cursor_protocol_before_sql() -> None:
    class SyncCursor:
        execute_calls = 0
        fetch_calls = 0

        async def __aenter__(self) -> SyncCursor:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        def execute(self, _sql: str) -> None:
            self.execute_calls += 1

        def fetchone(self) -> None:
            self.fetch_calls += 1

    class NativeCursorFactory:
        def __init__(self) -> None:
            self.value = SyncCursor()

        async def cursor(self) -> SyncCursor:
            return self.value

    connection = NativeCursorFactory()
    with pytest.raises(TypeError, match=r"cursor execute.*native async"):
        await validate_logical_replication_async(connection, _config())
    assert connection.value.execute_calls == 0
    assert connection.value.fetch_calls == 0


@pytest.mark.asyncio
async def test_async_validator_requires_and_owns_native_async_checkout_close() -> None:
    class Connection:
        def __init__(
            self,
            *,
            close_mode: str,
        ) -> None:
            self.close_mode = close_mode
            self.query_calls = 0
            self.close_calls = 0
            self.invalidations = 0

        async def exec_driver_sql(self, sql: str) -> _MappingsResult:
            self.query_calls += 1
            if "has_function_privilege" in sql:
                return _MappingsResult(
                    {
                        "can_read_control_system": True,
                        "can_read_control_checkpoint": True,
                    }
                )
            return _MappingsResult(_healthy_row())

        async def invalidate(self) -> None:
            self.invalidations += 1

    class NativeCloseConnection(Connection):
        async def close(self) -> None:
            self.close_calls += 1
            if self.close_mode == "fail":
                raise RuntimeError("synthetic close failure")

    class SyncCloseConnection(Connection):
        def close(self) -> None:
            self.close_calls += 1

    class NoCloseConnection(Connection):
        pass

    class Engine:
        def __init__(self, connection: Connection):
            self.connection = connection

        async def connect(self) -> Connection:
            return self.connection

    successful = NativeCloseConnection(close_mode="ok")
    report = await validate_logical_replication_async(
        Engine(successful),
        _config(),
        raise_on_error=True,
    )
    assert report.ok
    assert successful.query_calls == 2
    assert successful.close_calls == 1

    for invalid in (
        SyncCloseConnection(close_mode="sync"),
        NoCloseConnection(close_mode="missing"),
    ):
        with pytest.raises(TypeError, match="native async close"):
            await validate_logical_replication_async(Engine(invalid), _config())
        assert invalid.query_calls == 0
        assert invalid.close_calls == 0

    failing = NativeCloseConnection(close_mode="fail")
    with pytest.raises(ReplicationValidationError, match="details redacted"):
        await validate_logical_replication_async(Engine(failing), _config())
    assert failing.query_calls == 2
    assert failing.close_calls == 1
    assert failing.invalidations == 1


@pytest.mark.asyncio
async def test_async_validator_restores_only_its_implicit_borrowed_transaction() -> None:
    idle = _TrackingAsyncExecute(_MappingsResult(_healthy_row()))
    report = await validate_logical_replication_async(
        idle,
        _config(),
        raise_on_error=True,
    )
    assert report.ok
    assert idle.in_transaction() is False
    assert idle.rollback_count == 1

    caller_transaction = _TrackingAsyncExecute(
        _MappingsResult(_healthy_row()),
        active=True,
    )
    report = await validate_logical_replication_async(
        caller_transaction,
        _config(),
        raise_on_error=True,
    )
    assert report.ok
    assert caller_transaction.in_transaction() is True
    assert caller_transaction.rollback_count == 0


@pytest.mark.asyncio
async def test_async_validator_rejects_empty_rows_bad_shapes_and_redacts_driver_errors() -> None:
    with pytest.raises(ReplicationValidationError, match="no row"):
        await validate_logical_replication_async(
            _AsyncDBAPI(_AsyncCursor(None, [])),
            _config(),
        )
    with pytest.raises(ReplicationValidationError, match="did not return columns"):
        await validate_logical_replication_async(
            _AsyncDBAPI(_AsyncCursor(tuple(_healthy_row().values()), None)),
            _config(),
        )
    with pytest.raises(TypeError):
        await validate_logical_replication_async(object(), _config())

    class _Broken:
        async def fetchrow(self, _sql: str) -> object:
            raise RuntimeError(URI)

    with pytest.raises(ReplicationValidationError, match="details redacted") as raised:
        await validate_logical_replication_async(_Broken(), _config())
    assert URI not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True


def test_setup_chooses_a_noncolliding_dollar_quote_tag() -> None:
    config = _config(publication="pub$pgviewkit$")
    plan = generate_postgres_setup(config)

    assert "DO $pgviewkit_1$" in plan.sql
    assert plan.sql.count("$pgviewkit_1$") == 2
