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
    quote_postgres_identifier,
    redact_connector_secrets,
    redact_postgres_uri,
    validate_logical_replication,
    validate_logical_replication_async,
)

URI = "postgresql://cdc:supersëcret@db.internal:5433/chinook?sslmode=require"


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


def test_preflight_runs_one_read_only_catalog_query_and_returns_secret_free_report() -> None:
    connection = _Connection(_healthy_row())
    config = _config()

    report = validate_logical_replication(connection, config, raise_on_error=True)

    assert report.ok is True
    assert report.errors == ()
    assert report.warnings == ()
    assert report.source_table == 'public."Invoice"'
    assert report.publication == "chinook_publication"
    assert tuple(check.code for check in report.checks[17:]) == (
        "publication_exists",
        "publication_has_table",
        "publication_no_row_filter",
        "publication_all_columns",
        "publication_is_dedicated",
        "publication_insert",
        "publication_update",
        "publication_delete",
    )
    assert len(connection.statements) == 1
    sql = connection.statements[0]
    assert "pg_catalog.pg_replication_slots" in sql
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
        (
            {"publication_has_no_row_filter": False},
            "publication_no_row_filter",
        ),
        (
            {"publication_includes_all_columns": False},
            "publication_all_columns",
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


@pytest.mark.asyncio
async def test_async_preflight_has_the_same_contract() -> None:
    connection = _AsyncConnection(_healthy_row())

    report = await validate_logical_replication_async(
        connection,
        _config(),
        raise_on_error=True,
    )

    assert report.ok is True
    assert len(connection.statements) == 1
    assert URI not in connection.statements[0]


def test_setup_generation_is_reviewable_idempotent_sql_and_never_contains_credentials() -> None:
    plan = generate_postgres_setup(_config())

    assert plan.publication == "chinook_publication"
    assert plan.source_table == 'public."Invoice"'
    assert len(plan.statements) == 3
    assert "source_kind <> 'r'" in plan.statements[0]
    assert "ordinary non-partitioned source table" in plan.statements[0]
    assert 'ALTER TABLE ONLY "public"."Invoice" REPLICA IDENTITY FULL;' in plan.sql
    assert 'CREATE PUBLICATION "chinook_publication" FOR TABLE "public"."Invoice"' in plan.sql
    assert 'ALTER PUBLICATION "chinook_publication" ADD TABLE "public"."Invoice"' in plan.sql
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


def test_optional_truncate_guard_uses_a_table_trigger_and_is_secret_free() -> None:
    config = _config()
    guard = generate_postgres_truncate_guard(config)
    guarded_plan = generate_postgres_setup(config, include_truncate_guard=True)

    assert "RETURNS trigger" in guard
    assert "BEFORE TRUNCATE ON" in guard
    assert "CREATE EVENT TRIGGER" not in guard
    assert "pg_catalog.pg_trigger" in guard
    assert "existing_tgfoid" in guard
    assert "existing_tgtype <> 34" in guard
    assert "existing_tgenabled NOT IN ('O', 'A')" in guard
    assert "::pg_catalog.regprocedure" in guard
    assert "does not enforce the expected contract" in guard
    assert guard in guarded_plan.statements
    assert len(guarded_plan.statements) == 4
    assert URI not in guard


@pytest.mark.parametrize(
    "uri",
    [
        "postgresql://cdc@db/app?host=",
        "postgresql://cdc@db/app?host=a&host=b",
        "postgresql://cdc@db/app?dbname=",
        "postgresql://cdc@db/app?port=abc",
        "postgresql://cdc@db/app?port=0",
        "postgresql://cdc@db/app?port=65536",
    ],
)
def test_uri_query_parameters_are_unambiguous_and_bounded(uri: str) -> None:
    with pytest.raises(PostgresConfigurationError):
        _config(uri=uri)


def test_uri_identity_is_percent_decoded_and_conflicting_overrides_are_rejected() -> None:
    config = _config(
        uri=("postgresql://cdc%2Breader@db/chinook%20test?user=cdc%2Breader&dbname=chinook%20test")
    )
    assert config.expected_user == "cdc+reader"
    assert config.expected_database == "chinook test"

    with pytest.raises(PostgresConfigurationError, match=r"user.*conflicts"):
        _config(uri="postgresql://cdc@db/chinook?user=admin")
    with pytest.raises(PostgresConfigurationError, match=r"dbname.*conflicts"):
        _config(uri="postgresql://cdc@db/chinook?dbname=other")


def test_unix_socket_uri_and_optional_tls_fields_are_validated() -> None:
    socket_config = _config(uri="postgresql://cdc@/chinook?host=/var/run/postgresql")
    assert "host=/var/run/postgresql" in socket_config.transport_config()["uri"]
    assert "name" not in build_postgres_cdc_connector(socket_config)

    with pytest.raises(PostgresConfigurationError, match="ssl_ca_pem"):
        _config(ssl_ca_pem=" ")
    with pytest.raises(PostgresConfigurationError, match="ssl_ca_location"):
        _config(ssl_ca_location="")
    with pytest.raises(PostgresConfigurationError, match="63-byte"):
        _config(publication="p" * 64)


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

    def cursor(self) -> _AsyncCursor:
        return self.value


class _AsyncExecute:
    def __init__(self, result: object):
        self.result = result

    async def execute(self, _sql: str) -> object:
        return self.result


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

    def connect(self) -> _AsyncContext:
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
