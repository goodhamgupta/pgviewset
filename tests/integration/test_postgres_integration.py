from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterator

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from pgviewkit.controller import (
    ControllerOwnershipError,
    DeploymentGenerationConflictError,
    PostgresAdvisoryLock,
    PostgresDeploymentLedger,
    StaleDeploymentGenerationError,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    quote_postgres_identifier,
    validate_logical_replication,
)
from pgviewkit.sqlalchemy import (
    SchemaMappingError,
    UnsupportedPostgresTypeError,
    reflect_table,
)

pytestmark = pytest.mark.integration


def _connector_uri(engine: sa.Engine) -> str:
    return engine.url.set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture
def isolated_schema(postgres_engine: sa.Engine) -> Iterator[str]:
    schema = f"pgviewkit_it_{uuid.uuid4().hex[:12]}"
    quoted = quote_postgres_identifier(schema)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE SCHEMA {quoted}")
    try:
        yield schema
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {quoted} CASCADE")


def test_live_reflection_setup_preflight_and_crud(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    metadata = sa.MetaData()
    orders = sa.Table(
        "orders",
        metadata,
        sa.Column("tenant_id", sa.Integer(), primary_key=True),
        sa.Column("order_id", sa.BigInteger(), primary_key=True),
        sa.Column("amount", sa.Numeric(12, 2), nullable=False),
        sa.Column("attributes", postgresql.JSONB(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=False), nullable=False),
        schema=isolated_schema,
    )
    metadata.create_all(postgres_engine)
    publication = f"pgviewkit_pub_{uuid.uuid4().hex[:12]}"
    source_table = (
        f"{quote_postgres_identifier(isolated_schema)}.{quote_postgres_identifier('orders')}"
    )
    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=publication,
        source_table=source_table,
    )
    plan = generate_postgres_setup(config, include_truncate_guard=True)

    try:
        registration = reflect_table(
            postgres_engine,
            "orders",
            schema=isolated_schema,
            require_primary_key=True,
        )
        assert registration.primary_key == ("tenant_id", "order_id")
        assert tuple(column.sql_type for column in registration.columns) == (
            "INTEGER",
            "BIGINT",
            "DECIMAL(12, 2)",
            "VARIANT",
            "TIMESTAMP",
        )
        assert '"attributes" VARIANT NULL' in registration.ddl()

        # Setup is explicit operator work. Applying it twice verifies that the
        # generated publication membership and replica identity SQL is idempotent.
        for _ in range(2):
            with postgres_engine.begin() as connection:
                for statement in plan.statements:
                    connection.exec_driver_sql(statement)

        report = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert report.ok is True
        assert report.wal_level == "logical"
        assert report.source_table == f"{isolated_schema}.orders"
        assert report.errors == ()

        with postgres_engine.begin() as connection:
            connection.execute(
                orders.insert().values(
                    tenant_id=1,
                    order_id=10,
                    amount="12.50",
                    attributes={"channel": "web"},
                    created_at="2026-07-25 12:00:00",
                )
            )
            connection.execute(
                orders.update().where(orders.c.order_id == 10).values(amount="15.75")
            )
            connection.execute(orders.delete().where(orders.c.order_id == 10))

        with (
            pytest.raises(sa.exc.DBAPIError, match="TRUNCATE is forbidden"),
            postgres_engine.begin() as connection,
        ):
            connection.exec_driver_sql(f"TRUNCATE TABLE {source_table}")
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP PUBLICATION IF EXISTS {quote_postgres_identifier(publication)}"
            )


def test_live_reflection_fails_closed_for_keyless_and_schema_drift(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {quoted_schema}.keyless (value TEXT NOT NULL)")
        connection.exec_driver_sql(
            f"CREATE TABLE {quoted_schema}.drifted "
            "(id BIGINT PRIMARY KEY, observed_at TIMESTAMPTZ NOT NULL)"
        )

    with pytest.raises(SchemaMappingError, match="missing_primary_key"):
        reflect_table(
            postgres_engine,
            "keyless",
            schema=isolated_schema,
            require_primary_key=True,
        )
    with pytest.raises(UnsupportedPostgresTypeError, match="timezone-aware"):
        reflect_table(
            postgres_engine,
            "drifted",
            schema=isolated_schema,
            require_primary_key=True,
        )


def test_live_state_store_requires_schema_usage_and_create_independently(
    postgres_engine: sa.Engine,
) -> None:
    role = f"pgviewkit_priv_{uuid.uuid4().hex[:12]}"
    role_identifier = quote_postgres_identifier(role)
    password = uuid.uuid4().hex
    role_engine: sa.Engine | None = None
    role_created = False

    with postgres_engine.connect() as connection:
        is_superuser = bool(
            connection.exec_driver_sql(
                "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user"
            ).scalar_one()
        )
        etl_exists = bool(
            connection.exec_driver_sql(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'etl')"
            ).scalar_one()
        )
        database = str(connection.exec_driver_sql("SELECT current_database()").scalar_one())
    if not is_superuser:
        pytest.skip("schema-privilege integration test requires a disposable superuser")
    if etl_exists:
        pytest.skip("schema-privilege integration test requires an absent disposable etl schema")

    database_identifier = quote_postgres_identifier(database)
    try:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE ROLE {role_identifier} LOGIN REPLICATION PASSWORD '{password}'"
            )
            connection.exec_driver_sql(
                f"GRANT CREATE ON DATABASE {database_identifier} TO {role_identifier}"
            )
            connection.exec_driver_sql("CREATE SCHEMA etl")
            connection.exec_driver_sql("REVOKE ALL ON SCHEMA etl FROM PUBLIC")
            connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA etl TO {role_identifier}")
        role_created = True

        role_engine = sa.create_engine(
            postgres_engine.url.set(username=role, password=password),
            pool_pre_ping=True,
        )
        config = PostgresCDCConfig(
            uri=_connector_uri(role_engine),
            publication=f"missing_{uuid.uuid4().hex[:12]}",
            source_table="public.missing_pgviewkit_source",
        )

        usage_only = validate_logical_replication(role_engine, config)
        assert (
            next(check for check in usage_only.checks if check.code == "state_store_ddl").passed
            is False
        )

        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"REVOKE USAGE ON SCHEMA etl FROM {role_identifier}")
            connection.exec_driver_sql(f"GRANT CREATE ON SCHEMA etl TO {role_identifier}")

        create_only = validate_logical_replication(role_engine, config)
        assert (
            next(check for check in create_only.checks if check.code == "state_store_ddl").passed
            is False
        )

        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA etl TO {role_identifier}")

        both = validate_logical_replication(role_engine, config)
        assert (
            next(check for check in both.checks if check.code == "state_store_ddl").passed is True
        )
    finally:
        if role_engine is not None:
            role_engine.dispose()
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")
            if role_created:
                connection.exec_driver_sql(f"DROP OWNED BY {role_identifier}")
                connection.exec_driver_sql(f"DROP ROLE IF EXISTS {role_identifier}")


def test_live_state_store_setup_is_idempotent_and_connector_owned(
    postgres_engine: sa.Engine,
) -> None:
    with postgres_engine.connect() as connection:
        etl_exists = bool(
            connection.exec_driver_sql(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'etl')"
            ).scalar_one()
        )
        expected_owner = str(connection.exec_driver_sql("SELECT current_user").scalar_one())
    if etl_exists:
        pytest.skip("state-store setup integration test requires an absent disposable etl schema")

    plan = generate_postgres_state_store_setup()
    try:
        for _ in range(2):
            with postgres_engine.begin() as connection:
                for statement in plan.statements:
                    connection.exec_driver_sql(statement)

        with postgres_engine.connect() as connection:
            row = (
                connection.exec_driver_sql(
                    "SELECT r.rolname AS owner, "
                    "pg_catalog.has_schema_privilege(current_user, 'etl', 'USAGE') AS has_usage, "
                    "pg_catalog.has_schema_privilege(current_user, 'etl', 'CREATE') AS has_create "
                    "FROM pg_catalog.pg_namespace n "
                    "JOIN pg_catalog.pg_roles r ON r.oid = n.nspowner "
                    "WHERE n.nspname = 'etl'"
                )
                .mappings()
                .one()
            )
        assert row == {
            "owner": expected_owner,
            "has_usage": True,
            "has_create": True,
        }
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")


def test_live_setup_and_preflight_reject_partitioned_source(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.partitioned_source"
    publication = f"pgviewkit_partitioned_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(
            f"CREATE TABLE {source_table} ("
            "id BIGINT NOT NULL, bucket INTEGER NOT NULL, "
            "PRIMARY KEY (id, bucket)"
            ") PARTITION BY RANGE (bucket)"
        )
        connection.exec_driver_sql(
            f"CREATE TABLE {quoted_schema}.partitioned_source_0 "
            f"PARTITION OF {source_table} FOR VALUES FROM (0) TO (100)"
        )

    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=publication,
        source_table=source_table,
    )
    plan = generate_postgres_setup(config)
    with (
        pytest.raises(sa.exc.DBAPIError, match="ordinary non-partitioned"),
        postgres_engine.begin() as connection,
    ):
        for statement in plan.statements:
            connection.exec_driver_sql(statement)

    try:
        with postgres_engine.begin() as connection:
            publication_exists = connection.exec_driver_sql(
                "SELECT EXISTS ("
                "SELECT 1 FROM pg_catalog.pg_publication "
                f"WHERE pubname = '{publication}'"
                ")"
            ).scalar_one()
            assert publication_exists is False
            connection.exec_driver_sql(
                f"CREATE PUBLICATION {publication_identifier} FOR TABLE {source_table}"
            )

        report = validate_logical_replication(postgres_engine, config)
        assert (
            next(check for check in report.checks if check.code == "source_is_table").passed
            is False
        )
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {publication_identifier}")


def test_live_preflight_rejects_publication_row_filters_and_column_lists(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    with postgres_engine.connect() as connection:
        server_version_num = int(
            connection.exec_driver_sql(
                "SELECT current_setting('server_version_num')::integer"
            ).scalar_one()
        )
    if server_version_num < 150000:
        pytest.skip("publication row filters and column lists require PostgreSQL 15+")

    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.restricted_source"
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(
            f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)"
        )
        connection.exec_driver_sql(f"ALTER TABLE {source_table} REPLICA IDENTITY FULL")

    row_publication = f"pgviewkit_row_filter_{uuid.uuid4().hex[:12]}"
    column_publication = f"pgviewkit_columns_{uuid.uuid4().hex[:12]}"
    row_publication_identifier = quote_postgres_identifier(row_publication)
    column_publication_identifier = quote_postgres_identifier(column_publication)
    try:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"CREATE PUBLICATION {row_publication_identifier} "
                f"FOR TABLE {source_table} WHERE (id > 0)"
            )
            connection.exec_driver_sql(
                f"CREATE PUBLICATION {column_publication_identifier} FOR TABLE {source_table} (id)"
            )

        row_report = validate_logical_replication(
            postgres_engine,
            PostgresCDCConfig(
                uri=_connector_uri(postgres_engine),
                publication=row_publication,
                source_table=source_table,
            ),
        )
        column_report = validate_logical_replication(
            postgres_engine,
            PostgresCDCConfig(
                uri=_connector_uri(postgres_engine),
                publication=column_publication,
                source_table=source_table,
            ),
        )

        assert (
            next(
                check for check in row_report.checks if check.code == "publication_no_row_filter"
            ).passed
            is False
        )
        assert (
            next(
                check for check in column_report.checks if check.code == "publication_all_columns"
            ).passed
            is False
        )
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {row_publication_identifier}")
            connection.exec_driver_sql(
                f"DROP PUBLICATION IF EXISTS {column_publication_identifier}"
            )


def test_live_truncate_guard_rejects_a_disabled_same_name_trigger(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.guarded_source"
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")

    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=f"unused_{uuid.uuid4().hex[:12]}",
        source_table=source_table,
    )
    guard = generate_postgres_setup(config, include_truncate_guard=True).statements[-1]
    digest = hashlib.sha256(f"{isolated_schema}\0guarded_source".encode()).hexdigest()[:12]
    trigger = quote_postgres_identifier(f"pgviewkit_no_truncate_{digest}")

    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(guard)
        connection.exec_driver_sql(f"ALTER TABLE {source_table} DISABLE TRIGGER {trigger}")

    with (
        pytest.raises(sa.exc.DBAPIError, match="does not enforce the expected contract"),
        postgres_engine.begin() as connection,
    ):
        connection.exec_driver_sql(guard)

    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"ALTER TABLE {source_table} ENABLE TRIGGER {trigger}")
        connection.exec_driver_sql(guard)


def test_live_controller_advisory_lock_excludes_a_second_owner(
    postgres_engine: sa.Engine,
) -> None:
    first = PostgresAdvisoryLock(postgres_engine)
    second = PostgresAdvisoryLock(postgres_engine)

    with (
        first.acquire("pgviewkit-live-lock"),
        pytest.raises(ControllerOwnershipError, match="another controller"),
        second.acquire("pgviewkit-live-lock"),
    ):
        pytest.fail("a second session unexpectedly acquired the deployment lock")

    # Releasing the first session makes the same stable key acquirable again.
    with second.acquire("pgviewkit-live-lock"):
        pass


def test_live_deployment_ledger_compare_and_set_commits_only_success(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_ledger_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    with postgres_engine.begin() as connection:
        for statement in ledger.setup_statements:
            connection.exec_driver_sql(statement)
    try:
        first_hash = "a" * 64
        second_hash = "b" * 64
        with ledger.admit("orders", 1, first_hash) as first:
            assert first.apply_required is True
        with ledger.admit("orders", 1, first_hash) as retry:
            assert retry.apply_required is False

        with pytest.raises(RuntimeError), ledger.admit("orders", 2, second_hash):
            raise RuntimeError("simulated backend failure")
        # The failed generation was rolled back, so it can be admitted again.
        with ledger.admit("orders", 2, second_hash) as second:
            assert second.apply_required is True

        with (
            pytest.raises(StaleDeploymentGenerationError),
            ledger.admit("orders", 1, first_hash),
        ):
            pytest.fail("stale generation unexpectedly admitted")
        with (
            pytest.raises(DeploymentGenerationConflictError),
            ledger.admit("orders", 2, "c" * 64),
        ):
            pytest.fail("conflicting generation unexpectedly admitted")

        with postgres_engine.connect() as connection:
            row = connection.execute(
                sa.text(
                    f"SELECT generation, manifest_hash FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).one()
        assert row == (2, second_hash)
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )
