from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.capabilities import RuntimeIdentity
from pgviewkit.compiler import compile_pipeline
from pgviewkit.controller import (
    ControllerOwnershipError,
    DeploymentController,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentManifest,
    PostgresAdvisoryLock,
    PostgresDeploymentLedger,
    StaleDeploymentGenerationError,
)
from pgviewkit.inspection import (
    LedgerObservationState,
    PostgresDeploymentLedgerReader,
)
from pgviewkit.models import (
    CompiledProgram,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    postgres_cdc_pipeline_id,
    postgres_cdc_state_is_reset,
    quote_postgres_identifier,
    reset_postgres_cdc_state,
    validate_logical_replication,
)
from pgviewkit.sqlalchemy import (
    SchemaMappingError,
    UnsupportedPostgresTypeError,
    reflect_table,
)

pytestmark = pytest.mark.integration

_BACKEND_PIPELINE_ID = "01983f1e-7b2a-7c4d-8e9f-0123456789ab"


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
        with postgres_engine.connect() as connection:
            expected_identity = (
                connection.execute(
                    sa.text(
                        "SELECT "
                        "(pg_catalog.pg_control_system()).system_identifier "
                        "AS system_identifier, "
                        "(pg_catalog.pg_control_checkpoint()).timeline_id AS timeline_id, "
                        "(SELECT oid FROM pg_catalog.pg_database "
                        " WHERE datname = current_database()) AS database_oid, "
                        "pg_catalog.to_regclass(:source_table)::oid AS table_oid, "
                        "(SELECT oid FROM pg_catalog.pg_publication "
                        " WHERE pubname = :publication) AS publication_oid"
                    ),
                    {
                        "source_table": f"{isolated_schema}.orders",
                        "publication": publication,
                    },
                )
                .mappings()
                .one()
            )
        assert report.observed_identity is not None
        assert report.observed_identity.as_dict() == {
            key: int(value) for key, value in expected_identity.items()
        }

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


def test_live_preflight_fails_closed_without_control_identity_execute_privileges(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    role = f"pgviewkit_identity_{uuid.uuid4().hex[:12]}"
    role_identifier = quote_postgres_identifier(role)
    publication = f"pgviewkit_identity_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    source_table = (
        f"{quote_postgres_identifier(isolated_schema)}."
        f"{quote_postgres_identifier('identity_source')}"
    )
    with postgres_engine.connect() as connection:
        is_superuser = bool(
            connection.exec_driver_sql(
                "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user"
            ).scalar_one()
        )
    if not is_superuser:
        pytest.skip("control-identity privilege test requires a disposable superuser")

    role_url = postgres_engine.url.set(
        drivername="postgresql",
        username=role,
        password=None,
    )
    config = PostgresCDCConfig(
        uri=role_url.render_as_string(hide_password=False),
        publication=publication,
        source_table=source_table,
    )
    with postgres_engine.connect() as connection:
        transaction = connection.begin()
        try:
            connection.exec_driver_sql(f"CREATE ROLE {role_identifier} REPLICATION")
            connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")
            connection.exec_driver_sql(f"ALTER TABLE {source_table} REPLICA IDENTITY FULL")
            connection.exec_driver_sql(
                f"CREATE PUBLICATION {publication_identifier} FOR TABLE {source_table}"
            )
            connection.exec_driver_sql(
                f"GRANT USAGE ON SCHEMA {quote_postgres_identifier(isolated_schema)} "
                f"TO {role_identifier}"
            )
            connection.exec_driver_sql(f"GRANT SELECT ON TABLE {source_table} TO {role_identifier}")
            connection.exec_driver_sql(
                "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC"
            )
            connection.exec_driver_sql(
                "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() FROM PUBLIC"
            )
            connection.exec_driver_sql(f"SET ROLE {role_identifier}")

            denied = validate_logical_replication(connection, config)

            assert denied.observed_identity is None
            assert {check.code for check in denied.errors}.issuperset(
                {
                    "control_system_identity",
                    "control_checkpoint_identity",
                }
            )
            connection.exec_driver_sql("RESET ROLE")
            connection.exec_driver_sql(
                f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {role_identifier}"
            )
            connection.exec_driver_sql(
                f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() TO {role_identifier}"
            )
            connection.exec_driver_sql(f"SET ROLE {role_identifier}")

            granted = validate_logical_replication(connection, config)

            assert granted.observed_identity is not None
            assert all(
                check.passed
                for check in granted.checks
                if check.code
                in {
                    "control_system_identity",
                    "control_checkpoint_identity",
                }
            )
            connection.exec_driver_sql("RESET ROLE")
        finally:
            transaction.rollback()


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


def test_live_preflight_rejects_schema_level_publication_with_one_current_table(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    with postgres_engine.connect() as connection:
        server_version_num = int(
            connection.exec_driver_sql(
                "SELECT current_setting('server_version_num')::integer"
            ).scalar_one()
        )
        is_superuser = bool(
            connection.exec_driver_sql(
                "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user"
            ).scalar_one()
        )
    if server_version_num < 150000:
        pytest.skip("schema-level publications require PostgreSQL 15+")
    if not is_superuser:
        pytest.skip("schema-level publication integration test requires a superuser")

    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.schema_publication_source"
    publication = f"pgviewkit_schema_pub_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")
        connection.exec_driver_sql(f"ALTER TABLE {source_table} REPLICA IDENTITY FULL")
        connection.exec_driver_sql(
            f"CREATE PUBLICATION {publication_identifier} FOR TABLES IN SCHEMA {quoted_schema}"
        )
    try:
        report = validate_logical_replication(
            postgres_engine,
            PostgresCDCConfig(
                uri=_connector_uri(postgres_engine),
                publication=publication,
                source_table=source_table,
            ),
        )

        assert next(
            check for check in report.checks if check.code == "publication_has_table"
        ).passed
        dedicated = next(
            check for check in report.checks if check.code == "publication_is_dedicated"
        )
        assert dedicated.passed is False
        assert "FOR TABLES IN SCHEMA" in (dedicated.hint or "")
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {publication_identifier}")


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


def test_live_controller_shared_read_locks_exclude_mutations(
    postgres_engine: sa.Engine,
) -> None:
    first = PostgresAdvisoryLock(postgres_engine)
    second = PostgresAdvisoryLock(postgres_engine)
    pipeline_name = f"pgviewkit-live-shared-{uuid.uuid4().hex}"

    with (
        first.acquire_shared(pipeline_name),
        second.acquire_shared(pipeline_name),
        pytest.raises(ControllerOwnershipError, match="another controller"),
        first.acquire(pipeline_name),
    ):
        pytest.fail("an exclusive mutation lock bypassed shared readers")

    with (
        first.acquire(pipeline_name),
        pytest.raises(ControllerOwnershipError, match="being changed"),
        second.acquire_shared(pipeline_name),
    ):
        pytest.fail("a shared read lock bypassed an exclusive mutation")


def test_prepared_reads_share_lock_session_with_ledger_on_pool_size_two(
    postgres_database_url: str,
) -> None:
    engine = sa.create_engine(
        postgres_database_url,
        pool_size=2,
        max_overflow=0,
        pool_timeout=0.5,
        pool_pre_ping=True,
    )
    schema = f"pgviewkit_small_pool_{uuid.uuid4().hex[:12]}"
    pipeline_name = f"small_pool_reads_{uuid.uuid4().hex[:12]}"
    durable_ledger = PostgresDeploymentLedger(engine, schema=schema)
    program = compile_pipeline(
        PipelineSpec(
            name=pipeline_name,
            views=(MaterializedView(name="ready", query="SELECT 1 AS value"),),
        )
    )
    runtime_identity = RuntimeIdentity(
        version="0.324.0",
        revision="small-pool-test",
        build_id="small-pool-test-build",
        platform="linux/amd64",
    )
    manifest = DeploymentManifest.create(
        deployment_identity_key=b"small-pool-integration-deployment-key-v1",
        generation=1,
        program=program,
        runtime_identity=runtime_identity,
        sdk_version="0.324.0",
        alpha_accepted=True,
    )
    verification_barrier = Barrier(2)

    class BarrierLedger:
        connectable = engine

        def verify(
            self,
            observed_pipeline_name: str,
            generation: int,
            manifest_hash: str,
            *,
            postgres_pipeline_ids: tuple[int, ...] = (),
        ) -> BackendPipelineIdentity:
            verification_barrier.wait(timeout=5)
            return durable_ledger.verify(
                observed_pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            )

        def verify_on_connection(
            self,
            connection: Any,
            observed_pipeline_name: str,
            generation: int,
            manifest_hash: str,
            *,
            postgres_pipeline_ids: tuple[int, ...] = (),
        ) -> BackendPipelineIdentity:
            verification_barrier.wait(timeout=5)
            return durable_ledger.verify_on_connection(
                connection,
                observed_pipeline_name,
                generation,
                manifest_hash,
                postgres_pipeline_ids=postgres_pipeline_ids,
            )

    class ReadBackend:
        sdk_version = "0.324.0"

        def status(self, observed_pipeline_name: str) -> PipelineStatus:
            assert observed_pipeline_name == pipeline_name
            return PipelineStatus(
                pipeline_name=pipeline_name,
                state=PipelineState.RUNNING,
            )

        def deployed_program_identity(self, observed_pipeline_name: str) -> str:
            assert observed_pipeline_name == pipeline_name
            return manifest.program_identity

        def deployed_program_matches(
            self,
            observed_pipeline_name: str,
            observed_program: CompiledProgram,
        ) -> bool:
            return observed_pipeline_name == pipeline_name and observed_program == manifest.program

        def deployed_program_observation(
            self,
            observed_pipeline_name: str,
            observed_program: CompiledProgram,
            *,
            deployment_identity: str | None = None,
        ) -> BackendPipelineIdentity | None:
            if (
                observed_pipeline_name != pipeline_name
                or observed_program != manifest.program
                or deployment_identity != manifest.program_identity
            ):
                return None
            return BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1)

        def deployed_pipeline_identity(
            self,
            observed_pipeline_name: str,
        ) -> BackendPipelineIdentity | None:
            assert observed_pipeline_name == pipeline_name
            return BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1)

    try:
        with engine.begin() as connection:
            for statement in durable_ledger.setup_statements:
                connection.exec_driver_sql(statement)
        with durable_ledger.admit(
            pipeline_name,
            manifest.generation,
            manifest.manifest_hash,
        ) as admission:
            admission.record_backend_identity(BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1))
        controller = DeploymentController(
            ReadBackend(),  # type: ignore[arg-type]
            PostgresAdvisoryLock(engine),
            BarrierLedger(),  # type: ignore[arg-type]
            expected_sdk_version="0.324.0",
            deployment_identity_key=b"small-pool-integration-deployment-key-v1",
            source_schema_inspector=lambda _: program.source_schema_fingerprint,
        )
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [
                executor.submit(
                    controller.execute_for_manifest,
                    manifest,
                    lambda: "read-complete",
                )
                for _ in range(2)
            ]
            assert [future.result(timeout=5) for future in futures] == [
                "read-complete",
                "read-complete",
            ]
    finally:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )
        engine.dispose()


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
            first.record_backend_identity(BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1))
        with ledger.admit("orders", 1, first_hash) as retry:
            assert retry.apply_required is False
            assert retry.current_backend_identity == BackendPipelineIdentity(
                _BACKEND_PIPELINE_ID,
                1,
            )

        with pytest.raises(RuntimeError), ledger.admit("orders", 2, second_hash):
            raise RuntimeError("simulated backend failure")
        # The failed generation was rolled back, so it can be admitted again.
        with ledger.admit("orders", 2, second_hash) as second:
            assert second.apply_required is True
            second.record_backend_identity(BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 2))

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
                    "SELECT generation, manifest_hash, backend_pipeline_id, "
                    f"backend_pipeline_version FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).one()
        assert row == (2, second_hash, uuid.UUID(_BACKEND_PIPELINE_ID), 2)
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )


def test_live_deployment_ledger_migrates_uuid_and_rejects_legacy_null_identity(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_legacy_ledger_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    qualified_schema = quote_postgres_identifier(schema)
    try:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"CREATE SCHEMA {qualified_schema}")
            connection.exec_driver_sql(
                f"CREATE TABLE {ledger.qualified_table} ("
                "pipeline_name TEXT PRIMARY KEY, "
                "generation BIGINT NOT NULL, "
                "manifest_hash CHAR(64) NOT NULL, "
                "applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
            connection.execute(
                sa.text(
                    f"INSERT INTO {ledger.qualified_table} "
                    "(pipeline_name, generation, manifest_hash) "
                    "VALUES ('orders', 1, :manifest_hash)"
                ),
                {"manifest_hash": "a" * 64},
            )
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with (
            pytest.raises(
                DeploymentLedgerError,
                match="legacy deployment ledger row has no trusted backend id/version",
            ),
            ledger.admit("orders", 2, "b" * 64),
        ):
            pytest.fail("legacy ledger row was silently adopted from mutable backend state")

        with postgres_engine.connect() as connection:
            identity_type = connection.execute(
                sa.text(
                    "SELECT data_type FROM information_schema.columns "
                    "WHERE table_schema = :schema "
                    "AND table_name = 'deployment_ledger' "
                    "AND column_name = 'backend_pipeline_id'"
                ),
                {"schema": schema},
            ).scalar_one()
        assert identity_type == "uuid"
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {qualified_schema} CASCADE")


def test_live_deployment_ledger_rejects_duplicate_and_foreign_cdc_ownership(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_ownership_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    with postgres_engine.begin() as connection:
        for statement in ledger.setup_statements:
            connection.exec_driver_sql(statement)
    first_hash = "a" * 64
    second_hash = "b" * 64
    first_id = (1 << 64) - 2
    second_id = 42
    try:
        with (
            pytest.raises(DeploymentLedgerError, match="identities are invalid"),
            ledger.admit(
                "duplicate",
                1,
                first_hash,
                postgres_pipeline_ids=(first_id, first_id),
            ),
        ):
            pytest.fail("duplicate physical CDC identities were admitted")

        with ledger.admit(
            "orders",
            1,
            first_hash,
            postgres_pipeline_ids=(first_id,),
        ) as first:
            assert first.current_postgres_pipeline_ids == ()
            first.record_backend_identity(BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1))

        assert ledger.verify(
            "orders",
            1,
            first_hash,
            postgres_pipeline_ids=(first_id,),
        ) == BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1)
        with (
            pytest.raises(ControllerOwnershipError, match="another pipeline"),
            ledger.admit(
                "foreign",
                1,
                second_hash,
                postgres_pipeline_ids=(first_id,),
            ),
        ):
            pytest.fail("a foreign pipeline took an existing physical CDC identity")

        with ledger.admit(
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
        ) as transition:
            assert transition.current_postgres_pipeline_ids == (first_id,)
            assert transition.current_backend_identity == BackendPipelineIdentity(
                _BACKEND_PIPELINE_ID,
                1,
            )
            transition.record_backend_identity(BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 2))

        observed = PostgresDeploymentLedgerReader(
            postgres_engine,
            schema=schema,
        ).read("orders")
        assert observed.state is LedgerObservationState.PRESENT
        assert observed.record is not None
        assert (observed.record.generation, observed.record.manifest_hash) == (
            2,
            second_hash,
        )
        assert tuple(item.pipeline_id for item in observed.postgres_ownership) == (second_id,)

        with postgres_engine.connect() as connection:
            owners = tuple(
                connection.execute(
                    sa.text(
                        f"SELECT pipeline_id, pipeline_name "
                        f"FROM {ledger.qualified_ownership_table} "
                        "ORDER BY pipeline_id"
                    )
                ).all()
            )
            foreign_count = connection.execute(
                sa.text(
                    f"SELECT count(*) FROM {ledger.qualified_table} WHERE pipeline_name = 'foreign'"
                )
            ).scalar_one()
        assert owners == ((second_id, "orders"),)
        assert foreign_count == 0

        with (
            pytest.raises(RuntimeError),
            ledger.release(
                "orders",
                2,
                second_hash,
                postgres_pipeline_ids=(second_id,),
            ),
        ):
            raise RuntimeError("simulated backend cleanup failure")
        ledger.verify(
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
        )
        assert (
            ledger.is_decommissioned(
                "orders",
                2,
                second_hash,
                postgres_pipeline_ids=(second_id,),
            )
            is False
        )
        with ledger.release(
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
        ):
            pass
        with postgres_engine.connect() as connection:
            tombstone = connection.execute(
                sa.text(
                    f"SELECT decommissioned FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).scalar_one()
            remaining_owners = connection.execute(
                sa.text(
                    f"SELECT count(*) FROM {ledger.qualified_ownership_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).scalar_one()
        assert tombstone is True
        assert remaining_owners == 0
        assert (
            ledger.is_decommissioned(
                "orders",
                2,
                second_hash,
                postgres_pipeline_ids=(second_id,),
            )
            is True
        )
        decommissioned = PostgresDeploymentLedgerReader(
            postgres_engine,
            schema=schema,
        ).read("orders")
        assert decommissioned.state is LedgerObservationState.DECOMMISSIONED
        assert decommissioned.postgres_ownership == ()
        with (
            pytest.raises(StaleDeploymentGenerationError, match="decommissioned"),
            ledger.admit(
                "orders",
                3,
                "c" * 64,
                postgres_pipeline_ids=(second_id,),
            ),
        ):
            pytest.fail("a permanently decommissioned pipeline name was reused")
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )


def test_live_connector_state_reset_is_exact_and_preserves_unrelated_state(
    postgres_engine: sa.Engine,
) -> None:
    with postgres_engine.connect() as connection:
        etl_exists = bool(
            connection.exec_driver_sql(
                "SELECT pg_catalog.to_regnamespace('etl') IS NOT NULL"
            ).scalar_one()
        )
        is_superuser = bool(
            connection.exec_driver_sql(
                "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user"
            ).scalar_one()
        )
    if etl_exists:
        pytest.skip("connector reset integration test requires an absent disposable etl schema")
    if not is_superuser:
        pytest.skip("connector reset integration test requires a disposable superuser")

    target = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=f"reset_target_{uuid.uuid4().hex[:12]}",
        source_table="public.reset_target",
    )
    unrelated = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=f"reset_other_{uuid.uuid4().hex[:12]}",
        source_table="public.reset_other",
    )
    target_id = postgres_cdc_pipeline_id(target)
    unrelated_id = postgres_cdc_pipeline_id(unrelated)

    def signed(pipeline_id: int) -> int:
        return pipeline_id if pipeline_id < 1 << 63 else pipeline_id - (1 << 64)

    target_slots = (
        f"supabase_etl_apply_{target_id}",
        f"supabase_etl_table_sync_{target_id}_101",
    )
    unrelated_slots = (
        f"supabase_etl_apply_{unrelated_id}",
        f"supabase_etl_table_sync_{unrelated_id}_202",
    )
    all_slots = target_slots + unrelated_slots
    try:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql("CREATE SCHEMA etl")
            for relation in (
                "replication_state",
                "table_schemas",
                "destination_tables_metadata",
                "replication_progress",
            ):
                connection.exec_driver_sql(
                    f"CREATE TABLE etl.{relation} (pipeline_id BIGINT NOT NULL, payload TEXT)"
                )
                connection.execute(
                    sa.text(
                        f"INSERT INTO etl.{relation} (pipeline_id, payload) "
                        "VALUES (:target, 'target'), (:unrelated, 'unrelated')"
                    ),
                    {
                        "target": signed(target_id),
                        "unrelated": signed(unrelated_id),
                    },
                )
        for slot_name in all_slots:
            with postgres_engine.begin() as connection:
                connection.execute(
                    sa.text(
                        "SELECT slot_name FROM "
                        "pg_catalog.pg_create_logical_replication_slot(:slot_name, 'pgoutput')"
                    ),
                    {"slot_name": slot_name},
                )

        assert postgres_cdc_state_is_reset(postgres_engine, (target,)) is False
        assert postgres_cdc_state_is_reset(postgres_engine, (unrelated,)) is False
        reset_ids = reset_postgres_cdc_state(
            postgres_engine,
            (target,),
            destructive_acknowledged=True,
        )
        assert reset_ids == (target_id,)
        assert postgres_cdc_state_is_reset(postgres_engine, (target,)) is True
        assert postgres_cdc_state_is_reset(postgres_engine, (unrelated,)) is False

        with postgres_engine.connect() as connection:
            target_rows = 0
            unrelated_rows = 0
            for relation in (
                "replication_state",
                "table_schemas",
                "destination_tables_metadata",
                "replication_progress",
            ):
                target_rows += int(
                    connection.execute(
                        sa.text(
                            f"SELECT count(*) FROM etl.{relation} WHERE pipeline_id = :pipeline_id"
                        ),
                        {"pipeline_id": signed(target_id)},
                    ).scalar_one()
                )
                unrelated_rows += int(
                    connection.execute(
                        sa.text(
                            f"SELECT count(*) FROM etl.{relation} WHERE pipeline_id = :pipeline_id"
                        ),
                        {"pipeline_id": signed(unrelated_id)},
                    ).scalar_one()
                )
            remaining_slots = tuple(
                connection.execute(
                    sa.text(
                        "SELECT slot_name FROM pg_catalog.pg_replication_slots "
                        "WHERE slot_name = ANY(:slot_names) ORDER BY slot_name"
                    ),
                    {"slot_names": list(all_slots)},
                ).scalars()
            )
        assert target_rows == 0
        assert unrelated_rows == 4
        assert remaining_slots == tuple(sorted(unrelated_slots))
    finally:
        for slot_name in all_slots:
            with postgres_engine.begin() as connection:
                connection.execute(
                    sa.text(
                        "SELECT pg_catalog.pg_drop_replication_slot(slot_name) "
                        "FROM pg_catalog.pg_replication_slots "
                        "WHERE slot_name = :slot_name AND NOT active"
                    ),
                    {"slot_name": slot_name},
                )
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")
