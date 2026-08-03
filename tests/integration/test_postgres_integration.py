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
    CONTROL_SCHEMA_VERSION,
    ControllerDriftError,
    ControllerOwnershipError,
    DeploymentAdmission,
    DeploymentCheckpoint,
    DeploymentController,
    DeploymentGenerationConflictError,
    DeploymentLedgerError,
    DeploymentManifest,
    DeploymentOperationKind,
    DeploymentPhase,
    DeploymentTransition,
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
    DeletionResult,
    DeploymentResult,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PipelineStatus,
)
from pgviewkit.postgres import (
    PostgresCDCConfig,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    generate_postgres_truncate_guard,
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


def _record_success(
    admission: DeploymentAdmission,
    pipeline_name: str,
    generation: int,
    identity: BackendPipelineIdentity,
) -> None:
    admission.record_backend_identity(identity)
    admission.record_terminal_result(
        DeploymentResult(
            pipeline_name=pipeline_name,
            operation_id=admission.operation_id,
            deployment_identity="d" * 64,
            backend_pipeline_id=identity.pipeline_id,
            backend_pipeline_version=identity.pipeline_version,
            replaced=admission.current_generation is not None,
            generation=generation,
            status=PipelineStatus(
                pipeline_name=pipeline_name,
                state=PipelineState.STOPPED,
            ),
        )
    )


def _deletion_result(operation_id: str, pipeline_name: str) -> DeletionResult:
    return DeletionResult(
        pipeline_name=pipeline_name,
        operation_id=operation_id,
        existed=True,
        storage_cleared=True,
    )


def _connector_uri(engine: sa.Engine) -> str:
    return engine.url.set(drivername="postgresql").render_as_string(hide_password=False)


def _begin_apply(
    ledger: PostgresDeploymentLedger,
    pipeline_name: str,
    generation: int,
    manifest_hash: str,
    *,
    postgres_pipeline_ids: tuple[int, ...] = (),
    source_generation: int | None = None,
    source_manifest_hash: str | None = None,
    source_postgres_pipeline_ids: tuple[int, ...] = (),
    resume: DeploymentTransition | None = None,
) -> DeploymentTransition:
    return ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.APPLYING,
        generation,
        manifest_hash,
        source_generation=source_generation,
        source_manifest_hash=source_manifest_hash,
        source_postgres_pipeline_ids=source_postgres_pipeline_ids,
        target_postgres_pipeline_ids=postgres_pipeline_ids,
        operation_kind=DeploymentOperationKind.APPLY,
        resume_operation_id=None if resume is None else resume.operation_id,
        expected_owner_epoch=None if resume is None else resume.owner_epoch,
        expected_state_epoch=None if resume is None else resume.state_epoch,
    )


def _begin_decommission(
    ledger: PostgresDeploymentLedger,
    pipeline_name: str,
    generation: int,
    manifest_hash: str,
    *,
    postgres_pipeline_ids: tuple[int, ...] = (),
) -> DeploymentTransition:
    transition = ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.DECOMMISSIONING,
        generation,
        manifest_hash,
        source_generation=generation,
        source_manifest_hash=manifest_hash,
        source_postgres_pipeline_ids=postgres_pipeline_ids,
        operation_kind=DeploymentOperationKind.DECOMMISSION,
    )
    assert transition.operation_id is not None
    assert transition.owner_epoch is not None
    assert transition.state_epoch is not None
    transition = ledger.advance_transition(
        pipeline_name,
        transition.operation_id,
        DeploymentCheckpoint.RESET_VERIFIED,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )
    assert transition.operation_id is not None
    assert transition.owner_epoch is not None
    assert transition.state_epoch is not None
    return ledger.advance_transition(
        pipeline_name,
        transition.operation_id,
        DeploymentCheckpoint.BACKEND_VERIFIED,
        expected_owner_epoch=transition.owner_epoch,
        expected_state_epoch=transition.state_epoch,
    )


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
                        "(SELECT relfilenode FROM pg_catalog.pg_class "
                        " WHERE oid = pg_catalog.to_regclass(:source_table)) "
                        "AS table_relfilenode, "
                        "(SELECT reltablespace FROM pg_catalog.pg_class "
                        " WHERE oid = pg_catalog.to_regclass(:source_table)) "
                        "AS table_reltablespace, "
                        "(SELECT relpersistence FROM pg_catalog.pg_class "
                        " WHERE oid = pg_catalog.to_regclass(:source_table)) "
                        "AS table_relpersistence, "
                        "(SELECT oid FROM pg_catalog.pg_publication "
                        " WHERE pubname = :publication) AS publication_oid, "
                        "(SELECT membership.oid "
                        " FROM pg_catalog.pg_publication_rel AS membership "
                        " JOIN pg_catalog.pg_publication AS publication "
                        " ON publication.oid = membership.prpubid "
                        " WHERE publication.pubname = :publication "
                        " AND membership.prrelid = "
                        " pg_catalog.to_regclass(:source_table)) "
                        "AS publication_membership_oid, "
                        "(SELECT pubtruncate FROM pg_catalog.pg_publication "
                        " WHERE pubname = :publication) "
                        "AS publication_publishes_truncate"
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
            observed_identity = report.observed_identity.as_dict()
            membership_fingerprint = observed_identity.pop("publication_membership_fingerprint")
            guard_fingerprint = observed_identity.pop("truncate_guard_fingerprint")
            guard_trigger_oid = observed_identity.pop("truncate_guard_trigger_oid")
            guard_function_oid = observed_identity.pop("truncate_guard_function_oid")
            assert observed_identity == dict(expected_identity)
            assert membership_fingerprint == (
                report.observed_identity.publication_membership_fingerprint
            )
            assert len(membership_fingerprint) == 64
            assert isinstance(guard_trigger_oid, int) and guard_trigger_oid > 0
            assert isinstance(guard_function_oid, int) and guard_function_oid > 0
            assert guard_fingerprint == report.observed_identity.truncate_guard_fingerprint
            assert len(guard_fingerprint) == 64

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
            connection.exec_driver_sql(generate_postgres_truncate_guard(config))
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
        connection.exec_driver_sql(f"ALTER TABLE {source_table} ENABLE ALWAYS TRIGGER {trigger}")
        connection.exec_driver_sql(guard)


@pytest.mark.parametrize(
    "mutation",
    [
        "body",
        "security",
        "language",
        "config",
        "disabled_trigger",
        "renamed_trigger",
        "wrong_trigger_function",
        "extra_trigger_dependency",
        "same_name_overload",
    ],
)
def test_live_preflight_attests_the_exact_truncate_guard_contract(
    postgres_engine: sa.Engine,
    isolated_schema: str,
    mutation: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.guard_attested_source"
    publication = f"pgviewkit_guard_pub_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")

    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=publication,
        source_table=source_table,
    )
    plan = generate_postgres_setup(config, include_truncate_guard=True)
    digest = hashlib.sha256(f"{isolated_schema}\0guard_attested_source".encode()).hexdigest()[:12]
    function = f'{quoted_schema}."pgviewkit_forbid_truncate_{digest}"'
    trigger = quote_postgres_identifier(f"pgviewkit_no_truncate_{digest}")
    replacement_body = """BEGIN
    RAISE EXCEPTION 'changed truncate policy';
END"""

    try:
        with postgres_engine.begin() as connection:
            for statement in plan.statements:
                connection.exec_driver_sql(statement)
        baseline = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert baseline.observed_identity is not None

        with postgres_engine.begin() as connection:
            if mutation == "body":
                connection.exec_driver_sql(
                    f"""CREATE OR REPLACE FUNCTION {function}()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $changed${replacement_body}$changed$"""
                )
            elif mutation == "security":
                connection.exec_driver_sql(f"ALTER FUNCTION {function}() SECURITY DEFINER")
            elif mutation == "language":
                connection.exec_driver_sql(
                    f"""CREATE OR REPLACE FUNCTION {function}()
RETURNS trigger
LANGUAGE internal
SECURITY INVOKER
SET search_path = pg_catalog
AS 'suppress_redundant_updates_trigger'"""
                )
            elif mutation == "config":
                connection.exec_driver_sql(f"ALTER FUNCTION {function}() SET search_path TO public")
            elif mutation == "disabled_trigger":
                connection.exec_driver_sql(f"ALTER TABLE {source_table} DISABLE TRIGGER {trigger}")
            elif mutation == "renamed_trigger":
                connection.exec_driver_sql(
                    f"ALTER TRIGGER {trigger} ON {source_table} RENAME TO renamed_guard"
                )
            elif mutation == "wrong_trigger_function":
                wrong_function = f"{quoted_schema}.wrong_guard_function"
                connection.exec_driver_sql(
                    f"""CREATE FUNCTION {wrong_function}()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $wrong${replacement_body}$wrong$"""
                )
                connection.exec_driver_sql(f"DROP TRIGGER {trigger} ON {source_table}")
                connection.exec_driver_sql(
                    f"CREATE TRIGGER {trigger} BEFORE TRUNCATE ON {source_table} "
                    f"FOR EACH STATEMENT EXECUTE FUNCTION {wrong_function}()"
                )
                connection.exec_driver_sql(
                    f"ALTER TABLE {source_table} ENABLE ALWAYS TRIGGER {trigger}"
                )
            elif mutation == "extra_trigger_dependency":
                second_table = f"{quoted_schema}.second_guarded_source"
                connection.exec_driver_sql(f"CREATE TABLE {second_table} (id BIGINT PRIMARY KEY)")
                connection.exec_driver_sql(
                    f"CREATE TRIGGER extra_guard BEFORE TRUNCATE ON {second_table} "
                    f"FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
                )
            else:
                connection.exec_driver_sql(
                    f"CREATE FUNCTION {function}(value integer) RETURNS integer "
                    "LANGUAGE sql IMMUTABLE RETURN value"
                )

        changed = validate_logical_replication(postgres_engine, config)

        assert {check.code for check in changed.errors} == {"truncate_guard_exact"}
        if changed.observed_identity is not None:
            assert (
                changed.observed_identity.truncate_guard_fingerprint
                != baseline.observed_identity.truncate_guard_fingerprint
            )
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {publication_identifier}")


def test_live_exact_guard_replacement_is_valid_but_changes_bound_identity(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.guard_replacement_source"
    publication = f"pgviewkit_guard_replace_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")
    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=publication,
        source_table=source_table,
    )
    plan = generate_postgres_setup(config, include_truncate_guard=True)
    guard = plan.statements[-1]
    digest = hashlib.sha256(f"{isolated_schema}\0guard_replacement_source".encode()).hexdigest()[
        :12
    ]
    function = f'{quoted_schema}."pgviewkit_forbid_truncate_{digest}"'
    trigger = quote_postgres_identifier(f"pgviewkit_no_truncate_{digest}")

    try:
        with postgres_engine.begin() as connection:
            for statement in plan.statements:
                connection.exec_driver_sql(statement)
        baseline = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert baseline.observed_identity is not None

        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP TRIGGER {trigger} ON {source_table}")
            connection.exec_driver_sql(f"DROP FUNCTION {function}()")
            connection.exec_driver_sql(guard)

        replacement = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert replacement.observed_identity is not None
        assert replacement.observed_identity.truncate_guard_trigger_oid != (
            baseline.observed_identity.truncate_guard_trigger_oid
        )
        assert replacement.observed_identity.truncate_guard_function_oid != (
            baseline.observed_identity.truncate_guard_function_oid
        )
        assert replacement.observed_identity.truncate_guard_fingerprint != (
            baseline.observed_identity.truncate_guard_fingerprint
        )
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {publication_identifier}")


def test_live_guard_owner_mismatch_is_fingerprinted_and_setup_fails_closed(
    postgres_engine: sa.Engine,
    isolated_schema: str,
) -> None:
    quoted_schema = quote_postgres_identifier(isolated_schema)
    source_table = f"{quoted_schema}.guard_owner_source"
    publication = f"pgviewkit_guard_owner_pub_{uuid.uuid4().hex[:12]}"
    publication_identifier = quote_postgres_identifier(publication)
    foreign_owner = f"pgviewkit_guard_owner_{uuid.uuid4().hex[:12]}"
    foreign_owner_identifier = quote_postgres_identifier(foreign_owner)
    source_owner_identifier = quote_postgres_identifier(str(postgres_engine.url.username))
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f"CREATE TABLE {source_table} (id BIGINT PRIMARY KEY)")
    config = PostgresCDCConfig(
        uri=_connector_uri(postgres_engine),
        publication=publication,
        source_table=source_table,
    )
    plan = generate_postgres_setup(config, include_truncate_guard=True)
    guard = plan.statements[-1]
    digest = hashlib.sha256(f"{isolated_schema}\0guard_owner_source".encode()).hexdigest()[:12]
    function = f'{quoted_schema}."pgviewkit_forbid_truncate_{digest}"'
    role_created = False
    owner_changed = False

    try:
        with postgres_engine.begin() as connection:
            for statement in plan.statements:
                connection.exec_driver_sql(statement)
        baseline = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert baseline.observed_identity is not None

        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"CREATE ROLE {foreign_owner_identifier}")
            connection.exec_driver_sql(
                f"ALTER FUNCTION {function}() OWNER TO {foreign_owner_identifier}"
            )
        role_created = True
        owner_changed = True

        changed = validate_logical_replication(postgres_engine, config)
        assert changed.observed_identity is not None
        assert {check.code for check in changed.errors} == {"truncate_guard_exact"}
        assert changed.observed_identity.truncate_guard_fingerprint != (
            baseline.observed_identity.truncate_guard_fingerprint
        )

        with (
            pytest.raises(sa.exc.DBAPIError, match="owner does not match source table owner"),
            postgres_engine.begin() as connection,
        ):
            connection.exec_driver_sql(guard)

        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"ALTER FUNCTION {function}() OWNER TO {source_owner_identifier}"
            )
            connection.exec_driver_sql(f"DROP ROLE {foreign_owner_identifier}")
        owner_changed = False
        role_created = False

        restored = validate_logical_replication(
            postgres_engine,
            config,
            raise_on_error=True,
        )
        assert restored.observed_identity is not None
        assert restored.observed_identity.truncate_guard_fingerprint == (
            baseline.observed_identity.truncate_guard_fingerprint
        )
    finally:
        if owner_changed:
            with postgres_engine.begin() as connection:
                connection.exec_driver_sql(
                    f"ALTER FUNCTION {function}() OWNER TO {source_owner_identifier}"
                )
        if role_created:
            with postgres_engine.begin() as connection:
                connection.exec_driver_sql(f"DROP ROLE IF EXISTS {foreign_owner_identifier}")
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP PUBLICATION IF EXISTS {publication_identifier}")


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
        _begin_apply(
            durable_ledger,
            pipeline_name,
            manifest.generation,
            manifest.manifest_hash,
        )
        with durable_ledger.admit(
            pipeline_name,
            manifest.generation,
            manifest.manifest_hash,
        ) as admission:
            _record_success(
                admission,
                pipeline_name,
                manifest.generation,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
            )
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


def test_live_same_session_native_ledger_lifecycle_on_pool_size_one(
    postgres_database_url: str,
) -> None:
    engine = sa.create_engine(
        postgres_database_url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.5,
        pool_pre_ping=True,
    )
    schema = f"pgviewkit_one_connection_{uuid.uuid4().hex[:12]}"
    pipeline_name = f"one_connection_{uuid.uuid4().hex[:12]}"
    manifest_hash = "a" * 64
    postgres_pipeline_id = (1 << 64) - 7
    ledger = PostgresDeploymentLedger(engine, schema=schema)
    lock = PostgresAdvisoryLock(engine)
    try:
        with engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with lock.acquire_connection(pipeline_name) as connection:
            transition = ledger.begin_transition_on_connection(
                connection,
                pipeline_name,
                DeploymentPhase.APPLYING,
                1,
                manifest_hash,
                target_postgres_pipeline_ids=(postgres_pipeline_id,),
                operation_kind=DeploymentOperationKind.APPLY,
            )
            assert transition.operation_id is not None
            with ledger.admit_on_connection(
                connection,
                pipeline_name,
                1,
                manifest_hash,
                postgres_pipeline_ids=(postgres_pipeline_id,),
            ) as admission:
                _record_success(
                    admission,
                    pipeline_name,
                    1,
                    BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
                )

        # A second pass exercises the exact idempotent path on the same single
        # checkout used by the advisory lock.
        with lock.acquire_connection(pipeline_name) as connection:
            serving = ledger.begin_transition_on_connection(
                connection,
                pipeline_name,
                DeploymentPhase.APPLYING,
                1,
                manifest_hash,
                target_postgres_pipeline_ids=(postgres_pipeline_id,),
                operation_kind=DeploymentOperationKind.APPLY,
            )
            assert serving.phase is DeploymentPhase.SERVING
            with ledger.admit_on_connection(
                connection,
                pipeline_name,
                1,
                manifest_hash,
                postgres_pipeline_ids=(postgres_pipeline_id,),
            ) as admission:
                assert admission.apply_required is False
                assert admission.current_backend_identity == BackendPipelineIdentity(
                    _BACKEND_PIPELINE_ID,
                    1,
                )

        with lock.acquire_connection(pipeline_name) as connection:
            decommission = ledger.begin_transition_on_connection(
                connection,
                pipeline_name,
                DeploymentPhase.DECOMMISSIONING,
                1,
                manifest_hash,
                source_generation=1,
                source_manifest_hash=manifest_hash,
                source_postgres_pipeline_ids=(postgres_pipeline_id,),
                operation_kind=DeploymentOperationKind.DECOMMISSION,
            )
            assert decommission.operation_id is not None
            assert decommission.owner_epoch is not None
            assert decommission.state_epoch is not None
            decommission = ledger.advance_transition_on_connection(
                connection,
                pipeline_name,
                decommission.operation_id,
                DeploymentCheckpoint.RESET_VERIFIED,
                expected_owner_epoch=decommission.owner_epoch,
                expected_state_epoch=decommission.state_epoch,
            )
            assert decommission.owner_epoch is not None
            assert decommission.state_epoch is not None
            decommission = ledger.advance_transition_on_connection(
                connection,
                pipeline_name,
                decommission.operation_id,
                DeploymentCheckpoint.BACKEND_VERIFIED,
                expected_owner_epoch=decommission.owner_epoch,
                expected_state_epoch=decommission.state_epoch,
            )
            assert decommission.owner_epoch is not None
            assert decommission.state_epoch is not None
            with ledger.release_on_connection(
                connection,
                pipeline_name,
                1,
                manifest_hash,
                postgres_pipeline_ids=(postgres_pipeline_id,),
                operation_id=decommission.operation_id,
                expected_owner_epoch=decommission.owner_epoch,
                expected_state_epoch=decommission.state_epoch,
                result=_deletion_result(decommission.operation_id, pipeline_name),
            ):
                pass
            assert (
                ledger.is_decommissioned_on_connection(
                    connection,
                    pipeline_name,
                    1,
                    manifest_hash,
                    postgres_pipeline_ids=(postgres_pipeline_id,),
                )
                is True
            )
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
        _begin_apply(ledger, "orders", 1, first_hash)
        with ledger.admit("orders", 1, first_hash) as first:
            assert first.apply_required is True
            _record_success(
                first,
                "orders",
                1,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
            )
        _begin_apply(ledger, "orders", 1, first_hash)
        with ledger.admit("orders", 1, first_hash) as retry:
            assert retry.apply_required is False
            assert retry.current_backend_identity == BackendPipelineIdentity(
                _BACKEND_PIPELINE_ID,
                1,
            )

        interrupted = _begin_apply(ledger, "orders", 2, second_hash)
        with pytest.raises(RuntimeError), ledger.admit("orders", 2, second_hash):
            raise RuntimeError("simulated backend failure before external mutation")
        with pytest.raises(ControllerDriftError, match="explicit takeover"):
            _begin_apply(ledger, "orders", 2, second_hash)
        _begin_apply(ledger, "orders", 2, second_hash, resume=interrupted)
        with ledger.admit("orders", 2, second_hash) as second:
            assert second.apply_required is True
            _record_success(
                second,
                "orders",
                2,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 2),
            )

        with (
            pytest.raises(StaleDeploymentGenerationError),
        ):
            _begin_apply(ledger, "orders", 1, first_hash)
        with (
            pytest.raises(DeploymentGenerationConflictError),
        ):
            _begin_apply(ledger, "orders", 2, "c" * 64)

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


def test_live_terminal_receipts_are_typed_immutable_and_fence_uuid_reuse(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_receipts_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    qualified_schema = quote_postgres_identifier(schema)
    manifest_hash = "a" * 64
    operation_id = str(uuid.uuid4())
    idempotent_operation_id = str(uuid.uuid4())
    decommission_operation_id = str(uuid.uuid4())
    try:
        with postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        transition = ledger.begin_transition(
            "orders",
            DeploymentPhase.APPLYING,
            1,
            manifest_hash,
            operation_kind=DeploymentOperationKind.APPLY,
            operation_id=operation_id,
        )
        assert transition.operation_id == operation_id
        with ledger.admit("orders", 1, manifest_hash) as admission:
            _record_success(
                admission,
                "orders",
                1,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
            )

        receipt = ledger.inspect_completion(operation_id)
        assert receipt is not None
        assert receipt.operation_id == operation_id
        assert receipt.operation_kind is DeploymentOperationKind.APPLY
        assert receipt.pipeline_name == "orders"
        assert receipt.source_generation is None
        assert receipt.source_backend_identity is None
        assert receipt.target_generation == 1
        assert receipt.target_manifest_hash == manifest_hash
        assert receipt.target_backend_identity == BackendPipelineIdentity(
            _BACKEND_PIPELINE_ID,
            1,
        )
        assert receipt.terminal_phase is DeploymentPhase.SERVING
        assert receipt.deployment_result is not None
        assert receipt.deployment_result.operation_id == operation_id
        assert receipt.deletion_result is None

        with (
            pytest.raises(sa.exc.DBAPIError, match="immutable"),
            postgres_engine.begin() as connection,
        ):
            connection.execute(
                sa.text(
                    f"UPDATE {ledger.qualified_receipts_table} "
                    "SET pipeline_name = 'tampered' WHERE operation_id = :operation_id"
                ),
                {"operation_id": operation_id},
            )
        with (
            pytest.raises(sa.exc.DBAPIError, match="immutable"),
            postgres_engine.begin() as connection,
        ):
            connection.execute(
                sa.text(
                    f"DELETE FROM {ledger.qualified_receipts_table} "
                    "WHERE operation_id = :operation_id"
                ),
                {"operation_id": operation_id},
            )
        with pytest.raises(DeploymentGenerationConflictError, match="completion receipt"):
            ledger.begin_transition(
                "orders",
                DeploymentPhase.APPLYING,
                1,
                manifest_hash,
                operation_kind=DeploymentOperationKind.APPLY,
                operation_id=operation_id,
            )

        idempotent_transition = ledger.begin_transition(
            "orders",
            DeploymentPhase.APPLYING,
            1,
            manifest_hash,
            operation_kind=DeploymentOperationKind.APPLY,
            operation_id=idempotent_operation_id,
        )
        assert idempotent_transition.phase is DeploymentPhase.SERVING
        idempotent_result = DeploymentResult(
            pipeline_name="orders",
            operation_id=idempotent_operation_id,
            deployment_identity="d" * 64,
            backend_pipeline_id=_BACKEND_PIPELINE_ID,
            backend_pipeline_version=1,
            replaced=False,
            applied=False,
            generation=1,
            status=PipelineStatus(
                pipeline_name="orders",
                state=PipelineState.STOPPED,
            ),
        )
        with ledger.admit("orders", 1, manifest_hash) as admission:
            assert admission.apply_required is False
            admission.record_idempotent_terminal_result(
                idempotent_transition,
                idempotent_result,
            )
        idempotent_receipt = ledger.inspect_completion(idempotent_operation_id)
        assert idempotent_receipt is not None
        assert idempotent_receipt.deployment_result == idempotent_result
        assert idempotent_receipt.terminal_state_epoch == idempotent_transition.state_epoch
        with postgres_engine.connect() as connection:
            operation_count = connection.execute(
                sa.text(f"SELECT count(*) FROM {ledger.qualified_operations_table}")
            ).scalar_one()
        assert operation_count == 0
        with pytest.raises(DeploymentGenerationConflictError, match="completion receipt"):
            ledger.begin_transition(
                "orders",
                DeploymentPhase.APPLYING,
                1,
                manifest_hash,
                operation_kind=DeploymentOperationKind.APPLY,
                operation_id=idempotent_operation_id,
            )

        decommission = ledger.begin_transition(
            "orders",
            DeploymentPhase.DECOMMISSIONING,
            1,
            manifest_hash,
            source_generation=1,
            source_manifest_hash=manifest_hash,
            operation_kind=DeploymentOperationKind.DECOMMISSION,
            operation_id=decommission_operation_id,
        )
        assert decommission.owner_epoch is not None
        assert decommission.state_epoch is not None
        decommission = ledger.advance_transition(
            "orders",
            decommission_operation_id,
            DeploymentCheckpoint.RESET_VERIFIED,
            expected_owner_epoch=decommission.owner_epoch,
            expected_state_epoch=decommission.state_epoch,
        )
        assert decommission.owner_epoch is not None
        assert decommission.state_epoch is not None
        decommission = ledger.advance_transition(
            "orders",
            decommission_operation_id,
            DeploymentCheckpoint.BACKEND_VERIFIED,
            expected_owner_epoch=decommission.owner_epoch,
            expected_state_epoch=decommission.state_epoch,
        )
        assert decommission.owner_epoch is not None
        assert decommission.state_epoch is not None
        with ledger.release(
            "orders",
            1,
            manifest_hash,
            operation_id=decommission_operation_id,
            expected_owner_epoch=decommission.owner_epoch,
            expected_state_epoch=decommission.state_epoch,
            result=_deletion_result(decommission_operation_id, "orders"),
        ):
            pass

        deletion_receipt = ledger.inspect_completion(decommission_operation_id)
        assert deletion_receipt is not None
        assert deletion_receipt.operation_kind is DeploymentOperationKind.DECOMMISSION
        assert deletion_receipt.source_generation == 1
        assert deletion_receipt.source_backend_identity == BackendPipelineIdentity(
            _BACKEND_PIPELINE_ID,
            1,
        )
        assert deletion_receipt.target_backend_identity is None
        assert deletion_receipt.terminal_phase is DeploymentPhase.DECOMMISSIONED
        assert deletion_receipt.deployment_result is None
        assert deletion_receipt.deletion_result == _deletion_result(
            decommission_operation_id,
            "orders",
        )
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {qualified_schema} CASCADE")


def test_live_control_schema_migrates_v2_rows_and_creates_v3_receipts(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_v2_receipts_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    qualified_schema = quote_postgres_identifier(schema)
    manifest_hash = "a" * 64
    try:
        with postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)
        _begin_apply(ledger, "orders", 1, manifest_hash)
        with ledger.admit("orders", 1, manifest_hash) as admission:
            _record_success(
                admission,
                "orders",
                1,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
            )

        # Recreate the schema-version facets of an exact v2 installation and
        # remove the v3-only receipt relation.  The migration must upgrade the
        # existing durable head without inventing a receipt for historical work.
        with postgres_engine.begin() as connection:
            for relation, v3_constraint, v2_constraint in (
                (
                    ledger.qualified_table,
                    "pgviewkit_v3_head_schema_version",
                    f"{ledger.table}_schema_version_check",
                ),
                (
                    ledger.qualified_ownership_table,
                    "pgviewkit_v3_ownership_schema_version",
                    f"{ledger.ownership_table}_schema_version_check",
                ),
                (
                    ledger.qualified_operations_table,
                    "pgviewkit_v3_operations_schema_version",
                    f"{ledger.operations_table}_schema_version_check",
                ),
            ):
                connection.exec_driver_sql(
                    f"ALTER TABLE {relation} DROP CONSTRAINT {v3_constraint}"
                )
                connection.exec_driver_sql(
                    f"ALTER TABLE {relation} ALTER COLUMN schema_version SET DEFAULT 2"
                )
                connection.exec_driver_sql(f"UPDATE {relation} SET schema_version = 2")
                connection.exec_driver_sql(
                    f"ALTER TABLE {relation} ADD CONSTRAINT {v2_constraint} "
                    "CHECK (schema_version = 2)"
                )
            connection.execute(
                sa.text(
                    f"UPDATE {ledger.qualified_metadata_table} SET "
                    "schema_version = 2, schema_checksum = :checksum "
                    "WHERE singleton = TRUE"
                ),
                {"checksum": "0" * 64},
            )
            connection.exec_driver_sql(f"DROP TABLE {ledger.qualified_receipts_table}")

        with postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with postgres_engine.connect() as connection:
            metadata = connection.execute(
                sa.text(
                    f"SELECT schema_version, schema_checksum, migration_in_progress "
                    f"FROM {ledger.qualified_metadata_table} WHERE singleton = TRUE"
                )
            ).one()
            head_version = connection.execute(
                sa.text(
                    f"SELECT schema_version FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).scalar_one()
            receipt_count = connection.execute(
                sa.text(f"SELECT count(*) FROM {ledger.qualified_receipts_table}")
            ).scalar_one()
            ledger._require_schema_version(connection)
        assert metadata == (CONTROL_SCHEMA_VERSION, ledger.schema_checksum, False)
        assert head_version == CONTROL_SCHEMA_VERSION
        assert receipt_count == 0
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {qualified_schema} CASCADE")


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
                "generation BIGINT NOT NULL CHECK (generation > 0), "
                "manifest_hash CHAR(64) NOT NULL "
                "CHECK (manifest_hash ~ '^[0-9a-f]{64}$'), "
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

        with (
            pytest.raises(
                sa.exc.DBAPIError,
                match="legacy deployment ledger row has no trusted backend id/version",
            ),
            postgres_engine.begin() as connection,
        ):
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        # The failed migration is atomic. Supplying identity values from the
        # authenticated v1 ledger shape then permits the exact migration.
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"ALTER TABLE {ledger.qualified_table} "
                "ADD COLUMN backend_pipeline_id TEXT, "
                "ADD COLUMN backend_pipeline_version BIGINT "
                "CHECK (backend_pipeline_version > 0)"
            )
            connection.execute(
                sa.text(
                    f"UPDATE {ledger.qualified_table} SET "
                    "backend_pipeline_id = :backend_pipeline_id, "
                    "backend_pipeline_version = 1"
                ),
                {"backend_pipeline_id": _BACKEND_PIPELINE_ID},
            )
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with postgres_engine.connect() as connection:
            identity_column = connection.execute(
                sa.text(
                    "SELECT data_type, is_nullable FROM information_schema.columns "
                    "WHERE table_schema = :schema "
                    "AND table_name = 'deployment_ledger' "
                    "AND column_name = 'backend_pipeline_id'"
                ),
                {"schema": schema},
            ).one()
            revision_count = connection.execute(
                sa.text(
                    f"SELECT count(*) FROM {ledger.qualified_revisions_table} "
                    "WHERE pipeline_name = 'orders'"
                )
            ).scalar_one()
        assert identity_column == ("uuid", "NO")
        assert revision_count == 1
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {qualified_schema} CASCADE")


@pytest.mark.parametrize(
    "mutation",
    [
        "head",
        "ownership",
        "operations",
        "metadata",
        "revisions",
        "receipts",
        "ownership_index",
        "immutable_function",
        "disabled_trigger",
        "wrong_trigger_events",
        "wrong_trigger_function",
    ],
)
def test_live_control_schema_runtime_and_setup_reject_physical_catalog_drift(
    postgres_engine: sa.Engine,
    mutation: str,
) -> None:
    schema = f"pgviewkit_catalog_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    qualified_schema = quote_postgres_identifier(schema)
    immutable_function = (
        f"{qualified_schema}.{quote_postgres_identifier(ledger.table + '_revisions_immutable')}"
    )
    immutable_trigger = quote_postgres_identifier(ledger.table + "_revisions_immutable_trigger")
    try:
        with postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with postgres_engine.begin() as connection:
            if mutation in {
                "head",
                "ownership",
                "operations",
                "metadata",
                "revisions",
                "receipts",
            }:
                relation = {
                    "head": ledger.qualified_table,
                    "ownership": ledger.qualified_ownership_table,
                    "operations": ledger.qualified_operations_table,
                    "metadata": ledger.qualified_metadata_table,
                    "revisions": ledger.qualified_revisions_table,
                    "receipts": ledger.qualified_receipts_table,
                }[mutation]
                connection.exec_driver_sql(f"ALTER TABLE {relation} ADD COLUMN intruder TEXT")
            elif mutation == "ownership_index":
                index = (
                    f"{qualified_schema}."
                    f"{quote_postgres_identifier(ledger.ownership_table + '_pipeline_name_idx')}"
                )
                connection.exec_driver_sql(f"DROP INDEX {index}")
                index_name = quote_postgres_identifier(
                    ledger.ownership_table + "_pipeline_name_idx"
                )
                connection.exec_driver_sql(
                    f"CREATE INDEX {index_name} "
                    f"ON {ledger.qualified_ownership_table} (manifest_hash)"
                )
            elif mutation == "immutable_function":
                connection.exec_driver_sql(
                    f"CREATE OR REPLACE FUNCTION {immutable_function}() RETURNS trigger "
                    "LANGUAGE plpgsql AS $wrong$ BEGIN RETURN NEW; END $wrong$"
                )
            elif mutation == "disabled_trigger":
                connection.exec_driver_sql(
                    f"ALTER TABLE {ledger.qualified_revisions_table} "
                    f"DISABLE TRIGGER {immutable_trigger}"
                )
            else:
                connection.exec_driver_sql(
                    f"DROP TRIGGER {immutable_trigger} ON {ledger.qualified_revisions_table}"
                )
                target_function = immutable_function
                if mutation == "wrong_trigger_function":
                    target_function = (
                        f"{qualified_schema}."
                        f"{quote_postgres_identifier(ledger.table + '_wrong_revision_trigger')}"
                    )
                    connection.exec_driver_sql(
                        f"CREATE FUNCTION {target_function}() RETURNS trigger "
                        "LANGUAGE plpgsql AS $wrong$ BEGIN RETURN NEW; END $wrong$"
                    )
                events = "UPDATE" if mutation == "wrong_trigger_events" else "UPDATE OR DELETE"
                connection.exec_driver_sql(
                    f"CREATE TRIGGER {immutable_trigger} BEFORE {events} "
                    f"ON {ledger.qualified_revisions_table} FOR EACH ROW "
                    f"EXECUTE FUNCTION {target_function}()"
                )

        with (
            postgres_engine.connect() as connection,
            pytest.raises(
                DeploymentLedgerError,
                match="physical catalog",
            ),
        ):
            ledger._require_schema_version(connection)

        with pytest.raises(sa.exc.DBAPIError), postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {qualified_schema} CASCADE")


@pytest.mark.parametrize(
    "corruption",
    [
        "orphan_ownership",
        "mismatched_ownership",
        "orphan_revision",
        "conflicting_revision",
        "head_revision_mismatch",
    ],
)
def test_live_control_schema_refuses_to_stamp_incoherent_migration_data(
    postgres_engine: sa.Engine,
    corruption: str,
) -> None:
    schema = f"pgviewkit_data_attest_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    qualified_schema = quote_postgres_identifier(schema)
    manifest_hash = "a" * 64
    other_backend_id = "01983f1e-7b2a-7c4d-8e9f-0123456789ac"
    try:
        with postgres_engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)
            if corruption != "orphan_revision":
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_table} "
                        "(pipeline_name, schema_version, generation, manifest_hash, "
                        "backend_pipeline_id, backend_pipeline_version) "
                        f"VALUES ('orders', {CONTROL_SCHEMA_VERSION}, 1, "
                        ":manifest_hash, :backend_id, 1)"
                    ),
                    {"manifest_hash": manifest_hash, "backend_id": _BACKEND_PIPELINE_ID},
                )
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_revisions_table} "
                        "(pipeline_name, generation, manifest_hash, postgres_pipeline_ids, "
                        "backend_pipeline_id, backend_pipeline_version) "
                        "VALUES ('orders', 1, :manifest_hash, ARRAY[7]::NUMERIC(20, 0)[], "
                        ":backend_id, 1)"
                    ),
                    {"manifest_hash": manifest_hash, "backend_id": _BACKEND_PIPELINE_ID},
                )
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_ownership_table} "
                        "(pipeline_id, schema_version, pipeline_name, generation, manifest_hash) "
                        f"VALUES (7, {CONTROL_SCHEMA_VERSION}, 'orders', 1, "
                        ":manifest_hash)"
                    ),
                    {"manifest_hash": manifest_hash},
                )

            if corruption == "orphan_ownership":
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_ownership_table} "
                        "(pipeline_id, schema_version, pipeline_name, generation, manifest_hash) "
                        f"VALUES (8, {CONTROL_SCHEMA_VERSION}, 'missing', 1, "
                        ":manifest_hash)"
                    ),
                    {"manifest_hash": manifest_hash},
                )
            elif corruption == "mismatched_ownership":
                connection.exec_driver_sql(
                    f"UPDATE {ledger.qualified_ownership_table} SET generation = 2 "
                    "WHERE pipeline_id = 7"
                )
            elif corruption == "orphan_revision":
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_revisions_table} "
                        "(pipeline_name, generation, manifest_hash, backend_pipeline_id, "
                        "backend_pipeline_version) "
                        "VALUES ('missing', 1, :manifest_hash, :backend_id, 1)"
                    ),
                    {"manifest_hash": manifest_hash, "backend_id": _BACKEND_PIPELINE_ID},
                )
            elif corruption == "conflicting_revision":
                connection.execute(
                    sa.text(
                        f"INSERT INTO {ledger.qualified_revisions_table} "
                        "(pipeline_name, generation, manifest_hash, postgres_pipeline_ids, "
                        "backend_pipeline_id, backend_pipeline_version) "
                        "VALUES ('orders', 1, :manifest_hash, ARRAY[7]::NUMERIC(20, 0)[], "
                        ":backend_id, 1)"
                    ),
                    {"manifest_hash": "b" * 64, "backend_id": other_backend_id},
                )
            else:
                connection.execute(
                    sa.text(
                        f"UPDATE {ledger.qualified_table} SET manifest_hash = :manifest_hash "
                        "WHERE pipeline_name = 'orders'"
                    ),
                    {"manifest_hash": "b" * 64},
                )

        with (
            pytest.raises(sa.exc.DBAPIError, match="pgviewkit"),
            postgres_engine.begin() as connection,
        ):
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)

        with postgres_engine.connect() as connection:
            metadata = connection.execute(
                sa.text(
                    "SELECT schema_version, migration_in_progress "
                    f"FROM {ledger.qualified_metadata_table} WHERE singleton = TRUE"
                )
            ).one()
        assert metadata == (CONTROL_SCHEMA_VERSION, False)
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

        _begin_apply(
            ledger,
            "orders",
            1,
            first_hash,
            postgres_pipeline_ids=(first_id,),
        )
        with ledger.admit(
            "orders",
            1,
            first_hash,
            postgres_pipeline_ids=(first_id,),
        ) as first:
            assert first.current_postgres_pipeline_ids == ()
            _record_success(
                first,
                "orders",
                1,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1),
            )

        assert ledger.verify(
            "orders",
            1,
            first_hash,
            postgres_pipeline_ids=(first_id,),
        ) == BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 1)
        with pytest.raises(ControllerOwnershipError, match="another pipeline"):
            _begin_apply(
                ledger,
                "foreign",
                1,
                second_hash,
                postgres_pipeline_ids=(first_id,),
            )

        _begin_apply(
            ledger,
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
            source_generation=1,
            source_manifest_hash=first_hash,
            source_postgres_pipeline_ids=(first_id,),
        )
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
            _record_success(
                transition,
                "orders",
                2,
                BackendPipelineIdentity(_BACKEND_PIPELINE_ID, 2),
            )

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

        decommission = _begin_decommission(
            ledger,
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
        )
        assert decommission.operation_id is not None
        assert decommission.owner_epoch is not None
        assert decommission.state_epoch is not None
        release_authority = {
            "operation_id": decommission.operation_id,
            "expected_owner_epoch": decommission.owner_epoch,
            "expected_state_epoch": decommission.state_epoch,
        }
        with (
            pytest.raises(RuntimeError),
            ledger.release(
                "orders",
                2,
                second_hash,
                postgres_pipeline_ids=(second_id,),
                result=_deletion_result(decommission.operation_id, "orders"),
                **release_authority,
            ),
        ):
            raise RuntimeError("simulated backend cleanup failure")
        with pytest.raises(ControllerDriftError, match="exact manifest"):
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
                allow_in_progress=True,
            )
            is False
        )
        with ledger.release(
            "orders",
            2,
            second_hash,
            postgres_pipeline_ids=(second_id,),
            result=_deletion_result(decommission.operation_id, "orders"),
            **release_authority,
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
        with pytest.raises(StaleDeploymentGenerationError, match="decommissioned"):
            _begin_apply(
                ledger,
                "orders",
                3,
                "c" * 64,
                postgres_pipeline_ids=(second_id,),
            )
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
