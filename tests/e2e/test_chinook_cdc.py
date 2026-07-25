"""Chinook differential test for the PostgreSQL CDC/Feldera contract.

This suite intentionally tests the v1 consistency claim at quiescence.  A
PostgreSQL transaction that changes several source tables can cross independent
CDC connectors at different times, so intermediate Feldera snapshots are
observed and reported but are not required to be transaction-atomic.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import socket
import time
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal
from importlib import metadata
from typing import Any
from urllib.parse import urlsplit

import pytest
from sqlalchemy import Engine, create_engine, text

from pgviewkit import (
    CompilationProfile,
    DeploymentController,
    DeploymentManifest,
    FelderaBackend,
    MaterializedView,
    PipelineSpec,
    PipelineState,
    PostgresAdvisoryLock,
    PostgresCDCConfig,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
    RuntimeIdentity,
    compile_pipeline,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    reflect_table,
    source_schema_fingerprint,
    validate_logical_replication,
)
from pgviewkit.capabilities import NativePostgresCdcCapability
from tests.chinook import chinook_metadata, load_chinook

POSTGRES_URL_ENV = "PGVIEWKIT_E2E_DATABASE_URL"
FELDERA_URL_ENV = "PGVIEWKIT_E2E_FELDERA_URL"
SOURCE_URI_ENV = "PGVIEWKIT_E2E_SOURCE_URI"
PROFILE_ENV = "PGVIEWKIT_E2E_PROFILE"
EXPECTED_VERSION_ENV = "PGVIEWKIT_E2E_EXPECTED_VERSION"
EXPECTED_REVISION_ENV = "PGVIEWKIT_E2E_EXPECTED_REVISION"
EXPECTED_IMAGE_DIGEST_ENV = "PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST"
EXPECTED_BUILD_ID_ENV = "PGVIEWKIT_E2E_EXPECTED_BUILD_ID"
EXPECTED_PLATFORM_ENV = "PGVIEWKIT_E2E_EXPECTED_PLATFORM"
PIPELINE_NAME_ENV = "PGVIEWKIT_E2E_PIPELINE_NAME"
DESTRUCTIVE_RUNTIME_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME"
DESTRUCTIVE_RUNTIME_ACK = "DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
DATABASE_SENTINEL_ENV = "PGVIEWKIT_E2E_DATABASE_SENTINEL"
DESTRUCTIVE_DATABASE_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE"
DESTRUCTIVE_DATABASE_ACK = "RESET_EXPLICIT_SENTINEL_DATABASE"
DATABASE_SENTINEL_NAME = "pgviewkit-verified-positive-v1"
DATABASE_SENTINEL_RELATION = "pgviewkit_e2e_guard.database_sentinel"

DEFAULT_POSTGRES_URL = "postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook"
DEFAULT_FELDERA_URL = "http://127.0.0.1:58080"
DEFAULT_SOURCE_URI = "postgresql://pgviewkit:pgviewkit@postgres:5432/chinook"

STOCK_PIPELINE_NAME = "pgviewkit_chinook_cdc_e2e"
PIPELINE_NAME = os.environ.get(PIPELINE_NAME_ENV, STOCK_PIPELINE_NAME)
FELDERA_VERSION = "0.324.0"
FELDERA_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
FELDERA_IMAGE_DIGEST = "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
FELDERA_BUILD_ID = "feldera-official-0.324.0-arm64"
FELDERA_PLATFORM = "linux/arm64"
SDK_VERSION = metadata.version("feldera")
SOURCE_TABLES = ("customer", "invoice", "invoice_line")
PUBLICATIONS = {table_name: f"pgviewkit_chinook_{table_name}_e2e" for table_name in SOURCE_TABLES}

CUSTOMER_SALES_SQL = """
SELECT
    c."customer_id" AS "customer_id",
    c."first_name" AS "first_name",
    c."last_name" AS "last_name",
    COUNT(il."invoice_line_id") AS "line_count",
    COALESCE(SUM(CAST(il."quantity" AS BIGINT)), CAST(0 AS BIGINT)) AS "unit_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "revenue"
FROM "customer" AS c
LEFT JOIN "invoice" AS i ON i."customer_id" = c."customer_id"
LEFT JOIN "invoice_line" AS il ON il."invoice_id" = i."invoice_id"
GROUP BY c."customer_id", c."first_name", c."last_name"
""".strip()

INVOICE_TOTALS_SQL = """
SELECT
    i."invoice_id" AS "invoice_id",
    i."customer_id" AS "customer_id",
    CAST(i."total" AS DECIMAL(18, 2)) AS "declared_total",
    COUNT(il."invoice_line_id") AS "line_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "computed_total"
FROM "invoice" AS i
LEFT JOIN "invoice_line" AS il ON il."invoice_id" = i."invoice_id"
GROUP BY i."invoice_id", i."customer_id", i."total"
""".strip()

POSTGRES_ORACLES = {
    "customer_sales": """
        SELECT
            c.customer_id,
            c.first_name,
            c.last_name,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.quantity), 0)::bigint AS unit_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2) AS revenue
        FROM customer AS c
        LEFT JOIN invoice AS i ON i.customer_id = c.customer_id
        LEFT JOIN invoice_line AS il ON il.invoice_id = i.invoice_id
        GROUP BY c.customer_id, c.first_name, c.last_name
        ORDER BY c.customer_id
    """,
    "invoice_totals": """
        SELECT
            i.invoice_id,
            i.customer_id,
            i.total::numeric(18, 2) AS declared_total,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2)
                AS computed_total
        FROM invoice AS i
        LEFT JOIN invoice_line AS il ON il.invoice_id = i.invoice_id
        GROUP BY i.invoice_id, i.customer_id, i.total
        ORDER BY i.invoice_id
    """,
}

VIEW_KEYS = {
    "customer_sales": "customer_id",
    "invoice_totals": "invoice_id",
}


@dataclass(frozen=True)
class LiveConfig:
    postgres_url: str
    feldera_url: str
    source_uri: str
    database_sentinel: str | None
    destructive_database_ack: str | None


@dataclass(frozen=True)
class RuntimeExpectation:
    profile: str
    version: str
    revision: str
    image_digest: str
    build_id: str
    platform: str


@dataclass(frozen=True)
class Convergence:
    elapsed_seconds: float
    polls: int
    mismatched_polls: int
    distinct_intermediate_states: int


def _tcp_endpoint(url: str) -> tuple[str, int]:
    try:
        parsed = urlsplit(url.replace("postgresql+psycopg://", "postgresql://", 1))
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        raise AssertionError("E2E URL is invalid (value redacted)") from None
    if hostname is None:
        raise AssertionError("E2E URL has no host (value redacted)")
    default_port = 443 if parsed.scheme == "https" else 5432
    if parsed.scheme in {"http", "https"}:
        default_port = 443 if parsed.scheme == "https" else 80
    return hostname, port or default_port


def _can_connect(url: str) -> bool:
    host, port = _tcp_endpoint(url)
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def feldera_url() -> str:
    if (
        os.environ.get(PROFILE_ENV, "stock-negative") == "verified-positive"
        and FELDERA_URL_ENV not in os.environ
    ):
        pytest.fail(f"verified-positive E2E requires explicit {FELDERA_URL_ENV}")
    feldera_url = os.environ.get(FELDERA_URL_ENV, DEFAULT_FELDERA_URL)
    feldera_reachable = _can_connect(feldera_url)
    if not feldera_reachable and FELDERA_URL_ENV not in os.environ:
        pytest.skip(
            f"live Feldera service is absent; start compose.e2e.yaml or configure {FELDERA_URL_ENV}"
        )
    if not feldera_reachable:
        pytest.fail("explicitly configured Feldera service is unreachable (URL redacted)")
    return feldera_url


@pytest.fixture(scope="module")
def runtime_expectation() -> RuntimeExpectation:
    profile = os.environ.get(PROFILE_ENV, "stock-negative")
    if profile == "stock-negative":
        return RuntimeExpectation(
            profile=profile,
            version=FELDERA_VERSION,
            revision=FELDERA_REVISION,
            image_digest=FELDERA_IMAGE_DIGEST,
            build_id=FELDERA_BUILD_ID,
            platform=FELDERA_PLATFORM,
        )
    if profile != "verified-positive":
        pytest.fail(
            f"{PROFILE_ENV} must be 'stock-negative' or 'verified-positive', got {profile!r}"
        )

    required = {
        FELDERA_URL_ENV: os.environ.get(FELDERA_URL_ENV),
        POSTGRES_URL_ENV: os.environ.get(POSTGRES_URL_ENV),
        SOURCE_URI_ENV: os.environ.get(SOURCE_URI_ENV),
        EXPECTED_VERSION_ENV: os.environ.get(EXPECTED_VERSION_ENV),
        EXPECTED_REVISION_ENV: os.environ.get(EXPECTED_REVISION_ENV),
        EXPECTED_IMAGE_DIGEST_ENV: os.environ.get(EXPECTED_IMAGE_DIGEST_ENV),
        EXPECTED_BUILD_ID_ENV: os.environ.get(EXPECTED_BUILD_ID_ENV),
        EXPECTED_PLATFORM_ENV: os.environ.get(EXPECTED_PLATFORM_ENV),
        PIPELINE_NAME_ENV: os.environ.get(PIPELINE_NAME_ENV),
        DESTRUCTIVE_RUNTIME_ACK_ENV: os.environ.get(DESTRUCTIVE_RUNTIME_ACK_ENV),
    }
    missing = sorted(name for name, value in required.items() if not value)
    if missing:
        pytest.fail(
            "verified-positive E2E requires explicit runtime identity: " + ", ".join(missing)
        )
    if required[DESTRUCTIVE_RUNTIME_ACK_ENV] != DESTRUCTIVE_RUNTIME_ACK:
        pytest.fail(f"{DESTRUCTIVE_RUNTIME_ACK_ENV} must exactly equal {DESTRUCTIVE_RUNTIME_ACK!r}")
    pipeline_name = str(required[PIPELINE_NAME_ENV])
    if (
        pipeline_name == STOCK_PIPELINE_NAME
        or not pipeline_name.startswith(f"{STOCK_PIPELINE_NAME}_")
        or re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", pipeline_name) is None
    ):
        pytest.fail(
            f"{PIPELINE_NAME_ENV} must be a unique name beginning "
            f"{(STOCK_PIPELINE_NAME + '_')!r}, not the stock test name"
        )
    return RuntimeExpectation(
        profile=profile,
        version=str(required[EXPECTED_VERSION_ENV]),
        revision=str(required[EXPECTED_REVISION_ENV]),
        image_digest=str(required[EXPECTED_IMAGE_DIGEST_ENV]),
        build_id=str(required[EXPECTED_BUILD_ID_ENV]),
        platform=str(required[EXPECTED_PLATFORM_ENV]),
    )


@pytest.fixture(scope="module")
def backend(
    feldera_url: str,
    runtime_expectation: RuntimeExpectation,
) -> FelderaBackend:
    return FelderaBackend(
        feldera_url,
        timeout=300,
        connection_timeout=10,
        image_digest=runtime_expectation.image_digest,
        build_id=runtime_expectation.build_id,
        platform=runtime_expectation.platform,
    )


@pytest.fixture(scope="module")
def live_config(feldera_url: str) -> LiveConfig:
    database_sentinel: str | None = None
    destructive_database_ack: str | None = None
    if os.environ.get(PROFILE_ENV, "stock-negative") == "verified-positive":
        missing = sorted(
            name
            for name in (
                POSTGRES_URL_ENV,
                SOURCE_URI_ENV,
                DATABASE_SENTINEL_ENV,
                DESTRUCTIVE_DATABASE_ACK_ENV,
            )
            if not os.environ.get(name)
        )
        if missing:
            pytest.fail(
                "verified-positive E2E requires explicit database safety configuration: "
                + ", ".join(missing)
            )
        destructive_database_ack = os.environ[DESTRUCTIVE_DATABASE_ACK_ENV]
        if destructive_database_ack != DESTRUCTIVE_DATABASE_ACK:
            pytest.fail(
                f"{DESTRUCTIVE_DATABASE_ACK_ENV} must exactly equal {DESTRUCTIVE_DATABASE_ACK!r}"
            )
        database_sentinel = os.environ[DATABASE_SENTINEL_ENV]
        if (
            database_sentinel != database_sentinel.strip()
            or not 16 <= len(database_sentinel) <= 256
            or not database_sentinel.isprintable()
        ):
            pytest.fail(
                f"{DATABASE_SENTINEL_ENV} must be an opaque 16-256 character printable token "
                "without surrounding whitespace"
            )
    postgres_url = os.environ.get(POSTGRES_URL_ENV, DEFAULT_POSTGRES_URL)
    source_uri = os.environ.get(SOURCE_URI_ENV, DEFAULT_SOURCE_URI)
    postgres_reachable = _can_connect(postgres_url)
    postgres_explicitly_configured = any(
        name in os.environ for name in (POSTGRES_URL_ENV, SOURCE_URI_ENV)
    )

    if not postgres_reachable and not postgres_explicitly_configured:
        pytest.skip(
            "live PostgreSQL E2E service is absent; start compose.e2e.yaml or configure "
            f"{POSTGRES_URL_ENV}"
        )
    if not postgres_reachable:
        pytest.fail("explicitly configured PostgreSQL E2E service is unreachable (URL redacted)")
    return LiveConfig(
        postgres_url=postgres_url,
        feldera_url=feldera_url,
        source_uri=source_uri,
        database_sentinel=database_sentinel,
        destructive_database_ack=destructive_database_ack,
    )


def _delete_pipeline(backend: FelderaBackend) -> None:
    status = backend.status(PIPELINE_NAME)
    if status.state is PipelineState.NOT_FOUND:
        return
    if status.state is not PipelineState.STOPPED:
        backend.shutdown(PIPELINE_NAME, force=True, wait=True, timeout_s=120)
    backend.delete(PIPELINE_NAME, clear_storage=True, missing_ok=True)


def _require_pipeline_name_unused(backend: FelderaBackend) -> None:
    """Refuse to clear or replace any pipeline that this run did not create."""

    status = backend.status(PIPELINE_NAME)
    if status.state is not PipelineState.NOT_FOUND:
        pytest.fail(
            f"refusing destructive E2E: pipeline {PIPELINE_NAME!r} already exists; "
            f"choose a new {PIPELINE_NAME_ENV}"
        )


def _require_database_sentinel(engine: Engine, expected_sentinel: str) -> None:
    """Prove that the target was provisioned as this disposable E2E database."""

    lookup_failed = False
    observed_sentinel: object | None = None
    try:
        with engine.connect() as connection:
            observed_sentinel = connection.execute(
                text(
                    f"""
                    SELECT sentinel_value
                    FROM {DATABASE_SENTINEL_RELATION}
                    WHERE sentinel_name = :sentinel_name
                    """
                ),
                {"sentinel_name": DATABASE_SENTINEL_NAME},
            ).scalar_one_or_none()
    except Exception:
        # The originating database error can contain a credential-bearing DSN.
        # Fail outside the exception handler so pytest does not retain it as
        # context in the public test output.
        lookup_failed = True

    if (
        lookup_failed
        or not isinstance(observed_sentinel, str)
        or not hmac.compare_digest(observed_sentinel, expected_sentinel)
    ):
        pytest.fail(
            "refusing destructive E2E: required in-database sentinel "
            f"{DATABASE_SENTINEL_RELATION}({DATABASE_SENTINEL_NAME!r}) "
            "is missing or does not match (values redacted)"
        )


def _reset_chinook(
    engine: Engine,
    *,
    expected_database_sentinel: str,
    destructive_database_ack: str,
) -> None:
    if destructive_database_ack != DESTRUCTIVE_DATABASE_ACK:
        pytest.fail(
            "refusing destructive E2E: explicit database-destruction acknowledgement is absent"
        )
    _require_database_sentinel(engine, expected_database_sentinel)
    metadata = chinook_metadata()
    with engine.begin() as connection:
        connector_slots = tuple(
            connection.execute(
                text(
                    "SELECT slot_name, active "
                    "FROM pg_catalog.pg_replication_slots "
                    "WHERE database = current_database() "
                    "AND slot_type = 'logical' "
                    "AND slot_name LIKE 'supabase_etl_%' "
                    "ORDER BY slot_name"
                )
            ).mappings()
        )
        unexpected_slots = tuple(
            str(row["slot_name"])
            for row in connector_slots
            if re.fullmatch(
                r"supabase_etl_(?:apply_[0-9]+|table_sync_[0-9]+_[0-9]+)",
                str(row["slot_name"]),
            )
            is None
        )
        if unexpected_slots:
            pytest.fail(
                "refusing destructive E2E reset for unrecognized connector slot names: "
                + ", ".join(unexpected_slots)
            )
        active_slots = tuple(
            str(row["slot_name"]) for row in connector_slots if bool(row["active"])
        )
        if active_slots:
            pytest.fail(
                "refusing destructive E2E reset while connector slots are active: "
                + ", ".join(active_slots)
            )
        for row in connector_slots:
            connection.execute(
                text("SELECT pg_catalog.pg_drop_replication_slot(:slot_name)"),
                {"slot_name": str(row["slot_name"])},
            )
        for publication in PUBLICATIONS.values():
            connection.exec_driver_sql(f'DROP PUBLICATION IF EXISTS "{publication}"')
        # This suite owns the disposable database. Remove connector-managed
        # replication state so repeated clean-room runs cannot resume against
        # stale table OIDs from the previous fixture generation.
        connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")
        connection.exec_driver_sql("DROP SCHEMA IF EXISTS pgviewkit_control CASCADE")
        metadata.drop_all(connection)
    load_chinook(engine)


def _configure_sources(
    engine: Engine,
    source_uri: str,
) -> tuple[tuple[Any, ...], tuple[PostgresPreflightEvidence, ...]]:
    sources: list[Any] = []
    evidence: list[PostgresPreflightEvidence] = []
    state_store_plan = generate_postgres_state_store_setup()
    assert source_uri not in state_store_plan.sql
    with engine.begin() as connection:
        for statement in state_store_plan.statements:
            connection.exec_driver_sql(statement)

    for table_name in SOURCE_TABLES:
        connector_name = f"cdc_{table_name}"
        cdc = PostgresCDCConfig(
            uri=source_uri,
            publication=PUBLICATIONS[table_name],
            source_table=f"public.{table_name}",
        )
        plan = generate_postgres_setup(cdc, include_truncate_guard=True)
        assert "pgviewkit:pgviewkit" not in plan.sql
        assert source_uri not in plan.sql
        with engine.begin() as connection:
            for statement in plan.statements:
                connection.exec_driver_sql(statement)

        report = validate_logical_replication(engine, cdc, raise_on_error=True)
        assert report.ok, {check.code: check.message for check in report.checks if not check.passed}
        evidence.append(
            PostgresPreflightEvidence.from_report(
                source_name=table_name,
                connector_name=connector_name,
                config=cdc,
                report=report,
            )
        )

        registration = reflect_table(
            engine,
            table_name,
            schema="public",
            feldera_name=table_name,
            require_primary_key=True,
        )
        sources.append(
            registration.to_source_table(connector=cdc.to_connector_config(name=connector_name))
        )
    return tuple(sources), tuple(evidence)


def _pipeline(sources: tuple[Any, ...]) -> Any:
    return compile_pipeline(
        PipelineSpec(
            name=PIPELINE_NAME,
            sources=sources,
            views=(
                MaterializedView(
                    name="customer_sales",
                    query=CUSTOMER_SALES_SQL,
                    primary_key=("customer_id",),
                ),
                MaterializedView(
                    name="invoice_totals",
                    query=INVOICE_TOTALS_SQL,
                    primary_key=("invoice_id",),
                ),
            ),
            description="Chinook PostgreSQL CDC differential E2E",
            # Exercise the package default. Feldera's DEV profile builds a
            # second, debug-info-heavy dependency graph (~13 GiB for 0.324.0)
            # and is not a semantic requirement of this conformance workload.
            compilation_profile=CompilationProfile.OPTIMIZED,
        )
    )


def _live_source_schema_fingerprint(engine: Engine, source_uri: str) -> str:
    sources = []
    for table_name in SOURCE_TABLES:
        cdc = PostgresCDCConfig(
            uri=source_uri,
            publication=PUBLICATIONS[table_name],
            source_table=f"public.{table_name}",
        )
        registration = reflect_table(
            engine,
            table_name,
            schema="public",
            feldera_name=table_name,
            require_primary_key=True,
        )
        # Reattach the declared connector identity to the freshly reflected
        # columns. source_schema_fingerprint hashes database/schema/table/name,
        # never the URI password.
        sources.append(
            registration.to_source_table(
                connector=cdc.to_connector_config(name=f"cdc_{table_name}")
            )
        )
    return source_schema_fingerprint(tuple(sources))


def _normalize_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    return value


def _normalize_rows(
    rows: list[Mapping[str, Any]] | tuple[dict[str, Any], ...],
    *,
    key: str,
) -> list[dict[str, Any]]:
    normalized = [
        {str(column).lower(): _normalize_value(value) for column, value in row.items()}
        for row in rows
    ]
    return sorted(normalized, key=lambda row: row[key])


def _postgres_rows(engine: Engine, view_name: str) -> list[dict[str, Any]]:
    with engine.connect() as connection:
        result = connection.execute(text(POSTGRES_ORACLES[view_name]))
        return _normalize_rows(
            [dict(row._mapping) for row in result],
            key=VIEW_KEYS[view_name],
        )


def _feldera_rows(
    backend: FelderaBackend,
    view_name: str,
) -> list[dict[str, Any]]:
    result = backend.query(
        PIPELINE_NAME,
        f'SELECT * FROM "{view_name}" ORDER BY "{VIEW_KEYS[view_name]}" LIMIT 10001',
    )
    return _normalize_rows(result.rows, key=VIEW_KEYS[view_name])


def _state_signature(state: Mapping[str, list[dict[str, Any]]]) -> str:
    return json.dumps(state, ensure_ascii=False, sort_keys=True, default=str)


def _await_convergence(
    engine: Engine,
    backend: FelderaBackend,
    *,
    timeout_seconds: float = 90,
    stable_polls: int = 3,
) -> Convergence:
    started = time.monotonic()
    deadline = started + timeout_seconds
    polls = 0
    mismatches = 0
    consecutive_matches = 0
    intermediate_states: set[str] = set()
    last_expected: dict[str, list[dict[str, Any]]] = {}
    last_actual: dict[str, list[dict[str, Any]]] = {}
    last_error: BaseException | None = None

    while time.monotonic() < deadline:
        polls += 1
        try:
            expected = {
                view_name: _postgres_rows(engine, view_name) for view_name in POSTGRES_ORACLES
            }
            actual = {
                view_name: _feldera_rows(backend, view_name) for view_name in POSTGRES_ORACLES
            }
            last_expected = expected
            last_actual = actual
            last_error = None
            if actual == expected:
                consecutive_matches += 1
                if consecutive_matches >= stable_polls:
                    return Convergence(
                        elapsed_seconds=time.monotonic() - started,
                        polls=polls,
                        mismatched_polls=mismatches,
                        distinct_intermediate_states=len(intermediate_states),
                    )
            else:
                mismatches += 1
                consecutive_matches = 0
                intermediate_states.add(_state_signature(actual))
        except Exception as exc:  # connector startup/query availability is transient
            last_error = exc
            mismatches += 1
            consecutive_matches = 0
        time.sleep(0.2)

    diagnostics = {
        "polls": polls,
        "mismatches": mismatches,
        "last_expected": last_expected,
        "last_actual": last_actual,
        "last_error": repr(last_error),
    }
    pytest.fail(
        "Feldera did not reach quiescent equality with the PostgreSQL batch oracle: "
        + json.dumps(diagnostics, ensure_ascii=False, sort_keys=True, default=str)
    )


def _insert_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, email
                ) VALUES (
                    9000, 'Cross', 'Connector', 'cross.connector@example.test'
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, total
                ) VALUES (
                    9000, 9000, TIMESTAMP '2026-07-25 12:00:00', 0.99
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99000, 9000, 2, 0.99, 1
                )
                """
            )
        )


def _update_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE invoice_line SET quantity = 3 WHERE invoice_line_id = 99000")
        )
        connection.execute(text("UPDATE invoice SET total = 2.97 WHERE invoice_id = 9000"))


def _delete_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM invoice_line WHERE invoice_line_id = 99000"))
        connection.execute(text("DELETE FROM invoice WHERE invoice_id = 9000"))
        connection.execute(text("DELETE FROM customer WHERE customer_id = 9000"))


def _rollback_cross_table_write(engine: Engine) -> None:
    with engine.connect() as connection:
        transaction = connection.begin()
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, email
                ) VALUES (
                    9001, 'Rolled', 'Back', 'rolled.back@example.test'
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, total
                ) VALUES (
                    9001, 9001, TIMESTAMP '2026-07-25 12:01:00', 1.98
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99001, 9001, 2, 0.99, 2
                )
                """
            )
        )
        transaction.rollback()


def _write_while_paused(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, total
                ) VALUES (
                    9010, 1, TIMESTAMP '2026-07-25 12:10:00', 1.98
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99010, 9010, 2, 0.99, 2
                )
                """
            )
        )


@pytest.mark.e2e
def test_stock_runtime_rejects_native_postgres_cdc_without_pipeline_mutation(
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    """The stock 0.324 runtime must fail closed at its non-mutating probe."""

    if runtime_expectation.profile != "stock-negative":
        pytest.skip("stock incompatibility assertion belongs to the stock-negative profile")

    client = backend._client
    before = {pipeline.name for pipeline in client.pipelines()}

    report = backend.capabilities()

    after = {pipeline.name for pipeline in client.pipelines()}
    assert after == before
    assert report.identity.version == runtime_expectation.version
    assert report.identity.revision == runtime_expectation.revision
    assert report.identity.image_digest == runtime_expectation.image_digest
    assert report.identity.build_id == runtime_expectation.build_id
    assert report.identity.platform == runtime_expectation.platform
    assert report.native_postgres_cdc is NativePostgresCdcCapability.UNSUPPORTED
    assert report.reason == ("runtime cannot generate an input endpoint for postgres_cdc_input")


@pytest.mark.e2e
def test_chinook_postgres_cdc_reaches_quiescent_batch_equality(
    live_config: LiveConfig,
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
    record_property: Any,
) -> None:
    """Exercise snapshot, WAL changes, rollback, pause/resume, and forced stop."""

    if runtime_expectation.profile != "verified-positive":
        pytest.skip("positive CDC differential suite requires the verified-positive profile")

    capability = backend.capabilities()
    if capability.native_postgres_cdc is not NativePostgresCdcCapability.VERIFIED:
        pytest.fail(
            "verified-positive runtime failed its required capability probe: "
            f"capability; observed {capability.native_postgres_cdc.value}: "
            f"{capability.reason}"
        )
    assert capability.identity.version == runtime_expectation.version
    assert capability.identity.revision == runtime_expectation.revision
    assert capability.identity.image_digest == runtime_expectation.image_digest
    assert capability.identity.build_id == runtime_expectation.build_id
    assert capability.identity.platform == runtime_expectation.platform

    engine = create_engine(live_config.postgres_url, pool_pre_ping=True)
    owns_pipeline_name = False
    try:
        _require_pipeline_name_unused(backend)
        owns_pipeline_name = True
        assert live_config.database_sentinel is not None
        assert live_config.destructive_database_ack is not None
        _reset_chinook(
            engine,
            expected_database_sentinel=live_config.database_sentinel,
            destructive_database_ack=live_config.destructive_database_ack,
        )
        sources, preflight_evidence = _configure_sources(engine, live_config.source_uri)
        program = _pipeline(sources)

        assert program.connectors
        assert all(
            connector.config["transport"]["name"] == "postgres_cdc_input"
            for connector in program.connectors
        )

        controller = DeploymentController(
            backend,
            PostgresAdvisoryLock(engine),
            PostgresDeploymentLedger(engine),
            expected_sdk_version=SDK_VERSION,
            source_schema_inspector=lambda _manifest: _live_source_schema_fingerprint(
                engine,
                live_config.source_uri,
            ),
            postgres_preflight_connection_resolver=lambda _config: engine,
        )
        ledger = PostgresDeploymentLedger(engine)
        with engine.begin() as connection:
            for statement in ledger.setup_statements:
                connection.exec_driver_sql(statement)
        manifest = DeploymentManifest(
            generation=1,
            program=program,
            runtime_identity=RuntimeIdentity(
                version=runtime_expectation.version,
                revision=runtime_expectation.revision,
                image_digest=runtime_expectation.image_digest,
                build_id=runtime_expectation.build_id,
                platform=runtime_expectation.platform,
            ),
            sdk_version=SDK_VERSION,
            alpha_accepted=True,
            postgres_preflight_evidence=preflight_evidence,
        )
        deployed = controller.apply(manifest, replace=True, wait=True)
        assert deployed.program_hash == program.program_hash
        assert deployed.applied is True
        assert deployed.generation == 1
        assert controller.apply(manifest, replace=True, wait=True).applied is False

        generation_two = manifest.model_copy(update={"generation": 2})
        advanced = controller.apply(generation_two, replace=True, wait=True)
        assert advanced.applied is True
        assert advanced.generation == 2
        with engine.connect() as connection:
            ledger_row = connection.execute(
                text(
                    f"SELECT generation, manifest_hash FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = :pipeline_name"
                ),
                {"pipeline_name": PIPELINE_NAME},
            ).one()
        assert ledger_row == (2, generation_two.manifest_hash)

        started = backend.start(PIPELINE_NAME, wait=True, timeout_s=180)
        assert started.state is PipelineState.RUNNING
        initial = _await_convergence(engine, backend)
        record_property("initial_snapshot_convergence", json.dumps(asdict(initial)))

        _insert_cross_table_commit(engine)
        inserted = _await_convergence(engine, backend)
        record_property("cross_table_insert_convergence", json.dumps(asdict(inserted)))
        invoice_rows = _feldera_rows(backend, "invoice_totals")
        assert any(row["invoice_id"] == 9000 for row in invoice_rows)

        _update_cross_table_commit(engine)
        updated = _await_convergence(engine, backend)
        record_property("cross_table_update_convergence", json.dumps(asdict(updated)))
        changed = next(
            row for row in _feldera_rows(backend, "invoice_totals") if row["invoice_id"] == 9000
        )
        assert changed["declared_total"] == "2.97"
        assert changed["computed_total"] == "2.97"

        _delete_cross_table_commit(engine)
        deleted = _await_convergence(engine, backend)
        record_property("cross_table_delete_convergence", json.dumps(asdict(deleted)))
        assert not any(
            row["invoice_id"] == 9000 for row in _feldera_rows(backend, "invoice_totals")
        )

        _rollback_cross_table_write(engine)
        rolled_back = _await_convergence(engine, backend, stable_polls=5)
        record_property("rollback_stability", json.dumps(asdict(rolled_back)))
        assert not any(
            row["customer_id"] == 9001 for row in _feldera_rows(backend, "customer_sales")
        )
        assert not any(
            row["invoice_id"] == 9001 for row in _feldera_rows(backend, "invoice_totals")
        )

        paused = backend.pause(PIPELINE_NAME, wait=True, timeout_s=180)
        assert paused.state is PipelineState.PAUSED
        _write_while_paused(engine)
        assert not any(
            row["invoice_id"] == 9010 for row in _feldera_rows(backend, "invoice_totals")
        )
        resumed_action = backend.resume(PIPELINE_NAME, wait=True, timeout_s=180)
        assert resumed_action.state is PipelineState.RUNNING
        resumed = _await_convergence(engine, backend)
        record_property("pause_resume_convergence", json.dumps(asdict(resumed)))
        assert any(row["invoice_id"] == 9010 for row in _feldera_rows(backend, "invoice_totals"))

        stopped = backend.shutdown(
            PIPELINE_NAME,
            # Feldera Community 0.324 rejects graceful stop as an
            # enterprise-only feature. Forced stop is therefore tested only as
            # a terminal lifecycle action; without an enterprise checkpoint,
            # restarting cannot preserve the prior DBSP materialized state.
            force=True,
            wait=True,
            timeout_s=180,
        )
        assert stopped.state is PipelineState.STOPPED
    finally:
        try:
            if owns_pipeline_name:
                _delete_pipeline(backend)
        finally:
            engine.dispose()
