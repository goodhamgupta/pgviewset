"""Live DBSP tutorial conformance over PgViewKit's PostgreSQL CDC path.

Tutorials 1--9 use the admitted async facade.  Tutorials 10--12 intentionally
exercise fixed recursive SQL programs outside controller admission; every
synchronous SDK call in those tests crosses one bounded AnyIO worker runner.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import threading
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, fields
from datetime import date, datetime
from importlib import metadata as importlib_metadata
from typing import Any

import anyio
import pytest
import sqlalchemy as sa
from examples.dbsp_tutorial.constants import SOURCE_SCHEMA
from examples.dbsp_tutorial.domain import TopMonth, Vaccination
from examples.dbsp_tutorial.experimental import tutorial10, tutorial11, tutorial12
from examples.dbsp_tutorial.pipeline import TUTORIAL_VIEWS
from examples.dbsp_tutorial.source import read_fixture_async
from examples.dbsp_tutorial.t09_incremental import (
    TOP_THREE_VIEW_NAME,
    insert_input_batch_async,
    iter_input_batches,
    reference_steps,
    snapshot_diff,
)
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from examples.dbsp_tutorial import (
    build_pipeline,
    build_source_bindings,
    create_source_tables_async,
    insert_population_rows_async,
    load_fixture_async,
    oracle,
    t02_execution,
    t04_aggregation,
    t08_population_join,
)
from pgviewkit import (
    AdHocSql,
    AsyncExecutionPool,
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
    AsyncPostgresDeploymentLedgerReader,
    BackendTimeoutError,
    BackendUnavailableError,
    ChangeOperation,
    ColumnSpec,
    DeploymentDisposition,
    FelderaBackend,
    MaterializedView,
    NativePostgresPipeline,
    PGViewService,
    PipelineSpec,
    PipelineState,
    PostgresCDCConfig,
    RuntimeIdentity,
    SourceTable,
    StreamingWorkerOwnership,
    SubscriptionBatch,
    SubscriptionMessageKind,
    ViewKey,
    compile_pipeline,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    postgres_cdc_state_is_reset_async,
    reset_postgres_cdc_state_async,
    validate_logical_replication_async,
)
from pgviewkit._async import BoundedSyncRunner
from pgviewkit.capabilities import NativePostgresCdcCapability

POSTGRES_URL_ENV = "PGVIEWKIT_E2E_DATABASE_URL"
FELDERA_URL_ENV = "PGVIEWKIT_E2E_FELDERA_URL"
SOURCE_URI_ENV = "PGVIEWKIT_E2E_SOURCE_URI"
PROFILE_ENV = "PGVIEWKIT_E2E_PROFILE"
PIPELINE_SEED_ENV = "PGVIEWKIT_E2E_PIPELINE_NAME"
EXPECTED_VERSION_ENV = "PGVIEWKIT_E2E_EXPECTED_VERSION"
EXPECTED_REVISION_ENV = "PGVIEWKIT_E2E_EXPECTED_REVISION"
EXPECTED_IMAGE_DIGEST_ENV = "PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST"
EXPECTED_BUILD_ID_ENV = "PGVIEWKIT_E2E_EXPECTED_BUILD_ID"
EXPECTED_PLATFORM_ENV = "PGVIEWKIT_E2E_EXPECTED_PLATFORM"
DESTRUCTIVE_RUNTIME_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME"
DESTRUCTIVE_RUNTIME_ACK = "DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
DATABASE_SENTINEL_ENV = "PGVIEWKIT_E2E_DATABASE_SENTINEL"
DESTRUCTIVE_DATABASE_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE"
DESTRUCTIVE_DATABASE_ACK = "RESET_EXPLICIT_SENTINEL_DATABASE"

DATABASE_SENTINEL_NAME = "pgviewkit-verified-positive-v1"
DATABASE_SENTINEL_RELATION = "pgviewkit_e2e_guard.database_sentinel"
SDK_VERSION = importlib_metadata.version("feldera")

_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_PIPELINE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")
_CURSOR_KEY = b"pgviewkit-dbsp-tutorial-e2e-cursor-key-v1"
_DEPLOYMENT_KEY = b"pgviewkit-dbsp-tutorial-e2e-deploy-key-v1"
_TUTORIAL_09_PHASE_TIMEOUT_SECONDS = 300.0
_TUTORIAL_08_PHASE_TIMEOUT_SECONDS = 300.0
_EXPERIMENTAL_CONVERGENCE_TIMEOUT_SECONDS = 120.0
_EXPERIMENTAL_POLL_INTERVAL_SECONDS = 0.25
_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS = 10.0
_STOCK_FELDERA_IMAGE_DIGEST = (
    "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
)
_STOCK_FELDERA_BUILD_ID = "feldera-official-0.324.0-arm64"
_STOCK_FELDERA_PLATFORM = "linux/arm64"


@dataclass(frozen=True, slots=True)
class LiveConfig:
    postgres_url: str
    source_uri: str
    pipeline_seed: str
    database_sentinel: str


@dataclass(frozen=True, slots=True)
class RuntimeExpectation:
    profile: str
    version: str
    revision: str
    image_digest: str
    build_id: str
    platform: str

    def identity(self) -> RuntimeIdentity:
        return RuntimeIdentity(
            version=self.version,
            revision=self.revision,
            image_digest=self.image_digest,
            build_id=self.build_id,
            platform=self.platform,
        )


@dataclass(frozen=True, slots=True)
class Resources:
    scenario: str
    schema: str
    pipeline: str

    def publication(self, source: str) -> str:
        name = f"{self.schema}_{source}_pub"
        if not _IDENTIFIER.fullmatch(name):
            raise AssertionError(f"generated publication is invalid: {name!r}")
        return name


@dataclass(frozen=True, slots=True)
class SafeSources:
    metadata: sa.MetaData
    vaccinations: sa.Table
    populations: sa.Table
    translated_engine: AsyncEngine
    vaccination_cdc: PostgresCDCConfig
    population_cdc: PostgresCDCConfig


class TutorialE2EBackend(FelderaBackend):
    """Expose test-only diagnostic hooks without changing the shipped backend."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._subscription_events: dict[tuple[str, str], threading.Event] = {}
        self._subscription_events_lock = threading.Lock()

    def expect_subscription(self, pipeline_name: str, relation_name: str) -> threading.Event:
        event = threading.Event()
        with self._subscription_events_lock:
            self._subscription_events[(pipeline_name, relation_name)] = event
        return event

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        *,
        include_snapshot: bool = False,
        backpressure: bool = True,
        timeout_s: float | None = None,
        max_batches: int | None = None,
    ) -> Iterator[SubscriptionBatch]:
        iterator = super().subscribe(
            pipeline_name,
            relation_name,
            include_snapshot=include_snapshot,
            backpressure=backpressure,
            timeout_s=timeout_s,
            max_batches=max_batches,
        )
        with self._subscription_events_lock:
            event = self._subscription_events.get((pipeline_name, relation_name))
        if event is not None:
            event.set()
        return iterator


def _required_environment() -> tuple[LiveConfig, RuntimeExpectation]:
    profile = os.environ.get(PROFILE_ENV, "stock-negative")
    if profile == "stock-negative":
        pytest.skip("DBSP tutorial E2E requires the verified-positive overlay profile")
    if profile != "verified-positive":
        pytest.fail(
            f"{PROFILE_ENV} must be 'stock-negative' or 'verified-positive', got {profile!r}"
        )

    names = (
        POSTGRES_URL_ENV,
        FELDERA_URL_ENV,
        SOURCE_URI_ENV,
        PIPELINE_SEED_ENV,
        EXPECTED_VERSION_ENV,
        EXPECTED_REVISION_ENV,
        EXPECTED_IMAGE_DIGEST_ENV,
        EXPECTED_BUILD_ID_ENV,
        EXPECTED_PLATFORM_ENV,
        DESTRUCTIVE_RUNTIME_ACK_ENV,
        DATABASE_SENTINEL_ENV,
        DESTRUCTIVE_DATABASE_ACK_ENV,
    )
    missing = [name for name in names if not os.environ.get(name)]
    if missing:
        pytest.fail("verified-positive tutorial E2E is missing: " + ", ".join(missing))
    if os.environ[DESTRUCTIVE_RUNTIME_ACK_ENV] != DESTRUCTIVE_RUNTIME_ACK:
        pytest.fail(f"{DESTRUCTIVE_RUNTIME_ACK_ENV} has the wrong acknowledgement")
    if os.environ[DESTRUCTIVE_DATABASE_ACK_ENV] != DESTRUCTIVE_DATABASE_ACK:
        pytest.fail(f"{DESTRUCTIVE_DATABASE_ACK_ENV} has the wrong acknowledgement")

    pipeline_seed = os.environ[PIPELINE_SEED_ENV]
    if _PIPELINE_NAME.fullmatch(pipeline_seed) is None:
        pytest.fail(f"{PIPELINE_SEED_ENV} is not a valid unique pipeline seed")
    sentinel = os.environ[DATABASE_SENTINEL_ENV]
    if sentinel != sentinel.strip() or not 16 <= len(sentinel) <= 256 or not sentinel.isprintable():
        pytest.fail(f"{DATABASE_SENTINEL_ENV} is not a valid opaque sentinel")

    return (
        LiveConfig(
            postgres_url=os.environ[POSTGRES_URL_ENV],
            source_uri=os.environ[SOURCE_URI_ENV],
            pipeline_seed=pipeline_seed,
            database_sentinel=sentinel,
        ),
        RuntimeExpectation(
            profile=profile,
            version=os.environ[EXPECTED_VERSION_ENV],
            revision=os.environ[EXPECTED_REVISION_ENV],
            image_digest=os.environ[EXPECTED_IMAGE_DIGEST_ENV],
            build_id=os.environ[EXPECTED_BUILD_ID_ENV],
            platform=os.environ[EXPECTED_PLATFORM_ENV],
        ),
    )


@pytest.fixture(scope="module")
def live_config() -> LiveConfig:
    return _required_environment()[0]


@pytest.fixture(scope="module")
def runtime_expectation() -> RuntimeExpectation:
    return _required_environment()[1]


@pytest.fixture(scope="module")
def backend(
    runtime_expectation: RuntimeExpectation,
    diagnostic_overlay_qualification: None,
) -> TutorialE2EBackend:
    del diagnostic_overlay_qualification
    return TutorialE2EBackend(
        os.environ[FELDERA_URL_ENV],
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=900,
        image_digest=runtime_expectation.image_digest,
        build_id=runtime_expectation.build_id,
        platform=runtime_expectation.platform,
    )


@pytest.fixture(scope="module")
def recursive_observation_backend(
    runtime_expectation: RuntimeExpectation,
) -> FelderaBackend:
    """Use short transport reads so a recursive convergence poll cannot hang cleanup."""

    return FelderaBackend(
        os.environ[FELDERA_URL_ENV],
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=30,
        image_digest=runtime_expectation.image_digest,
        build_id=runtime_expectation.build_id,
        platform=runtime_expectation.platform,
    )


def _resources(config: LiveConfig, scenario: str) -> Resources:
    if _IDENTIFIER.fullmatch(scenario) is None:
        raise AssertionError(f"invalid scenario name: {scenario!r}")
    token = hashlib.sha256(f"{config.pipeline_seed}\0{scenario}".encode()).hexdigest()[:10]
    schema = f"pgtk_dbsp_{token}_{scenario}"
    pipeline = f"pgviewkit_dbsp_{token}_{scenario}"
    if _IDENTIFIER.fullmatch(schema) is None or _PIPELINE_NAME.fullmatch(pipeline) is None:
        raise AssertionError("generated resource names are invalid")
    return Resources(scenario=scenario, schema=schema, pipeline=pipeline)


def _quote_identifier(identifier: str) -> str:
    if _IDENTIFIER.fullmatch(identifier) is None:
        raise AssertionError(f"unsafe generated PostgreSQL identifier: {identifier!r}")
    return f'"{identifier}"'


@pytest.mark.e2e
async def test_live_feldera_snapshot_rejects_duplicate_declared_view_keys(
    live_config: LiveConfig,
    backend: FelderaBackend,
) -> None:
    """A Feldera index is not proof that a declared serving key is unique."""

    resources = _resources(live_config, "duplicatekey")
    view_name = "duplicate_declared_keys"
    program = compile_pipeline(
        PipelineSpec(
            name=resources.pipeline,
            views=(
                MaterializedView(
                    name=view_name,
                    query="""
                    SELECT
                      CAST(1 AS BIGINT) AS duplicate_key,
                      CAST(10 AS BIGINT) AS payload
                    UNION ALL
                    SELECT
                      CAST(1 AS BIGINT) AS duplicate_key,
                      CAST(20 AS BIGINT) AS payload
                    """,
                    key=ViewKey(("duplicate_key",)),
                ),
            ),
            description="Live fail-closed duplicate declared view-key regression",
        )
    )
    deployment_identity = hashlib.sha256(
        f"duplicate-key\0{program.name}\0{program.program_hash}".encode()
    ).hexdigest()
    runner = BoundedSyncRunner(1)
    service: PGViewService | None = None
    try:
        assert (await runner.run(backend.status, program.name)).state is PipelineState.NOT_FOUND

        with anyio.fail_after(600):
            await runner.run(
                backend.deploy,
                program,
                deployment_identity=deployment_identity,
                replace=False,
                wait=True,
            )
            started = await runner.run(
                backend.start,
                program.name,
                wait=True,
                timeout_s=180,
            )
            assert started.state is PipelineState.RUNNING

            # The compiler accepted the synthesized Feldera index even though
            # both materialized rows have the same declared key.
            raw = await runner.run(
                backend.query,
                program.name,
                AdHocSql(f'SELECT * FROM "{view_name}" ORDER BY "duplicate_key" LIMIT 2'),
            )
            normalized = _normalize_rows(raw.rows, keys=("duplicate_key", "payload"))
            assert [row["duplicate_key"] for row in normalized] == [1, 1]
            assert [row["payload"] for row in normalized] == [10, 20]

            service = PGViewService(
                backend,
                program,
                view_names=(view_name,),
                max_concurrency=1,
                cursor_signing_key=_CURSOR_KEY,
            )
            # limit=1 deliberately puts the second duplicate in the one-row
            # look-ahead window rather than the visible page.
            with pytest.raises(
                RuntimeError,
                match="query result contains duplicate declared view-key values",
            ):
                await service.snapshot(view_name, limit=1)
    finally:
        with anyio.CancelScope(shield=True):
            if service is not None:
                await service.aclose()
            status = await runner.run(backend.status, program.name)
            if status.state not in {PipelineState.STOPPED, PipelineState.NOT_FOUND}:
                await runner.run(
                    backend.shutdown,
                    program.name,
                    force=True,
                    wait=True,
                    timeout_s=180,
                )
            terminal = await runner.run(backend.status, program.name)
            if terminal.state is not PipelineState.NOT_FOUND:
                await runner.run(
                    backend.delete,
                    program.name,
                    clear_storage=True,
                    missing_ok=False,
                )
            await runner.aclose()


async def _require_database_sentinel(engine: AsyncEngine, config: LiveConfig) -> None:
    failed = False
    observed: object | None = None
    try:
        async with engine.connect() as connection:
            observed = await connection.scalar(
                sa.text(
                    f"""
                    SELECT sentinel_value
                    FROM {DATABASE_SENTINEL_RELATION}
                    WHERE sentinel_name = :sentinel_name
                    """
                ),
                {"sentinel_name": DATABASE_SENTINEL_NAME},
            )
    except Exception:
        failed = True
    if (
        failed
        or not isinstance(observed, str)
        or not hmac.compare_digest(observed, config.database_sentinel)
    ):
        pytest.fail("refusing tutorial E2E: disposable database sentinel did not match")


async def _execute_setup(
    engine: AsyncEngine,
    configs: Sequence[PostgresCDCConfig],
) -> None:
    state_store = generate_postgres_state_store_setup()
    async with engine.begin() as connection:
        for statement in state_store.statements:
            await connection.exec_driver_sql(statement)
        for config in configs:
            for statement in generate_postgres_setup(
                config,
                include_truncate_guard=True,
            ).statements:
                await connection.exec_driver_sql(statement)
    for config in configs:
        report = await validate_logical_replication_async(
            engine,
            config,
            raise_on_error=True,
        )
        assert report.ok


def _binding_contract(bindings: Sequence[Any]) -> tuple[tuple[Any, ...], ...]:
    return tuple(
        (
            binding.source_name,
            binding.connector_name,
            binding.config.publication,
            binding.config.normalized_source_table,
            binding.declared_table_or_model.schema,
            tuple(column.name for column in binding.declared_table_or_model.columns),
        )
        for binding in bindings
    )


def _safe_pipeline(
    config: LiveConfig,
    resources: Resources,
) -> NativePostgresPipeline:
    builder_options = {
        "source_schema": resources.schema,
        "vaccinations_publication": resources.publication("vaccinations"),
        "populations_publication": resources.publication("populations"),
    }
    bindings = build_source_bindings(config.source_uri, **builder_options)
    pipeline = build_pipeline(
        config.source_uri,
        name=resources.pipeline,
        **builder_options,
    )
    assert _binding_contract(pipeline.sources) == _binding_contract(bindings)
    assert tuple(binding.source_name for binding in bindings) == (
        "vaccinations",
        "populations",
    )
    assert all(
        binding.config.normalized_source_table.startswith(f"{resources.schema}.")
        and binding.declared_table_or_model.schema == resources.schema
        for binding in bindings
    )
    return pipeline


def _tutorial08_pipeline(
    config: LiveConfig,
    resources: Resources,
) -> NativePostgresPipeline:
    """Build the smallest native-CDC circuit that can attribute T08 liveness."""

    builder_options = {
        "source_schema": resources.schema,
        "vaccinations_publication": resources.publication("vaccinations"),
        "populations_publication": resources.publication("populations"),
    }
    bindings = build_source_bindings(config.source_uri, **builder_options)
    return NativePostgresPipeline(
        name=resources.pipeline,
        sources=bindings,
        views=(
            t02_execution.VIEW,
            t04_aggregation.VIEW,
            t08_population_join.VIEW,
        ),
        description=("Incremental tutorial 08 liveness isolation over native PostgreSQL CDC"),
    )


async def _create_safe_sources(
    engine: AsyncEngine,
    resources: Resources,
    pipeline: NativePostgresPipeline,
) -> SafeSources:
    binding_by_name = {binding.source_name: binding for binding in pipeline.sources}
    vaccination_binding = binding_by_name["vaccinations"]
    population_binding = binding_by_name["populations"]
    vaccination_table = vaccination_binding.declared_table_or_model
    population_table = population_binding.declared_table_or_model
    assert isinstance(vaccination_table, sa.Table)
    assert isinstance(population_table, sa.Table)
    assert vaccination_table.metadata is population_table.metadata
    translated_engine = engine.execution_options(
        schema_translate_map={SOURCE_SCHEMA: resources.schema}
    )
    async with engine.begin() as connection:
        await connection.exec_driver_sql(f"CREATE SCHEMA {_quote_identifier(resources.schema)}")
    await create_source_tables_async(translated_engine)

    vaccination_cdc = vaccination_binding.config
    population_cdc = population_binding.config
    try:
        await _execute_setup(engine, (vaccination_cdc, population_cdc))
    except BaseException:
        async with engine.begin() as connection:
            for publication in (
                vaccination_cdc.publication,
                population_cdc.publication,
            ):
                await connection.exec_driver_sql(
                    f"DROP PUBLICATION IF EXISTS {_quote_identifier(publication)}"
                )
        raise
    return SafeSources(
        metadata=vaccination_table.metadata,
        vaccinations=vaccination_table,
        populations=population_table,
        translated_engine=translated_engine,
        vaccination_cdc=vaccination_cdc,
        population_cdc=population_cdc,
    )


async def _prepare_safe(
    engine: AsyncEngine,
    pipeline: NativePostgresPipeline,
    backend: FelderaBackend,
    expectation: RuntimeExpectation,
    execution_pool: AsyncExecutionPool,
):
    ledger = AsyncPostgresDeploymentLedger(engine)
    async with engine.begin() as connection:
        for statement in ledger.setup_statements:
            await connection.exec_driver_sql(statement)

    async def resolve_source(_config: PostgresCDCConfig) -> AsyncEngine:
        return engine

    planned = await pipeline.plan_async(
        backend,
        generation=1,
        runtime_identity=expectation.identity(),
        sdk_version=SDK_VERSION,
        alpha_accepted=True,
        postgres_connection_resolver=resolve_source,
        execution_pool=execution_pool,
    )
    assert planned.report.ready
    assert len(planned.report.sources) == 2
    assert all(item.ok for item in planned.report.preflight)

    prepared = await pipeline.prepare_async(
        backend,
        AsyncPostgresAdvisoryLock(engine),
        ledger,
        generation=1,
        runtime_identity=expectation.identity(),
        sdk_version=SDK_VERSION,
        alpha_accepted=True,
        postgres_connection_resolver=resolve_source,
        readable_ledger=AsyncPostgresDeploymentLedgerReader(engine),
        cursor_signing_key=_CURSOR_KEY,
        deployment_identity_key=_DEPLOYMENT_KEY,
        execution_pool=execution_pool,
        streaming_worker_ownership=StreamingWorkerOwnership.dedicated_process(
            "dbsp-tutorial-e2e-stream-worker"
        ),
    )
    inspected = await prepared.inspect()
    assert inspected.disposition is DeploymentDisposition.APPLY
    assert inspected.backend is not None
    assert inspected.backend.exists is False
    return prepared


def _normalize_value(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _normalize_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    keys: Sequence[str],
) -> list[dict[str, Any]]:
    normalized = [
        {str(column).lower(): _normalize_value(value) for column, value in row.items()}
        for row in rows
    ]
    return sorted(normalized, key=lambda row: tuple(row[key] for key in keys))


async def _snapshot_all(
    prepared: Any,
    view_name: str,
    *,
    deadline: float,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"{view_name} snapshot deadline expired before dispatch")
        with anyio.fail_after(remaining):
            page = await prepared.service.snapshot(view_name, limit=1_000, cursor=cursor)
        rows.extend(dict(row) for row in page.rows)
        cursor = page.next_cursor
        if cursor is None:
            return rows


async def _await_safe_rows(
    prepared: Any,
    view_name: str,
    expected: list[dict[str, Any]],
    *,
    keys: Sequence[str],
    timeout_seconds: float = 120,
    context: str | None = None,
) -> list[dict[str, Any]]:
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    started = time.monotonic()
    deadline = started + timeout_seconds
    attempts = 0
    last: list[dict[str, Any]] = []
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        attempts += 1
        try:
            last = _normalize_rows(
                await _snapshot_all(prepared, view_name, deadline=deadline),
                keys=keys,
            )
            last_error = None
            # All callers serialize source writes around this fence. Once an
            # exact keyset snapshot is visible, no concurrent writer can make
            # that observation stale before the next transaction begins.
            if last == expected:
                return last
        except (BackendTimeoutError, BackendUnavailableError, TimeoutError) as error:
            last_error = error
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await anyio.sleep(min(0.25, remaining))

    def rows_sha256(rows: list[dict[str, Any]]) -> str:
        payload = json.dumps(
            rows,
            default=str,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        return hashlib.sha256(payload).hexdigest()

    diagnostics = {
        "attempts": attempts,
        "context": context,
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "expected_count": len(expected),
        "expected_sample": expected[:3],
        "expected_sha256": rows_sha256(expected),
        "last_error_type": None if last_error is None else type(last_error).__name__,
        "observed_count": len(last),
        "observed_sample": last[:3],
        "observed_sha256": rows_sha256(last),
    }
    error = AssertionError(
        f"{view_name} did not converge: "
        f"{json.dumps(diagnostics, default=str, ensure_ascii=False, sort_keys=True)}"
    )
    if last_error is not None:
        raise error from last_error
    raise error


def _dataclass_rows(items: Iterable[Any], *, drop: Sequence[str] = ()) -> list[dict[str, Any]]:
    return [
        {key: _normalize_value(value) for key, value in asdict(item).items() if key not in drop}
        for item in items
    ]


def _safe_oracles(rows: Sequence[Vaccination]) -> dict[str, list[dict[str, Any]]]:
    return {
        "t01_input_records": _dataclass_rows(oracle.tutorial_1(rows)),
        "t02_record_count": _dataclass_rows((oracle.tutorial_2(rows),)),
        "t03_uk_vaccinations": _dataclass_rows(oracle.tutorial_3(rows)),
        "t04_monthly_totals": _dataclass_rows(oracle.tutorial_4(rows)),
        "t05_rolling_averages": _dataclass_rows(oracle.tutorial_5(rows)),
        "t06_monthly_with_averages": _dataclass_rows(oracle.tutorial_6(rows)),
        "t07_top_three_months": _dataclass_rows(
            oracle.tutorial_7(rows),
            drop=("top_rank",),
        ),
        "t08_vaccination_rates": _dataclass_rows(oracle.tutorial_8(rows)),
    }


async def _cleanup_safe(
    prepared: Any | None,
    engine: AsyncEngine,
    resources: Resources,
    sources: SafeSources | None,
    execution_pool: AsyncExecutionPool,
) -> None:
    with anyio.CancelScope(shield=True):
        configs: tuple[PostgresCDCConfig, ...] = ()
        if sources is not None:
            configs = (sources.vaccination_cdc, sources.population_cdc)
        try:
            if prepared is not None:
                status = await prepared.status()
                if status.state not in {PipelineState.STOPPED, PipelineState.NOT_FOUND}:
                    await prepared.shutdown(force=True, wait=True, timeout_s=180)
                if (await prepared.status()).state is not PipelineState.NOT_FOUND:
                    await prepared.decommission(destructive_acknowledged=True)
                    assert await postgres_cdc_state_is_reset_async(engine, configs)
        finally:
            try:
                if prepared is not None:
                    await prepared.aclose()
            finally:
                try:
                    async with engine.begin() as connection:
                        for config in configs:
                            await connection.exec_driver_sql(
                                "DROP PUBLICATION IF EXISTS "
                                f"{_quote_identifier(config.publication)}"
                            )
                        await connection.exec_driver_sql(
                            f"DROP SCHEMA IF EXISTS {_quote_identifier(resources.schema)} CASCADE"
                        )
                finally:
                    await execution_pool.aclose()


@pytest.mark.e2e
async def test_dbsp_tutorials_01_through_08_match_independent_oracles(
    live_config: LiveConfig,
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    resources = _resources(live_config, "safe18")
    engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=2,
    )
    prepared = None
    sources = None
    try:
        await _require_database_sentinel(engine, live_config)
        pipeline = _safe_pipeline(live_config, resources)
        sources = await _create_safe_sources(engine, resources, pipeline)
        rows = await load_fixture_async(sources.translated_engine)
        prepared = await _prepare_safe(
            engine,
            pipeline,
            backend,
            runtime_expectation,
            execution_pool,
        )
        assert (await prepared.apply()).applied
        assert (
            await prepared.start(
                resnapshot_acknowledged=True,
                wait=True,
                timeout_s=180,
            )
        ).state is PipelineState.RUNNING

        expected_by_view = _safe_oracles(rows)
        key_by_view = {view.name: view.primary_key for view in TUTORIAL_VIEWS}
        for view_name, expected_rows in expected_by_view.items():
            expected = _normalize_rows(expected_rows, keys=key_by_view[view_name])
            assert (
                await _await_safe_rows(
                    prepared,
                    view_name,
                    expected,
                    keys=key_by_view[view_name],
                )
                == expected
            )
    finally:
        await _cleanup_safe(prepared, engine, resources, sources, execution_pool)
        await engine.dispose()


@pytest.mark.e2e
async def test_dbsp_tutorial_08_remains_live_across_committed_prefixes(
    live_config: LiveConfig,
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    """Fence every source commit through the minimal T02 -> T04 -> T08 circuit."""

    resources = _resources(live_config, "safe08")
    engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=2,
    )
    prepared = None
    sources = None
    try:
        await _require_database_sentinel(engine, live_config)
        pipeline = _tutorial08_pipeline(live_config, resources)
        sources = await _create_safe_sources(engine, resources, pipeline)
        rows = await read_fixture_async()
        batches = tuple(iter_input_batches(rows))
        assert [len(batch) for batch in batches] == [500] * 7 + [461]
        await insert_population_rows_async(
            sources.translated_engine,
            oracle.default_populations(),
        )

        prepared = await _prepare_safe(
            engine,
            pipeline,
            backend,
            runtime_expectation,
            execution_pool,
        )
        assert (await prepared.apply()).applied
        assert (
            await prepared.start(
                resnapshot_acknowledged=True,
                wait=True,
                timeout_s=180,
            )
        ).state is PipelineState.RUNNING

        phase_deadline = time.monotonic() + _TUTORIAL_08_PHASE_TIMEOUT_SECONDS

        def remaining_phase_time(context: str) -> float:
            remaining = phase_deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    f"{context} exceeded the shared "
                    f"{_TUTORIAL_08_PHASE_TIMEOUT_SECONDS:g}s phase deadline"
                )
            return remaining

        accumulated: list[Vaccination] = []
        expected_prefix_rows = (17, 35, 51, 69, 78, 78, 90, 105)
        for step, (batch, expected_row_count) in enumerate(
            zip(batches, expected_prefix_rows, strict=True),
            start=1,
        ):
            await insert_input_batch_async(sources.translated_engine, batch)
            accumulated.extend(batch)
            context = f"tutorial8 step={step} input_total={len(accumulated)}"

            expected_count = _normalize_rows(
                _dataclass_rows((oracle.tutorial_2(accumulated),)),
                keys=("metric_id",),
            )
            await _await_safe_rows(
                prepared,
                "t02_record_count",
                expected_count,
                keys=("metric_id",),
                timeout_seconds=remaining_phase_time(f"{context} phase=count"),
                context=f"{context} phase=count",
            )

            expected_t08 = _normalize_rows(
                _dataclass_rows(oracle.tutorial_8(accumulated)),
                keys=("location", "report_year", "report_month"),
            )
            assert len(expected_t08) == expected_row_count
            assert (
                await _await_safe_rows(
                    prepared,
                    "t08_vaccination_rates",
                    expected_t08,
                    keys=("location", "report_year", "report_month"),
                    timeout_seconds=remaining_phase_time(f"{context} phase=t08"),
                    context=f"{context} phase=t08",
                )
                == expected_t08
            )
    finally:
        await _cleanup_safe(prepared, engine, resources, sources, execution_pool)
        await engine.dispose()


def _top_months_from_snapshot(rows: Sequence[Mapping[str, Any]]) -> tuple[TopMonth, ...]:
    return tuple(
        TopMonth(
            location=str(row["location"]),
            report_year=int(row["report_year"]),
            report_month=int(row["report_month"]),
            monthly_total=int(row["monthly_total"]),
            top_rank=0,
        )
        for row in rows
    )


@pytest.mark.e2e
async def test_dbsp_tutorial_09_preserves_transaction_fenced_signed_diffs(
    live_config: LiveConfig,
    backend: TutorialE2EBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    resources = _resources(live_config, "safe09")
    engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=2,
        max_observation_concurrency=2,
    )
    prepared = None
    sources = None
    try:
        await _require_database_sentinel(engine, live_config)
        pipeline = _safe_pipeline(live_config, resources)
        sources = await _create_safe_sources(engine, resources, pipeline)
        rows = await read_fixture_async()
        steps = reference_steps(rows)
        batches = tuple(iter_input_batches(rows))
        assert [len(batch) for batch in batches] == [500] * 7 + [461]
        assert len(steps) == len(batches)
        await insert_population_rows_async(
            sources.translated_engine,
            oracle.default_populations(),
        )

        prepared = await _prepare_safe(
            engine,
            pipeline,
            backend,
            runtime_expectation,
            execution_pool,
        )
        await prepared.apply()
        await prepared.start(
            resnapshot_acknowledged=True,
            wait=True,
            timeout_s=180,
        )

        stream_counter: Counter[tuple[str, int, int, int]] = Counter()
        stream_errors: list[BaseException] = []
        listener_created = backend.expect_subscription(
            resources.pipeline,
            TOP_THREE_VIEW_NAME,
        )

        async def consume_changes() -> None:
            subscription = prepared.service.subscribe(
                TOP_THREE_VIEW_NAME,
                include_snapshot=False,
                reliable=True,
                timeout_s=900,
            )
            try:
                async for message in subscription:
                    if message.kind is SubscriptionMessageKind.RESYNC_REQUIRED:
                        raise AssertionError("lossless tutorial 9 subscription required resync")
                    if message.kind is not SubscriptionMessageKind.DATA:
                        continue
                    assert message.lossless is True
                    assert message.snapshot is False
                    for event in message.events:
                        row = {str(key).lower(): value for key, value in event.row.items()}
                        identity = (
                            str(row["location"]),
                            int(row["report_year"]),
                            int(row["report_month"]),
                            int(row["monthly_total"]),
                        )
                        if event.operation is ChangeOperation.INSERT:
                            stream_counter[identity] += 1
                        elif event.operation is ChangeOperation.DELETE:
                            stream_counter[identity] -= 1
                        else:
                            raise AssertionError(
                                "tutorial 9 Top-K stream emitted an unpairable update"
                            )
                        if stream_counter[identity] == 0:
                            del stream_counter[identity]
            except BaseException as error:
                stream_errors.append(error)
                raise
            finally:
                with anyio.CancelScope(shield=True):
                    await subscription.aclose()

        async with anyio.create_task_group() as task_group:
            task_group.start_soon(consume_changes)
            listener_is_ready = await anyio.to_thread.run_sync(
                listener_created.wait,
                30,
            )
            assert listener_is_ready is True

            phase_deadline = time.monotonic() + _TUTORIAL_09_PHASE_TIMEOUT_SECONDS

            def remaining_phase_time(context: str) -> float:
                remaining = phase_deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        f"{context} exceeded the shared "
                        f"{_TUTORIAL_09_PHASE_TIMEOUT_SECONDS:g}s phase deadline"
                    )
                return remaining

            previous: tuple[TopMonth, ...] = ()
            accumulated: list[Vaccination] = []
            expected_stream: Counter[tuple[str, int, int, int]] = Counter()
            for expected_step, batch in zip(steps, batches, strict=True):
                before_stream = stream_counter.copy()
                await insert_input_batch_async(sources.translated_engine, batch)
                accumulated.extend(batch)
                step_context = f"tutorial9 step={expected_step.step} input_total={len(accumulated)}"
                expected_count = _normalize_rows(
                    _dataclass_rows((oracle.tutorial_2(accumulated),)),
                    keys=("metric_id",),
                )
                await _await_safe_rows(
                    prepared,
                    "t02_record_count",
                    expected_count,
                    keys=("metric_id",),
                    timeout_seconds=remaining_phase_time(f"{step_context} phase=count"),
                    context=f"{step_context} phase=count",
                )
                expected_snapshot = _normalize_rows(
                    _dataclass_rows(
                        oracle.tutorial_7(accumulated),
                        drop=("top_rank",),
                    ),
                    keys=("location", "report_year", "report_month"),
                )
                actual_rows = await _await_safe_rows(
                    prepared,
                    TOP_THREE_VIEW_NAME,
                    expected_snapshot,
                    keys=("location", "report_year", "report_month"),
                    timeout_seconds=remaining_phase_time(f"{step_context} phase=topk"),
                    context=f"{step_context} phase=topk",
                )
                current = _top_months_from_snapshot(actual_rows)
                signed_snapshot = snapshot_diff(previous, current)
                assert Counter(
                    {
                        (
                            item.location,
                            item.report_year,
                            item.report_month,
                            item.monthly_total,
                        ): item.weight
                        for item in signed_snapshot
                    }
                ) == Counter(
                    {
                        (
                            item.location,
                            item.report_year,
                            item.report_month,
                            item.monthly_total,
                        ): item.weight
                        for item in expected_step.changes
                    }
                )
                expected_stream.update(
                    {
                        (
                            item.location,
                            item.report_year,
                            item.report_month,
                            item.monthly_total,
                        ): item.weight
                        for item in signed_snapshot
                    }
                )
                expected_stream = Counter(
                    {identity: weight for identity, weight in expected_stream.items() if weight}
                )

                deadline = min(time.monotonic() + 30, phase_deadline)
                while stream_counter != expected_stream and time.monotonic() < deadline:
                    if stream_errors:
                        raise AssertionError("tutorial 9 subscription failed") from stream_errors[0]
                    await anyio.sleep(0.05)
                assert stream_counter == expected_stream, (
                    f"{step_context} phase=stream did not converge: "
                    f"expected={expected_stream!r}, observed={stream_counter!r}"
                )
                observed_step = stream_counter.copy()
                observed_step.subtract(before_stream)
                observed_step = Counter(
                    {identity: weight for identity, weight in observed_step.items() if weight}
                )
                assert observed_step == Counter(
                    {
                        (
                            item.location,
                            item.report_year,
                            item.report_month,
                            item.monthly_total,
                        ): item.weight
                        for item in signed_snapshot
                    }
                )
                previous = current
            task_group.cancel_scope.cancel()
    finally:
        await _cleanup_safe(prepared, engine, resources, sources, execution_pool)
        await engine.dispose()


async def _create_experimental_tables(
    engine: AsyncEngine,
    resources: Resources,
    definitions: Mapping[str, Sequence[tuple[str, sa.types.TypeEngine[Any]]]],
) -> dict[str, sa.Table]:
    metadata = sa.MetaData()
    tables: dict[str, sa.Table] = {}
    for name, columns in definitions.items():
        tables[name] = sa.Table(
            name,
            metadata,
            *(
                sa.Column(column, sql_type, primary_key=True, nullable=False)
                for column, sql_type in columns
            ),
            schema=resources.schema,
        )
    async with engine.begin() as connection:
        await connection.exec_driver_sql(f"CREATE SCHEMA {_quote_identifier(resources.schema)}")
        await connection.run_sync(metadata.create_all)
    return tables


async def _experimental_configs(
    engine: AsyncEngine,
    config: LiveConfig,
    resources: Resources,
    tables: Mapping[str, sa.Table],
) -> dict[str, PostgresCDCConfig]:
    configs = {
        name: PostgresCDCConfig(
            uri=config.source_uri,
            publication=resources.publication(name),
            source_table=f"{resources.schema}.{table.name}",
        )
        for name, table in tables.items()
    }
    try:
        await _execute_setup(engine, tuple(configs.values()))
    except BaseException:
        async with engine.begin() as connection:
            for config_item in configs.values():
                await connection.exec_driver_sql(
                    f"DROP PUBLICATION IF EXISTS {_quote_identifier(config_item.publication)}"
                )
        raise
    return configs


async def _apply_relation_step(
    engine: AsyncEngine,
    table: sa.Table,
    columns: Sequence[str],
    deltas: Iterable[Sequence[Any]],
) -> None:
    async with engine.begin() as connection:
        for delta in deltas:
            values = dict(zip(columns, delta[:-1], strict=True))
            weight = delta[-1]
            if weight == 1:
                await connection.execute(sa.insert(table).values(**values))
            elif weight == -1:
                predicate = sa.and_(*(table.c[name] == value for name, value in values.items()))
                result = await connection.execute(sa.delete(table).where(predicate))
                assert result.rowcount == 1
            else:
                raise AssertionError("experimental deltas must have weight +1 or -1")


def _apply_expected_delta(
    state: set[tuple[Any, ...]],
    delta: Iterable[Sequence[Any]],
) -> None:
    for weighted in delta:
        row = tuple(weighted[:-1])
        weight = weighted[-1]
        if weight == 1:
            assert row not in state
            state.add(row)
        elif weight == -1:
            assert row in state
            state.remove(row)
        else:
            raise AssertionError("oracle deltas must have weight +1 or -1")


async def _experimental_snapshot(
    runner: BoundedSyncRunner,
    backend: FelderaBackend,
    program: Any,
    deployment_identity: str,
    view_name: str,
    keys: Sequence[str],
    *,
    deadline: float,
) -> list[dict[str, Any]]:
    async def observe(
        function: Any,
        *args: Any,
        operation: str,
        **kwargs: Any,
    ) -> Any:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("recursive snapshot deadline expired before SDK dispatch")
        return await runner.run_observation(
            function,
            *args,
            timeout_s=remaining,
            operation=operation,
            **kwargs,
        )

    before = await observe(
        backend.deployed_program_observation,
        program.name,
        program,
        operation=f"observe {view_name} deployment before query",
        deployment_identity=deployment_identity,
    )
    assert before is not None
    ordering = ", ".join(f'"{key}"' for key in keys)
    result = await observe(
        backend.query,
        program.name,
        f'SELECT * FROM "{view_name}" ORDER BY {ordering} LIMIT 10001',
        operation=f"query {view_name}",
    )
    after = await observe(
        backend.deployed_program_observation,
        program.name,
        program,
        operation=f"observe {view_name} deployment after query",
        deployment_identity=deployment_identity,
    )
    assert after == before
    return _normalize_rows(result.rows, keys=keys)


async def _await_experimental_rows(
    runner: BoundedSyncRunner,
    backend: FelderaBackend,
    program: Any,
    deployment_identity: str,
    view_name: str,
    keys: Sequence[str],
    expected: set[tuple[Any, ...]],
    *,
    timeout_s: float = _EXPERIMENTAL_CONVERGENCE_TIMEOUT_SECONDS,
    poll_interval_s: float = _EXPERIMENTAL_POLL_INTERVAL_SECONDS,
) -> None:
    if timeout_s <= 0:
        raise ValueError("timeout_s must be positive")
    if poll_interval_s < 0:
        raise ValueError("poll_interval_s must not be negative")
    expected_rows = _normalize_rows(
        (dict(zip(keys, row, strict=True)) for row in expected),
        keys=keys,
    )
    started = time.monotonic()
    deadline = started + timeout_s
    stable = 0
    attempts = 0
    last: list[dict[str, Any]] = []
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        attempts += 1
        try:
            last = await _experimental_snapshot(
                runner,
                backend,
                program,
                deployment_identity,
                view_name,
                keys,
                deadline=deadline,
            )
            stable = stable + 1 if last == expected_rows else 0
            last_error = None
            if stable >= 2:
                return
        except Exception as error:
            last_error = error
            stable = 0
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await anyio.sleep(min(poll_interval_s, remaining))

    def rows_sha256(rows: list[dict[str, Any]]) -> str:
        payload = json.dumps(
            rows,
            default=str,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        return hashlib.sha256(payload).hexdigest()

    diagnostics = {
        "attempts": attempts,
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "expected_count": len(expected_rows),
        "expected_sample": expected_rows[:3],
        "expected_sha256": rows_sha256(expected_rows),
        "last_error_type": None if last_error is None else type(last_error).__name__,
        "observed_count": len(last),
        "observed_sample": last[:3],
        "observed_sha256": rows_sha256(last),
        "stable_observations": stable,
    }
    error = AssertionError(
        f"{view_name} did not converge: "
        f"{json.dumps(diagnostics, default=str, ensure_ascii=False, sort_keys=True)}"
    )
    if last_error is not None:
        raise error from last_error
    raise error


async def _deploy_experimental(
    runner: BoundedSyncRunner,
    backend: FelderaBackend,
    expectation: RuntimeExpectation,
    spec: Any,
    pipeline_name: str,
) -> tuple[Any, str]:
    capability = await runner.run(backend.capabilities)
    assert capability.native_postgres_cdc is NativePostgresCdcCapability.VERIFIED
    assert capability.identity == expectation.identity()

    renamed = spec.model_copy(update={"name": pipeline_name})
    assert renamed.description.startswith(tutorial10.CONTROLLER_ADMISSION_WARNING)
    program = compile_pipeline(renamed)
    status = await runner.run(backend.status, program.name)
    assert status.state is PipelineState.NOT_FOUND
    deployment_identity = hashlib.sha256(
        f"experimental\0{program.name}\0{program.program_hash}".encode()
    ).hexdigest()
    try:
        await runner.run(
            backend.deploy,
            program,
            deployment_identity=deployment_identity,
            replace=False,
            wait=True,
        )
        started = await runner.run(
            backend.start,
            program.name,
            wait=True,
            timeout_s=180,
        )
    except BaseException:
        with anyio.CancelScope(shield=True):
            status = await runner.run(backend.status, program.name)
            if status.state not in {PipelineState.STOPPED, PipelineState.NOT_FOUND}:
                await runner.run(
                    backend.shutdown,
                    program.name,
                    force=True,
                    wait=True,
                    timeout_s=180,
                )
            if (
                await runner.run(backend.status, program.name)
            ).state is not PipelineState.NOT_FOUND:
                await runner.run(
                    backend.delete,
                    program.name,
                    clear_storage=True,
                    missing_ok=False,
                )
        raise
    assert started.state is PipelineState.RUNNING
    return program, deployment_identity


async def _cleanup_experimental(
    runner: BoundedSyncRunner,
    backend: FelderaBackend,
    program: Any | None,
    engine: AsyncEngine,
    resources: Resources,
    publications: Iterable[str],
    configs: Sequence[PostgresCDCConfig],
) -> None:
    with anyio.CancelScope(shield=True):
        if program is not None:
            status = await runner.run(backend.status, program.name)
            if status.state not in {PipelineState.STOPPED, PipelineState.NOT_FOUND}:
                await runner.run(
                    backend.shutdown,
                    program.name,
                    force=True,
                    wait=True,
                    timeout_s=180,
                )
            terminal_status = await runner.run(backend.status, program.name)
            if terminal_status.state is not PipelineState.NOT_FOUND:
                await runner.run(
                    backend.delete,
                    program.name,
                    clear_storage=True,
                    missing_ok=False,
                )
        if configs:
            await reset_postgres_cdc_state_async(
                engine,
                configs,
                destructive_acknowledged=True,
            )
            assert await postgres_cdc_state_is_reset_async(engine, configs)
        async with engine.begin() as connection:
            for publication in publications:
                await connection.exec_driver_sql(
                    f"DROP PUBLICATION IF EXISTS {_quote_identifier(publication)}"
                )
            await connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {_quote_identifier(resources.schema)} CASCADE"
            )


_EDGE_COLUMNS = (
    ("from_node", sa.BigInteger()),
    ("to_node", sa.BigInteger()),
    ("edge_weight", sa.BigInteger()),
)


def _tutorial08_direct_input_spec(pipeline_name: str) -> PipelineSpec:
    return PipelineSpec(
        name=pipeline_name,
        sources=(
            SourceTable(
                name="vaccinations",
                columns=(
                    ColumnSpec(name="location", sql_type="VARCHAR", nullable=False),
                    ColumnSpec(name="report_date", sql_type="DATE", nullable=False),
                    ColumnSpec(name="daily_vaccinations", sql_type="BIGINT", nullable=True),
                    ColumnSpec(name="source_ordinal", sql_type="BIGINT", nullable=False),
                ),
                primary_key=("location", "report_date"),
                description="Direct Feldera vaccination input for tutorial 08 isolation.",
            ),
            SourceTable(
                name="populations",
                columns=(
                    ColumnSpec(name="location", sql_type="VARCHAR", nullable=False),
                    ColumnSpec(name="population", sql_type="BIGINT", nullable=False),
                ),
                primary_key=("location",),
                description="Direct Feldera population input for tutorial 08 isolation.",
            ),
        ),
        views=(
            t02_execution.VIEW,
            t04_aggregation.VIEW,
            t08_population_join.VIEW,
        ),
        description=("Stock-runtime direct-input control for incremental tutorial 08 liveness"),
    )


def _push_tutorial08_direct_populations(
    backend: FelderaBackend,
    pipeline_name: str,
) -> None:
    backend._pipeline(pipeline_name).input_json(
        "populations",
        [item.as_insert_values() for item in oracle.default_populations()],
        wait=True,
    )


def _push_tutorial08_direct_batch(
    backend: FelderaBackend,
    pipeline_name: str,
    batch: Sequence[Vaccination],
) -> None:
    backend._pipeline(pipeline_name).input_json(
        "vaccinations",
        [
            {
                "location": item.location,
                "report_date": item.report_date.isoformat(),
                "daily_vaccinations": item.daily_vaccinations,
                "source_ordinal": item.source_ordinal,
            }
            for item in batch
        ],
        wait=True,
    )


def _tutorial11_direct_input_spec(pipeline_name: str) -> PipelineSpec:
    placeholder_cdc = PostgresCDCConfig(
        uri="postgresql://unused:unused@invalid.invalid:5432/unused",
        publication="unused_tutorial11_direct_input",
        source_table="public.unused_tutorial11_direct_input",
    )
    cdc_spec = tutorial11.build_pipeline_spec(placeholder_cdc)
    cdc_source = cdc_spec.sources[0]
    direct_source = SourceTable(
        name=cdc_source.name,
        columns=cdc_source.columns,
        primary_key=cdc_source.primary_key,
        materialized=cdc_source.materialized,
        description="Direct Feldera input for the stock tutorial 11 conformance case.",
    )
    return PipelineSpec(
        name=pipeline_name,
        sources=(direct_source,),
        views=cdc_spec.views,
        prelude_sql=cdc_spec.prelude_sql,
        epilogue_sql=cdc_spec.epilogue_sql,
        description=cdc_spec.description,
        compilation_profile=cdc_spec.compilation_profile,
        runtime_config=cdc_spec.runtime_config,
        udf_rust=cdc_spec.udf_rust,
        udf_toml=cdc_spec.udf_toml,
    )


def _push_tutorial11_direct_step(
    backend: FelderaBackend,
    pipeline_name: str,
    step: Sequence[Sequence[int]],
) -> None:
    rows: list[dict[str, int]] = []
    for from_node, to_node, edge_weight, z_weight in step:
        if z_weight != 1:
            raise AssertionError("the maintained direct-input case contains only insertions")
        rows.append(
            {
                "from_node": from_node,
                "to_node": to_node,
                "edge_weight": edge_weight,
            }
        )
    pipeline = backend._pipeline(pipeline_name)
    pipeline.input_json("tutorial11_edges", rows, wait=True)


async def _cleanup_direct_input_pipeline(
    runner: BoundedSyncRunner,
    backend: FelderaBackend,
    program: Any | None,
) -> None:
    if program is None:
        return
    with anyio.CancelScope(shield=True):
        status = await runner.run(backend.status, program.name)
        if status.state not in {PipelineState.STOPPED, PipelineState.NOT_FOUND}:
            await runner.run(
                backend.shutdown,
                program.name,
                force=True,
                wait=True,
                timeout_s=180,
            )
        if (await runner.run(backend.status, program.name)).state is not PipelineState.NOT_FOUND:
            await runner.run(
                backend.delete,
                program.name,
                clear_storage=True,
                missing_ok=False,
            )


@pytest.mark.e2e
async def test_stock_runtime_tutorial08_direct_input_remains_live_across_prefixes() -> None:
    """Prove T08's incremental SQL path independently of PostgreSQL CDC."""

    profile = os.environ.get(PROFILE_ENV, "stock-negative")
    if profile == "verified-positive":
        pytest.skip("stock direct-input conformance belongs to the stock-negative profile")
    if profile != "stock-negative":
        pytest.fail(
            f"{PROFILE_ENV} must be 'stock-negative' or 'verified-positive', got {profile!r}"
        )

    feldera_url = os.environ.get(FELDERA_URL_ENV, "http://127.0.0.1:58080")
    backend = FelderaBackend(
        feldera_url,
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=900,
        image_digest=_STOCK_FELDERA_IMAGE_DIGEST,
        build_id=_STOCK_FELDERA_BUILD_ID,
        platform=_STOCK_FELDERA_PLATFORM,
    )
    observation_backend = FelderaBackend(
        feldera_url,
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=30,
        image_digest=_STOCK_FELDERA_IMAGE_DIGEST,
        build_id=_STOCK_FELDERA_BUILD_ID,
        platform=_STOCK_FELDERA_PLATFORM,
    )
    runner = BoundedSyncRunner(1)
    pipeline_name = f"pgviewkit_dbsp_t08_direct_{os.getpid()}_{time.time_ns()}"
    program = None
    try:
        rows = await read_fixture_async()
        batches = tuple(iter_input_batches(rows))
        assert [len(batch) for batch in batches] == [500] * 7 + [461]
        spec = _tutorial08_direct_input_spec(pipeline_name)
        program = compile_pipeline(spec)
        assert (await runner.run(backend.status, program.name)).state is PipelineState.NOT_FOUND
        deployment_identity = hashlib.sha256(
            f"stock-direct-input\0{program.name}\0{program.program_hash}".encode()
        ).hexdigest()

        with anyio.fail_after(1_200):
            await runner.run(
                backend.deploy,
                program,
                deployment_identity=deployment_identity,
                replace=False,
                wait=True,
            )
            started = await runner.run(
                backend.start,
                program.name,
                wait=True,
                timeout_s=180,
            )
            assert started.state is PipelineState.RUNNING
            await runner.run(
                _push_tutorial08_direct_populations,
                backend,
                program.name,
            )

            accumulated: list[Vaccination] = []
            expected_prefix_rows = (17, 35, 51, 69, 78, 78, 90, 105)
            for batch, expected_row_count in zip(
                batches,
                expected_prefix_rows,
                strict=True,
            ):
                await runner.run(
                    _push_tutorial08_direct_batch,
                    backend,
                    program.name,
                    batch,
                )
                accumulated.extend(batch)
                await _await_experimental_rows(
                    runner,
                    observation_backend,
                    program,
                    deployment_identity,
                    "t02_record_count",
                    ("metric_id", "record_count"),
                    {(1, len(accumulated))},
                )
                expected_t08 = {
                    (
                        item.location,
                        item.report_year,
                        item.report_month,
                        item.cumulative_vaccinations,
                        item.population,
                    )
                    for item in oracle.tutorial_8(accumulated)
                }
                assert len(expected_t08) == expected_row_count
                await _await_experimental_rows(
                    runner,
                    observation_backend,
                    program,
                    deployment_identity,
                    "t08_vaccination_rates",
                    (
                        "location",
                        "report_year",
                        "report_month",
                        "cumulative_vaccinations",
                        "population",
                    ),
                    expected_t08,
                )
    finally:
        try:
            await _cleanup_direct_input_pipeline(runner, backend, program)
        finally:
            await runner.aclose(timeout_s=30)


@pytest.mark.e2e
async def test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows() -> None:
    """Keep the stock direct-input recursion observation reproducible in CI."""

    profile = os.environ.get(PROFILE_ENV, "stock-negative")
    if profile == "verified-positive":
        pytest.skip("stock direct-input conformance belongs to the stock-negative profile")
    if profile != "stock-negative":
        pytest.fail(
            f"{PROFILE_ENV} must be 'stock-negative' or 'verified-positive', got {profile!r}"
        )

    feldera_url = os.environ.get(FELDERA_URL_ENV, "http://127.0.0.1:58080")
    backend = FelderaBackend(
        feldera_url,
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=900,
        image_digest=_STOCK_FELDERA_IMAGE_DIGEST,
        build_id=_STOCK_FELDERA_BUILD_ID,
        platform=_STOCK_FELDERA_PLATFORM,
    )
    observation_backend = FelderaBackend(
        feldera_url,
        timeout=_EXPERIMENTAL_OBSERVATION_HTTP_TIMEOUT_SECONDS,
        connection_timeout=5,
        http_max_retries=0,
        compilation_timeout=30,
        image_digest=_STOCK_FELDERA_IMAGE_DIGEST,
        build_id=_STOCK_FELDERA_BUILD_ID,
        platform=_STOCK_FELDERA_PLATFORM,
    )
    runner = BoundedSyncRunner(1)
    pipeline_name = f"pgviewkit_dbsp_t11_direct_{os.getpid()}_{time.time_ns()}"
    program = None
    try:
        spec = _tutorial11_direct_input_spec(pipeline_name)
        program = compile_pipeline(spec)
        assert (await runner.run(backend.status, program.name)).state is PipelineState.NOT_FOUND
        deployment_identity = hashlib.sha256(
            f"stock-direct-input\0{program.name}\0{program.program_hash}".encode()
        ).hexdigest()

        with anyio.fail_after(1_200):
            await runner.run(
                backend.deploy,
                program,
                deployment_identity=deployment_identity,
                replace=False,
                wait=True,
            )
            started = await runner.run(
                backend.start,
                program.name,
                wait=True,
                timeout_s=180,
            )
            assert started.state is PipelineState.RUNNING

            expected: set[tuple[Any, ...]] = set()
            expected_counts = (10, 25)
            keys = ("start_node", "end_node", "cumulative_weight", "hop_count")
            for step, delta, expected_count in zip(
                tutorial11.EDGE_STEPS,
                tutorial11.EXPECTED_PATH_DELTAS,
                expected_counts,
                strict=True,
            ):
                await runner.run(
                    _push_tutorial11_direct_step,
                    backend,
                    program.name,
                    step,
                )
                _apply_expected_delta(expected, delta)
                assert len(expected) == expected_count
                await _await_experimental_rows(
                    runner,
                    observation_backend,
                    program,
                    deployment_identity,
                    "tutorial11_shortest_paths",
                    keys,
                    expected,
                )
    finally:
        try:
            await _cleanup_direct_input_pipeline(runner, backend, program)
        finally:
            await runner.aclose(timeout_s=30)


@pytest.mark.e2e
@pytest.mark.parametrize(
    ("scenario", "module", "view_name"),
    (
        ("t10", tutorial10, "tutorial10_paths"),
        ("t11", tutorial11, "tutorial11_shortest_paths"),
    ),
    ids=("t10", "t11"),
)
async def test_dbsp_tutorials_10_and_11_recursive_path_deltas(
    scenario: str,
    module: Any,
    view_name: str,
    live_config: LiveConfig,
    backend: FelderaBackend,
    recursive_observation_backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    resources = _resources(live_config, scenario)
    engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    runner = BoundedSyncRunner(1)
    program = None
    publications: tuple[str, ...] = ()
    cleanup_configs: tuple[PostgresCDCConfig, ...] = ()
    try:
        await _require_database_sentinel(engine, live_config)
        print(tutorial10.CONTROLLER_ADMISSION_WARNING)
        source_name = f"tutorial{scenario[1:]}_edges"
        tables = await _create_experimental_tables(
            engine,
            resources,
            {source_name: _EDGE_COLUMNS},
        )
        configs = await _experimental_configs(engine, live_config, resources, tables)
        cleanup_configs = tuple(configs.values())
        publications = tuple(item.publication for item in configs.values())
        # The fixed input excludes tutorial 10's deliberately non-terminating
        # cycle. This outer deadline also bounds compilation and all fixed
        # point steps; each backend operation has a shorter deadline of its own.
        with anyio.fail_after(1_200):
            program, deployment_identity = await _deploy_experimental(
                runner,
                backend,
                runtime_expectation,
                module.build_pipeline_spec(configs[source_name]),
                resources.pipeline,
            )

            expected: set[tuple[Any, ...]] = set()
            keys = ("start_node", "end_node", "cumulative_weight", "hop_count")
            for step, delta in zip(
                module.EDGE_STEPS,
                module.EXPECTED_PATH_DELTAS,
                strict=True,
            ):
                await _apply_relation_step(
                    engine,
                    tables[source_name],
                    ("from_node", "to_node", "edge_weight"),
                    step,
                )
                _apply_expected_delta(expected, delta)
                await _await_experimental_rows(
                    runner,
                    recursive_observation_backend,
                    program,
                    deployment_identity,
                    view_name,
                    keys,
                    expected,
                )
    finally:
        await _cleanup_experimental(
            runner,
            backend,
            program,
            engine,
            resources,
            publications,
            cleanup_configs,
        )
        await engine.dispose()


_T12_COLUMNS: dict[str, tuple[tuple[str, sa.types.TypeEngine[Any]], ...]] = {
    "alloc": (("var", sa.Text()), ("obj", sa.Text())),
    "assign": (("dst", sa.Text()), ("src", sa.Text())),
    "virtual_call": (
        ("site", sa.Text()),
        ("recv", sa.Text()),
        ("sig", sa.Text()),
    ),
    "heap_type": (("obj", sa.Text()), ("ty", sa.Text())),
    "dispatch": (
        ("ty", sa.Text()),
        ("sig", sa.Text()),
        ("meth", sa.Text()),
    ),
    "actual_arg": (("site", sa.Text()), ("arg", sa.Text())),
    "formal_param": (
        ("meth", sa.Text()),
        ("param", sa.Text()),
    ),
}


@pytest.mark.e2e
async def test_dbsp_tutorial_12_mutually_recursive_output_deltas(
    live_config: LiveConfig,
    backend: FelderaBackend,
    recursive_observation_backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    resources = _resources(live_config, "t12")
    engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    runner = BoundedSyncRunner(1)
    program = None
    publications: tuple[str, ...] = ()
    cleanup_configs: tuple[PostgresCDCConfig, ...] = ()
    try:
        await _require_database_sentinel(engine, live_config)
        print(tutorial12.CONTROLLER_ADMISSION_WARNING)
        definitions = {f"tutorial12_{name}": columns for name, columns in _T12_COLUMNS.items()}
        tables = await _create_experimental_tables(engine, resources, definitions)
        physical_configs = await _experimental_configs(
            engine,
            live_config,
            resources,
            tables,
        )
        configs = {name: physical_configs[f"tutorial12_{name}"] for name in tutorial12.SOURCE_NAMES}
        cleanup_configs = tuple(configs.values())
        publications = tuple(item.publication for item in configs.values())
        with anyio.fail_after(1_200):
            program, deployment_identity = await _deploy_experimental(
                runner,
                backend,
                runtime_expectation,
                tutorial12.build_pipeline_spec(configs),
                resources.pipeline,
            )
            assert tutorial12.OFFICIAL_REDUNDANT_ACTUAL_ARG_DELTA == ("s2", "ac", 1)

            expected_var: set[tuple[Any, ...]] = set()
            expected_calls: set[tuple[Any, ...]] = set()
            for source_step, output_delta in zip(
                tutorial12.SOURCE_STEPS,
                tutorial12.EXPECTED_OUTPUT_DELTAS,
                strict=True,
            ):
                async with engine.begin() as connection:
                    for field in fields(source_step):
                        relation = field.name
                        table = tables[f"tutorial12_{relation}"]
                        columns = tuple(column for column, _type in _T12_COLUMNS[relation])
                        for delta in getattr(source_step, relation):
                            values = dict(zip(columns, delta[:-1], strict=True))
                            if delta[-1] == 1:
                                await connection.execute(sa.insert(table).values(**values))
                            elif delta[-1] == -1:
                                predicate = sa.and_(
                                    *(table.c[name] == value for name, value in values.items())
                                )
                                result = await connection.execute(sa.delete(table).where(predicate))
                                assert result.rowcount == 1
                            else:
                                raise AssertionError("tutorial 12 weights must be +1 or -1")

                _apply_expected_delta(expected_var, output_delta.var_points_to)
                _apply_expected_delta(expected_calls, output_delta.call_graph)
                await _await_experimental_rows(
                    runner,
                    recursive_observation_backend,
                    program,
                    deployment_identity,
                    "tutorial12_var_points_to",
                    ("var", "obj"),
                    expected_var,
                )
                await _await_experimental_rows(
                    runner,
                    recursive_observation_backend,
                    program,
                    deployment_identity,
                    "tutorial12_call_graph",
                    ("site", "meth"),
                    expected_calls,
                )
    finally:
        await _cleanup_experimental(
            runner,
            backend,
            program,
            engine,
            resources,
            publications,
            cleanup_configs,
        )
        await engine.dispose()
