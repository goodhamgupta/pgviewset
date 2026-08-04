# pgviewkit

PgViewKit builds Feldera materialized views from SQLAlchemy-managed PostgreSQL
tables and serves them through an async Python service and a FastAPI router.

```text
PostgreSQL tables -> native PostgreSQL CDC -> Feldera/DBSP views -> PGViewService -> FastAPI
```

Feldera supplies SQL-to-DBSP compilation, the incremental runtime, and the
PostgreSQL CDC connector. PgViewKit supplies the Python contract around it:
schema mapping, capability checks, deployment fencing, lifecycle control, and a
read-only application service. It is a library, with no CLI or standalone
server.

## Status

> **Alpha — no qualified native PostgreSQL CDC runtime.**

`0.4.0a1` is a contract, control, validation, and conformance package; it is not
supported for production use. Managed native PostgreSQL CDC deployment is
unavailable on every currently qualified runtime and fails before pipeline,
ledger, connector, or source-state mutation. A successful connector-generation
probe is not deployment qualification.

The package pins Feldera SDK `0.324.0`, and the repository's stock test stack
pins Feldera runtime `0.324.0`. Stock fails the connector-generation probe. The
historical classifier-only v1 overlay passes that narrow probe but remains
registered as known broken after a recurring committed-prefix liveness stall.
Its dated six-shard, 18-file results remain historical evidence.

The current test-only Linux/ARM64 v2 overlay retains the isolated classifier
fix and adds a frozen PostgreSQL CDC atomic-completion patch. The repair binds a
sender's non-cloneable completion token to the terminal FIFO queue entry before
the queue can wake the controller, so queue flushing cannot overtake sender
registration and orphan the acknowledgement. It also cancels outstanding
completion ownership during shutdown. A dedicated tutorial 08 shard checks all
eight committed OWID prefixes. V2 remains a known-broken diagnostic artifact:
Feldera's completed-step counter is not an exact acknowledgement frontier when
output connectors lag, and the overlay has no general durability or recovery
proof. Stock, v1, and v2 are all ineligible for managed deployment.

Use this release for PostgreSQL schema contracts, generated setup plans,
mutation-free inspection, API development, and conformance work. Production
support requires an official Feldera runtime that passes the identity, live
probe, liveness, recovery, and exact-data qualification gates. The
[architecture decision](https://github.com/goodhamgupta/pgviewset/blob/main/docs/architecture.md)
lists the additional correctness and operations requirements that remain open.

Alpha artifacts are published to
[TestPyPI](https://test.pypi.org/project/pgviewkit/). No production release has
been published to PyPI.

## What it does

| Layer | PgViewKit behavior |
| --- | --- |
| SQLAlchemy | Registers declared tables or mapped models, reflects live PostgreSQL tables, and maps supported PostgreSQL types to Feldera SQL. It does not model or compile the Feldera dialect. |
| PostgreSQL CDC | Builds native `postgres_cdc_input` connector configuration, generates reviewable setup SQL, and runs read-only logical-replication preflight checks. |
| Program assembly | Renders explicit views into deterministic Feldera program SQL; Feldera is the compiler. PgViewKit does not translate SQLAlchemy query expressions. |
| Deployment | Requires a separately qualified exact runtime identity in addition to a successful live probe, serializes changes with PostgreSQL advisory locks, and records generations and physical CDC ownership in a durable ledger. The alpha registry qualifies no native-CDC runtime. |
| Serving | Provides async status, keyset snapshots, subscriptions, deterministic JSON encoding, and a read-only FastAPI router. |

Applications write to PostgreSQL, which remains the source of truth. PgViewKit
consumes those changes through Feldera's native PostgreSQL CDC connector and
exposes Feldera-backed reads. It provides no direct write endpoint or
PostgreSQL output sink.

## Install from source

The repository uses Python 3.11 through 3.13 and pins `uv` in
`pyproject.toml`.

```console
git clone https://github.com/goodhamgupta/pgviewset.git
cd pgviewset
uv sync --locked --all-extras --no-dev
```

Use `uv sync --locked --all-extras --dev` for development.

The published package defines these extras:

| Extra | Adds |
| --- | --- |
| `feldera` | Feldera Python SDK `0.324.0` |
| `postgres` | Psycopg 3 |
| `all` | Both runtime extras |

The base package already includes SQLAlchemy, FastAPI, AnyIO, and Pydantic.

## Declare a pipeline

Each source binds one SQLAlchemy table to one native PostgreSQL CDC connector.
View queries are opaque Feldera SQL strings. Every served view in a native
pipeline must declare an `OutputSchema` and `ViewKey`. Feldera remains the SQL
compiler: after compilation, PgViewKit compares the declared output schema and
materialized relation identity to the compiler's causal `program_info`
metadata before it admits the deployment. PgViewKit validates the `ViewKey`
against that authenticated schema, and its deterministic index is part of the
exact compiled program. Feldera view indexes do not enforce uniqueness. Key
columns must be present, non-null, scalar, and cursor-orderable. Snapshot
serving fails closed when a page or its one-row lookahead reveals a duplicate,
but that local check is not a global uniqueness proof; the application must
keep key values unique and stable.

```python
import os

import sqlalchemy as sa

from pgviewkit import (
    FelderaBackend,
    FelderaField,
    FelderaSqlType,
    FelderaType,
    MaterializedView,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    OutputSchema,
    PostgresCDCConfig,
    RuntimeIdentity,
    ViewKey,
)

metadata = sa.MetaData()
orders = sa.Table(
    "orders",
    metadata,
    sa.Column("id", sa.BigInteger, primary_key=True),
    sa.Column("customer_id", sa.BigInteger, nullable=False),
    schema="public",
)

cdc = PostgresCDCConfig(
    uri=os.environ["PGVIEWKIT_SOURCE_URI"],
    publication="pgviewkit_orders",
    source_table="public.orders",
)

pipeline = NativePostgresPipeline(
    name="orders_api",
    sources=(
        NativePostgresSourceBinding.from_table(
            orders,
            cdc,
            source_name="orders",
            connector_name="orders_cdc",
        ),
    ),
    views=(
        MaterializedView(
            name="orders_by_customer",
            query=("SELECT customer_id, COUNT(*) AS order_count FROM orders GROUP BY customer_id"),
            key=ViewKey(("customer_id",)),
            output_schema=OutputSchema(
                columns=(
                    FelderaField(
                        name="customer_id",
                        data_type=FelderaType.scalar(
                            FelderaSqlType.BIGINT,
                            nullable=False,
                        ),
                    ),
                    FelderaField(
                        name="order_count",
                        data_type=FelderaType.scalar(
                            FelderaSqlType.BIGINT,
                            nullable=False,
                        ),
                    ),
                )
            ),
        ),
    ),
)

runtime = RuntimeIdentity(
    version=os.environ["FELDERA_VERSION"],
    revision=os.environ["FELDERA_REVISION"],
    build_id=os.environ["FELDERA_BUILD_ID"],
    platform=os.environ["FELDERA_PLATFORM"],
    image_digest=os.getenv("FELDERA_IMAGE_DIGEST"),
)
backend = FelderaBackend(
    os.environ["FELDERA_URL"],
    api_key=os.getenv("FELDERA_API_KEY"),
    build_id=runtime.build_id,
    platform=runtime.platform,
    image_digest=runtime.image_digest,
)
```

The declaration performs no I/O.

Feldera reports its version and revision. The operator supplies `build_id`,
`platform`, and `image_digest`; PgViewKit compares those values for local
consistency but does not remotely attest them.

`PostgresCDCConfig` accepts a strict canonical URI subset so Python and Feldera
derive the same physical CDC identity. Use a lowercase `postgres` or
`postgresql` scheme, canonical DNS or IPv4 host, decimal port, unescaped ASCII
user information, and one database path segment. Queries, fragments, percent
escapes, and IPv6 are rejected.

## Plan with async SQLAlchemy

`plan_async()` reflects every source, compares any declared SQLAlchemy shape,
assembles the target Feldera program, validates PostgreSQL, and obtains the
result of the fixed non-mutating native-CDC capability probe plus the exact
runtime's source-controlled qualification decision. It does not submit
the target program for compilation, acquire the deployment lock, or change
either system. Full target-program compilation occurs during apply.

```python
from pgviewkit import AsyncExecutionPool
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

source_engine = create_async_engine(
    os.environ["PGVIEWKIT_ASYNC_DATABASE_URL"],
    pool_pre_ping=True,
)
execution_pool = AsyncExecutionPool(
    max_mutation_concurrency=4,
    max_observation_concurrency=8,
)


async def resolve_source(_config: PostgresCDCConfig) -> AsyncEngine:
    return source_engine


plan = await pipeline.plan_async(
    backend,
    generation=1,
    runtime_identity=runtime,
    sdk_version="0.324.0",
    alpha_accepted=True,
    postgres_connection_resolver=resolve_source,
    execution_pool=execution_pool,
)
print(plan.report.model_dump(mode="json"))
```

The resolver is infrastructure trust. It must connect to the database selected
by each `PostgresCDCConfig` as the URI's exact database and login; a convenient
control-plane connection is not a substitute.

Treat `plan` as sensitive because its compiled connector contains the
PostgreSQL URI. `plan.report` omits connector URIs, credentials, compiled SQL,
row data, and raw exceptions. It includes stable blocker codes, source
contracts, preflight results, and setup statements.
It also includes `qualification_reason`, so a probe-level `VERIFIED` result can
still report `KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`, or another stable rejection.

The execution pool remains application-owned even when planning returns a
blocker or raises. If the process will not continue to preparation, close the
pool explicitly before disposing its engines.

The pinned official runtime produces a capability blocker here. That is the
expected result for this alpha.

A `VERIFIED` capability result means only that Feldera's `validate_program` call generated
the native CDC endpoint. It does not prove full Rust compilation, pipeline
startup, connectivity to PostgreSQL, or deployment eligibility. Full compilation is checked during
`apply()`; startup and connector connectivity are exercised only when the
pipeline starts.

## Prepare and deploy

Before preparation, an operator must review and apply three sets of SQL:

- each source setup plan in `plan.report.setup_plans`;
- `plan.report.state_store_setup`;
- `AsyncPostgresDeploymentLedger(...).setup_statements`.

Apply each source setup as the table and publication owner. Apply the state-store
setup once per source database as the exact connector login; that login needs
database-level `CREATE`, `USAGE` and `CREATE` on `etl`, and ownership of its
state-store objects. Install the deployment-ledger schema with its reviewed
control-plane owner. PgViewKit never applies this setup SQL on its own.

When a future runtime passes its identity, native CDC probe, and exact
qualification checks and the
reviewed schemas are in place, run orchestration in an operator command or
controlled startup task:

```python
from pgviewkit import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
    DeploymentDisposition,
)

lock = AsyncPostgresAdvisoryLock(source_engine)
ledger = AsyncPostgresDeploymentLedger(source_engine)

prepared = await pipeline.prepare_async(
    backend,
    lock,
    ledger,
    generation=1,
    runtime_identity=runtime,
    sdk_version="0.324.0",
    alpha_accepted=True,
    postgres_connection_resolver=resolve_source,
    cursor_signing_key=os.environ["PGVIEWKIT_CURSOR_SIGNING_KEY"].encode(),
    deployment_identity_key=os.environ["PGVIEWKIT_DEPLOYMENT_IDENTITY_KEY"].encode(),
    execution_pool=execution_pool,
)

inspection = await prepared.inspect()
if inspection.disposition is DeploymentDisposition.APPLY:
    await prepared.apply()
elif inspection.disposition is not DeploymentDisposition.NOOP:
    raise RuntimeError(inspection.reason_codes)

await prepared.start(resnapshot_acknowledged=True)
```

The two keys must be distinct and contain at least 32 bytes. All workers for one
deployment domain need the same keys and ledger.

`inspect()` reports a point-in-time reconciliation disposition. `apply()`
acquires the lock and repeats runtime, schema, preflight, ledger, ownership, and
backend checks before changing a Feldera pipeline or its PostgreSQL deployment
records.

The synchronous facade exposes the same flow through `plan()`, `prepare()`,
`PostgresAdvisoryLock`, and `PostgresDeploymentLedger`.

## Add FastAPI

Mount the service from an already prepared deployment. This keeps deployment
and lifecycle mutation out of public request handlers.

```python
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, WebSocketException
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.requests import HTTPConnection

from pgviewkit import (
    AsyncExecutionPool,
    AsyncPreparedNativePostgresPipeline,
    create_lifespan,
    create_router,
)


async def require_pgviewkit_access(connection: HTTPConnection) -> None:
    if connection.headers.get("authorization") != "Bearer application-token":
        if connection.scope["type"] == "websocket":
            raise WebSocketException(code=4401, reason="unauthorized")
        raise HTTPException(status_code=401, detail="unauthorized")


def create_app(
    prepared: AsyncPreparedNativePostgresPipeline,
    execution_pool: AsyncExecutionPool,
    source_engine: AsyncEngine,
) -> FastAPI:
    service_lifespan = create_lifespan(prepared.service, require_ready=True)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            async with service_lifespan(app):
                yield
        finally:
            await prepared.aclose()
            await execution_pool.aclose()
            await source_engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(
        create_router(
            prepared.service,
            async_inspection_provider=prepared.inspect,
            authorization_dependencies=(Depends(require_pgviewkit_access),),
        )
    )
    return app
```

The router uses `/pgviewkit` by default:

| Route | Purpose |
| --- | --- |
| `GET /pgviewkit/health` | Pipeline and service state |
| `GET /pgviewkit/ready` | Readiness for snapshots |
| `GET /pgviewkit/views` | Exposed view names |
| `GET /pgviewkit/deployment` | Optional deployment inspection when a provider is supplied |
| `GET /pgviewkit/views/{view_name}` | Keyset-paginated snapshot |
| `GET /pgviewkit/views/{view_name}/events` | Best-effort SSE changes |
| `WS /pgviewkit/views/{view_name}/ws` | Best-effort WebSocket changes |

The router requires one or more host-application authorization dependencies.
Development-only applications can opt out explicitly with
`allow_unauthenticated=True`; omission never exposes the routes implicitly.

`/ready` accepts both running and paused pipelines because snapshots work in
either state. Subscriptions require a running pipeline.

Route streaming traffic for a pipeline to one explicitly designated streaming
worker process. Its process-local hub opens at most one Feldera listener per
view and fans out through bounded client queues. Unary snapshot/status workers
may still scale horizontally. This is not transparent cross-process fan-out:
services without an explicit `StreamingWorkerOwnership.dedicated_process(...)`
declaration reject streams, and non-owner workers use
`StreamingWorkerOwnership.unary_only(...)`.

## Async execution model

The FastAPI router and `PGViewService` are async. Planning, reflection,
preflight, advisory locking, ledger access, inspection, reset, and lifecycle
operations accept SQLAlchemy `AsyncEngine` or `AsyncConnection` objects and
perform PostgreSQL I/O through SQLAlchemy's async interfaces.

The high-level async orchestration surface is asyncio-only. SQLAlchemy's
supported async PostgreSQL engines are asyncio resources; the package does not
claim that `plan_async()`, `prepare_async()`, async prepared facades, or FastAPI
applications can run under Trio. The synchronous facade described above remains
supported and does not require an `AsyncExecutionPool`. Any Trio tests cover
isolated AnyIO service primitives only.

Feldera's Python SDK is synchronous. PgViewKit runs those calls in bounded AnyIO
worker pools so they do not block the event loop. Create one
`AsyncExecutionPool` per application-process lifespan and pass it explicitly to
every `plan_async()` and `prepare_async()` call in that process. Prepared
facades borrow the pool; closing a facade never closes a pool shared with other
facades. On shutdown, close all prepared facades first and the execution pool
last. Cancellation returns only
after a dispatched worker exits. Once a controller mutation acquires its lock,
cancellation waits for backend work, ledger reconciliation, transaction
cleanup, and lock release.

The application owns every engine, connection, backend, and execution pool it
passes in. PgViewKit closes temporary checkouts and drains its service workers;
it does not dispose caller-owned resources or close a shared execution pool.

## Data and recovery contract

| Area | Contract |
| --- | --- |
| Consistency | Committed PostgreSQL changes reach Feldera asynchronously. The target is equality after source writes stop and Feldera finishes processing the available change stream. This release exposes no cursor or lag API that proves convergence. |
| Multiple sources | One PostgreSQL transaction may become visible through different connectors at different times. |
| Snapshots | Each keyset page is a separate observation. A cursor orders the next page but does not create cross-request snapshot isolation. |
| Streams | Public SSE and WebSocket streams are best-effort. Consumers start from `resync_required` and must fetch a new snapshot after continuity loss. |
| Source tables | Sources need a primary key, a dedicated explicit-table publication, and `REPLICA IDENTITY FULL`. PgViewKit rejects partitioned sources. |
| Truncation | `TRUNCATE` is unsupported because the pinned adapter cannot apply it safely. The default setup excludes truncate events from the dedicated publication and installs an idempotent `ENABLE ALWAYS` `BEFORE TRUNCATE` guard. Explicitly disabling that guard is unsafe for stable operation. |
| Generations | A generation upgrade requires explicit resnapshot acknowledgement and a target-bound token created by `reset_for_resnapshot()`. |
| Stop and restart | Pause and resume retain state. A forced Feldera Community stop discards DBSP state and requires a full reset before another start. |
| Operation retries | Caller-supplied UUIDs identify apply, resnapshot, and decommission attempts. Terminal transitions store immutable receipts atomically with their ledger change. An already-serving apply no-op stores its receipt inside the existing admission transaction without another revision or backend call. Exact UUID-and-intent retries return the original result; conflicting reuse fails closed. |
| Crash takeover | Epoch checks fence later ledger writes but cannot prove an older synchronous Feldera SDK call has ended. Do not take over an active operation unless the former worker is known to have terminated. Safe unattended cross-process takeover remains a release blocker. |
| Freshness | End-to-end freshness is `UNKNOWN`: this release has no authenticated source frontier, commit barrier, bounded-lag promise, or continuous source-drift monitor. |

The
[literate Quint specification](https://github.com/goodhamgupta/pgviewset/blob/main/docs/pgviewkit-spec.md)
defines the state machines, failure behavior, and safety invariants.

## Development

All Python dependency, format, test, build, and audit commands run through
`uv`. Container workflows use Podman.

The repository also contains a
[12-program DBSP 0.324.0 tutorial port](https://github.com/goodhamgupta/pgviewset/tree/main/examples/dbsp_tutorial).
Tutorials 1–9 use the admitted async PostgreSQL facade. Tutorials 10–12 are
fixed, isolated recursive programs outside controller admission. The source
archive includes the examples and their pinned OWID fixture. The `pgviewkit`
wheel and public Python API omit them.

```console
uv sync --locked --all-extras --dev
make lint
make typecheck
make test
```

`make check` adds dependency auditing, Quint parsing, type-checking, tests, and
two 10,000-sample, 20-step simulations: the production alpha fail-closed model
and a formal-test-only hypothetical qualified lifecycle/data-plane model. It
expects Quint `0.32.0`; the tangle script uses `lmt` when available and otherwise
falls back to `awk`.

Run the live PostgreSQL and stock-runtime tests against the disposable Podman
stack:

```console
podman compose -f compose.e2e.yaml up -d --wait
make test-integration
make test-e2e-stock
podman compose -f compose.e2e.yaml down --volumes
```

The diagnostic test-only overlay resets the disposable Chinook database and
deletes its explicitly named Feldera pipeline and storage:

```console
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper requires exact acknowledgements and checks a pre-provisioned
database sentinel before it resets the database or deletes runtime state. It
generates JUnit and CycloneDX artifacts, binds their hashes in an in-toto
attestation, verifies the result, and removes the disposable stack.

CI does not rebuild the overlay in the legacy `verified-positive` profile. A
separate main-only workflow builds v2 once on native ARM64, verifies its
test-only labels, pushes `ghcr.io/goodhamgupta/pgviewkit-feldera-test`, and
records an immutable `@sha256:` reference. The diagnostic workflow accepts
only that repository and an exact admitted digest, pulls it with Podman, and
runs seven fresh-stack shards in parallel: `chinook`, `dbsp-safe`,
`dbsp-t08`, `dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and `dbsp-t12`. Aggregation
accepts the diagnostic set only when all seven shards produce the exact 21
files naming the same manifest, platform, labels, SBOM, and image observation.
The earlier classifier-v1 workflow used six shards and 18 files; its recorded
runs are not rewritten as v2 evidence. Neither workflow is a package-release
or runtime-qualification gate.

Build reproducible wheel and source archives with:

```console
make release-build
```

The E2E suite uses a deterministic 11-table, 198-row subset of the
MIT-licensed Chinook dataset. It compares incremental views with fresh
PostgreSQL batch queries after data changes, pause/resume, and a generation-two
resnapshot. It separately checks old-generation fencing, decommission, physical
ownership release, and the permanent name tombstone.

## Documentation

- [Architecture and feasibility decision](https://github.com/goodhamgupta/pgviewset/blob/main/docs/architecture.md)
- [Literate Quint specification](https://github.com/goodhamgupta/pgviewset/blob/main/docs/pgviewkit-spec.md)
- [Chinook dataset and differential workload](https://github.com/goodhamgupta/pgviewset/blob/main/docs/dataset.md)
- [DBSP tutorial ports and OWID fixture](https://github.com/goodhamgupta/pgviewset/tree/main/examples/dbsp_tutorial)
- [Current test-only Feldera atomic-completion overlay](https://github.com/goodhamgupta/pgviewset/tree/main/tests/infra/feldera-0.324.0-cdc-atomic-completion-v2)
- [Historical classifier-only v1 overlay](https://github.com/goodhamgupta/pgviewset/tree/main/tests/infra/feldera-0.324.0-cdc-classifier)

PgViewKit is licensed under Apache-2.0. The derived Chinook fixture retains its
MIT license.
