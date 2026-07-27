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

> **`0.3.0a1` is an alpha and is not supported for production use.**

The package pins Feldera SDK `0.324.0`, and the repository's stock test stack
pins Feldera runtime `0.324.0`. That runtime fails PgViewKit's native
PostgreSQL CDC capability probe because its connector classifier does not admit
`PostgresCdcInput`. PgViewKit stops before pipeline or PostgreSQL mutation when
it sees that result.

The repository's test-only Linux/ARM64 overlay applies only the isolated
classifier fix used by the positive E2E suite.

Use this release for development and conformance work. Production support
requires an official Feldera runtime that passes the identity and native CDC
capability checks. The
[architecture decision](https://github.com/goodhamgupta/pgviewset/blob/main/docs/architecture.md)
lists the additional correctness and operations requirements that remain open.

No `pgviewkit` artifact has been published to PyPI yet.

## What it does

| Layer | PgViewKit behavior |
| --- | --- |
| SQLAlchemy | Registers declared tables or mapped models, reflects live PostgreSQL tables, and maps supported PostgreSQL types to Feldera SQL. |
| PostgreSQL CDC | Builds native `postgres_cdc_input` connector configuration, generates reviewable setup SQL, and runs read-only logical-replication preflight checks. |
| Compilation | Compiles explicit Feldera SQL views into a deterministic program. It does not translate SQLAlchemy query expressions. |
| Deployment | Checks runtime identity and capability, serializes changes with PostgreSQL advisory locks, and records generations and physical CDC ownership in a durable ledger. |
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

The package metadata defines these extras for a future published artifact:

| Extra | Adds |
| --- | --- |
| `feldera` | Feldera Python SDK `0.324.0` |
| `postgres` | Psycopg 3 |
| `all` | Both runtime extras |

The base package already includes SQLAlchemy, FastAPI, AnyIO, and Pydantic.

## Declare a pipeline

Each source binds one SQLAlchemy table to one native PostgreSQL CDC connector.
View queries are Feldera SQL strings. Every view in a native pipeline must
declare a primary key. PgViewKit checks that cursor key values are present,
non-null, and encodable. The application must keep key values unique and stable.

```python
import os

import sqlalchemy as sa

from pgviewkit import (
    FelderaBackend,
    MaterializedView,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    PostgresCDCConfig,
    RuntimeIdentity,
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
            primary_key=("customer_id",),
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
compiles the Feldera program, probes the runtime, and validates PostgreSQL. It
does not acquire the deployment lock or change either system.

```python
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

source_engine = create_async_engine(
    os.environ["PGVIEWKIT_ASYNC_DATABASE_URL"],
    pool_pre_ping=True,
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

The pinned official runtime produces a capability blocker here. That is the
expected result for this alpha.

A `VERIFIED` capability result means Feldera's `validate_program` call generated
the native CDC endpoint. It does not prove full Rust compilation, pipeline
startup, or connectivity to PostgreSQL. Full compilation is checked during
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

When the runtime passes its identity and native CDC capability checks and the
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
from fastapi import FastAPI

from pgviewkit import (
    AsyncPreparedNativePostgresPipeline,
    create_lifespan,
    create_router,
)


def create_app(prepared: AsyncPreparedNativePostgresPipeline) -> FastAPI:
    app = FastAPI(
        lifespan=create_lifespan(prepared.service, require_ready=True),
    )
    app.include_router(
        create_router(
            prepared.service,
            async_inspection_provider=prepared.inspect,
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

The router has no authentication or authorization policy. Add those in the host
application.

`/ready` accepts both running and paused pipelines because snapshots work in
either state. Subscriptions require a running pipeline.

Route streaming traffic through one application-owned Feldera listener and
fan-out layer per pipeline and view. Each built-in SSE or WebSocket connection
opens its own listener, while Feldera `0.324.0` permits only one live upstream
listener. The package does not provide global fan-out yet. Snapshot routes
support multiple clients without this restriction.

## Async execution model

The FastAPI router and `PGViewService` are async. Planning, reflection,
preflight, advisory locking, ledger access, inspection, reset, and lifecycle
operations accept SQLAlchemy `AsyncEngine` or `AsyncConnection` objects and
perform PostgreSQL I/O through SQLAlchemy's async interfaces.

Feldera's Python SDK is synchronous. PgViewKit runs those calls in bounded AnyIO
worker pools so they do not block the event loop. Cancellation returns only
after a dispatched worker exits. Once a controller mutation acquires its lock,
cancellation waits for backend work, ledger reconciliation, transaction
cleanup, and lock release.

The application owns every engine, connection, and backend it passes in.
PgViewKit closes temporary checkouts and drains its service workers; it does not
dispose caller-owned resources.

## Data and recovery contract

| Area | Contract |
| --- | --- |
| Consistency | Committed PostgreSQL changes reach Feldera asynchronously. The target is equality after source writes stop and Feldera finishes processing the available change stream. This release exposes no cursor or lag API that proves convergence. |
| Multiple sources | One PostgreSQL transaction may become visible through different connectors at different times. |
| Snapshots | Each keyset page is a separate observation. A cursor orders the next page but does not create cross-request snapshot isolation. |
| Streams | Public SSE and WebSocket streams are best-effort. Consumers start from `resync_required` and must fetch a new snapshot after continuity loss. |
| Source tables | Sources need a primary key, a dedicated explicit-table publication, and `REPLICA IDENTITY FULL`. PgViewKit rejects partitioned sources. |
| Truncation | Do not `TRUNCATE` a CDC source after its initial snapshot. The default setup does not install a guard; apply `generate_postgres_truncate_guard()` separately or enforce the policy outside PgViewKit. |
| Generations | A generation upgrade requires explicit resnapshot acknowledgement and a target-bound token created by `reset_for_resnapshot()`. |
| Stop and restart | Pause and resume retain state. A forced Feldera Community stop discards DBSP state and requires a full reset before another start. |
| Freshness | This release has no commit barrier, bounded-lag promise, or continuous source-drift monitor. |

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
a 10,000-trace simulation. It expects Quint `0.32.0`; the tangle script uses
`lmt` when available and otherwise falls back to `awk`.

Run the live PostgreSQL and stock-runtime tests against the disposable Podman
stack:

```console
podman compose -f compose.e2e.yaml up -d --wait
make test-integration
make test-e2e-stock
podman compose -f compose.e2e.yaml down --volumes
```

The positive test-only overlay resets the disposable Chinook database and
deletes its explicitly named Feldera pipeline and storage:

```console
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper requires exact acknowledgements and checks a pre-provisioned
database sentinel before it resets the database or deletes runtime state. It
generates JUnit and CycloneDX artifacts, binds their hashes in an in-toto
attestation, verifies the result, and removes the disposable stack.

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
- [Test-only Feldera overlay](https://github.com/goodhamgupta/pgviewset/tree/main/tests/infra/feldera-0.324.0-cdc-classifier)

PgViewKit is licensed under Apache-2.0. The derived Chinook fixture retains its
MIT license.
