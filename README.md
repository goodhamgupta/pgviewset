# pgviewkit

`pgviewkit` connects SQLAlchemy-managed PostgreSQL schemas to
[Feldera](https://www.feldera.com/), the SQL service built on the
[DBSP](https://crates.io/crates/dbsp) incremental computation engine, and exposes
the resulting materialized views safely through FastAPI.

The package deliberately does **not** present the low-level Rust `dbsp` crate as a
general Python query engine. DBSP circuits are statically typed Rust graphs. Feldera
already supplies the missing production layers: SQL-to-DBSP compilation, PostgreSQL
CDC, lifecycle management, HTTP APIs, and the supported Python SDK.
`pgviewkit` is the application integration layer around those capabilities.

## Status

> **Alpha (`0.3.0a1`); test conformance enabled, production gate closed.**
>
> The pinned official Feldera `0.324.0` image remains a mandatory negative
> conformance target: its pipeline-manager connector classifier omits the
> existing `PostgresCdcInput` transport and PgViewKit must reject it before
> creating a pipeline with `PGVK_RUNTIME_CAPABILITY_MISSING`. A second mandatory
> alpha gate uses a fail-closed, lockfile-constrained, test-only `linux/arm64`
> overlay that extracts only the one-line classifier hunk whose provenance is
> unmerged upstream
> [PR #6652](https://github.com/feldera/feldera/pull/6652), commit
> [`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235).
> That PR-head commit changes eight files; every other hunk, including its
> durability and shutdown changes, is excluded.
> The overlay exists only to run the positive Chinook differential E2E test. It
> is not an upstream release, a supported runtime, or a production
> recommendation. Its destructive database reset is separately gated by an
> exact acknowledgement and independently provisioned matching database
> sentinel, with fixed-object runs serialized. A controlled local positive run
> completed on 2026-07-25 and its complete JUnit, SBOM, and in-toto evidence
> passed `verify --require-passed`; the subject OCI manifest is
> `sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`.
> This is test-only conformance evidence and does not open the production gate.

Upstream `main` and every released Feldera version inspected at this decision
point still omit the classifier arm. At provenance-lock time, the pull request
is open, unmerged, and has red CI; it is provenance for the minimal change, not
upstream approval. PgViewKit's production native-CDC gate therefore remains
closed even when both alpha conformance lanes pass. Its intended guarantees are
also narrower than PostgreSQL's:

- PostgreSQL is the source of truth.
- Committed rows arrive at Feldera asynchronously through logical replication.
- The native PostgreSQL CDC connector is experimental upstream.
- A query result is tagged with observed pipeline state; it is not automatically
  read-your-own-write consistent with the caller's PostgreSQL transaction.
- Cross-table commits may be temporarily visible through separate connector
  progress; quiescent equality, not cross-table atomic visibility, is the v1
  contract.
- Public SSE/WebSocket streams are deliberately best-effort and begin with a
  resynchronization marker; reliable SDK backpressure is reserved for trusted
  internal consumers because one slow reader can stall a Feldera pipeline.
- The pinned Feldera HTTP output endpoint has one upstream sender. Alpha
  operators may open at most one SDK listener per pipeline/view across all
  workers and must fan out from that listener. Clean unexpected EOF, listener
  eviction, a requests-layer timeout, or a truncated chunk/transport reset is
  terminal `resync_required`, never successful completion.
- Native CDC source tables must never be truncated after their initial snapshot.
  PgViewKit can generate an optional PostgreSQL `BEFORE TRUNCATE` guard; use
  row-level `DELETE` or an explicit rebuild/resnapshot instead.

See [the literate Quint specification](docs/pgviewkit-spec.md)
for the complete state-machine contract and
[the architecture guide](docs/architecture.md)
for the feasibility decision, compatibility policy, and deployment model.

## Installation and minimal use

After the alpha artifact is published, install the exact release and only the
runtime pieces used by the process. The base package includes the SQLAlchemy and
FastAPI integration:

```console
# Choose one dependency shape in the consuming uv project:
uv add "pgviewkit==0.3.0a1"
uv add "pgviewkit[feldera]==0.3.0a1"
uv add "pgviewkit[postgres]==0.3.0a1"
uv add "pgviewkit[all]==0.3.0a1"
```

`feldera` adds the pinned official Feldera SDK, `postgres` adds the Psycopg
driver, and `all` adds both. Before starting any CDC connector against one
source database, an operator runs the reviewed state-store schema plan once,
using a SQLAlchemy engine authenticated as the exact connector login:

```python
import os

import sqlalchemy as sa

from pgviewkit import generate_postgres_state_store_setup

connector_engine = sa.create_engine(os.environ["PGVIEWKIT_DATABASE_URL"])
state_store_plan = generate_postgres_state_store_setup()
print(state_store_plan.sql)  # Review and approve this exact SQL first.
with connector_engine.begin() as connection:
    for statement in state_store_plan.statements:
        connection.exec_driver_sql(statement)
```

The plan is secret-free, idempotent, and serialized by a transaction-scoped
PostgreSQL advisory lock. It creates only an empty `etl` schema when absent and
checks that the login has both `USAGE` and `CREATE` on it. It does not run
Feldera's state-store migrations. Run `validate_logical_replication()` for
every source after this setup. The connector login still needs database-level
`CREATE`, because Feldera 0.324 always executes `CREATE SCHEMA IF NOT EXISTS
etl` before its own migrations even when the schema already exists.

A typical application then declares or reflects a SQLAlchemy table, binds one
PostgreSQL CDC connector, compiles an allowlisted materialized view, and mounts
the read-only FastAPI service:

```python
import os

import sqlalchemy as sa
from fastapi import FastAPI

from pgviewkit import (
    FelderaBackend,
    MaterializedView,
    PGViewService,
    PipelineSpec,
    PostgresCDCConfig,
    compile_pipeline,
    create_lifespan,
    create_router,
    register_table,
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
source = register_table(
    orders,
    require_primary_key=True,
).to_source_table(
    connector=cdc.to_connector_config(name="orders_cdc"),
)
program = compile_pipeline(
    PipelineSpec(
        name="orders_api",
        sources=(source,),
        views=(
            MaterializedView(
                name="orders_by_customer",
                query=(
                    "SELECT customer_id, COUNT(*) AS order_count FROM orders GROUP BY customer_id"
                ),
                primary_key=("customer_id",),
            ),
        ),
    )
)
backend = FelderaBackend(
    os.environ["FELDERA_URL"],
    api_key=os.getenv("FELDERA_API_KEY"),
    build_id=os.environ["FELDERA_BUILD_ID"],
    platform=os.environ["FELDERA_PLATFORM"],
    image_digest=os.getenv("FELDERA_IMAGE_DIGEST"),
)
service = PGViewService(
    backend,
    program,
    view_names={"orders_by_customer"},
)
app = FastAPI(lifespan=create_lifespan(service, require_ready=True))
app.include_router(create_router(service))
```

This example compiles the exact program served by the API; it does not deploy
or start it. Use the controller workflow below from one operator process, then
start the admitted pipeline before starting FastAPI. The lifespan hook only
checks readiness. The default router exposes health/readiness, the view
allowlist, keyset-paginated snapshots, SSE, and WebSocket change streams under
`/pgviewkit`; it exposes no deployment or write route.

### Declarative native-PostgreSQL facade

Version `0.3.0a1` adds one high-level composition path without replacing the
lower-level compiler, controller, service, or FastAPI APIs:

- `NativePostgresSourceBinding` binds either a declared SQLAlchemy table/model
  or a live reflected PostgreSQL relation to exactly one native
  `postgres_cdc_input` connector.
- `NativePostgresPipeline` owns the immutable source and materialized-view
  declaration.
- `NativePostgresPipeline.plan()` reflects, compiles, probes capability, runs
  read-only PostgreSQL preflight, and returns a `NativePostgresPlan`. Its
  `NativePostgresPreparationReport` is safe to serialize: it contains stable
  blocker codes, structural source contracts, operator-safe source-contract and
  runtime-identity fingerprints, preflight check codes, and reviewable setup SQL
  plus `resnapshot_required`/`resnapshot_acknowledged` flags. It has no
  `program_hash` or `spec_hash` attribute; its in-process source-schema and
  strict-preflight fingerprints are excluded from public serialization, as are connector URIs, credentials, TLS
  material, compiled SQL, row data, cursors, and raw exceptions.
- `NativePostgresPipeline.prepare()` accepts an explicit existing controller
  lock, global PostgreSQL deployment ledger, application-owned deployment
  identity key, and independent cursor signing key, and returns
  `PreparedNativePostgresPipeline`. Its
  `.service` is the existing `PGViewService`; `.inspect()` is advisory and
  read-only; `.reset_for_resnapshot()`, `.apply()`, and `.decommission()` use
  the existing `DeploymentController`; and `.status()`, `.start()`, `.pause()`,
  `.resume()`, and `.shutdown()` expose its fenced lifecycle operations.
  When `prepare()` derives the default reader from a
  `PostgresDeploymentLedger`, it forwards that ledger's exact connectable,
  schema, logical table, and custom ownership table; inspection cannot silently
  fall back to the default ownership table.

Planning only **returns** publication/replica-identity and state-store setup
statements. The optional truncate guard remains a separate output-only helper.
Neither path executes setup DDL, creates a ledger, takes the deployment lock,
mutates Feldera, or starts a pipeline. The operator must review and execute
approved setup SQL separately.

The facade treats every generation greater than one as a conservative
replacement/resnapshot boundary. Direct `plan(..., generation=N)` and
`prepare(..., generation=N)` calls with `N > 1` fail closed unless the caller
passes `resnapshot_acknowledged=True`. That intent acknowledgement does not
prove a resnapshot completed, authorize deletion, or satisfy `apply()` or
`start()`. For a native-CDC upgrade the prepared target must call
`target.reset_for_resnapshot(prior=old, destructive_acknowledged=True)` while
the exact prior or pending-target backend is stopped. The returned opaque,
process-local `PostgresResnapshotToken` binds the prior and target pipeline
names, generations, keyed manifest/program identities, and complete physical
pipeline-ID sets. A domain-separated HMAC under the deployment-identity key
authenticates every binding plus the prior compiled program's name and hashes.
Validation reconstructs that program and recomputes its keyed identity, so even
an `object.__setattr__` bypass of nominal immutability cannot retarget the token.
That matching authenticated token is required by both target `apply()` and
generation-greater-than-one `start()`. Every start also independently requires
`resnapshot_acknowledged=True`.
An uncertain start response is retryable without guessing: each retry first
revalidates the acknowledgement, exact target-bound token when required,
ledger, keyed backend identity, immutable Feldera UUIDv7, exact monotonic core
version, and requested target state. If the backend is
already exactly `running` for normal start or `paused` for start-paused, it
returns `LifecycleResult(changed=False)` without reissuing start or demanding
that connector state still be pristine. Any start that would actually mutate
the backend must prove the exact target connector state clean immediately
before that mutation.
At the adapter layer, a usable exact lifecycle target is always idempotent:
start/resume at `running`, start-paused/pause at `paused`, and shutdown at
`stopped` return `changed=False` without repeating the SDK mutation.

The reset deletes only the prior generation's exact connector state. When a
physical ID exists in both generations, it deliberately uses the target
credentials to reach it. A changed target identity is never deleted
implicitly—it must already be clean. Replication-slot drops are
nontransactional, so a later failure can leave slots dropped while ETL rows
roll back; keep the backend stopped and retry the same exact reset. The retry is
idempotent and returns a fresh token.

Reset is external PostgreSQL mutation and precedes any durable ledger
transition. There is currently no durable `resetting`/`decommissioning` phase.
A crash after reset but before target apply, backend deletion, or tombstone
commit therefore leaves the old ledger admission and exact stopped backend
intact; prepared status can still verify that tuple even though connector
state is gone. Snapshot/query/subscription execution independently requires a
serving state, so the stopped backend fails closed before the SDK data callback
is invoked. Keep it stopped and retry the exact reset/transition or
decommission. This window is an explicit production blocker until a durable
transition phase poisons ordinary read admission, even though stopped-state
data access is already rejected.

First generation is special: `apply()` accepts only generation one and requires
every target connector identity to be clean. If backend creation succeeded but
the first ledger commit did not, an exact stopped target program is evidence
only. Retry resubmits the complete desired body with an exact PUT and commits
only the UUIDv7/core-version pair from that attempt's direct causal response;
it never adopts a prior observation as authority. Any other untracked backend
is rejected. After a
Community forced stop, DBSP storage is gone while PostgreSQL ETL rows and slots
can remain. A boolean-only restart is therefore refused until
`reset_for_resnapshot(destructive_acknowledged=True)` verifies a full reset.

```python
from fastapi import FastAPI

from pgviewkit import (
    DeploymentDisposition,
    MaterializedView,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    PostgresCDCConfig,
    create_router,
)

cdc = PostgresCDCConfig(
    uri=os.environ["PGVIEWKIT_SOURCE_URI"],
    publication="pgviewkit_orders",
    source_table="public.orders",
)
definition = NativePostgresPipeline(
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

# This phase is read-only. Retain the plan itself as secret-bearing; only its
# report is intended for logs, JSON, review systems, or operator UIs.
plan = definition.plan(
    backend,
    generation=1,
    runtime_identity=expected_runtime,
    sdk_version=expected_sdk_version,
    alpha_accepted=True,
    postgres_connection_resolver=lambda _config: connector_engine,
)
print(plan.report.model_dump(mode="json"))

prepared = definition.prepare(
    backend,
    controller_lock,
    deployment_ledger,
    generation=1,
    runtime_identity=expected_runtime,
    sdk_version=expected_sdk_version,
    alpha_accepted=True,
    postgres_connection_resolver=lambda _config: connector_engine,
    # Inject the same secret in every FastAPI worker. It must contain at least
    # 32 bytes and should come from the application's secret manager.
    cursor_signing_key=os.environ["PGVIEWKIT_CURSOR_SIGNING_KEY"].encode(),
    # A distinct >=32-byte key authenticates durable/backend deployment
    # identities. Every controller for this deployment domain must share it.
    deployment_identity_key=os.environ["PGVIEWKIT_DEPLOYMENT_IDENTITY_KEY"].encode(),
)
inspection = prepared.inspect()
if inspection.disposition is DeploymentDisposition.APPLY:
    prepared.apply()
    prepared.start(resnapshot_acknowledged=True)

service = prepared.service
# Optional: exposes read-only GET /pgviewkit/deployment in addition to the
# existing health, view, keyset-snapshot, SSE, and WebSocket routes.
app = FastAPI()
app.include_router(create_router(service, inspection_provider=prepared.inspect))
```

### Native async SQLAlchemy path

The declarative facade also has a strict async surface:
`await definition.plan_async(...)` and
`await definition.prepare_async(...)` return the same plan/report contract and
an `AsyncPreparedNativePostgresPipeline`, respectively. The prepared facade's
`inspect()`, `apply()`, `reset_for_resnapshot()`, `status()`, `start()`,
`pause()`, `resume()`, `shutdown()`, and `decommission()` methods are all
awaitable. Its `service` is the same async `PGViewService` used by FastAPI.

```python
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from pgviewkit import (
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
    create_lifespan,
    create_router,
)

async_engine = create_async_engine(
    os.environ["PGVIEWKIT_ASYNC_DATABASE_URL"],  # for example postgresql+psycopg://...
    pool_pre_ping=True,
)


async def resolve_source(_config: PostgresCDCConfig) -> AsyncEngine:
    return async_engine


# Run this orchestration in an operator command or other controlled task, never
# in a public request handler. The reviewed lock/ledger setup migration has
# already been applied.
async_lock = AsyncPostgresAdvisoryLock(async_engine)
async_ledger = AsyncPostgresDeploymentLedger(async_engine)
prepared_async = await definition.prepare_async(
    backend,
    async_lock,
    async_ledger,
    generation=1,
    runtime_identity=expected_runtime,
    sdk_version=expected_sdk_version,
    alpha_accepted=True,
    postgres_connection_resolver=resolve_source,
    cursor_signing_key=os.environ["PGVIEWKIT_CURSOR_SIGNING_KEY"].encode(),
    deployment_identity_key=os.environ["PGVIEWKIT_DEPLOYMENT_IDENTITY_KEY"].encode(),
)
if (await prepared_async.inspect()).disposition is DeploymentDisposition.APPLY:
    await prepared_async.apply()
    await prepared_async.start(resnapshot_acknowledged=True)

# FastAPI gets only the already-prepared read surface. Its lifespan performs
# readiness and deterministic service shutdown; it does not deploy a pipeline.
app = FastAPI(
    lifespan=create_lifespan(prepared_async.service, require_ready=True),
)
app.include_router(
    create_router(
        prepared_async.service,
        async_inspection_provider=prepared_async.inspect,
    )
)
```

The resolver must itself be an `async def` callable and must resolve every
source to a SQLAlchemy `AsyncEngine` or `AsyncConnection`. A synchronous
resolver, synchronous engine/connection, sync lock or ledger, or async resolver
that returns a synchronous connectable is rejected before external reads or
mutation. Reflection and strict preflight for one source are awaited on the
same async connection. PostgreSQL lock, ledger, inspection, state-reset, and
cleanup calls are likewise awaited directly on the event-loop task; they are
never hidden behind `AsyncEngine.sync_engine` or a worker thread. The
implementation only inspects engine/pool object identity exposed by
`sync_engine` to detect an unsafe alias; it never executes database work
through that synchronous facade.

Only synchronous Feldera SDK/data callbacks and explicitly isolated CPU-only
work may enter the bounded worker island. Waiting for worker capacity is
cancellable. Once a synchronous call has been dispatched, cancellation waits
for that worker to stop before releasing capacity. Once a controller mutation
has acquired its lock, direct `asyncio.Task.cancel()` or AnyIO cancellation is
deferred until backend work, durable reconciliation, transaction cleanup, and
unlock have finished. The caller still receives cancellation, but the mutation
may already have committed; retry the exact idempotent operation to observe and
reconcile the result. Repeated cancellation never abandons a live worker or a
database session with uncertain ownership.

Async connectables retain exact ownership and session-affinity rules:

| Supplied connectable | PgViewKit ownership and transaction behavior |
|---|---|
| `AsyncEngine` | The application owns the engine and must dispose it. PgViewKit owns only its temporary checkouts and closes them after shielded cleanup. |
| `AsyncConnection` used for planning or read-only inspection | The application owns and closes it. PgViewKit preserves a pre-existing caller transaction; if it created only an implicit read transaction, it rolls that transaction back and returns the connection open. |
| `AsyncConnection` used for lock, ledger, or reset mutation | It must be open and idle. A caller-owned active transaction is rejected. PgViewKit may commit or roll back only the transaction it starts and returns the borrowed connection open and idle. |
| Exact same object supplied to lock, ledger, and resolver | The controller fuses ledger, schema, and preflight work onto the advisory-lock session. With serial use, `pool_size=1, max_overflow=0` is supported and no nested second checkout occurs. |
| Different lock/ledger objects, or source/control objects, sharing one `AsyncEngine` or pool | Rejected before I/O: these aliases cannot safely prove that work will fuse onto the lock-owning session. Use the exact shared `AsyncEngine`/`AsyncConnection`, or genuinely independent connectables and size their pools for separate sessions. |

A size-one pool is a deadlock-safety result for one fused operation, not extra
throughput: independent concurrent operations still need their own checkout and
therefore serialize or meet the configured pool timeout. PgViewKit never
disposes a caller's engine, closes a borrowed connection, or closes the
caller-owned Feldera backend.

`PGViewService` has a monotonic `OPEN -> DRAINING -> CLOSED` lifecycle. `OPEN`
admits work. `drain()` moves to `DRAINING`, rejects every new unary call and
subscription, signals active subscriptions, and waits for already-admitted
work, but deliberately remains `DRAINING`. `aclose()` performs the same drain,
then waits for unary workers, blocking subscription workers, iterator cleanup,
and observer completion before entering `CLOSED`. A timeout leaves the service
in `DRAINING`; release the blocked resource and call `aclose()` again. Calls
are idempotent and never reopen the service or close caller-owned
backend/database resources.

A yielded async subscription is suspended in consumer-owned code while still
holding its lifetime admission and concurrency permit. Service shutdown can set
its stop signal, but cannot execute that suspended generator frame on the
consumer's behalf. The consumer must resume it or call the iterator's
`aclose()`—normally in `finally`—before `service.aclose()` can finish. The
semaphore-backed lifetime permit intentionally allows a different task to
resume or close the iterator. A blocked synchronous SDK `next()`/`close()` is
not abandoned on cancellation, so finite Feldera transport and subscription
timeouts remain required.

The async facade does not introduce Kafka, Debezium, or a polling bridge. Its
only data-ingress path remains the declared native PostgreSQL
`postgres_cdc_input` connector. Awaitable deployment APIs are operator
orchestration primitives; FastAPI continues to expose read-only status,
inspection, snapshot, SSE, and WebSocket routes, never apply, lifecycle, reset,
or decommission endpoints.

`inspect()` returns point-in-time reconciliation advice with disposition
`APPLY`, `NOOP`, `BLOCKED`, `DRIFT`, `STALE`, or `CONFLICT` and stable reason
codes. It deliberately reports connector cursor, lag, and snapshot progress as
unknown (`None`): this release has no trustworthy API for those facts.
Inspection is not a capability token and never authorizes mutation. Even after
an `APPLY` result, `.apply()` acquires the existing controller lock and
re-observes runtime identity/capability, live source schema, complete
PostgreSQL preflight, the logical ledger row, its exact sorted physical-ID
ownership claims, and backend state before any mutation. Missing, orphaned, or
mismatched claims reconcile as `DRIFT` with stable reason
`CDC_OWNERSHIP_DRIFT`. A stale inspection therefore cannot bypass apply-time
checks.

Source contracts are separately available through
`compile_source_contracts()` and `diff_source_contracts()`. The diff is
deterministic, never guesses renames, never includes credentials or default
expressions, and classifies the minimum action as `IDENTICAL`, `RECOMPILE`, or
`REBUILD_RESNAPSHOT`. Every non-identical diff requires a newer deployment
generation. Each contract includes a SHA-256 fingerprint of the effective
PostgreSQL host/port without retaining endpoint text. `ENDPOINT_CHANGED`,
source/column removal; relation, connector, publication, or materialization
rebinding; type/nullability/key changes; and column or primary-key reordering
require rebuild/resnapshot. Additions require explicit recompile and a newer
generation. A column contract records only `has_default`; a change between
default-present and default-absent is `RECOMPILE`, while a change from one
expression to another cannot be detected when both have a default. SQLAlchemy
registration and live reflection intentionally omit server defaults because CDC
emits PostgreSQL's materialized value, so the declarative live facade does not
claim to detect server-default drift.

Feldera `0.324.0` derives each physical Supabase ETL identity as unsigned
XXH3-64 over
`host:port/database + NUL + publication + NUL + normalized_source_table`.
User, password, role, TLS, and URI scheme are not inputs. PgViewKit reproduces
that formula exactly and rejects duplicate IDs within a state transaction,
facade, manifest, or ledger admission. The accepted URI syntax is deliberately
smaller than general PostgreSQL URL syntax: lower-case `postgres` or
`postgresql`, unescaped ASCII user information and one database path segment,
lower-case canonical ASCII DNS or canonical four-part decimal IPv4, and a
canonical decimal port. Queries, fragments, IPv6, Unicode/IDN hosts, percent
escapes, dot paths, abbreviated IPv4, integer-form IPv4, numeric final DNS
labels, and leading-zero ports are rejected. This prevents Python and the
pinned Rust URL parser from disagreeing about the bytes used for state
ownership or deletion.

That endpoint/name-derived physical ID is not sufficient source identity.
Strict preflight also observes the PostgreSQL `system_identifier`, current
`timeline_id`, database OID, source-table OID, and publication OID. All five
positive integers are mandatory, secret-free, fingerprint-bound into immutable
manifest evidence, and authenticated by the keyed manifest identity. The
connector login must be able to execute `pg_control_system()` and
`pg_control_checkpoint()`; unavailable identity fails admission. Apply,
reset-for-resnapshot, start, resume, and decommission re-observe the complete
preflight identity inside the exclusive fence before backend or destructive
connector-state mutation. DNS retargeting, failover, restore, or named-object
replacement that changes any bound value therefore fails closed rather than
resetting or consuming from an unrecognized source.

The validator does this with a read-only privilege probe followed by a
read-only catalog/identity query. Its five stable mandatory identity checks are
`control_system_identity`, `control_checkpoint_identity`,
`database_oid_identity`, `source_table_oid_identity`, and
`publication_oid_identity`; a privilege change between the two queries also
fails closed.

Physical ownership is a global PostgreSQL compare-and-set, not merely a
pipeline-name lock. The reviewed `PostgresDeploymentLedger` migration creates
`pgviewkit_control.deployment_ledger` and
`pgviewkit_control.cdc_source_ownership`. Every controller that could address
overlapping sources MUST share that same database, schema, and pair of tables;
separate ledgers make the guarantee false. Admission locks the logical row and
the union of old and target physical IDs, rejects a foreign owner, and commits
the manifest plus ownership changes only after backend success. Successful
decommission resets connector state, deletes the exact stopped backend and
storage, releases physical IDs, and leaves the pipeline name permanently
tombstoned. A decommission retry may observe the backend already absent, but
must still hold the exact prior ledger admission. Because a database commit can
succeed even when the client receives an error, retry also recognizes only the
exact ownership-free tombstone paired with an absent backend as completed.
An active exact admission is completed idempotently; a mismatched row,
ownership claim, or backend beside a tombstone is drift.

`DeploymentManifest.create()` and the facade's `prepare()` also require an
application-owned `deployment_identity_key: bytes` of at least 32 bytes,
distinct from the cursor key. Domain-separated HMAC-SHA256 derives a
`program_identity` from the pipeline name and internal compiled-program hash,
then a `manifest_identity` from the complete manifest. Only these keyed
identities cross the trust boundary: Feldera tags, durable ledger rows,
resnapshot tokens, inspections, and deployment results never contain the raw
secret-derived compiler/manifest hashes. Every controller that must agree about
a deployment must use the same key. A wrong or rotated key fails manifest
authentication and reconciliation closed; rotation requires an explicit
migration or decommission/recreate procedure, not an in-place fallback.
`DeploymentResult.deployment_identity` is the keyed program identity. The
manifest compatibility property `manifest_hash` likewise aliases only the
keyed manifest identity; neither name exposes a raw compiler digest.
Every successful apply also returns the immutable Feldera pipeline UUIDv7 and
positive monotonic core version obtained from the direct response to the exact
desired-body PUT. The logical ledger stores that pair with the generation.
Rows created before these columns were populated are untrusted and fail every
read, lifecycle, reset, decommission, no-op, and higher-generation admission;
they require an explicit operator maintenance migration/reset that establishes
a fresh trusted row. PgViewKit never guesses or automatically upgrades them.

Prepared status/query/subscription operations use short shared advisory leases
to verify the exact ledger generation, manifest, physical-ID ownership, backend
program, immutable UUIDv7, exact core version, and state. Mutations take the
exclusive counterpart. A snapshot query
and subscription constructor are fenced individually. Each subscription
`next()` instead has a fenced exact-`RUNNING` probe before the read, releases
that lease before the SDK can block on its HTTP socket, and performs another
fenced exact-`RUNNING` probe after a batch returns. A lifecycle mutation may
therefore proceed while the network read is blocked; if it wins, the post-read
probe fails and the stale batch is discarded before it can be yielded. Closing
the iterator is not fenced, and no lease spans an entire async stream or
multipage scan.
When the built-in PostgreSQL lock and ledger use the same SQLAlchemy
connectable object, ledger verification reuses the lock-owning session. Each
concurrent prepared read therefore consumes one checkout rather than
self-blocking while trying to acquire a second connection.
Snapshots may be served while `running` or `paused`; subscriptions require
`running` before response headers and at both boundaries of every iterator
advance, including when using the backend adapter directly. The SDK client's
connection and read timeouts must both be finite positive numbers; the defaults
are 10 and 30 seconds respectively. A per-subscription timeout is additional
and does not weaken those mandatory transport bounds.
Prepared snapshot/query results are also buffered until post-callback backend
verification confirms the exact executable content and a concrete `running` or
`paused` state; an out-of-band stop or content patch discards the result.
If generation changes between calls, an old worker fails closed. FastAPI maps
that to HTTP 503 before response headers; an already-open SSE stream emits one
terminal redacted error and an already-open WebSocket closes with code 1011.
Cursor envelopes are HMAC-SHA256 signed and bind version, namespace, view,
ordered keys, and typed values. Prepared services namespace cursors by
`pipeline_name + NUL + generation`; all workers must receive the same injected
key of at least 32 bytes. Key rotation invalidates old signatures, and a new
generation rejects an old cursor even when the key is unchanged. Keyset cursors
do not create cross-request snapshot isolation.

An optional `OperationObserver` receives one field-bounded completion event from
planning (`PREPARE`), inspection, apply, reset-for-resnapshot, decommission, and
each prepared lifecycle method.
The same observer is installed on `prepared.service`: asynchronous status and
readiness checks emit `STATUS`, snapshots emit `QUERY`, and each subscription
emits `SUBSCRIBE` when its complete stream lifetime succeeds, fails, or is
cancelled. FastAPI therefore inherits observation for its read-only service
paths, but still exposes no lifecycle mutation route. Events contain stable
action/outcome/state/disposition/reason values, duration, optional generation,
and an optional runtime-identity fingerprint only. Delivery is synchronous and
inline: an observer can delay the caller and subscription teardown, so it must
be nonblocking, return promptly, and offload export asynchronously within the
observer implementation. Exceptions raised by the callback, including
`BaseException` subclasses, are swallowed and cannot replace the operation's
result or original failure; this exception isolation is not latency or liveness
isolation.

## Compatibility and runtime admission

| Component or lane | Pinned/tested identity | Required alpha result |
|---|---|---|
| PgViewKit | `0.3.0a1` | Alpha; declarative facade and inspection are non-authoritative; production gate closed |
| Python | 3.11–3.13 | Unit/type checks pass |
| Feldera Python SDK | `0.324.0` | Adapter contract passes |
| Official Feldera negative lane | `0.324.0`; revision `79b56b76bc4f23b7d518ce5d48c6f5b21b269214`; image-index digest `sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`; resolved `linux/arm64` manifest `sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5` | Capability `UNSUPPORTED`; no mutation |
| One-patch CDC overlay positive lane | Same upstream version/revision and exact `linux/arm64` base; only the one-line classifier hunk from PR #6652 head `19b8d33…cd235`, with all durability/shutdown hunks excluded; build ID `pgviewkit-test-postgres-cdc-classifier-v1`; manifest `sha256:129d28cd…bd6d3` | Local attested run passed capability `VERIFIED` and the complete 11-table, 198-row micro-Chinook E2E; test-only and production-ineligible |
| PostgreSQL | 17.5; separately acknowledged disposable database with matching pre-existing sentinel | Reflection/preflight/CRUD and positive-lane oracle pass |
| Quint | 0.32.0 | Parse, typecheck, deterministic tests, and invariant simulation pass |

The overlay patch budget is exactly one semantic Feldera source change: add
`TransportConfig::PostgresCdcInput(_)` to pipeline-manager's input-direction
classifier. A second semantic Feldera patch, an unrecorded base/toolchain
change, a platform mismatch, or missing provenance stops the positive lane
instead of expanding the private fork.

`FelderaBackend.capabilities()` calls Feldera's non-mutating
`validate_program` endpoint with a minimal `postgres_cdc_input` program. The
result is narrowly scoped evidence that this endpoint can generate the input
connector: it does not prove full Rust compilation, pipeline creation/start,
or PostgreSQL connectivity. The result is `verified`, `unsupported`, or
`unknown`; only `verified` admits a native-CDC deployment. `unknown`
deliberately fails closed. Authentication
failure is kept distinct: the controller raises `BackendAuthenticationError`
with stable code `PGVK_RUNTIME_AUTH_FAILED`, rather than relabeling bad
credentials as capability uncertainty. The report also captures the server
version and revision plus required executable `build_id` and normalized
`platform`; an operator-supplied image digest remains optional in the general
API and mandatory in both pinned container conformance lanes:

```python
from pgviewkit import FelderaBackend

backend = FelderaBackend(
    "http://127.0.0.1:58080",
    build_id="feldera-official-0.324.0-arm64",
    platform="linux/arm64",
    image_digest="sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48",
)
report = backend.capabilities()
print(report.model_dump(mode="json"))
```

Every deployment manifest binds an exact server version, source revision,
executable build ID, and platform plus an optional expected image digest. The
stock and overlay runtimes deliberately share the upstream version/revision and
`linux/arm64` platform but have different build IDs; they are never the same
runtime identity. The deployment controller always compares the four required
fields exactly. It compares the observed digest only when the manifest supplied
an expected digest; an omitted expectation is a deliberate digest wildcard, not
a requirement that the runtime omit its observed digest. Build ID, platform,
and digest are operator/build-system evidence: PgViewKit does not inspect a
remote registry, verify a signature or SBOM, or remotely attest the process
behind a URL.

For manifests that contain native PostgreSQL CDC, the controller additionally
performs the capability check automatically. It raises
`UnsupportedRuntimeCapabilityError` with stable code
`PGVK_RUNTIME_CAPABILITY_MISSING` before taking the deployment lock or invoking
Feldera pipeline creation.

## Package workflow

The supported boundary is deliberately narrow:

1. reflect or register selected SQLAlchemy tables with strict PostgreSQL→Feldera
   type mapping, rejecting generated source columns;
2. generate reviewable PostgreSQL publication/replica-identity setup and the
   one-time `generate_postgres_state_store_setup()` plan;
3. as the exact connector login, review and execute the state-store plan once
   per source database before starting any of its CDC connectors; the
   advisory-locked, idempotent SQL creates only an empty `etl` schema and checks
   `USAGE, CREATE`, while Feldera remains the owner of every upstream migration;
4. run a single read-only preflight for WAL, role, publication, table, RLS,
   capacity, and connector-owned `etl` state-store DDL requirements, then bind
   its secret-free successful evidence into the immutable manifest;
5. compile explicit Feldera SQL, immutable relation provenance and connector
   metadata, and a secret-free source-schema fingerprint that covers the
   Feldera source name and PostgreSQL database/schema/table identity as well as
   columns and keys; v1 deployment admits only structured sources with exactly
   one uniquely named `postgres_cdc_input` connector each, and no view/output
   connector or raw/prelude/epilogue SQL escape hatch;
6. create the shared controller ledger and physical-ownership table through a
   reviewed migration, explicitly accept the alpha gate, then validate and
   compare-and-set an immutable generation under an exclusive PostgreSQL
   advisory lease; all potentially overlapping controllers use this same
   ledger; immediately before synchronous create-or-replace, the controller
   re-inspects the source schema, reruns `validate_logical_replication()` through
   a trusted connection resolver, and rejects drift or a failed/mismatched
   preflight before ledger admission;
7. expose allowlisted materialized-view snapshots with deterministic keyset
   cursors and best-effort change streams through a stateless FastAPI service.

Pipeline deployment is never a FastAPI-worker lifespan side effect. Connector
configuration and compiled SQL contain the injected PostgreSQL URI, so they must
be handled as secrets. Generated PostgreSQL setup plans, validation reports, and
public validation errors are credential-free/redacted.

Controller construction is deliberately explicit. The inspector must re-reflect
the live source tables and compute their normalized fingerprint; returning the
manifest's cached value is not an inspection:

```python
from pgviewkit import (
    DeploymentController,
    DeploymentManifest,
    PostgresPreflightEvidence,
    source_schema_fingerprint,
)

# Each binding was used to construct compiled_program. validation_report came
# directly from validate_logical_replication(engine, cdc, raise_on_error=True).
# The application retains connector order and names.
bindings = (
    (source_name, connector_name, cdc, validation_report),
    # ...
)


def inspect_live_schema(_manifest: DeploymentManifest) -> str:
    sources = tuple(
        reflect_source_now(source_name).to_source_table(
            # Reattaching the declared connector makes database/schema/table
            # part of the fingerprint; URI passwords are never hashed.
            connector=cdc.to_connector_config(name=connector_name)
        )
        for source_name, connector_name, cdc, _report in bindings
    )
    return source_schema_fingerprint(sources)


preflight_evidence = tuple(
    PostgresPreflightEvidence.from_report(
        source_name=source_name,
        connector_name=connector_name,
        config=cdc,
        report=report,
    )
    for source_name, connector_name, cdc, report in bindings
)
deployment_identity_key = os.environ["PGVIEWKIT_DEPLOYMENT_IDENTITY_KEY"].encode()
manifest = DeploymentManifest.create(
    deployment_identity_key=deployment_identity_key,
    generation=1,
    program=compiled_program,
    runtime_identity=expected_runtime,
    sdk_version=expected_sdk_version,
    alpha_accepted=True,
    postgres_preflight_evidence=preflight_evidence,
)
controller = DeploymentController(
    backend,
    controller_lock,
    deployment_ledger,
    expected_sdk_version=expected_sdk_version,
    deployment_identity_key=deployment_identity_key,
    source_schema_inspector=inspect_live_schema,
    # This resolver supplies a trusted connection, not a caller-authored
    # report. The controller invokes the package validator itself.
    postgres_preflight_connection_resolver=lambda _cdc: engine,
)
controller.apply(manifest, replace=True, wait=True)
```

`PostgresAdvisoryLock` holds one session connection for the whole fenced
operation. Built-in prepared reads reuse that same connection for built-in
ledger verification only when both components share the identical connectable;
one read then needs one pool checkout. Concurrent reads still need one checkout
each. Distinct lock and ledger connectables retain separate pool ownership.
Mutation paths can additionally open inspector, preflight, connector-state,
and ledger connections while the exclusive lock session remains held; size or
separate those pools for the application's actual concurrency. Apply, start,
resume, and reset-for-resnapshot re-observe live runtime identity and native
CDC capability as the first work inside the exclusive fence. Acquisition or
release failures make the session's advisory-lock state uncertain, so
PgViewKit invalidates that connection before it can return to the pool.
Invalidation and unlock failures never mask an exception already raised by the
controlled operation.

Prepared status, readiness, snapshot, and subscription checks are control-plane
fences, not continuous source-freshness proofs. They verify the exact durable
generation, keyed identities, physical ownership, and backend serving state,
but they do not re-reflect PostgreSQL catalogs or rerun publication/preflight
checks on every read or iterator advance. They prove neither source stability
nor connector continuity, catch-up, snapshot completion, or freshness. An
out-of-band table, publication, ownership, or privilege change while a pipeline
is running can therefore make the maintained view stale before readiness
changes. Inspection is point-in-time and non-authoritative: a source/runtime/
preflight mismatch is `BLOCKED` (`SCHEMA_DRIFT` or `PREFLIGHT_DRIFT`), whereas
durable ledger/backend/physical-ownership disagreement is `DRIFT`. The next
explicit plan/apply/reset/start/resume inspection or a backend failure may
expose the change. A known or suspected source-contract violation invalidates
reads: pause or shut down the pipeline, reconcile it with the operator, and
perform a full resnapshot unless continuity is independently proven. Alpha
operators that need prompt detection must schedule inspection and use an
independent freshness monitor; v1 deliberately performs no per-read source
validation. Continuous drift/freshness detection remains a production blocker.

V1 controller deployment rejects every raw `SourceTable.ddl` or
`MaterializedView.ddl`, every `prelude_sql`/`epilogue_sql` escape hatch, and
every view/output connector. This is decided from immutable compiler
provenance, not SQL substring recognition. Each structured source must bind
exactly one uniquely named connector whose transport is exactly
`postgres_cdc_input`; duplicate names/bindings, missing/additional connectors,
and mixed transports fail manifest construction. Generic compilation may still
render these broader forms, but the v1 deployment boundary remains closed.

Structured native sources also require independent
`postgres_source_schema`/`postgres_source_table` fields. SQLAlchemy registration
fills them when the table has an explicit schema; manual `SourceTable`
construction must set them explicitly. Compilation rejects a CDC
`source_table` that differs from that registered relation, so reflecting one
same-shaped table and attaching another table's connector cannot satisfy the
drift fence.

For every structured native connector, the manifest requires exactly one
successful `PostgresPreflightEvidence` in compiled connector order. The
keyed `manifest_identity` authenticates the complete evidence, including its
connector-identity and report SHA-256 fingerprints. Apply repeats all mandatory catalog checks while
holding controller ownership and before opening the generation-ledger
transaction. The connection resolver is infrastructure trust: it must return a
real connection to the source selected by the supplied `PostgresCDCConfig`;
the package does not accept a validator/report callback that could manufacture
success. A dedicated publication must be an explicit one-table publication,
not `FOR ALL TABLES`, and have zero `pg_publication_namespace` memberships;
PostgreSQL 15+ `FOR TABLES IN SCHEMA` is rejected even when it currently
expands to one table.

An exact generation/manifest ledger hit is not sufficient for an idempotent
success. Feldera deployments carry the exact 64-hex keyed
`program_identity` as two versioned, 46-character tags:
`pgviewkit.di1.<first-32-hex>` and
`pgviewkit.di2.<last-32-hex>`. Before returning `applied=false`, the controller
requires the pipeline to exist in a usable non-error state, exactly one valid
part of each version, and the reconstructed value to equal the candidate
`program_identity`. Those tags are replayable hints, not proof of deployed
content. Every backend admission and inspection also performs one live
observation and compares the executable SQL, Rust UDF, UDF TOML, compilation
profile/configuration, and runtime configuration with the immutable
`CompiledProgram`; prepared data callbacks repeat that content check after the
callback. PgViewKit locally derives the complete normalized Feldera 0.324
`runtime_config`, including pinned defaults, and submits that full object
explicitly. The live runtime root must then compare by exact equality: no
additional, missing, or changed default is admitted. Program configuration is
also exact over the pinned root: `cache=true`, the selected profile,
`runtime_version=null`, and `use_platform_compiler=false`, with no extra key.
The same atomic observation returns the immutable pipeline UUIDv7 and monotonic
core version, which must equal the durable pair. Thus tag-stable content drift,
delete/recreate with identical content, and mutate/restore ABA are all drift. A
deleted, failed,
unavailable, untagged, malformed, duplicate, mismatched, or content-drifted
backend raises redacted `ControllerDriftError`; the controller never silently
recreates or replaces it on the no-apply path. Environment settings that make
the SDK builder select a non-null `runtime_version` or enable
`use_platform_compiler` are rejected because they change compiler inputs
outside the authenticated program.

Feldera Community 0.324 rejects graceful `shutdown(force=False)` with HTTP 501
because checkpointing shutdown is enterprise-only; PgViewKit exposes this as
`UnsupportedRuntimeCapabilityError` and never silently substitutes a forced
stop. `shutdown(force=True)` makes no checkpoint. A later start may resume CDC
offsets while the prior DBSP materialized state is gone, so Community
stop/restart is not a correctness path. Use pause/write/resume when retained
state is required, and treat forced stop as terminal before deletion or an
explicit full reset. The prepared facade requires
`start(resnapshot_acknowledged=True)` on every start attempt and additionally
authenticates the exact target-bound token for generations above one. It proves
native connector state clean immediately before an actual stopped-to-target
mutation. An exact usable target plus exact ledger/keyed program identity is
instead an idempotent response-loss reconciliation and skips the now-expected
dirty-state check. The acknowledgement alone never authorizes a restart or
claims a retained checkpoint.

PostgreSQL CDC is the only v1 write path. `Backend` and `FelderaBackend` do not
expose Feldera HTTP ingress, preventing direct writes from racing the source of
truth.

`FelderaBackend.query()` is also intentionally not a general SQL console. It
accepts one bounded, ordered `SELECT *` over one materialized relation and only
while the pipeline is running or paused; comments, multiple statements,
subqueries/joins, mutations, `OFFSET`, aliases, and limits above the service
lookahead bound fail before the SDK is called. `PGViewService` supplies the
compiled-view allowlist and constructs the keyset predicate.

### JSON row wire contract

Python query and change-event models retain native database scalars. Their JSON,
FastAPI, SSE, and WebSocket representation is deterministic: every binary value
(`BYTEA`/`VARBINARY`, including binary values nested in arrays or JSON-like
objects) becomes
`{"$pgviewkit.binary.v1":"<padded RFC 4648 base64>"}`. For example,
`b"\x00\xff"` becomes `{"$pgviewkit.binary.v1":"AP8="}`. The
`$pgviewkit.binary.v1` property name is reserved at every object depth:
source JSON/JSONB objects containing that property, or a SQL column with that
exact name, fail closed instead of being mistaken for binary data. Timestamps, dates, times,
UUIDs, and finite decimals use precision-preserving string forms.
Non-finite floats or decimals, non-string object keys, reference cycles, and
unsupported scalar types fail model validation; they are never silently emitted
as JSON `null` or non-standard `NaN`/`Infinity`. A snapshot backend payload that
violates this contract returns redacted HTTP `502`
`PGVK_BACKEND_DATA_INVALID`; malformed client cursors remain HTTP `422`
`PGVK_INVALID_REQUEST`.

Public backend errors never retain the Feldera SDK exception as `__cause__` or
`__context__`. Their structured details are detached and recursively redact
credential-bearing mapping keys, PostgreSQL URI and libpq keyword DSNs,
authorization headers, and standalone bearer tokens, including credentials
embedded in otherwise ordinary diagnostic strings.
Facade planning/reflection/preflight failures and connector-reset failures
apply the same boundary: public exceptions retain no raw PostgreSQL driver
cause or context.
Controller advisory-lock and deployment-ledger driver lifecycle failures are
normalized the same way: only bounded redacted errors escape, with driver
causes/contexts detached. If the controlled operation is already raising,
unlock, rollback, connection-exit, or other cleanup failure cannot mask that
primary exception. The body error is re-raised with its original traceback,
cause, context, and suppress-context state; the later cleanup exception is the
one detached.

## Development and verification

Python 3.11–3.13, the tested PostgreSQL 17.5 image, Quint 0.32.0, `uv`, and
Podman with `podman compose` are required to reproduce the local full suite.
The supported local workflow is Podman-only.
The read-only preflight separately reports whether another PostgreSQL version
supports the required logical-publication features.

```console
uv sync --locked --all-extras --dev
make check
podman compose -f compose.e2e.yaml up -d --wait
make test-integration
make test-e2e
podman compose -f compose.e2e.yaml down --volumes
```

Release artifacts have one canonical build path:

```console
make release-build
```

That target fixes `SOURCE_DATE_EPOCH=1784937600`, uses the hashed isolated-build
dependency pins in `build-constraints.txt`, builds twice in clean output
directories, validates the complete wheel/sdist inventory, metadata, licenses,
tags, timestamps, and source bytes, then requires both builds to be byte-for-byte
identical. `build-constraints.in` is the human-edited input used to regenerate
the hashed constraints.

Alpha conformance is a paired gate:

1. the exact official image must return `UNSUPPORTED`, and the negative test
   must prove PgViewKit performs no pipeline or PostgreSQL mutation;
2. the one-patch test overlay must return `VERIFIED`, and the complete positive
   Chinook differential test must pass.

The stock profile still skips the positive scenario by construction. That skip
does not satisfy the paired gate; the attested overlay profile must run
separately and fails, rather than skips, on identity, provenance, capability, or
workload failure. Neither result opens the production gate.

The fail-closed build recipe and input provenance lock live in
[`tests/infra/feldera-0.324.0-cdc-classifier`](https://github.com/goodhamgupta/pgviewset/tree/main/tests/infra/feldera-0.324.0-cdc-classifier);
[`compose.verified-e2e.yaml`](https://github.com/goodhamgupta/pgviewset/blob/main/compose.verified-e2e.yaml)
is the disposable local
stack. The build refuses to run unless
`PGVIEWKIT_ENABLE_TEST_OVERLAY=1` is explicitly set and leaves the derived image
digest unset in the input lock until the local builder produces it.

Every overlay run must preserve an attestation containing the exact upstream
version/revision, base index and resolved platform-manifest digests, patch
PR-head provenance plus exact extracted-hunk content hash, build recipe/context
and toolchain identity, normalized `platform`, distinct `build_id`, final OCI
manifest digest, deterministic CycloneDX 1.6 SBOM, complete JUnit XML, and
in-toto attestation binding those evidence hashes. The exact upstream base has
an incomplete Cargo cache, so the
recipe declares one `cargo fetch --locked` network phase constrained by
`Cargo.lock` versions, checksums, and git revisions. Cargo is then invoked with
`--locked --offline`, but that flag applies only to Cargo dependency resolution:
the `postgresql_embedded 0.20.0` build script downloads the pinned PostgreSQL
15.13.0 ARM64 archive during compilation. The build requires exactly one staged
archive with SHA-256
`d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`.
The compile process therefore has a second disclosed network boundary and is
not hermetic or networkless. PgViewKit consumes the flat identity and
operator-supplied
digest; the external attestation is the evidence behind those values, not a
security guarantee made by this Python process.

The positive E2E database **and its explicitly named Feldera test pipeline** are
destructive targets. The database must be disposable: after admission the suite
resets the Chinook tables/publications and drops the connector-owned `etl` and
PgViewKit control schemas to eliminate stale state. Pipeline deletion and
database reset have separate, exact acknowledgements; accepting one does not
authorize the other.

Before opening the destructive database transaction, the positive profile reads
the pre-existing row
`pgviewkit_e2e_guard.database_sentinel('pgviewkit-verified-positive-v1')` and
constant-time compares its value with `PGVIEWKIT_E2E_DATABASE_SENTINEL`. The
test never creates that schema, table, or row. Missing, unreadable, malformed,
or mismatched evidence fails closed with values redacted. The supplied verified
Compose stack provisions its local token during first database initialization;
an external disposable target must be provisioned independently.

The suite also requires a unique, run-specific pipeline name, refuses to proceed
if that pipeline already exists, and deletes only that name and its runtime
storage during cleanup. Chinook tables, publications, `etl`, and
`pgviewkit_control` are fixed database objects, so positive runs against one
database MUST be serialized even though pipeline names are unique. The protected
workflow uses a non-cancelling concurrency group; external runners must provide
equivalent serialization. The supplied Compose database is the intended local
target. The official committed runtime is exercised explicitly with:

```console
make test-e2e-stock
```

Build and run the local positive overlay with the Podman-only wrapper:

```console
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper explicitly supplies both destructive acknowledgements and the
Compose-provisioned sentinel, verifies the local image identity and binary hash,
and tears down the disposable volumes unless
`PGVIEWKIT_KEEP_E2E_STACK=1` is set. Do not run it concurrently against the same
Compose project/database.

The test-only overlay uses build ID
`pgviewkit-test-postgres-cdc-classifier-v1` and platform `linux/arm64`. A
separately supplied runtime can run the positive profile only with an explicit,
complete expected identity:

```console
PGVIEWKIT_E2E_PROFILE=verified-positive \
PGVIEWKIT_E2E_FELDERA_URL=https://feldera.example \
PGVIEWKIT_E2E_DATABASE_URL=postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook \
PGVIEWKIT_E2E_SOURCE_URI=postgresql://pgviewkit:pgviewkit@postgres-reachable-from-feldera:5432/chinook \
PGVIEWKIT_E2E_EXPECTED_VERSION=0.324.0 \
PGVIEWKIT_E2E_EXPECTED_REVISION=exact-runtime-revision \
PGVIEWKIT_E2E_EXPECTED_BUILD_ID=pgviewkit-test-postgres-cdc-classifier-v1 \
PGVIEWKIT_E2E_EXPECTED_PLATFORM=linux/arm64 \
PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef \
PGVIEWKIT_E2E_PIPELINE_NAME=pgviewkit_chinook_cdc_e2e_my_unique_run \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME=DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE \
PGVIEWKIT_E2E_DATABASE_SENTINEL=independently-provisioned-opaque-token \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE=RESET_EXPLICIT_SENTINEL_DATABASE \
make test-e2e-verified
```

`PGVIEWKIT_E2E_DATABASE_URL` is used by the test runner;
`PGVIEWKIT_E2E_SOURCE_URI` is passed to the Feldera connector and therefore must
be reachable from the Feldera runtime, not merely from the host. Build ID,
platform, and digest are operator/build-system-declared expected identity, not
remote attestation. The positive profile fails rather than skipping if any
identity field or the capability probe does not match.
It also fails before mutation if either explicit acknowledgement is not exact,
the sentinel row/token does not match, or the run-specific pipeline name already
exists. The protected `Verified positive CDC gate` is a self-contained
`ubuntu-24.04-arm` Podman job: it provisions the disposable Compose database and
sentinel locally, derives a unique pipeline name from the workflow run, supplies
both exact acknowledgements only to the destructive step, and serializes all
runs that share the fixed database objects. After pytest succeeds, the overlay
runner generates and immediately verifies complete JUnit XML, a deterministic
CycloneDX 1.6 SBOM, and an in-toto attestation whose subject is the Podman OCI
manifest digest and whose predicate binds and revalidates the JUnit and SBOM
hashes; CI uploads those verified outputs. The gate is separate from ordinary
pull-request CI because its database is reset and the official stock runtime
cannot pass it.

The retained 2026-07-25 local runner completed in `216.38` seconds with one
passing positive test, one expected profile skip, 685 deselections, and one
third-party Starlette warning. The JUnit report records `tests=2`, `passed=1`,
`skipped=1`, `failures=0`, `errors=0`, and suite time `216.375` seconds. Its
SHA-256 is
`244a9c03b372f1aae66624c8f3daac5f229599292c7acb19db70340c82ce0ac7`,
the CycloneDX SHA-256 is
`873687bd84822aa4be783ce5571ecc175ec3b1d1c9e8518c5423d2dfd602fd12`,
and the attestation SHA-256 is
`5b709c7fe26eb33f7900fb572060aef9f11a342282976f4db189f4601a37f071`.
The attestation binds those results to manifest
`sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`,
auxiliary config
`sha256:2602eac16a8defdcf6c2f8c3a36fd2a6c2a58db3288dcbebafb984be1c4ed343`,
and pipeline-manager binary SHA-256
`967c24de72c6c5c5c3fd063b8a37294b45022e6a8f074532198f37f5caf95d3b`;
it explicitly records `production_eligible=false`.

Passing the overlay lane proves only that the exact attested test build can
compile and apply generation one; snapshot and incrementally update ten views;
preserve state across pause/write/resume; reject a boolean-only restart after a
terminal forced stop; reset all eleven connector identities; apply and start a
token-bound generation-two transition; expose the added
`album_track_summary` view; fence the old generation's FastAPI service; and
decommission generation two while releasing physical ownership and retaining
the name tombstone. It does not prove checkpointed stop/restart, upstream
support, production security or operability, other architectures,
cursor-barrier quiescence, exactly-once recovery, cross-table atomic visibility,
arbitrary SQL/datasets, or long-running scale.

The current micro-Chinook E2E definition drives the application control plane
through `plan_async()`, `prepare_async()`, the async PostgreSQL lock/ledger and
reader, every awaited lifecycle/reset/decommission operation, and FastAPI's
async inspection provider. Its synchronous SQLAlchemy connection is retained
only for destructive fixture provisioning, source mutations, and the
independent batch oracle. A separate live PostgreSQL integration lane repeats
the serial plan/apply/lifecycle/decommission surface with a size-one pool, once
through the exact shared `AsyncEngine` and once through a borrowed
`AsyncConnection`, and checks that no nested second checkout occurs. These
tests use native PostgreSQL CDC
directly; no Kafka or Debezium service is part of the workload. The retained
dated overlay evidence above describes the recorded run and is not silently
relabelled as evidence for test changes made afterward.

The committed Chinook fixture is derived deterministically from the MIT-licensed
Chinook v1.4.5 dataset. Tests compare incremental results with fresh PostgreSQL
batch queries after insert, update, delete, rollback, pause/resume, full
resnapshot, generation fencing, and decommission scenarios. The disposable live
copy alone widens `track.composer` to externally stored `TEXT`, primes a
deterministic 32 KiB value, updates `genre_id`, and requires both full-oracle
equality and exact composer preservation. This is evidence only under the
mandatory `REPLICA IDENTITY FULL` contract; drifting to another replica
identity mode is unsupported and fails strict admission. Lower-layer tests
retain explicit duplicate-delivery and uncertain-resume coverage without
relabeling either as a successful Community checkpoint restore.
