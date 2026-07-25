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

> **Alpha (`0.1.0a1`); test conformance enabled, production gate closed.**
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
> sentinel, with fixed-object runs serialized. A positive result is not claimed
> until its attested image and complete E2E report exist.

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
- Native CDC source tables must never be truncated after their initial snapshot.
  PgViewKit can generate an optional PostgreSQL `BEFORE TRUNCATE` guard; use
  row-level `DELETE` or an explicit rebuild/resnapshot instead.

See [the literate Quint specification](https://github.com/goodhamgupta/pgviewset/blob/main/docs/pgviewkit-spec.md)
for the complete state-machine contract and
[the architecture guide](https://github.com/goodhamgupta/pgviewset/blob/main/docs/architecture.md)
for the feasibility decision, compatibility policy, and deployment model.

## Installation and minimal use

After the alpha artifact is published, install the exact release and only the
runtime pieces used by the process. The base package includes the SQLAlchemy and
FastAPI integration:

```console
python -m pip install "pgviewkit==0.1.0a1"
python -m pip install "pgviewkit[feldera]==0.1.0a1"
python -m pip install "pgviewkit[postgres]==0.1.0a1"
python -m pip install "pgviewkit[all]==0.1.0a1"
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

## Compatibility and runtime admission

| Component or lane | Pinned/tested identity | Required alpha result |
|---|---|---|
| PgViewKit | `0.1.0a1` | Alpha; production gate closed |
| Python | 3.11–3.13 | Unit/type checks pass |
| Feldera Python SDK | `0.324.0` | Adapter contract passes |
| Official Feldera negative lane | `0.324.0`; revision `79b56b76bc4f23b7d518ce5d48c6f5b21b269214`; image-index digest `sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`; resolved `linux/arm64` manifest `sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5` | Capability `UNSUPPORTED`; no mutation |
| One-patch CDC overlay positive lane | Same upstream version/revision and exact `linux/arm64` base; only the one-line classifier hunk from PR #6652 head `19b8d33…cd235`, with all durability/shutdown hunks excluded; distinct `build_id` and final manifest digest recorded by the attestation | Capability `VERIFIED` and full Chinook E2E; pending until an attested run passes |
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
runtime identity. The deployment controller compares the complete flat identity
for all pipelines. Build ID, platform, and digest are operator/build-system
evidence: PgViewKit does not inspect a remote registry, verify a signature or
SBOM, or remotely attest the process behind a URL.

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
6. create the controller ledger through a reviewed migration, explicitly accept
   the alpha gate, then validate and compare-and-set an immutable generation from
   one controller process under a PostgreSQL advisory lock; immediately before
   synchronous create-or-replace, the controller re-inspects the source schema,
   reruns `validate_logical_replication()` through a trusted connection resolver,
   and rejects drift or a failed/mismatched preflight before ledger admission;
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
manifest = DeploymentManifest(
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
    source_schema_inspector=inspect_live_schema,
    # This resolver supplies a trusted connection, not a caller-authored
    # report. The controller invokes the package validator itself.
    postgres_preflight_connection_resolver=lambda _cdc: engine,
)
controller.apply(manifest, replace=True, wait=True)
```

`PostgresAdvisoryLock` holds one session connection for the whole apply. If the
lock, inspector/preflight, and ledger share an SQLAlchemy engine, its pool must
permit at least two simultaneous connections; use a dedicated lock engine or
pool instead of a single-connection shared pool.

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
manifest hash covers the complete evidence, including its connector-identity and
report SHA-256 fingerprints. Apply repeats all mandatory catalog checks while
holding controller ownership and before opening the generation-ledger
transaction. The connection resolver is infrastructure trust: it must return a
real connection to the source selected by the supplied `PostgresCDCConfig`;
the package does not accept a validator/report callback that could manufacture
success.

An exact generation/manifest ledger hit is not sufficient for an idempotent
success. Feldera deployments carry the exact 64-hex PgViewKit program hash as
two versioned, 46-character tags: `pgviewkit.ph1.<first-32-hex>` and
`pgviewkit.ph2.<last-32-hex>`. Before returning `applied=false`, the controller
requires the pipeline to exist in a usable non-error state, exactly one valid
part of each version, and the reconstructed value to equal the candidate
`program_hash`. A deleted, failed, unavailable, untagged, malformed, duplicate,
or mismatched backend raises redacted `ControllerDriftError`; the controller
never silently recreates or replaces it on the no-apply path.

Feldera Community 0.324 rejects graceful `shutdown(force=False)` with HTTP 501
because checkpointing shutdown is enterprise-only; PgViewKit exposes this as
`UnsupportedRuntimeCapabilityError` and never silently substitutes a forced
stop. `shutdown(force=True)` makes no checkpoint. A later start may resume CDC
offsets while the prior DBSP materialized state is gone, so Community
stop/restart is not a correctness path. Use pause/write/resume when retained
state is required, and treat forced stop as terminal before deletion or an
explicit rebuild.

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

## Development and verification

Python 3.11–3.13, the tested PostgreSQL 17.5 image, Quint 0.32.0, `uv`, and
Podman with `podman compose` are required to reproduce the local full suite.
The supported local workflow is Podman-only; Docker commands are not the
documented reproduction path.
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

Passing the overlay lane proves only that the exact attested test build can
compile, deploy, snapshot, incrementally update, preserve state across
pause/write/resume, converge to the PostgreSQL oracles, perform a terminal
forced stop, and clean up the declared Chinook workload. It does not prove
checkpointed stop/restart, upstream support, production security or operability,
other architectures, cursor-barrier quiescence, exactly-once recovery,
cross-table atomic visibility, arbitrary SQL/datasets, or long-running scale. A
positive stop/restart gate is deferred until an unmodified enterprise or
otherwise supportable runtime can make and restore a checkpoint.

The committed Chinook fixture is derived deterministically from the MIT-licensed
Chinook v1.4.5 dataset. Tests compare incremental results with fresh PostgreSQL
batch queries after insert, update, delete, rollback, and pause/resume scenarios.
Lower-layer tests retain explicit duplicate-delivery and uncertain-resume
coverage without relabeling it as a successful Community stop/restart.
