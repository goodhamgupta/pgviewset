# Architecture and feasibility decision

## Decision

A Python integration for DBSP is useful, but a general in-process wrapper around
the `dbsp` crate is the wrong boundary.

The crate exposes typed Rust circuits. Circuit topology and record types are fixed
when Rust constructs the circuit, and the crate does not include the Feldera SQL
compiler, PostgreSQL connectors, HTTP control plane, or Python bindings. A direct
PyO3 layer is appropriate only for a fixed circuit that is compiled with the
application—for example an offline or edge analytics appliance. It cannot honestly
promise that arbitrary SQLAlchemy models or expressions become DBSP queries.

This package therefore targets Feldera, the official incremental SQL engine built
on DBSP:

```text
application transaction
        |
        v
PostgreSQL ---- logical replication / CDC ----> Feldera SQL -> DBSP circuit
                    ^                              ^
                    |                              |
       one-time state-store setup            capability admission
             and read-only preflight
     ^                                               |
     |                                               v
SQLAlchemy metadata                         materialized views / deltas
                                                     |
                                                     v
                                      pgviewkit FastAPI adapters
```

SQLAlchemy remains responsible for application schema and ordinary transactions.
`pgviewkit` reflects or registers selected tables, maps their types strictly, and
builds deterministic Feldera pipeline SQL and connector configuration. View SQL is
explicit Feldera SQL. The package does not silently recompile arbitrary SQLAlchemy
expression trees into a different SQL dialect.

## Why this boundary

Feldera supplies capabilities that would otherwise have to be rebuilt:

1. full SQL-to-DBSP compilation, including joins, aggregates, windows, and recursion;
2. connectors, including PostgreSQL CDC inputs;
3. pipeline compilation and lifecycle management;
4. runtime state management and observability;
5. queries, snapshots, and subscriptions;
6. an official Python SDK.

The integration still adds useful application-level behavior: deterministic schema
compilation, explicit compatibility diagnostics, fail-closed runtime admission,
deployment ownership, FastAPI lifespan and dependencies, bounded stream fan-out,
redacted operational diagnostics, and tests that compare incremental results with
PostgreSQL. Executable connector SQL contains the injected PostgreSQL URI and is
therefore secret material; this package does not claim otherwise.

Every immutable deployment manifest explicitly accepts the alpha gate and binds
the compiler's connector-secret-free source-schema fingerprint. For native CDC,
that fingerprint includes the Feldera source name and PostgreSQL
database/schema/table identity in addition to columns and keys. A caller-supplied
inspector re-reflects the schema and reattaches the declared connector identity
under the controller lock and before the ledger opens its database transaction;
drift aborts before backend mutation or ledger admission.

Every native connector also requires one secret-free
`PostgresPreflightEvidence`, created from a successful
`validate_logical_replication()` report. The manifest hash covers both the
evidence's connector-identity fingerprint and complete report fingerprint. On
every apply—including an idempotent generation retry—the controller calls the
package validator again through a trusted connection resolver after schema
inspection and before ledger admission. Callers may select a real connection;
they cannot inject a report/validator callback. Session role/database checks,
source table, publication, privileges, replica identity, RLS safety, and
state-store DDL authority are therefore re-observed rather than trusted from a
cached manifest.

Raw `SourceTable.ddl` that embeds native PostgreSQL CDC is rejected because it
has no structured schema metadata or connector identity to inspect independently.
Controller deployments are synchronous create-or-replace operations
(`replace=True`, `wait=True`) only.

PostgreSQL CDC is the sole v1 input path. The backend deliberately omits
Feldera's direct HTTP-ingress API so a source table cannot receive changes from
two ordering domains. Generated PostgreSQL columns are also rejected during
registration/reflection; derive those values in Feldera or expose an ordinary
stored source column.

## Current execution status

The design is a conditional **go** for this strict Feldera contract layer. Its
test-conformance path and production-admission path are deliberately different:
the former may use one fully attested diagnostic patch; the latter remains
closed to all patched runtimes.

The pinned stock Feldera `0.324.0` server identifies itself as revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`. Its non-mutating program-validation
endpoint rejects a minimal `postgres_cdc_input` table with
`ConnectorGenerationError: expected an input variant but got an output variant`.
Source inspection confirms that `TransportConfig::PostgresCdcInput` exists and
the adapter is built with PostgreSQL CDC support, but pipeline-manager's input
connector classifier omits this enum arm. The omission is also present in the
inspected upstream main branch and all inspected releases.

That finding changes the release posture:

- PgViewKit is versioned `0.1.0a1`;
- stock `0.324.0` is a required negative conformance target;
- a fail-closed, lockfile-constrained `linux/arm64` test overlay extracts only
  the one-line classifier hunk whose provenance is unmerged upstream
  [PR #6652](https://github.com/feldera/feldera/pull/6652), commit
  [`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235);
- that PR-head commit changes eight files, but every other hunk—including its
  durability and shutdown changes—is excluded from the overlay;
- at provenance-lock time that PR is open, unmerged, and has red CI, so it is
  change provenance rather than upstream approval;
- the official-image negative test and overlay positive Chinook differential
  test are both mandatory alpha conformance gates;
- the overlay is never a production candidate, default runtime, upstream
  support claim, or artifact bundled in the Python distribution;
- production readiness is not claimed. The positive gate is not reported as
  passed until its complete attestation and E2E report exist.

## Test-only overlay, identity, and attestation boundary

The overlay starts from Feldera `0.324.0` image-index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`
and resolves it to the exact `linux/arm64` manifest
`sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5`.
It builds the pipeline-manager executable from the source and toolchain already
present in that immutable base after adding only
`TransportConfig::PostgresCdcInput(_)` to the input-direction match. That is the
entire semantic Feldera patch budget. The base does not contain a complete
Cargo cache: one declared network phase runs `cargo fetch --locked` for
`aarch64-unknown-linux-gnu`, with integrity bounded by the exact `Cargo.lock`
versions, registry checksums, and git revisions. The subsequent Cargo invocation
uses `--locked --offline`, but that flag covers dependency resolution only; it
does not sandbox build scripts. During compilation,
`postgresql_embedded 0.20.0` downloads
`postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz` from the pinned
`theseus-rs/postgresql-binaries` 15.13.0 release. The verifier requires exactly
one staged archive and SHA-256
`d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`.
The compile process therefore has a second disclosed network boundary. This is
a lockfile/hash-constrained recipe, not a hermetic, networkless, or
byte-reproducible build claim.
The repository records these inputs in
[`tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json)
and runs the disposable local stack through
[`compose.verified-e2e.yaml`](../compose.verified-e2e.yaml).

The flat runtime identity is:

```text
(version, revision, build_id, platform, image_digest?)
```

`version`, `revision`, `build_id`, and `platform` are required and non-empty.
`image_digest` remains optional in the general API but is mandatory for both
container conformance lanes. The stock lane uses build ID
`feldera-official-0.324.0-arm64`; the overlay uses
`pgviewkit-test-postgres-cdc-classifier-v1`; both use platform `linux/arm64` and
may honestly share the upstream version and revision. A different build ID
prevents the patched executable from impersonating the official one.

Every overlay run must retain a machine-readable provenance record containing:

- exact upstream version and revision;
- base image-index and resolved platform-manifest digests;
- normalized target platform;
- broad PR-head identity and content hash of the exact extracted classifier
  hunk;
- build recipe, context, and toolchain identity;
- both declared network boundaries: locked Cargo dependency population and the
  compile-time pinned PostgreSQL archive download;
- distinct build ID and final Podman OCI manifest digest;
- deterministic CycloneDX 1.6 SBOM and complete JUnit XML;
- in-toto attestation whose subject is that manifest digest (with the config
  digest auxiliary) and whose predicate binds and revalidates the SBOM/JUnit
  hashes plus capability, stock-negative, overlay-positive, and cleanup results.

PgViewKit compares identity values supplied by the operator/build system and
reported server version/revision. It does not query a registry, verify a
signature or SBOM, or remotely prove which process is behind a URL. The
provenance record is therefore evidence for a controlled test run, not remote
attestation implemented by the package.

The overlay lane stops without widening the fork if any of these conditions
occurs:

- a second semantic Feldera source patch is needed;
- the patch differs from the exact one-line classifier hunk extracted from PR
  #6652 head `19b8d33d…cd235`;
- base digest, target platform, build recipe, SBOM, final digest, or test report
  cannot be recorded;
- the compile-time PostgreSQL archive is absent, duplicated, or does not match
  the pinned SHA-256;
- the runtime needs an additional connector or recovery workaround;
- capability admission, differential equality, pause/write/resume convergence,
  terminal forced stop, or cleanup fails;
- someone proposes the overlay for a production deployment.

If an official release contains a supported fix, the overlay is retired and
the same positive suite is re-run against that unmodified release. If the
one-patch overlay cannot pass, native CDC is not patched further here; a
Debezium/Kafka or other execution path requires a separate architecture
decision.

Passing both alpha lanes proves a narrow fact: PgViewKit rejects the exact
unmodified runtime cleanly, and the exact attested diagnostic build can compile,
deploy, snapshot, process the declared Chinook insert/update/delete/rollback,
preserve state across pause/write/resume, converge to PostgreSQL batch oracles,
perform a terminal forced stop, and clean up its owned test pipeline. It does
**not** prove checkpointed stop/restart, upstream support, production security
or operability, other platforms, arbitrary SQL or data, cursor-vector
quiescence, cross-table atomic visibility, exactly-once recovery, long-running
reliability, or scale.

## Destructive positive-E2E database boundary

The positive overlay profile destroys and recreates fixed PostgreSQL objects:
the Chinook tables, dedicated publications, connector-owned `etl` schema, and
PgViewKit control schema. A unique Feldera pipeline name is not sufficient
authorization for those database mutations.

The harness therefore requires three independent facts before opening its
destructive database transaction:

1. `PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE` exactly equals
   `RESET_EXPLICIT_SENTINEL_DATABASE`;
2. the caller supplies a printable, opaque 16–256 character
   `PGVIEWKIT_E2E_DATABASE_SENTINEL`;
3. the already-existing database row
   `pgviewkit_e2e_guard.database_sentinel` with sentinel name
   `pgviewkit-verified-positive-v1` contains that exact token.

The comparison is constant-time and failures redact both expected and observed
values. The test reads this evidence before beginning the destructive
transaction and never creates or repairs the guard schema, table, or row.
`compose.verified-e2e.yaml` provisions the local token through PostgreSQL's
first-initialization scripts; externally supplied targets require independent
provisioning. The separate
`PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME=DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE`
acknowledges deletion only of the explicitly named, previously absent Feldera
pipeline and its storage. Neither acknowledgement implies the other.

Because the database objects are fixed, all positive runs sharing a database
MUST be serialized. The protected workflow uses one non-cancelling concurrency
group. It is a self-contained `ubuntu-24.04-arm` Podman job using the disposable
Compose stack rather than remote connection or sentinel secrets. After pytest
succeeds, the overlay runner generates and immediately verifies complete JUnit
XML, a deterministic CycloneDX 1.6 SBOM, and an in-toto attestation whose
subject is the Podman OCI manifest digest and whose predicate binds and
revalidates the JUnit and SBOM hashes; CI uploads those verified outputs. The
supported local reproduction path is Podman-only:

```sh
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper validates the local artifact, supplies the Compose-provisioned
sentinel and both acknowledgements, starts the already-built image with
`podman compose`, and tears down its volumes by default. Docker CLI/Compose
commands are not the documented local conformance path.

## Consistency contract

CDC is asynchronous. A committed PostgreSQL transaction becomes visible in a view
only after its WAL changes have been read and the corresponding DBSP transaction has
completed. `pgviewkit` reports pipeline state and lag where upstream exposes them,
but does not fabricate a globally portable commit-LSN barrier. The upstream
connector does not document one atomic DBSP step for a PostgreSQL transaction that
spans multiple source tables, so transient partial join states may be observable.

The formal contract models:

- committed versus staged or rolled-back PostgreSQL state;
- ordered WAL/change streams and monotonic per-connector cursors;
- DBSP input Z-set weights (`+1` insert, `-1` delete; update is both);
- atomic application of each DBSP transaction, without assuming it equals a
  cross-table PostgreSQL transaction;
- view equivalence to batch evaluation at the applied prefix;
- snapshots and delta integration;
- subscriber ordering, bounded queues, backpressure, and explicit overflow;
- abstract pipeline deploy/start/pause/stop/fail/recovery transitions, including
  uncertain resume; checkpoint-preserving restart is not attributed to the
  Community live lane;
- replay and idempotence requirements without assuming open-source exactly-once
  recovery;
- schema drift, WAL retention, and connector failure.

## Compatibility policy

`dbsp`, Feldera server, and the `feldera` Python package are separate release
artifacts. Even when they publish matching versions, their pre-1.0 APIs can change
rapidly. The real E2E profile pins a tested server image tag and Python SDK version.
Upgrades must pass contract and Chinook differential tests before the tuple changes.

Current reference tuple:

| Component or lane | Identity | Required result |
|---|---|---|
| PgViewKit | `0.1.0a1` | alpha; production gate closed |
| Python | 3.11–3.13 | unit/type checks pass |
| `feldera` Python SDK | 0.324.0 | adapter contract passes |
| Official negative lane | `0.324.0`; revision `79b56b76…69214`; build ID `feldera-official-0.324.0-arm64`; platform `linux/arm64`; index `sha256:7eb67e48…50ea48`; platform manifest `sha256:6832945b…e7ae5` | capability `UNSUPPORTED`, no mutation |
| One-patch positive lane | same upstream version/revision/base/platform; build ID `pgviewkit-test-postgres-cdc-classifier-v1`; only the one-line classifier hunk from PR #6652 head `19b8d33…cd235`; all durability/shutdown hunks excluded; final manifest digest from attestation | capability `VERIFIED` and complete Chinook E2E; no pass claimed before the attested run |
| PostgreSQL | 17.5, image-index digest `sha256:aadf2c06…9b302`; separately acknowledged disposable target with matching pre-existing guard row | preflight/integration and batch-oracle pass; positive runs serialized |
| Quint | 0.32.0 | parse/typecheck/model tests and simulation pass |

The low-level `dbsp` crate may advance independently. It is not a runtime dependency
of this Python package.

### Runtime capability discovery

Version strings are not treated as proof of connector support. Before applying a
program that contains `postgres_cdc_input`, the backend sends a minimal program to
Feldera's non-mutating `validate_program` API and records:

- capability state: `VERIFIED`, `AUTH_FAILED`, `UNSUPPORTED`, or `UNKNOWN`;
- human-readable, secret-free reason;
- observed server version and revision;
- required operator/build-system-supplied executable build ID and normalized
  platform;
- operator-supplied immutable image digest, when known;
- observation timestamp.

Only `VERIFIED` proceeds. `UNSUPPORTED` and `UNKNOWN` raise
`UnsupportedRuntimeCapabilityError` with error code
`PGVK_RUNTIME_CAPABILITY_MISSING`; an authentication rejection remains the
distinct `BackendAuthenticationError` category with
`PGVK_RUNTIME_AUTH_FAILED`. All fail before pipeline creation. The validation
SQL uses an intentionally invalid hostname; validation compiles connector
generation but does not start it or connect to PostgreSQL.

## PostgreSQL prerequisites

The CDC deployment preflight checks `wal_level = logical`, table primary keys,
publication membership, replica identity, replication-slot/WAL-sender capacity,
source access, row-level-security safety, and state-store DDL readiness.
It also proves that the validation session is the exact URI role/database and
that each publication is dedicated to exactly one declared source table.
Updates/deletes require complete old-row data to produce correct retractions;
`REPLICA IDENTITY FULL` is a hard condition, not a warning. Provisioning SQL is
generated for an operator or migration to review and apply. Importing the package
never mutates the database.

The exact upstream connector used by Feldera `0.324.0` persists replication state
in the source database. On first startup and upgrade it runs migrations that create
or alter an `etl` schema, enum types, tables, indexes, and migration metadata. Its
base migration always executes `CREATE SCHEMA IF NOT EXISTS etl`; PostgreSQL checks
database-level `CREATE` before it honors `IF NOT EXISTS`. A dedicated Feldera login
therefore always needs `CREATE` on the database. If `etl` already exists, it also
needs `USAGE` and `CREATE` there plus ownership (directly or through an applicable
role) of every existing state-store object.

This is a hard preflight condition because replication privileges and source-table
`SELECT` alone are insufficient. PgViewKit's public
`generate_postgres_state_store_setup()` returns reviewable, secret-free SQL for
an operator to execute once as the exact connector login before starting any CDC
connector in that database. Its transaction-scoped advisory lock makes
concurrent executions safe; the statement is idempotent, creates only an empty
`etl` schema when absent with `current_user` as owner, and then checks `USAGE`
plus `CREATE`. It creates no enum, table, index, or migration metadata and never
runs upstream migrations. The connector remains the migration owner.

Precreating that empty schema does not remove database-level `CREATE`: the
Feldera 0.324 base migration still executes `CREATE SCHEMA IF NOT EXISTS etl`,
and PostgreSQL checks the database privilege even when `etl` exists. Operators
run the read-only logical-replication preflight for every source after setup; it
also verifies ownership compatibility for any state-store objects that already
exist. Importing PgViewKit, generating the plan, and running preflight never
execute this DDL automatically.

The pinned adapter ignores PostgreSQL `TRUNCATE` events, which would leave
permanent stale rows. Alpha therefore has a hard operational rule: CDC source
tables must not be truncated after initial snapshot. The setup generator can add
an optional, idempotent table-level `BEFORE TRUNCATE` trigger; it does not pretend
that publication configuration or read-only preflight can detect future
violations.

PostgreSQL output sinks are a v1 non-goal. Their key requirements, experimental
status, and potential source-publication feedback loops add a separate correctness
surface. V1 exposes snapshots and change subscriptions only.

## FastAPI process model

Each Uvicorn worker executes application lifespan independently. Pipeline
deployment is therefore an operator/CLI concern or must be protected by a single
deployment owner. Request workers may all use read/query APIs, but they do not race
to modify a deployed program. Synchronous SDK calls run through AnyIO's bounded
worker thread facility so the event loop remains responsive.

Subscriptions use a separate bounded worker-thread pool so a blocked egress read
cannot starve health or snapshot requests. Public SSE/WebSocket routes expose
best-effort mode only. They emit a `resync_required` control record before any
data and mark every batch `lossless=false`, because the SDK cannot report an
exact dropped-batch count. Reliable upstream backpressure remains an internal
service API for controlled consumers and is not a public HTTP promise. SDK
timeouts are best effort because a silent transport read is not interruptible;
deployments still need proxy/read timeouts and application-managed fan-out.

## V1 guarantees and non-guarantees

For an **admitted and successfully running** runtime, the principal correctness
target is **quiescent equivalence**: under healthy connectivity, sufficient WAL
retention, fair processing, and a ready connector state store, after PostgreSQL
writes stop and all source connectors catch up, each declared view must equal a
fresh PostgreSQL batch-oracle query over the committed source state. The official
stock runtime is expected to fail admission; only the distinctly identified,
attested one-patch overlay may exercise the current positive alpha lane. Even a
passing overlay run is evidence for that exact test build, not a demonstrated
guarantee of an official runtime.

V1 does not claim:

- one atomic DBSP step for a transaction that changed multiple source tables;
- read-your-own-write between a PostgreSQL commit and a Feldera query;
- exactly-once delivery or lossless open-source crash recovery;
- bounded lag without explicit workload, resource, and fairness assumptions;
- transparent SQLAlchemy-expression translation;
- output-sink correctness.

Cross-table visibility is characterized by the live workload. Duplicate replay,
WAL loss, and uncertain resume remain lower-layer model/unit contracts, not a
successful Community stop/restart claim.

Feldera Community 0.324 returns HTTP 501 for graceful
`shutdown(force=false)` because checkpointing shutdown is enterprise-only.
PgViewKit translates that response to `UnsupportedRuntimeCapabilityError` and
does not retry with force. Forced shutdown creates no checkpoint; starting again
can resume CDC offsets without the prior DBSP materialized state. The current
positive lane therefore uses pause/write/resume for retained-state convergence
and exercises forced shutdown only as a terminal action before cleanup.

## Release and abandonment gates

Alpha conformance requires both of these exact, non-substitutable results:

1. the official stock runtime returns `UNSUPPORTED` for the non-mutating probe,
   and PgViewKit performs no deployment or source mutation;
2. the one-patch, provenance-complete overlay returns `VERIFIED`, passes strict
   state-store/logical-replication preflight, and passes the full Chinook
   snapshot/mutation/rollback/pause-resume differential suite, terminal forced
   stop, and cleanup after both destructive acknowledgements and the independent
   database sentinel admit a serialized run.

The production gate remains closed regardless of that paired result. A release
beyond alpha requires an **unmodified, supportable upstream runtime** to pass
the positive capability, preflight, differential, modeled-safety, identity, and
provenance gates. It must have its version, revision, build ID, platform, and
immutable image identity recorded.

The test overlay is abandoned immediately under the stop rules above. The
native connector production path is abandoned or replaced by a separately
reviewed architecture if upstream does not deliver a supportable fix and
state/recovery contract, or if an unmodified release cannot satisfy quiescent
equality. Positive checkpointed stop/restart is a future gate for an unmodified
enterprise or otherwise supportable runtime; the classifier-only overlay cannot
satisfy it because PR #6652's durability/shutdown hunks are deliberately absent.
Pivoting to Debezium/Kafka is a new product boundary, not a silent implementation
detail of this package.

## Primary references

- [DBSP crate API](https://docs.rs/dbsp/latest/dbsp/circuit/index.html)
- [Feldera PostgreSQL CDC connector documentation](https://docs.feldera.com/connectors/sources/postgresql-cdc/)
- [Feldera `0.324.0` pipeline-manager connector classifier](https://github.com/feldera/feldera/blob/79b56b76bc4f23b7d518ce5d48c6f5b21b269214/crates/pipeline-manager/src/db/types/program.rs)
- [Feldera `0.324.0` PostgreSQL CDC adapter](https://github.com/feldera/feldera/blob/79b56b76bc4f23b7d518ce5d48c6f5b21b269214/crates/adapters/src/integrated/postgres/cdc_input.rs)
- [Unmerged upstream classifier fix PR #6652](https://github.com/feldera/feldera/pull/6652)
- [Broad PR-head provenance commit `19b8d33d8b9fc15049a4b78405e2877dc06cd235` (only its one-line classifier hunk is used)](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235)
- [Exact upstream ETL state-store base migration](https://github.com/supabase/etl/blob/b2aab62db1830df5b72d1d09ad5c053ee8e44db2/crates/etl/migrations/postgres_store/20250827000000_base.up.sql)
- [Feldera Python SDK package](https://pypi.org/project/feldera/)
- [Quint te specifications](https://quint.sh/docs/literate)
- [Chinook v1.4.5](https://github.com/lerocha/chinook-database/releases/tag/v1.4.5)
