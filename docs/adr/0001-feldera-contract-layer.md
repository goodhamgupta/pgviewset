# ADR 0001: Feldera contract and conformance layer

- Status: conditionally accepted; fail-closed alpha package, production runtime gate closed
- Date: 2026-07-25
- Review: iterative GPT-5.6 Pro architecture and release-gate reviews

## Context

The original request proposed a Python wrapper around the Rust `dbsp` crate that
would integrate SQLAlchemy-managed PostgreSQL schemas with FastAPI.

DBSP is a statically typed Rust circuit runtime, not a dynamic SQL or ORM engine.
An in-process Python binding that supported arbitrary schemas would need either a
new dynamic relational IR or Rust source generation and compilation. A production
system would additionally need SQL compilation, CDC, checkpoints, lifecycle,
connectors, observability, and a control plane. Those are already the scope of
Feldera, the official SQL service built on DBSP.

The required Pro review rejected a direct binding and a hybrid backend for v1. It
conditionally approved a tightened service-based design only if the package
contributes correctness and operability rather than merely renaming SDK calls.

## Decision

Implement `pgviewkit` as a schema-driven PostgreSQL↔Feldera contract,
deployment-control, validation, and conformance layer.

The package is not:

- an in-process DBSP wrapper;
- an ORM query translator;
- a generic SQL abstraction;
- a portable multi-backend execution layer.

The v1 component boundaries are:

1. **Contract layer** — normalize selected SQLAlchemy table metadata, reject
   unsupported or ambiguous types, render explicit Feldera table DDL, and compute
   stable internal schema/program hashes; deployment boundaries expose only
   domain-separated keyed identities.
2. **Immutable manifest** — identify the desired pipeline generation, source
   contract, explicit view SQL, connector configuration, exact runtime
   version/revision/build ID/platform/optional digest, and SDK identity.
   Executable connector configuration contains injected credentials and is
   secret material.
3. **Globally fenced controller** — validate compatibility/capabilities and
   apply a manifest while holding an exclusive cross-process advisory lease and
   a shared PostgreSQL logical/physical ownership ledger. The ledger rejects
   stale generations, same-generation identity conflicts, duplicate physical
   IDs, and IDs owned by another logical pipeline; exact retries are no-ops only
   when an existing usable
   backend pipeline carries exactly one valid
   `pgviewkit.di1.<first-32-hex>` and one valid
   `pgviewkit.di2.<last-32-hex>` tag whose reconstructed value is the exact
   keyed program identity. Tags are replayable hints: every admission and
   inspection also compares SQL, both UDF inputs, exact program configuration,
   the complete normalized runtime configuration, immutable Feldera UUIDv7,
   and monotonic core version from one live backend observation. Missing, failed,
   untagged, malformed, duplicate, mismatched, or tag-stable content-drifted
   backend state is explicit redacted
   controller drift, never silent replacement. Successful higher generations
   atomically claim their target physical IDs and release removed IDs through
   compare-and-set. Every controller that can overlap sources must use the same
   ledger database/schema/tables. PgViewKit derives and explicitly submits the
   complete pinned 0.324 runtime root; live program and runtime configuration
   compare by exact root equality, so no extra, missing, or changed default is
   admitted. Each durable generation stores the UUIDv7/core-version pair from
   the causal exact-PUT response. All read/lifecycle/reset/decommission and
   pre/post-data fences compare that exact pair, preventing delete/recreate and
   mutate/restore ABA. A facade-derived read-only ledger forwards
   the writer's exact connectable, schema, logical table, and custom ownership
   table. Deployment never belongs to ordinary FastAPI worker lifespan.
   Advisory-lock and ledger-driver lifecycle failures are
   detached/redacted, and cleanup failure never masks an exception already
   raised by the controlled body; that primary keeps its original traceback,
   cause, context, and suppress-context state. An uncertain advisory acquire or release
   invalidates that database session before pool reuse. Apply, connector reset,
   start, and resume re-observe live runtime identity/capability inside their
   exclusive fence. Facade preparation and connector-reset public errors also
   detach raw PostgreSQL driver cause/context.
   A pending target observed after an uncertain deploy is never adopted:
   retry causally reasserts the complete desired body and binds the direct
   response before commit. Legacy ledger rows without UUID/version authority
   fail closed even for a newer generation and require an explicit operator
   maintenance migration/reset.
4. **Strict Feldera adapter** — expose only lifecycle, status, snapshot, and
   subscription operations required by the contract. Unsupported SDK versions,
   non-finite/unbounded HTTP connection or read timeouts, and SDK builder
   environment overrides of runtime version or platform compiler fail clearly.
5. **Generation-fenced FastAPI adapter** — take shared leases for status,
   snapshot calls, and subscription construction; surround each blocking
   iterator advance with exact pre/post shared-lease probes while performing
   the network read outside either lease; discard a buffered batch if the
   post-read probe observes mutation or drift; move
   synchronous SDK calls to bounded observation/mutation/subscription worker
   capacity;
   require a shared application-owned HMAC cursor key; and expose
   health/readiness, deterministic keyset snapshots, and best-effort public
   change streams. Exclusive controller mutations exclude the short shared
   probes but may proceed during the blocking HTTP read.
6. **Conformance suite** — require source and installed-wheel admission tests
   to reject the exact official and overlay identities, with controller tests
   proving rejection before mutation. Live stock execution is a non-release
   diagnostic. Separately, a complete diagnostic set requires the 11-table,
   198-row PostgreSQL-oracle
   micro-Chinook workload plus all 12 DBSP tutorial programs to pass in six
   fresh-stack shards on one distinctly identified, fully attested, one-patch
   test overlay. Recursive tutorials are isolated compiler/runtime
   evidence, not managed-controller support. The disposable live copy additionally widens only
   `track.composer`, primes a deterministic 32 KiB external value, changes
   another column, and requires exact composer preservation plus complete
   oracle equality under mandatory `REPLICA IDENTITY FULL`. Every overlay shard
   is mandatory only for a complete diagnostic result; overlay success or
   failure does not gate this alpha package, and neither lane constitutes
   production admission.

## Async execution amendment

Version `0.4.0a1` makes the high-level async orchestration surface explicitly
asyncio-only. SQLAlchemy `AsyncEngine` and `AsyncConnection` work is natively
awaited and is never sent through a thread or a synchronous-engine adapter. The
synchronous facade remains supported and does not require an
`AsyncExecutionPool`. For the async facade, the synchronous Feldera SDK is the
bounded worker island: each synchronous SDK call borrows explicit mutation or
observation capacity from one application-owned `AsyncExecutionPool`. Async
planning holds a temporary pool lease and an async prepared facade holds one for
its lifetime; facade close drains its operation gate and service, then releases
its lease without closing the shared pool.
Application shutdown closes prepared facades before the pool. Caller-owned
engines, connections, backends, and pools are never disposed implicitly.
Cancellation before acquisition dispatches nothing; after SDK dispatch it waits
for worker completion, post-verification, ledger commit/rollback, transaction
cleanup, and unlock. Trio coverage applies only to isolated AnyIO service
primitives, not the high-level SQLAlchemy/FastAPI surface.

## Runtime admission amendment

The second Pro review followed a live test of the exact stock Feldera `0.324.0`
image. Its server revision is
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`; the immutable multi-architecture
image index is
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`.

The control plane rejects the documented `postgres_cdc_input` configuration
before pipeline creation. Source tracing found that pipeline-manager's connector
input classifier does not include the existing `PostgresCdcInput` transport
variant. Correcting that behavior requires a source change, not merely enabling
a build feature. Upstream
[PR #6652](https://github.com/feldera/feldera/pull/6652), commit
[`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235),
contains exactly the missing classifier arm, but it is unmerged; the omission
remains in inspected upstream `main` and all inspected releases. At
provenance-lock time the PR is open, unmerged, and has red CI, so it is
change provenance rather than upstream approval. Accordingly:

- the current release remains alpha (`0.4.0a1`) and is not production-ready;
- the stock image is retained as a live negative diagnostic target;
- PgViewKit probes only `validate_program` connector endpoint generation;
  `VERIFIED` is necessary but cannot admit deployment without a separately
  qualified exact runtime identity that is not registered as known broken;
- `UNSUPPORTED` and `UNKNOWN` fail closed with
  `PGVK_RUNTIME_CAPABILITY_MISSING`, while authentication rejection remains
  distinct as `PGVK_RUNTIME_AUTH_FAILED`;
- a fail-closed, lockfile-constrained test-only `linux/arm64` overlay applies
  exactly that one semantic source patch to the exact resolved stock platform
  manifest;
- source/controller tests and the exact installed-wheel smoke MUST reject the
  stock and overlay identities as required fail-closed alpha package evidence;
- live stock-negative execution is diagnostic and does not gate alpha package
  publication;
- all six isolated overlay workload shards are diagnostic conformance evidence,
  not alpha package-release evidence;
- the overlay is never selected by default, bundled with the Python
  distribution, supported as an upstream release, or recommended for
  production;
- a separate main-only native-ARM64 workflow builds the overlay once, verifies
  it before authentication, publishes only
  `ghcr.io/goodhamgupta/pgviewkit-feldera-test`, and records `@sha256:` identity;
- the legacy `verified-positive` diagnostic workflow never rebuilds it: Podman pulls that exact
  digest into parallel `chinook`, `dbsp-safe`, `dbsp-t09`, `dbsp-t10`,
  `dbsp-t11`, and `dbsp-t12` jobs, each with a fresh PostgreSQL/Feldera stack;
  aggregation requires 18 exact files and rejects a wrong testcase identity,
  failed/skipped case, missing/extra evidence, or mismatched image identity;
- the diagnostic profile uses a pytest-private fixture that temporarily replaces
  the private in-memory qualification policy for the one exact overlay identity,
  then restores it at module teardown; it forges no capability report and is
  excluded from the wheel, so the shipped package still rejects the overlay as
  `KNOWN_BROKEN`.

## Test-overlay amendment

The fourth Pro review approved the overlay only as a diagnostic conformance
instrument. Its exact base is Feldera `0.324.0`, revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`, image-index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`,
resolved `linux/arm64` manifest
`sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5`.
The semantic patch budget is exactly one arm:
`TransportConfig::PostgresCdcInput(_)` in pipeline-manager's input classifier.

Runtime identity is the flat tuple
`(version, revision, build_id, platform, image_digest?)`. The first four fields
are required and always compared exactly. The expected digest is compared only
when supplied; an omitted expectation accepts an otherwise-matching observation
whether or not it reports a digest. The stock build ID is
`feldera-official-0.324.0-arm64`; the overlay build ID is
`pgviewkit-test-postgres-cdc-classifier-v1`; both use `linux/arm64` and may
share the upstream version/revision. Container conformance also requires the
digest. This distinguishes the executable while preserving honest upstream
provenance.

The build/run attestation records base index and platform digests, upstream
revision, patch commit and content hash, recipe/context/toolchain, build ID,
platform, final image digest, SBOM, and test results. The exact base has an
incomplete Cargo cache, so one declared `cargo fetch --locked` network phase is
bounded by the exact `Cargo.lock` versions, registry checksums, and git
revisions. Cargo compilation is invoked with `--locked --offline`, but the
`postgresql_embedded 0.20.0` build script independently downloads the pinned
PostgreSQL 15.13.0 ARM64 archive. Exactly one staged archive must match SHA-256
`d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`.
`--offline` covers Cargo dependency resolution, not build-script networking;
this is a disclosed second network boundary and not a hermetic or networkless
build claim. PgViewKit only compares
the supplied flat identity and observed server version/revision. It does not
verify a registry, signature, SBOM, or remote process, so this record is
controlled-test evidence rather than package-provided remote attestation.

The experiment stops without another Feldera patch if provenance is incomplete,
the build is not the declared platform, any additional semantic source change
or connector/recovery workaround is needed, admission or the positive suite
fails, cleanup is unsafe, or production use is proposed. An official release
with a supported fix retires the overlay and becomes a new unmodified positive
candidate.

## Destructive E2E safety amendment

The positive profile resets fixed Chinook tables and publications and drops the
connector-owned `etl` and PgViewKit control schemas. It therefore requires an
exact database-reset acknowledgement
`RESET_EXPLICIT_SENTINEL_DATABASE`, separately from the exact Feldera
pipeline/storage deletion acknowledgement.

Before a destructive database transaction begins, the harness reads the
pre-existing
`pgviewkit_e2e_guard.database_sentinel('pgviewkit-verified-positive-v1')`
row and constant-time compares its value with the independently supplied
`PGVIEWKIT_E2E_DATABASE_SENTINEL` token. The test never creates or repairs this
guard. Missing, unreadable, malformed, or mismatched evidence fails closed with
values redacted. The verified Compose database provisions its local row during
first initialization; an external target must be provisioned out of band.

The tables, publications, and control schemas are fixed names. Positive runs
that share a database are serialized even though pipeline names are
run-specific. CI uses a non-cancelling concurrency group; external and local
runners carry the same obligation. The supported local wrapper uses Podman and
`podman compose`.

## Physical identity, transition, and decommission amendment

The pinned Feldera `0.324.0` connector's destructive state identity is part of
the application contract. For each source, PgViewKit computes unsigned XXH3-64
over the exact UTF-8 sequence
`host:port/database NUL publication NUL normalized_source_table`. The default
port is `5432`; credentials, role, TLS, and scheme are excluded. This selects
the `supabase_etl_apply_<id>` and `supabase_etl_table_sync_<id>_*` replication
slots and the signed-`BIGINT` rows in four `etl` state tables. Duplicate
physical IDs are rejected at every composition/admission boundary.

Because this value controls deletion, CDC URIs are restricted to an
unambiguous canonical subset shared by Python and the pinned Rust URL parser:
unescaped ASCII user information and database, lower-case canonical ASCII DNS
or four-part decimal IPv4, and an optional canonical decimal port. IPv6,
Unicode/IDN, query parameters, percent escapes, dot/multiple path segments,
upper-case/noncanonical hosts, abbreviated/integer/nonnormalized IPv4, and
leading-zero ports are rejected.

The canonical endpoint-derived physical ID is supplemented by a mandatory
secret-free observed identity: PostgreSQL `system_identifier`, current
`timeline_id`, database OID, source-table OID, and publication OID. Strict
preflight requires positive values for all five, requires the connector login
to execute `pg_control_system()` and `pg_control_checkpoint()`, and binds the
observed tuple into the evidence/report fingerprints and keyed immutable
manifest. Apply, reset-for-resnapshot, start, resume, and decommission
re-observe it under the exclusive control/destructive fence. DNS retargeting,
failover, restore, or named-object replacement that changes a bound member
therefore fails closed before backend or connector-state mutation.

Dedicated publication admission also requires explicit relation membership:
the publication is not `FOR ALL TABLES`, expands to exactly the declared table,
has zero `pg_publication_namespace` memberships, and publishes insert, update,
and delete. PostgreSQL 15+ `FOR TABLES IN SCHEMA` is rejected even when its
current expansion contains only one table, because later table creation could
silently widen it.

`PostgresDeploymentLedger` control schema v3 has append-only revisions, a
mutable per-name head, one active operation per pipeline, immutable terminal
operation receipts, and a `cdc_source_ownership` table keyed by unsigned
physical ID. Its six relations are `control_schema_metadata`,
`deployment_ledger`, `cdc_source_ownership`, `deployment_operations`,
`deployment_ledger_revisions`, and `deployment_operation_receipts`. The
reviewed migration upgrades only exact recognized v1/v2 layouts, uses a
`migration_in_progress` marker, installs update/delete-rejecting triggers on
the append-only tables, records the v3 checksum, and then requires complete
physical catalog attestation. Admission locks the
logical row and old/target ownership rows, transaction-locks the union of
physical IDs, rejects foreign owners, then changes ledger and ownership only
after backend success. A pipeline-name advisory lock is insufficient by itself;
all potentially overlapping controllers MUST share the same PostgreSQL ledger
database, schema, and tables.
The logical row stores Feldera's generated immutable UUIDv7 in a PostgreSQL
`UUID NOT NULL` column and its positive monotonic core version in `BIGINT NOT
NULL`. The pair comes only from the direct causal create/update response.
Pre-amendment rows with either value absent are not migration authority.

A generation-greater-than-one planning acknowledgement records intent only.
Native transition authority comes from
`target.reset_for_resnapshot(prior=old, destructive_acknowledged=True)`. Under
the exclusive pipeline lease and exact prior ledger admission, that operation
accepts only an absent backend or exact stopped prior/pending-target program,
resets prior physical state, verifies the target clean, and returns an opaque
process-local token bound to both manifests and both ID sets. A
domain-separated HMAC authenticates every prior/target binding plus the prior
compiled program's name and hashes; validation reconstructs that program and
recomputes its keyed identity, detecting even `object.__setattr__` tampering.
Shared IDs are
reset using target credentials; changed target IDs are never deleted and must
already be clean. Both target apply and start require the matching token, and
every start also requires the separate boolean acknowledgement. A forced stop
followed by a boolean-only start is refused while ETL state remains.

Replication-slot drops are nontransactional. If a later operation fails, ETL
row deletion can roll back while dropped slots remain absent; the exact stopped
reset is retried until final cleanliness is verified. If target deployment
succeeds but ledger commit fails, the ledger remains prior and backend may be
exact stopped target. Repeating the reset remints the process-local token, and
apply then reissues the complete exact target PUT. Only that retry's direct
causal UUIDv7/core-version response can be committed with target ownership.
First creation follows the same rule: ledger absence plus an exact stopped
target permits causal reassertion, never adoption; all other untracked states
are drift.

Before reset or backend mutation, control schema v3 records immutable operation
intent. Verified reset atomically advances the operation checkpoint and poisons
the head, so prepared status and data paths reject the deployment until exact
recovery finalizes it. Owner/state epochs fence stale ledger writes; immutable
terminal receipts make exact UUID-and-intent response-loss retries idempotent.
They cannot prove that an already-dispatched SDK mutation in another live
process has ended, so safe unattended cross-process takeover remains a
production requirement.

A fresh caller UUID against an exact already-serving deployment writes one
immutable serving receipt after revalidation inside the existing admission
transaction. It opens no nested transaction and creates no active operation,
revision, ownership/head change, or backend call. Exact replay returns the
receipt; conflicting UUID reuse fails closed.

`decommission(destructive_acknowledged=True)` requires the exact applied
manifest, exclusive lease, stopped exact backend (or absence during retry), and
verified connector reset. It clears backend storage, releases physical IDs, and
sets `decommissioned=true` atomically in the logical ledger. The name remains a
permanent tombstone, while its physical IDs may be reused by a different name.
If backend deletion succeeded but ledger release did not, retry completes the
tombstone from the still-durable prior admission. If the release commit
succeeded but its result was lost, retry accepts only the exact
ownership-free tombstone with no backend as already complete; every mismatched
tombstone/backend/ownership combination remains drift.

Durable and backend deployment identities are not raw compiler hashes.
`DeploymentManifest.create()` requires a distinct application-owned
`deployment_identity_key` of at least 32 bytes and derives domain-separated
HMAC-SHA256 program and manifest identities. The same key is required by every
controller that must agree about a deployment. Feldera tags, ledger rows,
resnapshot tokens, inspections, and deployment results use those keyed
identities; raw secret-derived program/manifest hashes are never persisted or
publicly serialized. Key rotation deliberately fails closed and therefore
requires an explicit migration or decommission/recreate plan. This key is
separate from the at-least-32-byte HMAC cursor-signing key shared by FastAPI
workers.

## Consistency contract

PostgreSQL is the source of truth. CDC is asynchronous.

V1 deployment is structurally closed: compiler provenance must show that every
source and view used the structured model, no prelude/epilogue SQL escape hatch
was used, every source has exactly one uniquely named
`postgres_cdc_input` connector, and no view/output connector exists. Generic
compilation remains broader, but controller admission never infers provenance
from SQL substrings.

The v1 safety target is quiescent equivalence: when commits cease and every
connector has caught up, a view equals its batch-oracle query over committed
PostgreSQL state.

V1 does not promise:

- read-your-own-write across PostgreSQL and Feldera;
- atomic visibility of one PostgreSQL transaction spanning multiple source
  tables, because connector progress is table-scoped and this upstream behavior
  is not documented as one DBSP transaction;
- exactly-once or lossless crash recovery in the open-source deployment;
- gap-free delivery after an explicitly lossy subscriber overflows.

Snapshots describe one observed Feldera engine state. Subscription chunks retain
upstream order within a stream. A bounded queue either backpressures in reliable
mode or emits an explicit overflow/resync marker in lossy mode.

The pinned HTTP output endpoint has one upstream sender. Alpha permits one live
SDK listener globally per pipeline/view and requires application fan-out for
multiple consumers. A second listener may evict the first; unexpected EOF,
requests-layer timeout, truncated chunk/transport end, or eviction is terminal
`resync_required` with
`lossless=false`. Only explicit `max_batches` completion is normal. Public
consumers must resnapshot after every such terminal record.

## V1 scope

Required:

- strict schema reflection/type mapping and diagnostics;
- deterministic manifest compilation and hashing;
- read-only CDC prerequisite checks and separately generated provisioning SQL;
- non-mutating runtime connector-generation admission and runtime identity;
- explicit user-authored Feldera SQL;
- shared-ledger physical-source ownership, shared read leases, and exclusive
  lock-serialized mutation;
- domain-separated keyed deployment identities, token-bound full resnapshot,
  crash-safe retry, and tombstoned decommission;
- lifecycle/status/snapshot/subscription APIs;
- redacted operational reports/errors and explicit secret handling for executable
  connector SQL;
- unit, contract, PostgreSQL integration, Quint, and real stock-Feldera negative
  conformance tests;
- an attested one-patch-overlay Chinook differential test for generation-one
  initial snapshot, cross-table insert, update, delete, rollback,
  pause/write/resume convergence, forced-stop restart refusal, a full
  token-bound generation-two resnapshot with an eleventh view, old-generation
  FastAPI fencing, and tombstoned decommission;
- formal coverage for constraint failure, plus formal/unit coverage for schema
  drift, subscriber overflow, WAL loss, duplicate delivery, and split
  cross-table visibility.

Start retries validate acknowledgement, target-bound token, ledger, and keyed
backend identity before reconciliation. An exact already-running or
already-paused requested target returns `changed=false` without reissuing start
or incorrectly requiring connector state to remain pristine after the server
may have begun consuming; cleanliness is still mandatory before an actual
start mutation.

Prepared status, readiness, query, and subscription fences prove the exact
control-plane identity and backend serving state, not continuous source
freshness. They do not re-reflect PostgreSQL catalogs or rerun publication,
ownership, privilege, and preflight checks on every read, and prove no connector
continuity/catch-up or snapshot-completion fact. Out-of-band source/publication
drift can therefore leave a running backend apparently ready while its view is
stale or incomplete. Inspection is point-in-time and non-authoritative:
source/runtime/preflight inconsistency is `BLOCKED`; durable
ledger/backend/physical-ownership disagreement is `DRIFT`. A known or suspected
source-contract violation invalidates reads and requires pause/shutdown,
operator reconciliation, and full resnapshot unless continuity is independently
proven. V1 requires scheduled inspection plus independent freshness monitoring
when prompt detection matters and performs no per-read source validation; a
built-in continuous drift monitor is a production gate.

Prepared subscription advances do not retain a PostgreSQL advisory lease while
the SDK blocks. They perform exact keyed-manifest, physical-ownership,
live-executable-content, and `RUNNING` probes under short shared leases both
before and after the HTTP read. A concurrent exclusive mutation is allowed to
finish between them, and its post-probe mismatch prevents the returned batch
from reaching the consumer.

Deferred:

- SQLAlchemy query-expression translation;
- managed recursive SQL, pending qualified semantics, output schema/key rules,
  dependency/SCC planning, and nontermination/resource policy;
- PostgreSQL output sinks;
- direct/native DBSP backend;
- multi-backend abstractions;
- automatic database mutation during imports or FastAPI startup;
- synchronous commit-to-view barriers;
- claims of exactly-once processing.
- offset pagination or reliable public HTTP subscriptions;
- `TRUNCATE` on a CDC source after initial snapshot.

## Release gates

The alpha Python package and native-CDC runtime qualification are separate
release decisions. `0.4.0a1` may publish as a contract/control/validation and
conformance package after its package, formal-model, exact-wheel, and
fail-closed admission tests pass. It qualifies no runtime. The exact official
image and the classifier-only overlay are registered as known broken; even a
probe-level `VERIFIED` result cannot admit either artifact.

The six isolated Chinook/DBSP shards remain a diagnostic workload. A complete
pass would prove the declared path only against that diagnostic executable. It
would not prove upstream support, production security/operations, other
architectures, arbitrary SQL/data, cursor-vector quiescence, cross-table
atomicity, exactly-once recovery, long-running behavior, or scale.

Six-way isolation is a diagnostic and critical-path decision, not authority to
drop a failing workload. The preceding combined gate observed tutorial 09's
fifth committed 500-row batch remain unacknowledged by the Feldera view:
`t02_record_count` stayed at 2,000 rather than 2,500 for 278.566 seconds and 748
observations. Tutorial 11 also did not converge. Those facts establish failed
conformance but do not yet prove whether connector liveness, runtime scheduling,
or state retained from earlier tests caused either symptom. `dbsp-t09` and
`dbsp-t11` therefore remain exact mandatory jobs in fresh stacks. Their failure
blocks the corresponding runtime capability claims, not publication of an alpha
package whose qualification registry is empty. Production native CDC remains
blocked until an official unmodified Feldera runtime contains the classifier
fix and passes the same tests. This candidate qualification does not assign the
present liveness symptom to one subsystem.

The first six-shard run at commit `84127d0` then passed every shard and exact
18-file assembly in 17 minutes 12 seconds, with tutorial 09 and tutorial 11 both
passing independently. This validates fresh-stack sharding as a diagnostic and
critical-path improvement. It does not retroactively turn the combined failure
into a pass or identify its precise cause.

The historical pre-0.4 controlled local positive run completed on 2026-07-25. Its complete JUnit
records `tests=2`, `passed=1`, `skipped=1`, `failures=0`, `errors=0`, and
suite time `216.375` seconds; the runner completed in `216.38` seconds with 685
deselections and one third-party Starlette warning. The JUnit SHA-256 is
`244a9c03b372f1aae66624c8f3daac5f229599292c7acb19db70340c82ce0ac7`,
the CycloneDX SHA-256 is
`873687bd84822aa4be783ce5571ecc175ec3b1d1c9e8518c5423d2dfd602fd12`,
the attestation SHA-256 is
`5b709c7fe26eb33f7900fb572060aef9f11a342282976f4db189f4601a37f071`,
and the subject manifest is
`sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`.
It does not satisfy the 0.4 six-shard, 18-file GHCR diagnostic evidence set.
The auxiliary config digest is
`sha256:2602eac16a8defdcf6c2f8c3a36fd2a6c2a58db3288dcbebafb984be1c4ed343`,
and the pipeline-manager binary SHA-256 is
`967c24de72c6c5c5c3fd063b8a37294b45022e6a8f074532198f37f5caf95d3b`.
`verify --require-passed` succeeded, but the attestation remains unsigned local
test evidence and explicitly marks the image production-ineligible.

A release beyond alpha remains blocked until an **unmodified, supportable
upstream runtime** passes native-CDC admission and tests characterize and
document:

1. connector-owned `etl` state-store creation/migration under a documented
   least-privilege role;
2. multi-table PostgreSQL transaction behavior across independent CDC connectors;
3. restart and replay convergence for the exact pinned open-source version;
4. WAL retention, connector lag, and subscriber backpressure failure surfaces;
5. controller exclusion under concurrent deployment attempts;
6. schema drift detection before an unsafe program replacement;
7. eventual equality with the PostgreSQL batch oracle after every mutation
   scenario.
8. durable generation fencing, idempotent retry, and exact
   version/revision/build-ID/platform/image identity matching for every
   deployment.
9. continuous source/publication drift detection and a trustworthy freshness
   signal while a backend remains in a serving state.
10. safe unattended cross-process recovery through durably observed worker
    completion, or a persisted dispatch lease/deadline plus post-expiry backend
    reconciliation that excludes concurrent external mutations. An arbitrary
    elapsed-time grace period is not sufficient.

## Consequences

The package has differentiated value only when its contract compiler, preflight
diagnostics, ownership rules, formal model, and conformance tests are stronger than
using the Feldera SDK directly. It deliberately exposes upstream limitations
instead of masking them. Fixed, in-process circuits remain a valid separate
product, but adding that backend here would create misleading portability without
sharing the same consistency or lifecycle semantics.
