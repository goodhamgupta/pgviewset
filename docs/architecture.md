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

Compiler capability is not managed-support scope. The high-level native facade
does not expose recursive SQL. A low-level caller can pass recursive Feldera SQL
through opaque `ProgramSql`, but that use is experimental and outside managed
support; PgViewKit does not claim a general recursive-SQL classifier. The
isolated tutorial programs exercise compiler/runtime conformance only. Managed
recursion still needs an upstream-qualified semantic profile, recursive output
schema/key rules, dependency/SCC planning, and a nontermination/resource
policy.

The integration still adds useful application-level behavior: deterministic schema
compilation, explicit compatibility diagnostics, fail-closed runtime admission,
deployment ownership, FastAPI lifespan and dependencies, bounded subscription
workers, redacted operational diagnostics, and tests that compare incremental
results with PostgreSQL. Executable connector SQL contains the injected
PostgreSQL URI and is therefore secret material; this package does not claim
otherwise.

### Version 0.4 composition and reconciliation boundary

`0.4.0a1` exposes a declarative facade over the same compiler/controller/service
path. It is intentionally composition, not a second deployment engine:

```text
NativePostgresPipeline
  |
  +-- plan(backend, generation, expected identity,
  |        postgres_connection_resolver)
  |     +-- reflect every live relation
  |     +-- compare optional declared SQLAlchemy shape
  |     +-- render deterministic Feldera program SQL
  |     +-- compile secret-free source contracts
  |     +-- probe runtime capability
  |     +-- run read-only PostgreSQL preflight
  |     `-- return secret-bearing NativePostgresPlan
  |           `-- safe NativePostgresPreparationReport
  |
  `-- prepare(... existing lock + ledger ...)
        `-- PreparedNativePostgresPipeline
              +-- inspect() -> advisory DeploymentInspection
              +-- reset_for_resnapshot(prior, destructive acknowledgement)
              |      -> opaque prior/target-bound token
              +-- apply(token)/start(acknowledgement, token)
              |      -> exclusive mutation lease
              +-- pause/resume/shutdown/decommission
              |      -> exclusive mutation lease
              `-- service   -> existing PGViewService
                    `-- status/snapshot/subscribe -> shared read lease
```

`NativePostgresPreparationReport` is a deliberately separate public projection.
It contains normalized source contracts, stable blocker/check codes, reviewed
setup statements, operator-safe source-contract and runtime-identity
fingerprints, and explicit `resnapshot_required` and
`resnapshot_acknowledged` flags. It has no program-hash or spec-hash field.
Its source-schema fingerprint and strict preflight fingerprints use
`exclude=True`; they remain available to trusted in-process controller code but are absent from `model_dump()` and JSON.
The public projection also contains no connector URI, credential, TLS content,
compiled SQL, source rows, cursor, or raw exception. The internal
`NativePostgresPlan` retains secret-bearing connector/program material and has a
redacted representation.

Neither `plan()` nor `inspect()` mutates PostgreSQL or Feldera. They do not
execute setup SQL, create/alter the ledger, acquire the deployment lock, create
or replace a pipeline, or start a runtime. Generated source/publication,
replica-identity, mandatory truncate-guard, and shared state-store statements
remain output-only until an operator explicitly executes a reviewed migration.

Every facade generation greater than one is conservatively treated as a
replacement/resnapshot boundary. Both `plan()` and `prepare()` require
`resnapshot_acknowledged=True` when `generation > 1`; the acknowledgement is
caller intent, not proof of completed resnapshot and not mutation authority.
For a native transition, the prepared target calls
`reset_for_resnapshot(prior=old, destructive_acknowledged=True)` and receives an
opaque, immutable, process-local `PostgresResnapshotToken`. It binds the exact
pipeline name, prior generation/manifest/program/physical IDs, and target
generation/manifest/program/physical IDs. A domain-separated HMAC under the
deployment-identity key covers every one of those bindings and the prior
compiled program's name/spec/program hashes. Validation reconstructs the prior
`CompiledProgram`, recomputes its keyed identity, and uses constant-time tag
comparison, so bypassing immutability with `object.__setattr__` still fails
closed. Both generation-greater-than-one `apply()`
and `start()` require that matching token. Every start independently requires
`resnapshot_acknowledged=True`, including generation one; every
generation-greater-than-one attempt authenticates the exact target token.
Connector state and replication slots must be clean immediately before an
actual stopped-to-target mutation. No boolean acknowledgement is proof of a
reset.

A start response can be lost after the server changes state and begins
consuming. An exact retry still validates acknowledgement, target-bound token,
ledger, and keyed backend identity under the exclusive fence. If the observed
state already equals the requested target—`running` for start or `paused` for
start-paused—the controller returns `changed=false` without reissuing start or
requiring connector state to remain pristine. Clean target connector state is
required immediately before an actual start mutation.
The backend adapter applies the same exact-target rule to lifecycle retries:
usable `running`, `paused`, and `stopped` targets return `changed=false`
without repeating their SDK action.

The reset accepts only an absent backend or an exact stopped prior/pending
target program. It deletes the prior generation's physical identities, using
target credentials when an ID is shared. A changed target identity is never
deleted implicitly and must already be clean. Since replication-slot deletion
is not transactional, a failure after slot drops may roll back ETL-row deletes
without restoring the slots. The backend stays stopped and the exact reset is
retried idempotently to mint a new token. This also reconstructs authority after
a process crash: if target deployment succeeded but ledger commit did not, the
durable ledger remains prior, the backend may be exact stopped target, a repeat
reset remints a token. Apply then causally reasserts the complete target body
with an exact PUT and commits only the immutable Feldera UUIDv7 and monotonic
core version returned directly by that attempt; it never adopts the observed
target as authority.

Control schema v3 records immutable apply, resnapshot, or decommission intent
before externally committed reset or backend work. Once reset is verified, the
operation and head advance atomically to a read-poisoning phase; prepared status
and every data path reject the active operation even if the prior backend still
exists. Checkpoints and terminal finalization use UUID/owner/state-epoch
compare-and-set, and terminal results append an immutable receipt in the same
transaction as the head/revision/ownership transition. Exact UUID-and-intent
retries retrieve that result; conflicting reuse fails closed. Recovery keeps
the backend stopped and resumes only the exact inspected operation. Epochs
prevent stale ledger writes but do not prove an older live SDK call has ended,
so unattended cross-process takeover remains a production blocker.

`DeploymentInspector` reads desired manifest state, runtime identity and
capability, live source schema, complete PostgreSQL preflight, the deployment
ledger, its sorted physical-ID ownership rows, backend status, and the two-part
deployed keyed program identity plus the durable/live UUIDv7 and core version.
Its result is point-in-time evidence with
`authoritative=false`:

| Disposition | Meaning | Representative stable reasons |
|---|---|---|
| `APPLY` | No tracked deployment exists, or a newer generation is eligible after current checks. | `APPLY_ABSENT` |
| `NOOP` | Ledger generation/keyed manifest identity, exact sorted physical-ID ownership set, usable backend, deployed keyed program identity, immutable UUIDv7, and core version exactly match. | `EXACT_DEPLOYMENT` |
| `BLOCKED` | Current evidence is unavailable, unverifiable, unsupported, or inconsistent with the desired runtime/source. | `LEDGER_UNAVAILABLE`, `RUNTIME_AUTH_FAILED`, `RUNTIME_CAPABILITY_UNKNOWN`, `RUNTIME_CAPABILITY_UNSUPPORTED`, `RUNTIME_IDENTITY_MISMATCH`, `SCHEMA_INSPECTION_FAILED`, `SCHEMA_DRIFT`, `PREFLIGHT_FAILED`, `PREFLIGHT_DRIFT`, `BACKEND_UNAVAILABLE` |
| `DRIFT` | Ledger/backend existence, physical ownership, usability, or keyed program identity disagree. | `BACKEND_UNTRACKED`, `BACKEND_MISSING`, `BACKEND_PROGRAM_DRIFT`, `BACKEND_STATE_UNUSABLE`, `LEDGER_BACKEND_DRIFT`, `CDC_OWNERSHIP_DRIFT` |
| `STALE` | Desired generation is below the durable generation, or the logical name is permanently decommissioned. | `GENERATION_STALE`, `PIPELINE_DECOMMISSIONED` |
| `CONFLICT` | Desired and durable generations match but keyed manifest identities differ. | `GENERATION_CONFLICT` |

Reason codes, failed preflight check codes, normalized lifecycle states,
booleans, and operator-safe structural/runtime fingerprints are bounded and
safe to serialize. Desired/ledger manifest identities and
desired/backend program identities are excluded from inspection serialization.
URI/role details, raw SQL,
backend error text, and raw catalog messages are absent. Connector cursor, lag,
and snapshot progress are explicitly `None`; no synthetic freshness signal is
inferred from pipeline status.

Inspection never becomes mutation authority. `PreparedNativePostgresPipeline`
delegates apply to the existing controller, which takes its per-pipeline lock
and then re-observes capability/runtime identity, live reflected schema,
logical-replication preflight, ledger generation/keyed identity, backend
status, and keyed-identity tags. Apply, reset-for-resnapshot, start, and resume
perform their applicable live runtime/capability observation as the first work
inside the exclusive fence; pause, shutdown, and decommission do not require a
live CDC-capability observation. An `APPLY` inspection may be stale immediately
after return; the in-lock observations decide whether create-or-replace can
proceed.
Program-validation and source-contract-diff endpoints are useful future typed
dry-run evidence, but they likewise must never be accepted as mutation tokens.

`CompiledSourceContract` normalizes only structural identity: source and
connector names, a SHA-256 fingerprint of the effective PostgreSQL host/port,
database/schema/table/publication, materialization, ordered columns, SQL types,
nullability, key positions, and a `has_default` boolean. It excludes connector
URIs, endpoint text, and default expressions. SQLAlchemy
registration/reflection deliberately omits server defaults because CDC receives
already-materialized values, so live facade contracts carry
`has_default=false` and do not claim to detect server-default drift.
`diff_source_contracts()` sorts changes deterministically and never infers a
rename:

- identical contracts need no new generation;
- additions require recompile and a newer generation;
- a change between default-present and default-absent requires recompile and a
  newer generation; changing one expression to another while both remain
  present is intentionally not observable;
- `ENDPOINT_CHANGED`, removals,
  source/relation/connector/publication/materialization rebinding,
  type/nullability/key changes, and column or primary-key reordering require
  a newer generation plus rebuild/resnapshot.

`OperationObserver` is dependency-free but is invoked synchronously in the
caller's control path. The facade emits one field-bounded event after planning
(`PREPARE`), inspect, apply, reset-for-resnapshot, decommission, status, start,
pause, resume, and shutdown completion. `prepare()` passes the same observer
into `PGViewService`, whose
asynchronous status/readiness, snapshot, and whole-subscription-lifetime
operations emit `STATUS`, `QUERY`, and `SUBSCRIBE`. FastAPI uses those read-only
service paths and may expose advisory inspection, but it adds no lifecycle
mutation route. Event dimensions are pipeline name, optional positive
generation, action, outcome, bounded duration, normalized
state/disposition/reason, and an optional runtime identity fingerprint. It
never receives SQL, connector configuration, row data, cursor values, or raw
exception text. An observer can delay caller completion and stream teardown, so
implementations must be nonblocking, return promptly, and offload export
asynchronously themselves. Callback exceptions—including `BaseException`—are
swallowed and cannot replace the operation result or original failure; no
latency or liveness isolation is claimed.

Every immutable deployment manifest explicitly accepts the alpha gate and binds
the compiler's connector-secret-free source-schema fingerprint. For native CDC,
that fingerprint includes the Feldera source name and PostgreSQL
database/schema/table identity in addition to columns and keys. A caller-supplied
inspector re-reflects the schema and reattaches the declared connector identity
under the controller lock and before the ledger opens its database transaction;
drift aborts before backend mutation or ledger admission.

Every native connector also requires one secret-free
`PostgresPreflightEvidence`, created from a successful
`validate_logical_replication()` report. The keyed manifest identity
authenticates both the evidence's connector-identity fingerprint and complete
report fingerprint. On
every apply—including an idempotent generation retry—the controller calls the
package validator again through a trusted connection resolver after schema
inspection and before ledger admission. Callers may select a real connection;
they cannot inject a report/validator callback. Session role/database checks,
source table, publication, privileges, replica identity, RLS safety, and
state-store DDL authority are therefore re-observed rather than trusted from a
cached manifest.

Raw `SourceTable.ddl` that embeds native PostgreSQL CDC is rejected because it
has no structured schema metadata or connector identity to inspect independently.
The Feldera SDK deployment call uses synchronous create-or-replace semantics
(`replace=True`, `wait=True`) only. The synchronous facade invokes it directly;
the asyncio facade awaits the same bounded, non-abandoning work through the
application-owned `AsyncExecutionPool`.

### Native async execution boundary

The declarative path has a mode-pure async counterpart rather than a wrapper
that submits synchronous SQLAlchemy work to a thread:

```text
operator task / FastAPI task
    |
    +-- direct await --> AsyncEngine / AsyncConnection
    |                    reflection, preflight, lock, ledger,
    |                    inspection, reset, transaction cleanup
    |
    `-- bounded worker island --> synchronous Feldera SDK / data callback
                                 and explicitly isolated CPU-only work
```

`NativePostgresPipeline.plan_async()` and `prepare_async()` require a native
async resolver, async lock, async ledger, and, when supplied, async readable
ledger. The resolver must be an `async def` callable whose awaited result is a
SQLAlchemy `AsyncEngine` or `AsyncConnection`. Mixed shapes are rejected before
backend or database reads: a synchronous resolver cannot return an async
connectable on the caller's behalf, and an async resolver cannot return a
synchronous engine. `AsyncPreparedNativePostgresPipeline` then exposes
awaitable inspection, apply, resnapshot reset, status, lifecycle, and
decommission operations while retaining the same manifest, ownership, and
reconciliation semantics as the synchronous facade.

The high-level async orchestration API is explicitly **asyncio-only** because
SQLAlchemy's `AsyncEngine` and supported PostgreSQL async drivers are
asyncio-based. The separate synchronous facade remains supported and does not
require an `AsyncExecutionPool`. AnyIO remains an internal service/concurrency
dependency and selected service primitives are exercised under Trio, but this
is not a public promise that `plan_async()`, `prepare_async()`, the async prepared
facade, FastAPI router, or their SQLAlchemy resources can run on Trio.

Every high-level async plan or prepared facade borrows an explicit,
application-owned `AsyncExecutionPool`. Planning holds a temporary lease;
`AsyncPreparedNativePostgresPipeline` holds its lease for the complete facade
lifetime. The application closes prepared facades before closing the shared
pool. Pool close enters draining state, waits for all leases and dispatched
workers, and never releases capacity for a synchronous callback that is still
running. PgViewKit never creates an implicit high-level pool and never closes a
pool while another prepared facade owns a lease.

All SQLAlchemy async operations remain native awaits. No reflection, preflight,
query, transaction, advisory lock, ledger operation, state reset, close, or
rollback is executed through `AsyncEngine.sync_engine` or inside a worker.
Identifier validation and SQL rendering may reuse pure synchronous shapes that
never touch the connectable. The only other synchronous-engine observation is
best-effort engine/pool **object identity**, used without connecting to reject
aliases that cannot preserve lock-session affinity.

Connection ownership is explicit:

- An application-supplied `AsyncEngine` remains application-owned and is never
  disposed. PgViewKit owns only child checkouts it opens and closes those
  checkouts after cleanup completes.
- An application-supplied `AsyncConnection` remains open. Planning/reflection
  and the read-only ledger reader preserve a pre-existing caller transaction.
  When they create only an implicit read transaction, they roll it back before
  returning an otherwise-idle borrowed connection.
- Advisory-lock, ledger-mutation, and connector-reset operations require a
  borrowed connection to be idle. They reject a caller-owned active
  transaction, own only the transactions they begin, and return the connection
  open and idle. A protocol/cleanup failure that makes session state uncertain
  invalidates the connection before pool reuse.
- Reflection and strict preflight for each source run on one connection.
  During a fenced prepared operation, returning the exact control connectable
  from the source resolver permits schema/preflight work to reuse the
  lock-owning connection.

The built-in async lock, ledger, default ledger reader, and source resolver
should therefore receive the **same object** when they share a database pool.
The controller can then hold the session-level advisory lock and execute
connection-bound ledger/schema/preflight work without another checkout. The
live PostgreSQL integration suite exercises serial
plan/apply/lifecycle/decommission operations with both a shared `AsyncEngine`
and a borrowed `AsyncConnection` backed by `pool_size=1, max_overflow=0`;
neither path attempts a nested checkout. A
different source `AsyncConnection` from the control engine, two source/control
async-engine facade objects over the same pool, or nonidentical lock/ledger
connectables sharing an engine/pool are rejected before I/O because they cannot
be fused safely.
Genuinely independent engines remain independent sessions and must have pools
sized for their separate lock, ledger, inspection, and source work.
Pool-size-one support does not make concurrent reads consume one connection:
each independent operation still needs a checkout and will serialize or meet
its configured pool timeout.

The bounded worker island has a truthful cancellation contract. Waiting to
acquire worker capacity or the controller lock remains cancellable. After a
synchronous SDK/data callback is dispatched, cancellation is remembered but
not delivered until the worker returns; capacity is never released while a
thread still touches caller resources. Once a mutating operation crosses its
acquisition marker, backend mutation, async durable reconciliation,
commit/rollback, connection cleanup, and advisory unlock complete under a
shield before direct `asyncio.Task.cancel()` or AnyIO cancellation is reraised.
Repeated cancellation cannot orphan the child task. Native async close,
rollback, commit, and unlock operations use the same complete-before-cancel
rule. Consequently `CancelledError` does **not** prove that a deployment
mutation did not occur; the recovery action is an exact idempotent retry that
observes and reconciles durable/backend state.

`PGViewService` supplies the FastAPI-facing lifecycle independently of pipeline
lifecycle:

```text
OPEN -- drain() ----------------------> DRAINING
  |                                      |
  `-- aclose() --------------------------+
                                         |
                        all admitted work and iterator cleanup complete
                                         |
                                         v
                                       CLOSED
```

Only `OPEN` admits unary calls or subscriptions. `drain()` monotonically enters
`DRAINING`, rejects new work, signals every active subscription, waits for
already-admitted work, and remains draining. `aclose()` performs or continues
that drain, waits for dispatched unary/subscription workers and iterator
cleanup, and enters `CLOSED` only when the active count reaches zero. A timeout
leaves the service in `DRAINING`; a later `aclose()` can finish it. Concurrent
close calls are idempotent, and neither service method disposes a caller
engine, closes a borrowed connection, nor closes the caller-owned backend.

An async subscription owns its service admission and subscription semaphore
for its complete lifetime, including synchronous SDK iterator construction,
every `next()`, and SDK `close()`. When the generator yields a batch, its frame
is suspended in consumer-owned code. Service shutdown can set the stream's stop
signal but cannot run that suspended frame; the consumer must resume the
iterator or call its `aclose()` (normally from `finally`) before service close
can finish. A semaphore, rather than a task-owned capacity token, deliberately
allows a different task to resume or close the iterator. Cancellation of a
blocking SDK `next()` or `close()` waits for that bounded worker, which is why
finite transport and listener timeouts are part of the service contract.

Awaitability does not move deployment authority into FastAPI. An operator job
or other controlled task performs `prepare_async()`, `apply()`, reset, and
pipeline lifecycle work. Public request handlers receive only the prepared
read service and optional async inspection provider. The FastAPI lifespan may
check readiness and call `service.aclose()`; it never creates, replaces, starts,
resets, or decommissions a pipeline. The async path remains native PostgreSQL
CDC end to end and has no Kafka, Debezium, polling, or dual-transport fallback.

### Physical PostgreSQL CDC identity and global ownership

Feldera `0.324.0` embeds Supabase ETL and identifies a connector with unsigned
XXH3-64 over these exact UTF-8 bytes:

```text
host ":" decimal_port "/" database_path NUL publication NUL normalized_source_table
```

The port defaults to `5432`. URI scheme, username, password, role, and TLS
material do not participate. The unsigned value names the exact apply slot
`supabase_etl_apply_<id>` and every table-snapshot slot beginning
`supabase_etl_table_sync_<id>_`; its two's-complement signed `BIGINT` value is
stored in `etl.replication_state`, `etl.table_schemas`,
`etl.destination_tables_metadata`, and `etl.replication_progress`. PgViewKit
uses `xxhash.xxh3_64_intdigest` to reproduce this pinned formula and rejects a
duplicate physical ID in a reset group, facade, manifest, or ledger admission.

This destructive identity calculation is defined only for a strict canonical
URI subset: exact lower-case `postgres` or `postgresql`; nonempty unescaped ASCII
username and optional unescaped ASCII password; lower-case ASCII DNS labels or
canonical four-part decimal IPv4; optional canonical unsigned-decimal port in
`1..65535`; and one nonempty unescaped ASCII database path segment other than
`.` or `..`. Query parameters, fragments, IPv6, Unicode/IDN hosts, percent
escapes, upper-case DNS, empty/overlong/hyphen-edge DNS labels, abbreviated or
integer-form IPv4, leading-zero IPv4/ports, numeric-final-label DNS names, and
multi-segment database paths fail construction. This prevents Python URL
canonicalization from selecting different state than the pinned Rust parser.

The resulting endpoint fingerprint hashes normalized host and port. Strict
preflight additionally observes PostgreSQL `system_identifier`, current
`timeline_id`, database OID, source-table OID, and publication OID, alongside
role, database/schema/table/publication names, server version, WAL mode, and
the mandatory checks. The five positive integer identity fields are
secret-free and fingerprint-bound into immutable manifest evidence. The
connector login therefore needs `EXECUTE` on `pg_control_system()` and
`pg_control_checkpoint()`; inability to observe either identity fails closed.
Validation uses a read-only privilege query followed by a read-only
catalog/identity query and reports the five mandatory stable checks
`control_system_identity`, `control_checkpoint_identity`,
`database_oid_identity`, `source_table_oid_identity`, and
`publication_oid_identity`. The second query conditionally calls only control
functions authorized by the first; a privilege race still fails closed.
Apply, reset-for-resnapshot, start, resume, and decommission re-observe the
complete identity inside the exclusive mutation/destructive fence. A DNS
retarget, failover, restore, database recreation, relation replacement, or
publication replacement that changes any bound value is rejected before
backend or connector-state mutation.

`PostgresDeploymentLedger` is the authoritative compare-and-set for both the
logical name and physical IDs. Its reviewed control-schema-v3 migration creates
`control_schema_metadata`, the mutable `deployment_ledger` head,
`cdc_source_ownership`, `deployment_operations`, append-only
`deployment_ledger_revisions`, and append-only
`deployment_operation_receipts`; setup is never implicit. The same exact
migration upgrades recognized v1/v2 layouts, marks the migration in progress,
installs immutable revision/receipt triggers, and commits only after recording
the v3 schema checksum. Startup attests the complete physical catalog rather
than trusting that metadata row alone. Admission
row-locks the logical pipeline and owned rows, takes transaction advisory locks
for the union of old and target physical IDs, rejects orphaned or mismatched
ownership, rejects any target owned by a different pipeline, and atomically
claims the target/releases removed IDs only after backend success. A
pipeline-name advisory lock alone cannot provide this global property. Every
controller that could address overlapping sources MUST use the same ledger
database, schema, and complete attested v3 relation set. When facade preparation
derives its
read-only inspector from `PostgresDeploymentLedger`, it forwards the writer's
exact connectable, schema, logical table, and `ownership_table`; a custom
ownership table is never replaced by the default reader setting.

Deployment identities are authenticated separately from physical CDC IDs.
`DeploymentManifest.create(deployment_identity_key=...)` and facade preparation
require an application-owned byte key of at least 32 bytes. Domain-separated
HMAC-SHA256 derives `program_identity` from the pipeline name and internal
compiled-program hash, and `manifest_identity` from the complete immutable
manifest. Only those keyed identities are written to Feldera
`pgviewkit.di1`/`pgviewkit.di2` tags, durable ledger rows, reset tokens,
inspections, and deployment results. Raw secret-derived compiler/manifest
hashes never cross into durable or public artifacts. Every controller that
shares a deployment domain must use the same key; using or rotating to another
key fails authentication/reconciliation closed and requires an explicit
migration or decommission/recreate plan. The deployment key is independent of
the HMAC cursor-signing key.

The two Feldera deployment-identity tags remain replayable metadata. A single
`selector=all` backend observation must additionally compare every executable
input—SQL, Rust UDF, UDF TOML, program configuration, and runtime
configuration—plus the immutable Feldera pipeline UUIDv7 and monotonic core
version against the immutable compiled program and durable admission for every
inspection, lifecycle/read/reset/decommission fence, and post-data-callback
verification. Reading those properties in separate refreshes would permit a
mixed observation and is outside the contract.

PgViewKit locally derives the complete normalized Feldera 0.324
`runtime_config`, materializing every pinned default, and submits that full root
explicitly. The same root returned by `selector=all` must compare by exact
equality; an extra, missing, or changed default is drift. The pinned program
configuration must likewise equal exactly `cache=true`, the requested profile,
`runtime_version=null`, and `use_platform_compiler=false`. SDK builder
environment overrides that populate
`runtime_version` or enable `use_platform_compiler` are rejected before
deployment, because their compiler inputs are absent from the authenticated
manifest.

Every successful exact PUT returns a Feldera-generated immutable UUIDv7 and
positive core version. The core version is monotonic for that UUID. The ledger
stores the pair from the causal create/update response, never from a later GET.
An exact first-create or transition retry may observe an exact stopped target,
but observation is not authority: retry reasserts the entire desired PUT body
and binds the new direct response before the transaction may commit. A changed
UUID detects delete/recreate; a changed version under the same UUID detects
mutate/restore even when tags and content were restored.

Terminal apply, resnapshot, and decommission transitions append an immutable
operation receipt in the same PostgreSQL transaction that changes the head,
revision, and physical ownership. A caller-keyed apply against an exact
already-serving deployment appends its receipt inside the existing admission
transaction after revalidation; it opens no nested transaction and creates no
revision, ownership change, active operation, or backend call. A caller-supplied
operation UUID plus its exact immutable intent can therefore retrieve the
original terminal result after response loss; the same UUID with different
intent is a conflict. Receipt rows are history, not mutable command state.

Owner and state epochs compare-and-set every operation checkpoint and prevent a
superseded worker from committing later ledger state. They do **not** prove that
an already-dispatched synchronous Feldera SDK call in another live process has
returned. `0.4.0a1` has no time-based automatic takeover: an operator may present
recovery authority only after independently proving the former worker has
terminated. Safe unattended cross-process takeover remains a production blocker
until worker completion is durably observed, or a dispatch lease/deadline plus
post-expiry reconciliation makes concurrent external mutations impossible.

Legacy ledger rows without a trusted UUID/version pair fail closed
unconditionally, including for a newer requested generation. They require an
explicit operator maintenance migration/reset that establishes a fresh trusted
admission; PgViewKit never auto-adopts or guesses identity.

Successful decommission requires the exact stopped program (or absence on a
retry), resets the full connector state, deletes backend storage, removes
physical ownership, and sets `decommissioned=true` on the durable logical row.
The pipeline name is a permanent tombstone and can never be recreated; the
released physical IDs may be claimed by another name. If backend deletion
succeeds but ledger release fails, retry sees the backend absent and completes
the same tombstone transaction. A release-commit error is indeterminate: the
retry first reads the exact ledger and ownership state. An unchanged active
admission is completed idempotently, while an exact ownership-free tombstone
with no backend is accepted as already complete. Any other combination,
including a backend beside the tombstone, is drift.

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

- PgViewKit is versioned `0.4.0a1`;
- stock `0.324.0` is a live negative diagnostic target;
- the historical fail-closed, lockfile-constrained `linux/arm64` classifier-v1
  overlay extracts only the one-line classifier hunk whose provenance is
  unmerged upstream
  [PR #6652](https://github.com/feldera/feldera/pull/6652), commit
  [`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235);
- that PR-head commit changes eight files, but every other hunk—including its
  durability and shutdown changes—is excluded from classifier-v1;
- the current atomic-completion-v2 diagnostic retains that exact classifier
  patch and adds one separately frozen PostgreSQL CDC completion-ownership
  patch; it is a new runtime identity, not a relabeled v1 image;
- at provenance-lock time that PR is open, unmerged, and has red CI, so it is
  change provenance rather than upstream approval;
- source/controller tests and the exact installed-wheel smoke MUST reject the
  official and both overlay identities as mandatory fail-closed alpha package
  evidence; the live official-image negative case remains diagnostic and does
  not gate publication;
- seven isolated v2 workload shards cover the Chinook differential and all 12
  DBSP tutorial programs, including a dedicated tutorial 08 committed-prefix
  liveness case; every shard is mandatory for a complete 21-file diagnostic
  evidence set, but that diagnostic set does not gate the alpha package;
  recursive tutorials remain outside managed-controller support;
- the overlay is never a production candidate, default runtime, upstream
  support claim, or artifact bundled in the Python distribution;
- a historical pre-0.4 local positive run completed on 2026-07-25 with complete
  JUnit, CycloneDX, and in-toto evidence accepted by `verify --require-passed`;
  it does not satisfy the historical classifier-v1 0.4 six-shard, 18-file GHCR
  diagnostic evidence set or the current v2 seven-shard, 21-file set;
- production readiness remains unclaimed because that pass is test-only
  evidence for the patched diagnostic build.

## Test-only overlay identities and attestation boundary

Classifier-v1 and atomic-completion-v2 are deliberately distinct diagnostic
artifacts. V1 records the earlier one-line classifier experiment and its dated
six-shard, 18-file executions. V2 retains that classifier input and adds the
completion-ownership repair described below; its current protected matrix has
seven shards and 21 required files. Neither identity is qualified or
production-eligible, and evidence from one cannot be substituted for the
other.

The historical classifier-v1 overlay starts from Feldera `0.324.0` image-index digest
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
The repository records the v1 inputs in
[`tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json)
and runs the disposable local stack through
[`compose.verified-e2e.yaml`](../compose.verified-e2e.yaml).

V2 uses the same pinned upstream Feldera source/base/toolchain and verifies two
ordered patch inputs: the exact v1 classifier hunk and the atomic PostgreSQL CDC
completion patch. Its build ID is
`pgviewkit-test-postgres-cdc-atomic-completion-v2`, and its locked construction
inputs live in
[`tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/provenance.lock.json).
The final immutable manifest is generated by the one-shot native-ARM64 builder
and admitted separately; it is not a source input to its own build.

The flat runtime identity is:

```text
(version, revision, build_id, platform, image_digest?)
```

`version`, `revision`, `build_id`, and `platform` are required and non-empty.
`image_digest` remains optional in the general API but is mandatory for every
container conformance lane. The stock lane uses build ID
`feldera-official-0.324.0-arm64`; classifier-v1 uses
`pgviewkit-test-postgres-cdc-classifier-v1`; and v2 uses
`pgviewkit-test-postgres-cdc-atomic-completion-v2`. All use platform
`linux/arm64` and may honestly share the upstream version and revision. A
different build ID prevents the patched executable from impersonating the
official one. Admission compares every required field exactly. It compares a digest only when the
manifest supplies an expected digest, so an observed digest is accepted when
the expectation omits one; supplying an expectation makes exact digest equality
mandatory.

Every overlay run must retain a machine-readable provenance record containing:

- exact upstream version and revision;
- base image-index and resolved platform-manifest digests;
- normalized target platform;
- broad PR-head identity and content hash of the exact extracted classifier
  hunk;
- for v2, the atomic-completion patch content hash and ordered patch-set hash;
- build recipe, context, and toolchain identity;
- both declared network boundaries: locked Cargo dependency population and the
  compile-time pinned PostgreSQL archive download;
- distinct build ID and final Podman OCI manifest digest;
- deterministic CycloneDX 1.6 SBOM and complete JUnit XML;
- in-toto attestation whose subject is that manifest digest (with the config
  digest auxiliary) and whose predicate binds and revalidates the SBOM/JUnit
  hashes and the positive profile's complete JUnit result. The stock-negative
  lane is a separate gate result; Compose/volume teardown occurs after
  attestation verification and is not an attested predicate.

The retained historical pre-0.4 local run has subject manifest
`sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`.
The runner completed in `216.38` seconds with one pass, one expected profile
skip, 685 deselections, and one third-party Starlette warning. JUnit records
`tests=2`, `passed=1`, `skipped=1`, `failures=0`, `errors=0`, and suite time
`216.375` seconds, with SHA-256
`244a9c03b372f1aae66624c8f3daac5f229599292c7acb19db70340c82ce0ac7`.
The CycloneDX SHA-256 is
`873687bd84822aa4be783ce5571ecc175ec3b1d1c9e8518c5423d2dfd602fd12`;
the in-toto attestation SHA-256 is
`5b709c7fe26eb33f7900fb572060aef9f11a342282976f4db189f4601a37f071`.
The auxiliary image-config digest is
`sha256:2602eac16a8defdcf6c2f8c3a36fd2a6c2a58db3288dcbebafb984be1c4ed343`,
and the pipeline-manager binary SHA-256 is
`967c24de72c6c5c5c3fd063b8a37294b45022e6a8f074532198f37f5caf95d3b`.
Verification with `--require-passed` succeeded, while the attestation explicitly
records the image as production-ineligible.

PgViewKit compares identity values supplied by the operator/build system and
reported server version/revision. It does not query a registry, verify a
signature or SBOM, or remotely prove which process is behind a URL. The
provenance record is therefore evidence for a controlled test run, not remote
attestation implemented by the package.

The historical classifier-v1 stop rule was to avoid widening the fork when any
of these conditions occurred:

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

V2 is a separate, bounded experiment: its semantic patch budget is exactly the
two ordered, hashed inputs above. A third Feldera behavioral patch, either
patch drifting from its lock, an unbounded shutdown/HTTP wait, or any proposal
to mark v2 production-eligible stops the experiment. Its additional focused
Rust tests are part of the build contract, not evidence of general recovery or
durability.

If an official release contains a supported fix, the overlays are retired and
the same positive suite is re-run against that unmodified release. If the
v2 overlay cannot pass, the package keeps native PostgreSQL CDC fail-closed and
the positive execution path remains unavailable.

Passing both diagnostic lanes proves a narrow fact: PgViewKit rejects the exact
unmodified runtime cleanly, and the exact attested diagnostic build can compile,
deploy generation one, snapshot ten views, process the declared Chinook
insert/update/delete/rollback workload, preserve an unchanged deterministic
32 KiB externally stored composer when another column changes under mandatory
`REPLICA IDENTITY FULL`, preserve state across
pause/write/resume, converge to PostgreSQL batch oracles, reject restart after a
terminal forced stop while ETL state remains, reset all prior physical
identities, apply/start a token-bound generation two with an eleventh
`album_track_summary` view, fence the old service, and explicitly decommission
the target while retaining its name tombstone. It does
**not** prove checkpointed stop/restart, upstream support, production security
or operability, other platforms, arbitrary SQL or data, cursor-vector
quiescence, cross-table atomic visibility, exactly-once recovery, long-running
reliability, or scale.

### Atomic CDC completion ownership in v2

The tutorial 08 investigation isolated a producer/controller publication race
inside Feldera `0.324.0`'s PostgreSQL CDC adapter. The producer could publish a
data-bearing FIFO queue entry, waking the controller, before registering the
corresponding sender in the shared pending-sender collection. The controller
could flush the queue during that interval. Because completion ownership still
lived outside the terminal queue entry, the flush could overtake registration
and leave the sender's ETL acknowledgement without a future completion owner.
PostgreSQL commits remained durable while the DBSP-visible prefix stopped
advancing.

V2 makes completion ownership linear and non-cloneable:

1. the producer stages every fallible conversion and reservation before any
   shared queue publication;
2. exactly one completion token is attached to the terminal FIFO entry for the
   CDC step before that entry can wake the controller;
3. zero-row and tail cases still nudge the controller so a terminal completion
   cannot wait behind the absence of ordinary data;
4. the controller transfers the token to the completion watcher before
   replying to the producer;
5. watcher-channel closure is fatal and cannot be interpreted as completion;
6. producer, queue, and watcher shutdown paths cancel whichever token they own,
   including paused or table-error waits that predate sender registration.

This establishes one owner at every modeled handoff and prevents the observed
queue-flush/registration inversion. Seven focused Rust regressions exercise the
normal, tail, zero-row, send-failure, watcher-failure, paused, and shutdown
paths. PgViewKit also caps Feldera HTTP retry waits at the caller's remaining
operation deadline, so a convergence fence has a real upper bound.

The repair does not establish a global data-plane frontier. In particular,
Feldera's `total_completed_steps` value is not an exact acknowledgement of all
initiated steps when an output connector can concurrently lag. V2 therefore
does not claim read-your-writes, cross-connector atomicity, sink catch-up,
exactly-once recovery, checkpoint durability, or crash-safe replay. It remains
in the known-broken set and outside every qualified-runtime set.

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

Because the database objects are fixed, positive executions that share one
database MUST be serialized. A local all-tests reproduction uses one
self-contained native-ARM64 Podman/Compose stack and generates a complete JUnit
report, deterministic CycloneDX 1.6 SBOM, and in-toto attestation whose subject
is the local OCI manifest digest. The supported local path is Podman-only:

```sh
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper validates the local artifact, supplies the Compose-provisioned
sentinel and both acknowledgements, starts the already-built image with
`podman compose`, and tears down its volumes by default.

The hosted diagnostic separates image construction from workload execution. The
main-only builder publishes the verified test-only ARM64 artifact as
`ghcr.io/goodhamgupta/pgviewkit-feldera-test` and emits its immutable manifest
digest. The legacy `verified-positive` workflow name is retained as an internal
profile token; the diagnostic accepts only an exact
`ghcr.io/goodhamgupta/pgviewkit-feldera-test@sha256:<64 lowercase hex>`
reference, resolves it once, and supplies it to seven native-ARM64 Podman shards:
`chinook`, `dbsp-safe`, `dbsp-t08`, `dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and
`dbsp-t12`. The matrix may run all seven in parallel, but every job creates a fresh
self-contained PostgreSQL/Feldera Compose stack and fresh volumes. Consequently
a prior tutorial cannot leave connector, catalog, pipeline, or DBSP state for a
later tutorial, and no two jobs share the fixed destructive database objects.

The source-controlled shard manifest assigns eight exact pytest node IDs to
those seven shards (`dbsp-safe` owns two cases). The runner supplies only those
node IDs, and its verifier requires the JUnit `(file, classname, name)` set to
equal the manifest exactly. A missing, unexpected, duplicate, failed, errored,
or skipped testcase rejects the shard. Each shard emits exactly one JUnit XML,
one deterministic CycloneDX 1.6 SBOM, and one in-toto attestation. The final
non-container job therefore requires exactly 21 non-empty regular files—three
for every named shard, with no extras—and verifies each shard command, testcase
identity/result and hashes, attestation subject, and the identical immutable
manifest, platform, labels, config, runtime-binary, and image observations.
Missing or inconsistent evidence and any failed matrix job reject the complete
diagnostic set. GHCR reuse removes the prior per-run overlay rebuild without weakening
digest identity.

The dedicated `dbsp-t08` case commits the 3,961-row OWID input in seven
500-row batches and one 461-row tail. It requires exact tutorial 02 and tutorial
08 results after every commit; the tutorial 08 cardinalities are
`17, 35, 51, 69, 78, 78, 90, 105`. The resulting 16 convergence fences share a
single 300-second phase deadline. It overlaps the broad tutorials 01–08 oracle
case intentionally but uses an independent stack and the minimal tutorial
02→04→08 circuit.

Because the shipped alpha qualification registry is empty, a pytest-private
module fixture temporarily substitutes the two private immutable policy sets
for the one exact, provenance-checked overlay identity. The real backend then
computes an ordinary qualified report; no report field is forged. Teardown
restores both sets. The fixture is outside the wheel, is never selected by the
public facade, and cannot change the shipped runtime's `KNOWN_BROKEN`
classification. Consequently the shard artifacts can diagnose Feldera behavior
but cannot serve as release qualification evidence.

This split is a performance and diagnosis boundary, not a conformance waiver.
Tutorial 08, tutorial 09, and tutorial 11 remain mandatory. In the first
pre-split hosted
attempt, tutorial 09 committed its fifth 500-row batch but `t02_record_count`
remained at 2,000 rather than 2,500 for 278.566 seconds (748 observations); the
expected CDC/view acknowledgement never arrived. That is a measured Feldera
runtime liveness symptom, not a proven root cause: the evidence does not yet
distinguish connector acknowledgement, scheduling, or leaked prior workload
state. Tutorial 11 also failed to converge in that attempt. Isolating both
cases in fresh stacks determines whether prior-state interference contributed;
it does not convert either failure into a pass. A complete overlay pass still
cannot qualify native CDC; conversely, an overlay failure does not block an
alpha Python artifact that exposes no qualified native-CDC runtime. An official
unmodified runtime must contain the classifier fix and pass the same liveness
workload before managed native CDC can become available. That qualification
rule does not assign the current symptom to a specific Feldera subsystem.

The first six-shard execution at commit `84127d0` passed all shards and exact
evidence assembly in 17 minutes 12 seconds. Tutorial 09 and tutorial 11 both
passed on their fresh stacks. Isolation therefore rules out a deterministic
failure of either case in that environment, but it does not identify whether
the earlier combined failure was retained state, resource contention,
connector progress, or another workload interaction.

The maintained stock-negative direct-input case
`test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows`
produces the exact tutorial 11 oracle: 10 rows after four edges and 25 rows after
the fifth, with no row/value diff. That rules out a deterministic SQL/oracle or
recursive-fixed-point defect for this fixture. Managed recursion remains
unsupported because one fixture does not supply a general recursion classifier,
dependency/SCC policy, output-schema/key contract, or nontermination/resource
policy.

## Consistency contract

CDC is asynchronous. A committed PostgreSQL transaction becomes visible in a view
only after its WAL changes have been read and the corresponding DBSP transaction has
completed. `pgviewkit` reports pipeline state but deliberately reports connector
cursor, lag, and snapshot progress as unknown; it does not fabricate a globally
portable commit-LSN barrier. The upstream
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
rapidly. The real E2E profile pins an immutable server image reference and Python SDK version.
Upgrades must pass contract, Chinook differential, and DBSP-tutorial tests before
the tuple changes.

Current reference tuple:

| Component or lane | Identity | Required result |
|---|---|---|
| PgViewKit | `0.4.0a1` | alpha contract/control/conformance package; native CDC unavailable; production gate closed |
| Python | 3.11–3.13 | unit/type checks pass |
| `feldera` Python SDK | 0.324.0 | adapter contract passes |
| Official negative lane | `0.324.0`; revision `79b56b76…69214`; build ID `feldera-official-0.324.0-arm64`; platform `linux/arm64`; index `sha256:7eb67e48…50ea48`; platform manifest `sha256:6832945b…e7ae5` | capability `UNSUPPORTED`, no mutation |
| Current atomic-completion-v2 diagnostic | same pinned 0.324.0 source/base/platform; build ID `pgviewkit-test-postgres-cdc-atomic-completion-v2`; frozen classifier plus completion-ownership patches; immutable manifest admitted separately | known broken; seven-shard, 21-file diagnostic only; never deployment-eligible |
| Historical GHCR classifier-v1 diagnostic | classifier-only build, immutable manifest `sha256:e36f644b…55b2` | known broken after an unresolved combined-workload liveness stall despite the later isolated pass; historical six-shard, 18-file evidence; never deployment-eligible |
| Historical one-patch local lane | same upstream version/revision/base/platform; build ID `pgviewkit-test-postgres-cdc-classifier-v1`; only the one-line classifier hunk from PR #6652 head `19b8d33…cd235`; all durability/shutdown hunks excluded; manifest `sha256:129d28cd…bd6d3` | 2026-07-25 pre-0.4 local micro-Chinook evidence only; historical and not part of the 0.4 six-shard, 18-file GHCR diagnostic evidence set |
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

The probe and runtime qualification are independent. `VERIFIED` only means the
endpoint-generation probe succeeded. Managed deployment also requires an exact
source-controlled qualified runtime identity and rejects any registered
known-broken digest. The alpha qualification registry is empty. Rejection uses
`KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`, `UNKNOWN_RUNTIME`, `PROBE_FAILED`, or
`IDENTITY_MISMATCH`; there is no public force bypass. `UNSUPPORTED`, `UNKNOWN`,
and every unqualified `VERIFIED` report raise
`UnsupportedRuntimeCapabilityError` with error code
`PGVK_RUNTIME_CAPABILITY_MISSING`; an authentication rejection remains the
distinct `BackendAuthenticationError` category with
`PGVK_RUNTIME_AUTH_FAILED`. All fail before pipeline creation. The validation
SQL uses an intentionally invalid hostname; validation compiles connector
generation but does not start it or connect to PostgreSQL.

## PostgreSQL prerequisites

The CDC deployment preflight checks `wal_level = logical`, table primary keys,
publication membership, replica identity, replication-slot/WAL-sender capacity,
source access, row-level-security safety, state-store DDL readiness, and the
positive PostgreSQL system/timeline/database/table/publication identity.
It also proves that the validation session is the exact URI role/database and
that each publication is a dedicated explicit-table publication for exactly one
declared source, not `FOR ALL TABLES`, and has zero
`pg_publication_namespace` memberships. Thus a PostgreSQL 15+
`FOR TABLES IN SCHEMA` publication cannot pass because its current expansion
happens to contain one table.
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
permanent stale rows. Native CDC therefore excludes truncate events from the
dedicated publication and the default setup installs an idempotent table-level
`ENABLE ALWAYS BEFORE TRUNCATE` guard. Strict preflight authenticates the exact
trigger, function, ownership, dependencies, and catalog identity; an omitted,
disabled, replaced, or differently owned guard fails closed. This remains a
current catalog attestation rather than proof that no historical truncate or
other incompatible state ever occurred.

PostgreSQL output sinks are a v1 non-goal. Their key requirements, experimental
status, and potential source-publication feedback loops add a separate correctness
surface. V1 exposes snapshots and change subscriptions only.

## FastAPI process model

Each Uvicorn worker executes application lifespan independently. Pipeline
deployment is therefore an operator concern and never a lifespan side effect.
Every prepared service is wired to the exact immutable manifest. Status,
snapshot, and subscription operations use short shared-lease probes before and
after unfenced Feldera SDK I/O. Each probe verifies the exact ledger
generation/keyed manifest identity/physical ownership, absence of an active
operation, keyed backend tag, one-observation executable content/full normalized
runtime root, and exact durable/live UUIDv7/core version. A mutation may run
while the SDK query or socket read is in flight; the post-probe discards a result
whose admission changed instead of serving it as current. This is deliberately
not a shared lock spanning network I/O. Mutations acquire the exclusive
counterpart. Shared probes coexist; a shared lease and an exclusive lease never
coexist. If the built-in lock and ledger share the same connectable object, the
ledger check runs on the session that owns the shared lock. One probe therefore
needs one pool checkout; independent concurrent probes each need their own
checkout. Distinct connectables keep their lock and ledger pool ownership
separate.

Snapshot queries and subscription construction are separately fenced. For each
synchronous iterator `next()`, a short shared lease performs an exact
manifest/backend-`RUNNING` probe and is released before the SDK starts the
blocking HTTP read. A second short lease repeats the exact probe after a batch
returns. Exclusive mutation can therefore proceed while the socket read is
blocked; when it changes generation, backend identity, executable content, or
serving state—or exposes delete/recreate or mutate/restore ABA through the
UUID/version tuple—the post-read probe fails and the buffered stale batch is
discarded. Closing the iterator is not fenced, and no lease spans an entire
async subscription or multipage keyset scan. Before
response headers FastAPI maps controller ownership/compatibility/drift to HTTP
503 `PGVK_DEPLOYMENT_UNAVAILABLE`; after SSE headers it emits one terminal
redacted error, and an open WebSocket closes with code 1011. No mutation route
is exposed. Synchronous SDK calls run through AnyIO's bounded worker thread
facility so the event loop remains responsive.

Snapshot reads accept `running` or `paused`. Subscription construction and
every iterator advance require `running`; that rule is enforced in both the
prepared/service fence and the direct backend adapter, so a paused pipeline
cannot open or continue a live subscription.

These prepared-read checks establish control-plane identity and backend serving
state only. They do not continuously re-reflect the PostgreSQL source or rerun
publication membership, ownership, privilege, and strict-preflight checks.
Consequently an out-of-band source/publication change while the backend remains
`running` can leave readiness green while a materialized view is stale or
incomplete. Neither readiness nor a successful query proves source stability,
connector continuity/catch-up, snapshot completion, or freshness. Explicit
plan/apply/reset/start/resume work re-observes the relevant facts, and backend
failure can surface a problem, but v1 installs no continuous or per-read source
monitor. Inspection remains point-in-time and non-authoritative: source/runtime/
preflight inconsistency is `BLOCKED` with `SCHEMA_DRIFT` or `PREFLIGHT_DRIFT`;
ledger/backend/physical-ownership disagreement is `DRIFT`. A known or suspected
source-contract violation invalidates the read surface: pause or shut down,
reconcile with the operator, and perform a full resnapshot unless continuity is
independently proven. Alpha deployments requiring prompt detection must
schedule inspection and independent PostgreSQL/runtime monitoring, explicitly
without promoting those observations to authenticated end-to-end freshness.

Advisory-lock and ledger connection/transaction lifecycle exceptions are
translated to detached, bounded, redacted controller/ledger errors. If the
controlled body has already raised any `BaseException`, a later unlock,
rollback, connection-exit, or cleanup failure never replaces that primary
exception. Its original traceback, cause, context, and suppress-context state
are preserved, while the later cleanup exception is detached. A failed
advisory acquire, failed unlock, failed scalar read, or
false unlock result makes session lock state uncertain; the connection is
invalidated before pool reuse, and best-effort invalidation itself cannot mask
the primary failure. A known `pg_try_advisory_*` false result is ordinary lock
contention and does not poison the session.
Facade planning/reflection/preflight and connector-reset error translation
likewise detaches the original PostgreSQL driver cause and context before a
public error crosses the package boundary.

Prepared construction requires an application-injected cursor signing key of at
least 32 bytes. Every worker that should accept the same cursor must receive the
same key. The canonical base64url JSON envelope is HMAC-SHA256 authenticated and
binds version `1`, `pipeline_name + NUL + generation`, view name, ordered key
names, and typed key values. Constant-time signature comparison detects
tampering. Rotating the key invalidates outstanding cursors; changing
generation invalidates them even if the key remains unchanged. A directly
constructed bare service may create a process-local random key, but that path
does not promise cross-worker portability. A keyset cursor orders pages; it is
not cross-request snapshot isolation.

Subscriptions use a separate bounded worker-thread pool so a blocked egress read
cannot starve health or snapshot requests. The Feldera client must be
constructed with finite positive HTTP connection and read timeouts (defaults:
10 and 30 seconds); the listener timeout is an additional finite bound when
used. Public SSE/WebSocket routes expose best-effort mode only. They emit a
`resync_required` control record before any data and mark every batch
`lossless=false`, because the SDK cannot report an exact dropped-batch count.
Reliable upstream backpressure remains an internal service API for controlled
consumers and is not a public HTTP promise.

The pinned Feldera HTTP output endpoint supports one upstream sender. The alpha
operator contract therefore permits exactly one live SDK listener per
pipeline/view globally, not one per process or public client; applications fan
out that single listener through bounded delivery machinery. Opening another
listener can evict the first. Any unexpected iterator EOF, timeout, transport
end, or eviction emits one terminal `resync_required` batch with
`lossless=false`; every consumer must discard its delta assumption and obtain a
fresh snapshot. Only reaching an explicit positive `max_batches` bound is
normal iterator completion without that terminal record. Requests-layer
timeouts, truncated chunked responses, and transport resets are translated into
the same terminal non-lossless record as clean unexpected EOF; malformed data
that is not a transport-continuity failure remains a typed stream error.

PgViewKit's built-in hub is process-local. A host must explicitly designate one
dedicated streaming worker and route all stream traffic for a pipeline to that
process; other workers are declared unary-only and reject stream admission.
No worker-local flag is represented as a distributed lease, and arbitrary
multi-worker stream routing is unsupported without an external fan-out tier.

## V1 guarantees and non-guarantees

For an **admitted and successfully running** runtime, the principal correctness
target is **quiescent equivalence**: under healthy connectivity, sufficient WAL
retention, fair processing, and a ready connector state store, after PostgreSQL
writes stop and all source connectors catch up, each declared view must equal a
fresh PostgreSQL batch-oracle query over the committed source state. The official
stock runtime is expected to fail admission. The distinctly identified,
attested classifier-v1 and atomic-completion-v2 overlays may exercise their
diagnostic workloads through the pytest-private policy fixture, but the shipped
package rejects both as known broken. Even a passing overlay run is evidence
for that exact test build, not a demonstrated guarantee of an official runtime.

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
positive lane therefore uses pause/write/resume for retained-state convergence,
proves that boolean-only restart is refused after forced shutdown while ETL
state remains, performs a verified reset/token transition, and uses a second
terminal forced shutdown only before decommission.

## Release and abandonment gates

The overlay diagnostic defines two exact, non-substitutable observations:

1. the official stock runtime returns `UNSUPPORTED` for the non-mutating probe,
   and PgViewKit performs no deployment or source mutation;
2. the two-patch, provenance-complete v2 overlay returns probe-level `VERIFIED`, passes strict
   state-store/logical-replication preflight, and passes the complete 11-table,
   198-row micro-Chinook snapshot/mutation/rollback/pause-resume differential
   suite plus all 12 DBSP tutorial programs, restart refusal, full resnapshot,
   generation-two view expansion,
   generation-fenced FastAPI reads, terminal forced stop, and decommission after both destructive
   acknowledgements and the independent database sentinel admit a serialized
   run.

Neither observation admits managed deployment. Historical classifier-v1
evidence includes an earlier combined overlay run that
stalled tutorial 09 at 2,000 of 2,500 rows and did not converge on tutorial 11;
the later six-fresh-stack run passed both, without establishing a root cause or
the recovery evidence required for qualification. Classifier-v1 therefore
remains registered as known broken. V2 separately remains known broken because
the focused completion repair does not establish an exact output-aware
acknowledgement frontier, checkpoint recovery, or durability. The `0.4.0a1`
Python artifact may still be published
after its package, formal-model, exact-wheel, and fail-closed runtime-admission
tests pass, because it qualifies no runtime. The production gate remains closed
regardless of any overlay result. A release beyond alpha requires an **unmodified,
supportable upstream runtime** to pass
the positive capability, preflight, differential, modeled-safety, identity, and
provenance gates. It must have its version, revision, build ID, platform, and
immutable image identity recorded.

The current seven isolated Chinook/DBSP shards improve application-level
evidence but do not remove any production blocker, and their separation does
not waive a failure in tutorial 08, 09, or 11. The dated classifier-v1 runs
retain their six-shard/18-file identity. Recursive tutorial cases remain isolated from
managed admission. In particular, production still needs
an unmodified supported runtime, an upstream-supported native PostgreSQL CDC
path, a documented recovery/checkpoint contract, successful checkpointed
stop/restart, trustworthy cursor/lag/snapshot observability or a precisely
scoped alternative freshness contract, continuous source/publication drift
detection, safe unattended cross-process recovery after a dispatched SDK
mutation, sustained fault/upgrade/scale testing, and an operational security
review.
Planning, inspection, schema-diff, and
observer APIs do not compensate for those missing runtime guarantees.

The test overlays are abandoned immediately under the stop rules above. The
native connector production path is abandoned or replaced by a separately
reviewed architecture if upstream does not deliver a supportable fix and
state/recovery contract, or if an unmodified release cannot satisfy quiescent
equality. Positive checkpointed stop/restart is a future gate for an unmodified
enterprise or otherwise supportable runtime; neither diagnostic overlay can
satisfy it. Classifier-v1 excludes PR #6652's durability/shutdown hunks, while
v2's local completion/shutdown ownership repair is not an upstream recovery
contract.
No alternate change transport is part of this architecture. The package remains
native PostgreSQL CDC only; an unsupported or unverifiable runtime fails closed.

## Primary references

- [DBSP crate API](https://docs.rs/dbsp/latest/dbsp/circuit/index.html)
- [Feldera PostgreSQL CDC connector documentation](https://docs.feldera.com/connectors/sources/postgresql-cdc/)
- [Feldera `0.324.0` pipeline-manager connector classifier](https://github.com/feldera/feldera/blob/79b56b76bc4f23b7d518ce5d48c6f5b21b269214/crates/pipeline-manager/src/db/types/program.rs)
- [Feldera `0.324.0` PostgreSQL CDC adapter](https://github.com/feldera/feldera/blob/79b56b76bc4f23b7d518ce5d48c6f5b21b269214/crates/adapters/src/integrated/postgres/cdc_input.rs)
- [Unmerged upstream classifier fix PR #6652](https://github.com/feldera/feldera/pull/6652)
- [Broad PR-head provenance commit `19b8d33d8b9fc15049a4b78405e2877dc06cd235` (only its one-line classifier hunk is used)](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235)
- [Exact upstream ETL state-store base migration](https://github.com/supabase/etl/blob/b2aab62db1830df5b72d1d09ad5c053ee8e44db2/crates/etl/migrations/postgres_store/20250827000000_base.up.sql)
- [Feldera Python SDK package](https://pypi.org/project/feldera/)
- [Quint literate specifications](https://quint.sh/docs/literate)
- [Chinook v1.4.5](https://github.com/lerocha/chinook-database/releases/tag/v1.4.5)
