# PgViewKit: a literate contract for incremental PostgreSQL views

Status: executable design specification<br>
Current release target: `0.4.0a1`<br>
Async support status: implemented and validated for alpha conformance; this
does not claim production readiness<br>
Release maturity: alpha; no qualified native PostgreSQL CDC runtime; production gate closed<br>
Normative package target: Python 3.11–3.13, SQLAlchemy 2.x, PostgreSQL, FastAPI, and a Feldera runtime backed by DBSP<br>
Executable model target: Quint 0.32.0<br>
Dataset fixture: Chinook 1.4.5

This document is the canonical specification for PgViewKit. The Quint blocks at
the end tangle to `spec/pgviewkit.qnt` and `spec/pgviewkit_tests.qnt`; those
files are checked in so that readers and CI do not need to tangle the Markdown
before running the model.

The words **MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** are
normative in the sense of RFC 2119.

## 1. Decision

Building this package is useful, with one important architectural boundary:
PgViewKit is a Python control and integration layer around a DBSP-backed
runtime, not a reimplementation of DBSP in Python and not an unrestricted
SQLAlchemy-to-Rust compiler.

The first release is explicitly **alpha**. It is a useful contract, control,
validation, and conformance package even though managed native PostgreSQL CDC
is unavailable. Deployment is gated on observed runtime facts rather than
package-name or version guesses. A native-CDC probe MUST be `VERIFIED`, the
exact runtime identity MUST be present in the source-controlled qualification
registry, and the digest MUST NOT be registered as known broken. `UNKNOWN`,
`AUTH_FAILED`, `UNSUPPORTED`, `KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`,
`UNKNOWN_RUNTIME`, `PROBE_FAILED`, and `IDENTITY_MISMATCH` all fail closed.
`AUTH_FAILED` is distinct from `UNKNOWN`: bad or insufficient backend
credentials are conclusive authentication evidence and MUST NOT be reported as
an inconclusive capability probe. A stock runtime whose pipeline-manager
classifier cannot generate a native PostgreSQL-CDC input endpoint is a clean
validation failure, not a degraded polling implementation.

Probe-level `VERIFIED` has one narrow meaning: Feldera's non-mutating
`validate_program` endpoint generated the `postgres_cdc_input` endpoint for the
probe SQL. It does not prove full Rust compilation, pipeline creation/start,
PostgreSQL connectivity, snapshot completion, recovery, or deployment
qualification. The `0.4.0a1` qualification registry is empty.

The diagnostic conformance architecture has complementary non-release lanes. A
passing stock-negative diagnostic requires the exact official Feldera `0.324.0`
runtime to fail the native-CDC probe cleanly without mutation. The historical,
distinctly identified classifier-v1 `linux/arm64` overlay applies exactly one
semantic Feldera source patch: the one-line missing-`PostgresCdcInput`
classifier hunk extracted from unmerged upstream
[PR #6652](https://github.com/feldera/feldera/pull/6652), commit
[`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235)—and
its dated six-shard, 18-file executions remain immutable historical evidence.
The PR-head commit changes eight files; every other hunk, including its
durability and shutdown changes, MUST be excluded from v1.

The current atomic-completion-v2 overlay retains that frozen classifier input
and adds one separately frozen PostgreSQL CDC completion-ownership patch. V2
MUST use a distinct build/runtime identity and MUST run seven isolated evidence
shards, including a dedicated tutorial 08 committed-prefix liveness shard, for
exactly 21 evidence files. Recursive tutorial programs remain isolated
compiler/runtime conformance and do not enter managed-controller support.
Neither overlay is an upstream release or production runtime. Both immutable
identities are registered as known broken, the alpha qualification registry is
empty, and neither diagnostic lane gates publication of the fail-closed alpha
package or opens the production gate.

The package earns its keep by making five difficult boundaries coherent:

1. SQLAlchemy supplies table metadata, PostgreSQL type information, connection
   ownership, and transaction-shaped application APIs.
2. PostgreSQL supplies durable source-of-truth tables.
3. Feldera supplies the SQL compiler, DBSP circuits, PostgreSQL CDC connectors,
   and streaming runtime.
4. PgViewKit supplies validation, deployment, lifecycle normalization,
   query/subscription adapters, and safe PostgreSQL configuration.
5. FastAPI supplies process lifespan, dependency injection, cancellation, HTTP
   status mapping, and streaming transports.

This separation avoids a CPython extension that would need to expose the
low-level Rust `dbsp` circuit API, manage Rust threads under the GIL, reproduce
SQL compilation, and maintain a Python ABI matrix. A future in-process backend
may implement the same Python protocols, but it must satisfy this contract.

PgViewKit is especially valuable for read models, live dashboards, cache-like
projections, counters, grouped API responses, search indexes, authorization
projections, and fan-out notifications where recomputing the whole query after
every write is too expensive.

PgViewKit is not a replacement for PostgreSQL constraints or transactions. It
does not make an eventually updated view appropriate for a balance check,
inventory reservation, uniqueness decision, or other write-path invariant.

## 2. System boundary

```mermaid
flowchart LR
    App["FastAPI / application"] --> API["PgViewKit Python API"]
    ORM["SQLAlchemy metadata and sessions"] --> API
    API --> Plan["NativePostgresPipeline.plan<br/>reflection + program assembly + preflight<br/>mutation-free"]
    Plan --> Validate["non-mutating validation"]
    Plan --> Report["secret-free preparation report<br/>contracts + safe fingerprints + setup SQL"]
    Identity["runtime identity<br/>version + revision + build ID + platform<br/>optional image digest"] --> Validate
    Capability["validate_program endpoint-generation probe<br/>VERIFIED / AUTH_FAILED / UNSUPPORTED / UNKNOWN"] --> Validate
    Qualification["exact runtime qualification<br/>qualified / known broken / unqualified / unknown"] --> Validate
    Preflight["strict PostgreSQL preflight<br/>session / replica / publication / DDL"] --> Validate
    StoreSetup["reviewed one-time state-store schema setup<br/>exact connector login"] --> PG
    StoreSetup --> Preflight
    Store["connector state store<br/>schema prepared / migration ready"] --> Validate
    Validate -->|"alpha gate admitted"| Control["Pipeline controller"]
    Inspect["DeploymentInspector<br/>advisory, non-authoritative,<br/>mutation-free"] --> Control
    Ledger["global PostgreSQL ledger<br/>generation + physical-ID ownership"] --> Control
    Keys["application secrets<br/>deployment identity key + cursor key"] --> Control
    Control --> Runtime["Feldera / DBSP runtime"]
    PG["PostgreSQL source"] -->|"one snapshot + WAL stream per table"| Runtime
    Runtime -->|"one engine-prefix snapshot"| Query["snapshot query"]
    Runtime --> Stream["bounded subscriptions"]
    Query --> App
    Stream --> App
```

The authoritative control and data path is:

1. PgViewKit compiles immutable relation provenance and admits the v1
   deployment contract only when all sources/views are structured, no
   prelude/epilogue escape hatch exists, every source has exactly one uniquely
   named `postgres_cdc_input` connector, connector bindings are unique, and no
   view/output connector exists;
2. before any CDC connector starts in a source database, an operator executes
   the reviewed, advisory-locked `generate_postgres_state_store_setup()` plan
   once as the exact connector login. It creates only an empty `etl` schema and
   checks `USAGE, CREATE`; it does not run Feldera's migrations;
3. PgViewKit binds an immutable runtime identity with required non-empty
   version, revision, executable build ID, and normalized platform plus an
   optional image digest, and observes native-CDC capability and strict
   PostgreSQL preflight facts. Every structured native connector contributes
   one successful, secret-free preflight evidence object to the manifest;
4. `NativePostgresPipeline.plan()` and program validation record reports without
   deploying, locking, starting, writing PostgreSQL, or executing DDL; setup
   plans are output-only until an operator separately approves and executes
   them;
5. only an alpha-accepted, probe-level `VERIFIED` validation whose exact runtime
   identity is separately qualified and not known broken, with keyed-identity-bound
   preflight evidence and matching session
   identity, `REPLICA IDENTITY FULL`, dedicated publications, and unconditional
   connector state-store DDL authority can enable deployment;
6. `DeploymentInspector` MAY produce point-in-time `APPLY`, `NOOP`, `BLOCKED`,
   `DRIFT`, `STALE`, or `CONFLICT` advice, but that report is
   non-authoritative and cannot be passed as mutation authority;
7. the controller takes an exclusive per-pipeline lease, re-reflects source
   schema and PostgreSQL database/schema/table identity, authenticates the
   domain-separated keyed deployment identities, then invokes the package's own
   strict preflight through a trusted connection resolver. Only after those
   observations match does it compare the durable logical row and global
   physical-ID ownership, hold that transaction through backend apply, and
   atomically record the generation/ownership changes after backend success;
8. an application transaction commits in PostgreSQL without using `TRUNCATE`
   on a registered source;
9. each configured table connector independently observes the changes for its
   table;
10. changes from one cross-table transaction may reach the runtime on different
   connector schedules, although each table stream remains ordered;
11. DBSP integrates each received table delta and updates its materialized
   relations;
12. PgViewKit acquires a shared lease and verifies the exact generation,
   manifest identity, physical ownership, backend tag, one-observation
   executable content, and state for each status and snapshot boundary.
   Subscription construction is bracketed by two such exact probes, while the
   resource-producing SDK call itself runs on the service's dedicated
   subscription runner and never on a controller mutation executor. Each
   iterator advance likewise uses separate pre/post probes under short shared
   leases while the blocking HTTP read holds none; mutation may proceed and a
   failed construction post-probe closes the unpublished iterator, while a
   failed read post-probe discards the stale batch. It exposes
   HMAC-authenticated deterministic keyset pages of one actual engine prefix
   and bounded stream envelopes. One upstream listener is fanned out; the
   internal service may backpressure a reliable subscription, while HTTP SSE
   and WebSocket adapters are always best-effort.

An API query may therefore lag the newest PostgreSQL commit and may temporarily
reflect only some tables changed by a cross-table transaction. Every response
MUST bind to one engine state. Connector cursor, lag, and snapshot progress are
reported as unknown because this runtime offers no trustworthy observations;
PgViewKit does not synthesize them. PgViewKit v1 has no PostgreSQL output sink.

## 3. Core data semantics

### 3.1 Relations are multisets

DBSP represents a relation as a Z-set: a mapping from a row to an integer
weight. A source insert adds weight `+1`; a delete adds `-1`; an update retracts
the old row with `-1` and inserts the new row with `+1`. Integrating the ordered
deltas in one table stream reconstructs that table at the observed prefix.

PgViewKit MUST preserve SQL bag semantics unless a query contains `DISTINCT` or
another deduplicating operator. Python `set` conversion is not a valid output
normalization because it destroys multiplicity.

The executable model uses keyed tables whose presence maps are the integrated
form of the Z-set. It models a customer-to-order join and grouped sum.
`viewInvariant` says the materialized result equals a from-scratch evaluation
over the exact engine prefix currently integrated. That prefix can differ from
PostgreSQL while independent table connectors drain.

### 3.2 PostgreSQL atomicity and connector-visible partial prefixes

Only committed PostgreSQL transactions enter CDC. A rollback emits no row
change. A transaction rejected by a PostgreSQL constraint emits no row change.
PostgreSQL still applies a successful multi-table transaction atomically.

PgViewKit v1 does **not** claim cross-table delivery atomicity. Each table has a
separate connector and opaque cursor. If transaction `T` changes `customer` and
`orders`, the customer batch and order batch may be integrated in either order.
A query or subscriber may observe the proper prefix after one batch and before
the other. Such an intermediate engine state may temporarily contain a
dangling join-side row and need not equal a fresh PostgreSQL query.

### 3.3 Per-table positions, replay, and uncertainty

Each connector stream is ordered by its own opaque source position. Positions
are compared only within the same table stream. They are not arithmetically
incremented, compared across tables, or presented as one global commit cursor.
A PostgreSQL transaction identifier may correlate table batches for
observability, but does not restore atomic delivery.

Delivery may repeat. A batch at or behind the process-local cursor is a replay
and MUST be harmless. This is not an exactly-once guarantee and not a promise
that the wrapper owns a durable checkpoint. Connector/runtime resume state is
backend-owned and opaque. If its continuity cannot be established, PgViewKit
MUST fail closed and resnapshot the affected table.

Likewise, if required WAL is no longer retained, the wrapper MUST NOT guess at
missing changes. It marks that table as requiring resynchronization, flags
affected subscriptions, and obtains a fresh table snapshot with a new
snapshot/WAL boundary.

### 3.4 Reference equivalence

For every supported view `Q`, the always-true local property is:

```text
materialized_view == execute_from_scratch(Q, current_engine_prefix)
```

The PostgreSQL-reference property is deliberately quiescent:

```text
all_table_snapshots_captured
and all_table_queues_empty
and every_connector_cursor_at_its_source_position
and deployment_was_admitted_for_the_bound_runtime
  implies
engine_relations == PostgreSQL_relations
and materialized_view == execute_from_scratch(Q, PostgreSQL_relations)
```

The refinement requirement is to establish the complete per-table cursor
vector before claiming the implication above, and to permit internally
consistent prefixes between split table deliveries. A concrete backend that
exposes those positions SHOULD test the vector and those interleavings
directly.

The current live Feldera E2E does not expose or assert connector cursors and
does not force a split-delivery observation. It polls both maintained outputs
and their fresh PostgreSQL oracles until equality holds for a configured number
of consecutive polls. That is evidence of stable output convergence, not proof
that a true cursor-vector quiescence barrier was observed. Comparison
canonicalizes column types and ordering but never removes duplicates.

## 4. Public Python contract

The names in this section describe the behavioral surface. Concrete modules may
split them into configuration models, manager objects, and backend protocols.

Version `0.4.0a1` exposes one declarative native-PostgreSQL composition path:

- `NativePostgresSourceBinding` binds a live reflected relation and optional
  declared SQLAlchemy table/model to one named `PostgresCDCConfig`;
- `NativePostgresPipeline` owns the immutable sources, explicit Feldera
  materialized views, description, and compilation profile;
- `NativePostgresPipeline.plan()` returns a secret-bearing
  `NativePostgresPlan`; only its immutable
  `NativePostgresPreparationReport` is intended for serialization. It accepts
  the public `postgres_connection_resolver=` callback and requires
  `resnapshot_acknowledged=True` whenever `generation > 1`;
- `NativePostgresPipeline.prepare()` wires the already existing
  `DeploymentController`, `DeploymentInspector`, and `PGViewService` using an
  explicit caller-supplied lock, global ledger,
  `deployment_identity_key: bytes`, and independent
  `cursor_signing_key: bytes`; both keys MUST contain at least 32 bytes. It
  accepts the same public `postgres_connection_resolver=` callback and
  independently requires `resnapshot_acknowledged=True` whenever
  `generation > 1`;
- `PreparedNativePostgresPipeline.inspect()` is advisory and read-only,
  `.reset_for_resnapshot()`, `.apply()`, and `.decommission()` use the existing
  controller path, `.status()`, `.start()`, `.pause()`, `.resume()`, and
  `.shutdown()` expose typed lifecycle operations, and `.service` is the
  existing FastAPI-compatible status/query/subscription service. Every
  `start()` requires keyword-only `resnapshot_acknowledged=True` and may require
  the matching `PostgresResnapshotToken`; it also accepts `paused`, `wait`, and
  `timeout_s`. Pause/resume accept `wait` and `timeout_s`; shutdown additionally
  accepts explicit `force`. These lifecycle methods are an operator-facing
  Python surface, not FastAPI routes.

Successful `.apply()` returns `DeploymentResult`; its
`deployment_identity` is the keyed program identity. The compatibility name
`DeploymentManifest.manifest_hash` aliases the keyed manifest identity and MUST
NOT be interpreted as or replaced by a raw compiler/manifest hash.
The result also carries the Feldera-generated immutable UUIDv7 and positive
monotonic core version from the direct causal response to that attempt's exact
desired-body PUT. The ledger stores the pair with the durable generation.
Neither a later GET nor a matching tag/content observation may supply commit
authority.

`NativePostgresSourceBinding.reflected()` derives the default source name from
the normalized PostgreSQL table and the default connector name as
`<source>_postgres_cdc`; `.from_table()` additionally retains a declared
SQLAlchemy table/model for live-shape comparison. Both names must be non-empty
and NUL-free. A pipeline requires at least one source and one view and rejects
case-insensitive duplicate source names. Reflection requires an explicit
schema, an ordinary supported table, supported stored columns, and a primary
key. Every source is reattached to its declared native connector before
compilation.

`prepare()` requires the existing `ControllerLock` and `DeploymentLedger`.
When the ledger is `PostgresDeploymentLedger`, it derives a read-only
`PostgresDeploymentLedgerReader` and MUST forward the writer's identical
connectable, schema, logical table, and `ownership_table`; custom ownership
table configuration MUST NOT fall back to the reader default. Any other ledger
must supply an explicit `ReadableDeploymentLedger`. The service exposes all
declared views by default, or the caller's explicit `exposed_views` allowlist.
None of this creates the ledger schema or executes its reviewed migration.

Generation one may be planned/prepared without a replacement acknowledgement.
Every generation greater than one is a conservative replacement/resnapshot
boundary and both public entry points MUST fail closed unless the caller passes
`resnapshot_acknowledged=True`. This asserts operator intent only: it is not
evidence that a resnapshot completed, cannot be reused as apply authority, and
does not waive schema/preflight/ledger revalidation. Independently, every
prepared `start()` call—including generation one—MUST require
`resnapshot_acknowledged=True`, because the Community runtime cannot prove
checkpoint continuity. For native generation greater than one, both `apply()`
and `start()` MUST also receive the opaque token returned by
`target.reset_for_resnapshot(prior=old, destructive_acknowledged=True)`.
An actual generation-one start mutation requires all target connector state to
be clean. After a forced stop, the same-generation boolean-only restart MUST
fail while ETL state remains and MUST first execute the verified reset. No
acknowledgement substitutes for reset proof or the start-time acknowledgement.

An uncertain start result has a narrow convergence rule. Every retry MUST first
validate the acknowledgement, exact target-bound token when generation is
greater than one, exact ledger/ownership, keyed backend program identity,
immutable Feldera UUIDv7, exact core version, and requested target state under
the exclusive fence. If the backend is already
`running` for normal start or `paused` for start-paused, the controller MUST
return `LifecycleResult(changed=false, previous_state=target)` without
reissuing start or re-proving pristine connector state, which may legitimately
have advanced. If the requested target state does not already hold, exact
target connector cleanliness remains mandatory immediately before the start
mutation.

The safe preparation report includes stable blocker codes, normalized source
contracts, operator-safe source-contract/runtime-identity fingerprints,
preflight check codes, reviewable setup statements, and explicit
`resnapshot_required`/`resnapshot_acknowledged` booleans. It has no program-hash
or spec-hash field and MUST exclude its in-process source-schema fingerprint,
strict preflight fingerprints, connector
URIs, passwords, TLS contents, compiled SQL, rows, cursors, and raw exceptions.
The plan object remains secret-bearing and MUST use a redacted representation.

Planning MUST NOT execute setup SQL, acquire a controller or ledger lock, write
the ledger, create/replace/start a Feldera pipeline, or mutate source/runtime
state. Inspection has the same zero-mutation rule and returns
`authoritative=false`. A caller MUST NOT use either object as a capability or
mutation token.

Preparation reports use only these stable blocker codes:

| Blocker | Meaning |
| --- | --- |
| `ALPHA_NOT_ACCEPTED` | The caller did not pass literal alpha acceptance. |
| `RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED` | `generation > 1` but the caller did not pass literal `resnapshot_acknowledged=True`. |
| `DECLARED_SCHEMA_MISMATCH` | An optional declared SQLAlchemy shape differs from live reflection. |
| `SOURCE_REFLECTION_FAILED` | A live relation could not be reflected safely. |
| `SOURCE_REGISTRATION_FAILED` | The declared SQLAlchemy object could not be normalized safely. |
| `SOURCE_CONTRACT_FAILED` | A structured secret-free source contract could not be compiled. |
| `PREFLIGHT_FAILED` | At least one strict PostgreSQL preflight failed or could not be queried. |
| `RUNTIME_AUTH_FAILED` | Runtime capability observation could not authenticate. |
| `RUNTIME_CAPABILITY_UNVERIFIED` | Native PostgreSQL CDC probe, exact-runtime qualification, or known-broken check rejects admission. |
| `RUNTIME_IDENTITY_MISMATCH` | A required observed field differs, or a supplied expected digest does not exactly match the observed digest. |
| `SDK_VERSION_MISMATCH` | The backend's installed SDK identity differs from the requested identity. |

Reflection or source-contract construction failures raise
`PipelinePreparationError` with only stable codes because no meaningful
complete plan can be returned. Other blockers produce `ready=false` in the
safe report; `prepare()` then raises the same typed error rather than wiring a
manifest/controller/service from an unready plan.

An inspection disposition has this normative meaning:

| Disposition | Meaning |
| --- | --- |
| `APPLY` | No tracked deployment exists, or a higher desired generation is currently eligible. |
| `NOOP` | Ledger generation/keyed manifest identity, every ownership row's generation/identity, the exact sorted physical-ID set, usable backend, and reconstructed keyed program identity exactly match. |
| `BLOCKED` | Runtime/capability/schema/preflight/ledger/backend evidence is unavailable, failed, unsupported, or mismatched. |
| `DRIFT` | Durable ledger, physical ownership, or live backend existence/usability/keyed program identity disagree. |
| `STALE` | Desired generation is lower than the durable generation, or the logical name is permanently decommissioned. |
| `CONFLICT` | Desired and durable generations are equal but their keyed manifest identities differ. |

Stable inspection reasons are `APPLY_ABSENT`, `EXACT_DEPLOYMENT`,
`LEDGER_UNAVAILABLE`, `RUNTIME_AUTH_FAILED`,
`RUNTIME_CAPABILITY_UNKNOWN`, `RUNTIME_CAPABILITY_UNSUPPORTED`,
`RUNTIME_KNOWN_BROKEN`, `RUNTIME_UNQUALIFIED`,
`RUNTIME_IDENTITY_MISMATCH`, `SCHEMA_INSPECTION_FAILED`, `SCHEMA_DRIFT`,
`PREFLIGHT_FAILED`, `PREFLIGHT_DRIFT`, `BACKEND_UNAVAILABLE`,
`BACKEND_UNTRACKED`, `BACKEND_MISSING`, `BACKEND_PROGRAM_DRIFT`,
`BACKEND_STATE_UNUSABLE`, `GENERATION_STALE`, `GENERATION_CONFLICT`,
`LEDGER_BACKEND_DRIFT`, `PIPELINE_DECOMMISSIONED`, and
`CDC_OWNERSHIP_DRIFT`. An ownership row without a logical ledger row, a missing
claim, a claim with another generation/keyed manifest identity, or an exact
generation whose sorted physical-ID tuple differs from the manifest produces
`CDC_OWNERSHIP_DRIFT`. Connector cursor, lag, and snapshot progress MUST be
reported as unknown until the backend provides trustworthy observations.

`DeploymentInspection` contains the desired pipeline/generation, ordered reason
tuple, UTC observation time, optional capability/runtime-identity/live-schema
observations, and these bounded nested facts:

- ledger observation `PRESENT`, `DECOMMISSIONED`, `ABSENT`, or `UNAVAILABLE`;
  a recorded row has positive generation and application time, while
  unavailable carries only a stable reason. Trusted reconciliation also reads
  a unique, sorted ownership tuple and verifies every row against the logical
  generation/keyed manifest identity, but those row identities are excluded
  from public serialization;
- backend existence, normalized pipeline/program states, optional exact
  keyed-identity agreement known only to trusted in-process code, and an
  error-presence boolean;
- one preflight item per native source with source/connector names, success,
  and failed stable check codes.

Desired/ledger keyed manifest identities, desired/backend keyed program
identities, raw source-schema/compiler hashes, and strict preflight
fingerprints are `exclude=True` and never appear in public serialization. It
also never serializes the ledger connection, backend client, connector URI,
preflight connection, raw error, SQL, or source data.

Apply never consumes an inspection result. Under the existing controller lock,
it observes current runtime identity/capability, current reflected source
schema, current complete PostgreSQL preflight, the current logical ledger plus
sorted ownership tuple, and current backend state again. A stale prior
inspection can neither bypass those observations nor force the earlier
disposition.

### 4.1 Configuration

A pipeline configuration contains:

- a stable pipeline name and optional human-readable description;
- one or more materialized view definitions;
- SQLAlchemy metadata or explicit source schema;
- an independently registered PostgreSQL schema/table identity for every
  structured native-CDC source; it must match the connector's `source_table`;
- one PostgreSQL CDC source connector configuration per source table;
- an immutable runtime identity containing required version, revision,
  executable build ID, and normalized platform plus an optional image digest;
- observed native PostgreSQL CDC capability;
- strict session-identity, per-table replica-identity, dedicated-publication,
  and connector state-store DDL preflight facts;
- the reviewable `PostgresStateStoreSetupPlan` generated once per source
  database and executed out of band as the exact connector login before any CDC
  connector starts;
- exactly one successful secret-free preflight evidence object per native
  connector, in compiled connector order, containing SHA-256 fingerprints of
  its connector identity and complete observed report;
- a distinct application-owned deployment-identity key of at least 32 bytes,
  identical across every controller in the deployment domain and never
  serialized or persisted;
- an independent application-owned cursor-signing key of at least 32 bytes,
  identical across FastAPI workers that exchange cursors;
- explicit alpha release acceptance;
- a positive deployment generation plus domain-separated keyed program and
  manifest identities;
- runtime resources and compilation options;
- subscription delivery mode, queue capacity, timeout, and batch limits;
- per-view stable key columns used for deterministic keyset pagination;
- schema compatibility and resynchronization policy;
- a PostgreSQL URI supplied directly or through application secret injection;
  connector configuration is never automatically serialized into public
  status or logs.

Configuration objects MUST be immutable after deployment or versioned by a
stable content fingerprint. `DeploymentManifest.create()` MUST authenticate the
pipeline name plus internal compiled-program hash with HMAC-SHA256 domain
`pgviewkit-program-identity-v1\0`, and MUST authenticate the complete
provisional manifest with distinct domain
`pgviewkit-manifest-identity-v1\0`. Control schema v3 contains
`control_schema_metadata`, the mutable `deployment_ledger` head,
`cdc_source_ownership`, one active `deployment_operations` row per name,
append-only `deployment_ledger_revisions`, and append-only
`deployment_operation_receipts`. The reviewed migration upgrades only exact
recognized v1/v2 layouts, marks migration in progress, installs immutable
revision/receipt triggers, records a v3 checksum, and requires complete physical
catalog attestation before use. Each successful revision durably records the
generation, manifest identity, backend UUID/version, and applied time; that
keyed identity authenticates runtime identity, the compiled
source-schema fingerprint, every native-CDC preflight evidence object, and
required literal `alpha_accepted=true`. Raw compiler/manifest hashes MUST NOT be
written to durable, backend, or public artifacts.
The concrete `SourceTable` fields are `postgres_source_schema` and
`postgres_source_table`. SQLAlchemy registration populates them only from an
explicit table schema; native-CDC compilation rejects missing fields or a
connector relation mismatch.
`PipelineSpec` has no deployment-replacement option; deployment policy belongs
to the controller. Applying a manifest MUST invoke the synchronous Feldera SDK
with create-or-replace semantics (`replace=true`, `wait=true`); the public
asyncio facade awaits that bounded non-abandoning call through its explicit
`AsyncExecutionPool`. Apply MUST acquire the per-pipeline controller
exclusive lease, authenticate both keyed identities, open a ledger transaction,
and read the logical/physical ownership rows `FOR UPDATE`. Other replace or
wait values fail before validation or locking. A lower generation is stale; the
same generation with another keyed manifest identity is a conflict; the same
generation and identity is an idempotent no-apply candidate. After taking the
controller lock but before opening the ledger transaction, the controller
re-observes live runtime identity and native-CDC capability, and a
caller-supplied inspector re-observes the live source-schema fingerprint.
Apply, reset-for-resnapshot, start, and resume MUST perform their applicable
live runtime/capability checks as the first work inside the exclusive fence
rather than trusting a pre-lock observation; pause, shutdown, and decommission
do not require that live CDC-capability observation. This ordering prevents
schema reflection from competing with the ledger for another connection while
the ledger transaction is open. A mismatch or inspection failure aborts before
ledger admission or backend mutation. The concrete session-level advisory lock
retains one PostgreSQL connection for the entire fenced operation. When the
built-in lock and ledger use the identical SQLAlchemy connectable object, a
prepared read MUST verify the ledger on that lock-owning connection; one
concurrent read therefore consumes one checkout, not two. Each concurrent read
still needs its own checkout. Distinct connectables retain separate lock and
ledger pool ownership. Mutation paths MAY open inspector, preflight,
connector-state, and ledger connections while the exclusive lock session
remains held, so operators MUST size or separate those pools for the
application's actual mutation concurrency. Only matching in-fence observations
permit ledger comparison. Every potentially overlapping controller MUST use the
same PostgreSQL ledger database/schema and complete attested six-relation v3
set, with identical configured table names; a per-name advisory lease is
insufficient.
Admission transaction-locks the union of prior and target physical IDs and
rejects any ID owned by another pipeline. For a higher generation, the ledger
transaction and controller lock remain held while the backend applies the
manifest, and only a successful backend return permits the logical upsert plus
target-ID claim/old-ID release to commit. Backend failure rolls the transaction
back, so it does not claim a successful generation. A ledger-write failure after
remote success is an indeterminate control-plane failure recovered through the
stopped reset/token protocol. Decommission permanently tombstones the name; an
old generation cannot recreate it.

The no-apply result additionally requires backend agreement. Pipeline creation
splits the exact 64-hex keyed `program_identity` into two versioned,
46-character Feldera tags: `pgviewkit.di1.<first-32-hex>` and
`pgviewkit.di2.<last-32-hex>`. Before returning `applied=false`, the controller
MUST observe an existing usable non-error pipeline, exactly one valid part of
each version, and an exact reconstructed keyed identity. Missing, failed, unavailable,
untagged, malformed, duplicate, or mismatched backend state raises a detached,
redacted `ControllerDriftError`. An idempotent ledger hit never authorizes
silent create-or-replace.

Validation happens before a remote mutation. Errors identify the pipeline,
relation, column, and unsupported feature without including credentials.

### 4.2 Alpha runtime admission

V1 requires native PostgreSQL CDC and has no fallback implementation. Admission
uses these independent values:

| Field | Values | Rule |
| --- | --- | --- |
| Native CDC `validate_program` endpoint-generation capability | `VERIFIED`, `AUTH_FAILED`, `UNSUPPORTED`, `UNKNOWN` | `VERIFIED` is necessary but not sufficient. It proves only endpoint generation for the probe, never full compile/start/connectivity or runtime qualification. Authentication failure is conclusive and distinct from inconclusive `UNKNOWN`. |
| Exact runtime qualification | qualified or `KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`, `UNKNOWN_RUNTIME`, `PROBE_FAILED`, `IDENTITY_MISMATCH` | Managed deployment requires a qualified exact identity, a successful live probe, and no known-broken registration. Every named rejection fails before mutation. The alpha qualified set is empty and has no public force override. |
| Runtime identity | required `version`, `revision`, `build_id`, and `platform`; optional expected `image_digest` | All required fields must be non-empty and match the deployment manifest. Compare a digest only when the manifest supplies an expected digest; then it MUST exactly equal the observed digest. An omitted expectation accepts an otherwise-matching observation whether or not that observation contains a digest. Stock and patched executables MUST have different build IDs even when their upstream version/revision/platform match. |
| Validation session identity | `VERIFIED`, `FAILED`, `UNKNOWN` | The actual PostgreSQL role and database must exactly match the connector URI. |
| Observed PostgreSQL identity | positive `system_identifier`, `timeline_id`, database OID, source-table OID, and publication OID | All five are mandatory, bound into preflight/manifest fingerprints, and re-observed under every exclusive control/destructive fence. The connector role must be permitted to execute both control identity functions. |
| Per-table replica identity | `VERIFIED`, `FAILED`, `UNKNOWN` | Every source must use `REPLICA IDENTITY FULL`; a primary key alone is insufficient for this v1 contract. |
| Per-table publication | `VERIFIED`, `FAILED`, `UNKNOWN` | Exactly one dedicated explicit-table, non-`FOR ALL TABLES` publication contains exactly that source, has zero `pg_publication_namespace` memberships, and publishes insert, update, and delete. |
| Connector state store | `READY`, `SCHEMA_PREPARED`, `MISSING`, `UNKNOWN` | `SCHEMA_PREPARED` means only the shared `etl` schema exists; connector-owned migrations have not been credited as complete. Every non-`UNKNOWN` state still requires the unconditional DDL check below. |
| State-store DDL | `GRANTED`, `DENIED`, `UNKNOWN` | `GRANTED` is mandatory even when `etl` already exists: database `CREATE`, plus `USAGE, CREATE` and object ownership in an existing `etl` schema. Validation itself remains read-only. |
| Alpha gate | `ACCEPTED`, `CLOSED` | Deployment requires explicit acceptance. |

The runtime identity is
`(version, revision, build_id, platform, image_digest?)`. The first four fields
are required for every deployment. `build_id` identifies the executable build,
not merely the upstream source revision; `platform` is a normalized execution
target such as `linux/arm64`. The manifest's expected digest is optional because
some control planes cannot supply one. Version, revision, build ID, and platform
always compare exactly. If the expectation contains a digest, the observation
MUST contain that exact digest; if the expectation omits it, the observed digest
is deliberately ignored. The ledger records the manifest-bound expectation,
not an incidental extra observed digest. The pinned container conformance
profiles require an expected digest. Version/revision alone are insufficient
because two executables built from the same upstream source can differ in
connector behavior. Changing any supplied expected field creates a new identity
and requires fresh validation and a newer deployment generation.

#### 4.2.1 Test-only CDC overlay identities

At this specification date, Feldera `0.324.0`, revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`, defines and builds the
PostgreSQL CDC transport, but pipeline-manager omits it from the input-direction
classifier. Inspected upstream `main` and all inspected releases retain the
omission. PR #6652 head `19b8d33d…cd235` contains the one-line match-arm hunk,
but it is a broad eight-file commit and is not merged. The overlay extracts only
that classifier hunk; every durability, shutdown, and other hunk is excluded.
At provenance-lock time the PR is open, unmerged, and has red CI; it is hunk
provenance, not upstream approval.

The stock-negative diagnostic lane resolves image-index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`
to `linux/arm64` manifest
`sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5`.
Its build ID is `feldera-official-0.324.0-arm64`. The historical classifier-v1
lane uses the same exact upstream version, revision, base manifest, source, and
toolchain, applies only the one-line classifier hunk from PR #6652, and uses
build ID `pgviewkit-test-postgres-cdc-classifier-v1`. Its final image digest
MUST be generated and pinned by the build. Both identities use platform
`linux/arm64`; the distinct build ID prevents v1 from impersonating stock. The
normative v1 test inputs are locked in
[`tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json);
the disposable stack is
[`compose.verified-e2e.yaml`](../compose.verified-e2e.yaml).

The current v2 lane retains the exact classifier-v1 patch and applies one
separately frozen PostgreSQL CDC atomic-completion patch to the same pinned
source/base/toolchain. It MUST use build ID
`pgviewkit-test-postgres-cdc-atomic-completion-v2`, platform `linux/arm64`, and
a separately generated immutable manifest. Its ordered source inputs are locked
in
[`tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/provenance.lock.json).
V2 MUST NOT reuse v1's identity or evidence, and its final manifest MUST NOT be
an input to its own source build.

Hosted construction is a separate main-only native-ARM64 workflow. It verifies
the local image before authenticating, publishes only
`ghcr.io/goodhamgupta/pgviewkit-feldera-test`, and emits the immutable manifest
reference. The current diagnostic workflow MUST accept only
`ghcr.io/goodhamgupta/pgviewkit-feldera-test@sha256:<64 lowercase hex>`, resolve
it once, pull it with Podman, and supply that exact reference to seven parallel
shards: `chinook`, `dbsp-safe`, `dbsp-t08`, `dbsp-t09`, `dbsp-t10`,
`dbsp-t11`, and `dbsp-t12`. Each shard MUST run in a fresh self-contained
PostgreSQL/Feldera Compose stack with fresh volumes. The exact source-controlled pytest allocation
is one Chinook case; the duplicate-serving-key and tutorials 01–08 cases in
`dbsp-safe`; the dedicated tutorial 08 liveness case; tutorial 09; the
separately addressed `[t10]` and `[t11]` parameter cases; and tutorial 12. No
positive shard may rebuild the overlay,
select a mutable tag, add a testcase, or omit one of those exact cases.

Each shard MUST produce exactly three files named
`verified-positive-<shard>.xml` (a legacy internal filename),
`pgviewkit-feldera-overlay-<shard>.cdx.json`, and
`pgviewkit-feldera-overlay-<shard>.attestation.json`. Aggregation MUST require
the exact 21 non-empty regular files with no symlinks or additional entries.
For every shard it MUST verify that the JUnit `(file, classname, name)` set
exactly equals the source manifest, all required cases passed, the attested
command names that shard, the JUnit and SBOM hashes match, and the attestation
subject and manifest/platform/label/config/runtime-binary/image observations
are identical across all seven shards. Any missing, unexpected, duplicate,
failed, errored, skipped, malformed, or identity-mismatched evidence, or any
non-successful matrix job, MUST fail the complete diagnostic set closed.

The v2 adapter patch MUST maintain exclusive completion-token ownership for
each CDC step. It MUST stage fallible conversion/reservation work before shared
publication; attach the one non-cloneable token to the terminal FIFO entry
before that entry can wake the controller; preserve a controller nudge for
zero-row and tail cases; transfer the token to the completion watcher before
replying to the producer; treat closed watcher delivery as fatal; and cancel
producer-, queue-, or watcher-owned tokens on failure and shutdown. Paused and
table-error waits that precede global sender registration MUST also observe
local shutdown. The forbidden state is a published/flushed terminal entry whose
token remains only in producer-local state and has no future completion owner.

The dedicated `dbsp-t08` shard MUST run
`tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_08_remains_live_across_committed_prefixes`.
It MUST commit the 3,961-row OWID source as batches of
`500, 500, 500, 500, 500, 500, 500, 461`; after each commit it MUST require
exact tutorial 02 and tutorial 08 rows. Tutorial 08 result cardinalities MUST be
`17, 35, 51, 69, 78, 78, 90, 105`. Its 16 convergence fences MUST share one
300-second phase deadline, and backend retry waits MUST NOT exceed the caller's
remaining operation deadline.

Passing this case proves only that the observed sender-publication inversion
did not recur for those prefixes. Feldera's `total_completed_steps` value is
not modeled or claimed as an exact initiated-step acknowledgement frontier
while output connectors can lag. V2 supplies no general source commit barrier,
sink catch-up, checkpoint, recovery, durability, exactly-once, or
read-your-writes guarantee. Its exact identity MUST remain known broken,
production-ineligible, and absent from every qualified-runtime registry.

The qualification registry shipped in source and in the wheel remains empty.
For the exact provenance-checked overlay only, the E2E harness MAY use a
module-scoped, pytest-private policy fixture that temporarily adds the complete
runtime identity to the in-process private qualification set and removes only
that identity's already-registered digest from the in-process private
known-broken set. The fixture MUST first prove that the selected profile is the
explicit diagnostic overlay and that its digest is registered as known broken;
it MUST restore both original sets at module teardown. The real
`FelderaBackend` MUST then execute and classify the live probe—no subclass or
synthetic report may forge `VERIFIED` or deployment eligibility. This fixture
is test code excluded from the wheel and cannot alter source-controlled release
admission. Evidence produced through it is diagnostic only.

Parallel fresh-stack sharding is only a performance and diagnostic change. It
MUST NOT waive tutorial 08, tutorial 09, or tutorial 11 after a failed run. In
the historical classifier-v1 observed run, tutorial 09 committed a fifth
500-row batch, but
`t02_record_count` remained at 2,000 instead of 2,500 for 278.566 seconds over
748 observations; the expected Feldera CDC/view acknowledgement did not arrive.
Tutorial 11 also failed to converge. The observation establishes a liveness
failure, but not whether its root cause is the connector, runtime scheduling,
or state retained from a preceding workload. Only a passed isolated shard with
the exact evidence above can satisfy its diagnostic obligation; neither shard
can qualify managed deployment or gate an alpha package that has no qualified
runtime.

The first six-shard run at commit `84127d0` passed every exact case and the
18-file assembly in 17 minutes 12 seconds. Tutorials 09 and 11 both converged in
their fresh stacks. This establishes that neither failure is deterministic in
isolation; it does not identify the prior combined-workload root cause or make
the overlay deployment-eligible.

The maintained stock-profile case
`tests/e2e/test_dbsp_tutorial.py::test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows`
feeds tutorial 11 directly into stock Feldera and requires the exact oracle—10
rows after four edges and 25 after the fifth—with no row/value diff. This
validates that recursive fixture independently of CDC. It does not satisfy the
general managed-recursion requirements in section 5.1.

The overlay build/run MUST emit and retain provenance containing the upstream
version/revision, base index and resolved platform-manifest digests, broad
PR-head commit plus exact extracted classifier-hunk content hash, the exact v2
atomic-completion patch content hash and ordered patch-set hash when building
v2, build recipe/context and toolchain, build ID, platform, final OCI manifest
digest, deterministic
CycloneDX 1.6 SBOM, complete JUnit XML, and an in-toto attestation whose subject
is that OCI manifest digest and whose predicate binds and revalidates both
evidence hashes. The image config digest is auxiliary, not the attestation
subject. The exact base has
an incomplete Cargo cache, so the recipe has one declared network phase:
`cargo fetch --locked --target aarch64-unknown-linux-gnu`, constrained by the
exact `Cargo.lock` versions, registry checksums, and git revisions. Release
compilation invokes Cargo with `--locked --offline`, but
`postgresql_embedded 0.20.0` independently downloads
`https://github.com/theseus-rs/postgresql-binaries/releases/download/15.13.0/postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz`
from its build script. The build MUST find exactly one staged archive with
SHA-256
`d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`.
Cargo's flag constrains dependency resolution; it does not sandbox build-script
networking. The provenance MUST disclose both network boundaries and MUST NOT
claim a hermetic, networkless, or byte-reproducible build. The protected
workflow is a self-contained `ubuntu-24.04-arm` Podman/Compose job; it does not
depend on remote database, connection, sentinel, or acknowledgement secrets.
These artifacts
support a controlled conformance claim. PgViewKit itself only compares flat
operator/build-system-supplied identity values and observed server
version/revision. It does not query a registry, verify signatures or SBOMs, or
remotely attest the process behind a URL.

The v2 overlay experiment MUST stop without adding a third Feldera patch when
any of the following is true:

- either source patch is not exactly its frozen, ordered input (the one-line
  classifier hunk extracted from PR #6652 head `19b8d33d…cd235` and the atomic
  completion-ownership patch);
- a third semantic Feldera source patch or connector/recovery workaround is
  needed;
- base, platform, recipe, SBOM, final digest, or test provenance is missing;
- the compile-time PostgreSQL archive is missing, duplicated, or fails the
  pinned SHA-256 assertion;
- capability admission, Chinook equality, pause/write/resume convergence,
  terminal forced stop, or safe cleanup fails;
- an ownership/shutdown regression or declared operation deadline is violated;
- the overlay is proposed for production use.

An official, supported release containing the classifier fix retires the
overlay and MUST be tested as a new, unmodified runtime identity. It must also
pass the same transaction-fenced liveness, recursion, recovery, and differential
gates; the current tutorial 09 symptom is not explained away by classifier
admission. The isolated shards are diagnostic, not an alpha-package gate.
Production native CDC remains blocked until an official unmodified runtime
satisfies the complete qualification gate. Requiring that candidate to pass the
case does not assert which subsystem caused the current failure.
Failure of the two-patch v2 experiment does not authorize a growing private fork;
another ingestion path is a new architecture decision.

`validate_program` is non-mutating with respect to every remote and data-plane
resource. It MAY probe/read metadata and records:

- `NOT_RUN`;
- `PASSED`;
- blocked because CDC is `UNKNOWN`, `AUTH_FAILED`, or `UNSUPPORTED`, preserving
  those three distinct reasons;
- blocked because session role/database identity is not verified;
- blocked because any source lacks verified `REPLICA IDENTITY FULL`;
- blocked because any publication is not verified as dedicated and complete;
- blocked because the state store is `UNKNOWN`;
- blocked because state-store DDL privilege is denied or unknown, regardless of
  whether the store is currently `READY`, `SCHEMA_PREPARED`, or `MISSING`;
- blocked because the alpha gate is closed.

Validation MUST NOT provision a pipeline, start a runtime, change lifecycle
state, modify PostgreSQL data, create publications or slots, initialize the
connector state store, or consume WAL. Its result is bound to the exact runtime
identity and source-schema version. Schema change invalidates that result.

Validation never executes DDL. Separately,
`generate_postgres_state_store_setup()` returns one secret-free
`PostgresStateStoreSetupPlan` for operator review. Before starting any CDC
connector in that database, the operator MUST execute the plan once as the exact
connector login. Its single `DO` statement takes a transaction-scoped advisory
lock keyed by `pgviewkit:feldera:etl-state-store`, creates `etl` with
`AUTHORIZATION current_user` only when absent, then fails unless that login has
both `USAGE` and `CREATE` on the schema. The lock makes concurrent executions
race-safe and the operation is idempotent.

The plan creates no enum, table, index, or migration metadata. Successful
execution changes `MISSING` only to `SCHEMA_PREPARED`, never to `READY`.
PgViewKit neither executes the plan automatically nor runs upstream migrations.
After setup, every source undergoes the regular read-only preflight and
contributes its immutable evidence. The upstream connector alone runs its owned
migrations during provisioning and changes `SCHEMA_PREPARED` to `READY` before
initialization. A deployment observed as `MISSING` cannot enter initialization;
the operator must prepare the schema and submit freshly observed preflight
evidence first.

Prepared-schema setup is **not** a DDL-denied admission alternative. The
concrete upstream migration path unconditionally executes `CREATE SCHEMA IF NOT
EXISTS etl`, so preflight always requires database `CREATE`; when `etl` exists
it additionally requires `USAGE, CREATE` and ownership of its existing
state-store objects. `SCHEMA_PREPARED + DENIED` and `READY + DENIED` therefore
remain blocked.

The effective deployment predicate is:

```text
validation == PASSED
and runtime_identity_matches(configured_runtime_identity, observed_runtime_identity)
and validated_runtime_identity == configured_runtime_identity
and validated_schema_version == source_schema_version
and validated_generation == configured_generation
and validated_manifest_identity == configured_manifest_identity
and deployment_identities_authenticated
and native_cdc_capability == VERIFIED
and exact_runtime_qualification == QUALIFIED
and runtime_digest not in known_broken_runtime_digests
and session_identity == VERIFIED
and every_source_replica_identity == FULL
and every_source_publication == DEDICATED_INSERT_UPDATE_DELETE
and connector_state_store in {READY, SCHEMA_PREPARED, MISSING}
and connector_ddl_privilege == GRANTED
and alpha_gate == ACCEPTED
```

`beginLedgerAdmission` has this predicate as a precondition and acquires the
ledger/controller locks. `applyBackendUnderLedgerLock` may run only while that
lock is held and does not yet advance the durable ledger.
`commitGenerationLedger` runs only after backend success; it records the
generation/keyed identities/physical ownership plus the immutable UUIDv7 and
monotonic core version taken from the causal create/update response, then
releases the lock. The composite `compileDeploy` is this
ordered success path. A `MISSING` observation may pass the read-only privilege
checks but cannot initialize; the operator must execute the schema helper and
bind freshly observed evidence before connector startup. From
`SCHEMA_PREPARED`, `connectorProvisionStateStore` must reach `READY` during
backend provisioning before initialization can continue. A blocked validation
or rejected ledger comparison performs no remote mutation. Backend failure
aborts and leaves the ledger unchanged. A previously deployed generation whose
schema invalidates validation becomes failed and disabled until a new manifest
generation is validated and successfully applied and recorded.

The logical ledger columns for backend identity are PostgreSQL `UUID NOT NULL`
and positive `BIGINT NOT NULL`. Feldera 0.324 generates UUIDv7 identifiers.
Rows predating this amendment that lack either field are diagnostically
observable but have no authority: exact reuse, every read/lifecycle/reset/
decommission fence, and higher-generation admission all fail closed. Recovery
requires an explicit operator maintenance migration/reset that establishes a
fresh trusted admission; a newer generation alone MUST NOT auto-adopt the
backend.

Control schema v3 separates immutable history from mutable recovery state. The
`deployment_ledger_revisions` relation is append-only: each successful apply
adds one generation, keyed manifest identity, exact PostgreSQL pipeline-ID
tuple, and causal Feldera UUID/version pair. An existing revision is never
updated or deleted. The per-name head is only a projection over that history.
At the executable abstraction boundary its read-authority states are
`SERVING`, `POISONED`, and `TOMBSTONED`: the concrete in-progress spellings
`applying`, `resetting`, and `decommissioning` refine `POISONED` because none
may authorize a prepared read. `TOMBSTONED` is permanent.

There is at most one durable operation row for a pipeline name. It records an
immutable UUID, operation kind (`APPLY`, `RESNAPSHOT`, or `DECOMMISSION`),
source and target identities, current phase, monotonic checkpoint,
`owner_epoch`, and `state_epoch`. A controller MUST record `INTENT_RECORDED`
before externally committed work. Checkpoints then advance by exact
compare-and-set only:

- `APPLY`: `INTENT_RECORDED -> BACKEND_VERIFIED`;
- `RESNAPSHOT`: `INTENT_RECORDED -> RESET_VERIFIED -> BACKEND_VERIFIED`;
- `DECOMMISSION`: `INTENT_RECORDED -> RESET_VERIFIED -> BACKEND_VERIFIED`.

Merely discovering an operation is not recovery authority.
`inspect_transition()` is read-only and returns the exact operation UUID,
owner epoch, state epoch, intent, and latest checkpoint. A new controller may
resume only when the caller explicitly supplies that complete tuple and every
immutable source/target field still matches. Successful takeover increments
both epochs before returning; every stale worker then loses PostgreSQL
checkpoint and finalization authority. The caller must separately know that no
older SDK mutation remains in flight. A checkpoint advances `state_epoch`, never
`owner_epoch`. Skipping, reordering, changing a checkpoint target identity, or
resuming a poisoned operation fails closed.

Every ledger transaction that can claim, move, or release PostgreSQL CDC
ownership acquires advisory transaction locks for the exact sorted union of
current and target physical pipeline IDs before locking the pipeline head,
operation, revision, or ownership rows. It then rereads the head and ownership
under those locks. This global numeric order prevents two pipelines exchanging
sources from forming a row/advisory-lock cycle; an omitted or changed source
set is drift, not a best-effort retry.

Successful apply finalization requires `BACKEND_VERIFIED`, appends the exact
immutable revision, moves the head to `SERVING`, updates ownership, and removes
the operation atomically. Before that deletion, the same transaction inserts
an append-only completion receipt keyed by operation UUID. The receipt binds
the operation kind, exact source and target generation/manifest/physical-ID
tuples, and the original serving or tombstone result. Retrying the identical
UUID and complete intent returns that recorded outcome without a second
backend call or revision; reusing the UUID with any conflicting field fails
closed. Successful decommission finalization likewise requires
`BACKEND_VERIFIED`, inserts its tombstone receipt, releases ownership, moves the
head to `TOMBSTONED`, and removes the active operation atomically.

An apply request with a fresh caller UUID may instead find the exact deployment
already serving. After revalidating it in the open admission transaction, the
ledger inserts one immutable serving receipt for equal source/target intent and
commits once. It MUST NOT open a nested receipt transaction, append a revision,
change ownership/head, create an active operation, or call the backend. Exact
retry returns that receipt and conflicting UUID reuse fails closed.

A reset reaching `RESET_VERIFIED`
immediately maps the head to `POISONED`; the old generation can never serve
again even if the process stops before target apply. An unreconciled exception
after externally committed work also poisons the operation/head. Prepared
status, query, snapshot, SSE, and WebSocket admission require an exact
`SERVING` head and no active operation both before and after their unfenced
backend work.

### 4.3 Lifecycle actions

The normalized `LifecycleAction` values are:

| Action | Required effect |
| --- | --- |
| `reset_for_resnapshot` | Require literal destructive acknowledgement, exact prior ledger/ownership/UUIDv7/core version, exclusive lease, and an absent or exact stopped prior/pending-target backend; reset prior IDs, prove target IDs clean, and return one opaque prior/target-bound token. |
| `deploy` | Require current passed validation; authenticate keyed identities; lock and compare logical plus physical ownership; for native transitions require the matching reset token; submit the complete normalized desired body; bind the direct causal UUIDv7/core-version response; and record only that response after backend success. |
| `start` | Require independent `resnapshot_acknowledged=true`, exact durable/live UUIDv7/core version, and a matching token for native generations above one. An exact already-running retry is `changed=false`; otherwise require exact target connector cleanliness immediately before starting the stopped generation. |
| `start_paused` | Apply the same reset/acknowledgement/token gates. An exact already-paused retry is `changed=false`; otherwise require exact target connector cleanliness immediately before starting and initializing without consuming new input after the startup boundary. |
| `resume` | Compare exact durable/live UUIDv7/core version, then resume a paused or suspended generation. |
| `pause` | Compare exact durable/live UUIDv7/core version, then stop consuming new input while retaining materialized state. |
| `stop` | Compare exact durable/live UUIDv7/core version and request exactly the caller-selected graceful or forced shutdown mode; never silently substitute force. Checkpoint retention is backend- and edition-specific. |
| `decommission` | Require literal destructive acknowledgement, exact ledger/UUIDv7/core version, the exact stopped manifest or a retry-observed absent backend, verified connector reset, and atomic ledger release; clear backend storage, release physical IDs, and permanently tombstone the pipeline name. |

At the backend-adapter layer, a usable exact target makes a lifecycle retry a
typed no-op: start/resume at `running`, start-paused/pause at `paused`, and
shutdown at `stopped` MUST return `changed=false` without invoking the SDK
mutation again. Error or failed-program states are not usable exact targets.

Deployment identity tags are replayable metadata and MUST NOT authorize any
backend admission on their own. One live backend observation MUST contain the
SQL, Rust UDF, UDF TOML, program configuration, and runtime configuration; all
five executable inputs MUST conform to the immutable `CompiledProgram`.
PgViewKit locally derives the complete normalized 0.324 `runtime_config`,
including pinned defaults, and submits that full root explicitly. The observed
runtime root MUST equal it exactly: no extra, missing, or changed default is
admitted. Program configuration MUST likewise equal exactly `cache=true`, the
requested profile, `runtime_version=null`, and
`use_platform_compiler=false`. The same atomic observation includes the
immutable UUIDv7 and current core version, which MUST equal the durable pair.
Backend admission, advisory inspection, idempotent reuse, every lifecycle/
reset/decommission fence, and verification before and after prepared data all
apply this rule. Tag-stable content mutation, delete/recreate with restored
content, and mutate/restore ABA are backend drift. The pinned SDK builder also reads
environment settings into `runtime_version` and `use_platform_compiler`; a
non-null runtime version or enabled platform compiler MUST be rejected because
it changes executable inputs outside the authenticated manifest.

The Feldera Community 0.324 runtime rejects graceful
`shutdown(force=false)` with HTTP 501 because that mode is enterprise-only.
PgViewKit translates HTTP 501 to `UnsupportedRuntimeCapabilityError`. The
verified Community lane therefore proves pause/write/resume convergence and
uses `shutdown(force=true)` only as a terminal lifecycle action. Forced stop
does not create a checkpoint: restarting it can resume connector offsets while
losing the prior DBSP materialized state, so Community stop/restart equivalence
is explicitly outside the positive claim. The prepared facade therefore
requires keyword-only `resnapshot_acknowledged=true` for every start, including
generation one, and authenticates the target-bound token on every
generation-greater-than-one attempt. It verifies clean native connector state
immediately before an actual stopped-to-target mutation. An exact usable
already-achieved target with exact ledger/keyed program identity is instead an
idempotent response-loss reconciliation and skips the now-expected dirty-state
check. A boolean-only restart after forced stop is refused. This is an
edition-specific capability boundary, not an
invitation to silently change a caller's requested stop mode. The overlay
contains only the classifier hunk; excluded PR #6652 durability/shutdown hunks
provide no runtime behavior or conformance evidence.

`PostgresResnapshotToken` is immutable, process-local, and constructible only by
the controller. It binds pipeline name; prior generation, keyed manifest
identity, keyed program identity, and physical ID tuple; and target generation,
keyed manifest identity, keyed program identity, and physical ID tuple. A
domain-separated HMAC-SHA256 under the deployment-identity key authenticates
all of those bindings plus the prior `CompiledProgram` name, `spec_hash`, and
`program_hash`, with constant-time tag comparison. Validation reconstructs the
prior program through Pydantic and recomputes its keyed program identity.
Nominal immutability is therefore defense in depth: a hostile
`object.__setattr__` change to any target binding or to the retained prior
program invalidates authentication and MUST fail before backend mutation. For
an upgrade it is obtained
from the prepared target with `prior=old`; omitting `prior` is valid only for an
already-applied identical generation. The target generation MUST equal the
prior generation or its immediate successor; a same-generation reset MUST use
the identical manifest. The target's live schema and preflight are revalidated
under the exclusive lease.

Reset uses target credentials for prior IDs shared with the target. Changed
target IDs are never implicitly deleted and MUST already have neither exact
replication slots nor rows in any of the four ETL state tables. Replication-slot
drops are nontransactional: an exception after a drop can roll back ETL-row
deletes without restoring the slot. The caller MUST keep the backend stopped and
retry the exact reset until `postgres_cdc_state_is_reset()` verifies every ID;
that idempotent retry mints a fresh token.

Connector reset is externally committed PostgreSQL state mutation, so control
schema v3 records the exact `RESNAPSHOT` or `DECOMMISSION` intent before the
first reset attempt. Once reset verification succeeds, the operation advances
to `RESET_VERIFIED` by UUID/owner-epoch/state-epoch CAS and the old head becomes
`POISONED` in the same transaction. A crash after reset but before target apply,
backend deletion, or tombstone finalization therefore cannot leave the prior
generation readable. Prepared status and every data path reject the active
operation or poisoned head before backend work. Recovery keeps the backend
stopped, calls `inspect_transition()`, and explicitly resumes the same UUID and
epoch tuple; it never infers authority from the stopped backend or a matching
manifest.

The epoch tuple fences later PostgreSQL checkpoint writes; it is not evidence
that an older synchronous Feldera SDK request in another live process has
ended. This alpha exposes no time-based unattended takeover. A recovery caller
MUST independently establish that the former worker has terminated before it
presents takeover authority. Stable support remains blocked until worker
completion is durably observed, or a persisted dispatch lease/deadline and
post-expiry reconciliation protocol prevents concurrent external mutations.
Waiting an arbitrary grace period is not sufficient authority.

First native creation MUST be generation one and target state MUST be clean. If
backend deployment succeeded but finalization did not, an exact stopped target
is only retry evidence. The operation remains durable at its last checkpoint
and excludes reads. The caller inspects it, presents the exact recovery tuple,
and causally reasserts the complete desired body with an exact PUT before
advancing to `BACKEND_VERIFIED`; a GET observation is never causal commit
authority. The final transaction appends the revision, updates the head and
ownership, and removes the operation. An absent backend or exact stopped prior
is admissible only where the recorded intent/checkpoint permits it; any running,
unrelated, or otherwise untracked backend fails closed. If decommission deleted
the backend before finalization, an explicit takeover may verify absence and
complete the permanent tombstone. If the final commit succeeded but its result
was lost, the next exact retry recognizes only a `TOMBSTONED` head with no
operation, no physical ownership, and no backend. Any other combination is
drift.

Actions are asynchronous control requests. Success means the backend accepted
the request, not that it has reached its terminal state. Callers that require a
terminal state use a bounded wait operation with cancellation.

Repeated actions SHOULD be idempotent when the target state already holds.
Conflicting actions MUST return a typed lifecycle error rather than silently
doing something else.

### 4.4 Normalized pipeline states

`PipelineState` has exactly these serialized values:

| Value | Meaning |
| --- | --- |
| `not_found` | No deployed backend pipeline exists. |
| `stopped` | A deployed generation exists but is not running. |
| `provisioning` | Backend resources are being created or compiled. |
| `unavailable` | The backend cannot currently report or serve the pipeline. |
| `standby` | The pipeline exists in a backend standby phase. |
| `awaiting_approval` | A backend approval gate blocks progress. |
| `initializing` | Runtime state and connectors are being initialized. |
| `bootstrapping` | An initial source snapshot is being ingested. |
| `concurrent_bootstrapping` | Snapshot and concurrent changes are being reconciled. |
| `synchronizing` | Snapshot images and subsequent connector changes are being reconciled. |
| `replaying` | Backend-owned input is being replayed; duplicates are possible. |
| `paused` | Materialized state is retained and stable; input consumption is paused. |
| `running` | The pipeline may consume, apply, query, and stream. |
| `suspended` | The backend suspended execution while retaining state. |
| `stopping` | Shutdown has been requested but is incomplete. |
| `failed` | A terminal error requires operator action, redeploy, or resync. |
| `unknown` | Backend data could not be normalized safely. |

Unknown backend values map to `unknown`; they MUST NOT be coerced to `running`.
Only `running` serves live subscriptions. `paused` may serve a stable snapshot
query. A query against another state fails with a typed availability error.

The executable model includes all normalized states. Backend-only intermediate
states are observable transitions; they do not mutate PostgreSQL or fabricate
connector progress.

### 4.5 Status

Concrete `PipelineStatus` returns pipeline name, normalized pipeline state,
optional normalized program/desired states, optional redacted error and raw
state, and observation time. It contains no program or manifest identity.
Advisory `DeploymentInspection` adds the bounded runtime/schema/preflight and
ledger/backend reconciliation projection described above, while excluding
keyed deployment identities from serialization. Connector cursor, lag, and
snapshot progress are always `None`; no queue-depth, WAL-continuity, freshness,
or checkpoint fact is invented.

Prepared status is observational and MUST take a shared lease, verify the exact
ledger generation/keyed identity/physical ownership and backend keyed identity,
then compare all live executable inputs from one backend observation before
releasing the lease. The keyed tags are replayable hints, not a content trust
root. Reading status MUST NOT start, resume, or repair a pipeline. An exact
stopped admission can pass this status verification; that does not authorize a
prepared data callback.

### 4.6 Query

`query` executes read-only SQL against a named materialized relation and returns
one consistent snapshot. Collection endpoints accept a bounded `limit` and an
opaque keyset cursor, never an integer row offset. Every exposed view declares
a stable total-order key intended to be unique, such as its primary key tuple.
Feldera's view `CREATE INDEX` declaration does not enforce uniqueness. The
compiler-authenticated `OutputSchema` proves the key columns' names, types, and
nullability, while each snapshot validates every returned key plus its one-row
lookahead and fails closed on missing, unencodable, or duplicate key values.
The lookahead detects a duplicate split across the page boundary before issuing
that cursor; it is a traversal-time guard, not a global database uniqueness
constraint. The cursor encodes
the last returned typed key values plus version `1`, cursor namespace,
relation, and ordered key-column tuple. The canonical base64url JSON payload is
authenticated with HMAC-SHA256 and constant-time signature comparison; a
mismatch is rejected rather than silently reused. Prepared services require an
injected key of at least 32 bytes and use the namespace
`pipeline_name + NUL + generation`, so a new generation rejects every old
cursor even when compiled SQL, key tuple, and key are unchanged. All workers
that exchange cursors MUST share the same cursor key; rotation deliberately
invalidates outstanding cursors. A directly constructed bare service may use a
process-local random key and consequently promises no cross-worker
portability. The next page uses a lexicographic predicate over the declared key
and an identical `ORDER BY`, so repeated execution over one engine snapshot is
deterministic. A cursor does not provide cross-request snapshot isolation.
Nullable ordering keys require an explicit total null-order and tie-breaker.

Queries MUST reject:

- DDL and DML;
- multiple statements;
- unknown or unexposed relations;
- `OFFSET` or another positional-page request;
- a missing deterministic unique order for a paged relation;
- a duplicate declared key in the returned page/lookahead window, or a backend
  result larger than that requested window;
- a malformed, unauthenticated, or tampered cursor, or one bound to another
  generation namespace, relation, or order definition;
- unbounded reads when a configured maximum is required;
- types that cannot be decoded without loss;
- a pipeline state that cannot serve a stable snapshot.

The concrete backend port deliberately accepts only one
`SELECT * FROM <relation> [WHERE ...] ORDER BY ... LIMIT <integer>` statement,
with a final limit of at most 10,001 rows (10,000 public rows plus one keyset
lookahead). It rejects comments, separators, subqueries, joins, set operations,
mutation keywords, `OFFSET`, aliases/multiple relations, and every state except
`RUNNING` or `PAUSED` before invoking the SDK. `PGViewService`, rather than the
low-level backend port, binds `<relation>` to the compiled-program allowlist and
constructs the order/predicate. The backend port is therefore not a standalone
application authorization boundary.

The implementation MAY return mappings, SQLAlchemy-compatible rows, Pydantic
models, Arrow batches, or JSON-safe values. Each adapter MUST preserve nulls,
decimal precision, timestamps, byte strings, and duplicate rows.

Prepared snapshots use short shared generation leases before and after the
synchronous backend query; the network query itself runs without a PostgreSQL
advisory lease. Immediately before invoking the query, the facade MUST require
a normalized `running` or `paused` state and fail closed otherwise. After the
query it MUST re-observe exact admission, serving state, and all live executable
content before returning the buffered data; the post-query state MUST again be
concretely `running` or `paused`. An exclusive mutation may complete while the
query is in flight. A stopped/transition/error state, changed admission, or
content mismatch discards the buffered result even when the pre-check and keyed
tags passed.

Subscription construction has two separate fenced probes. The pre-construction
probe verifies the exact ledger, physical ownership, keyed tag, one-observation
executable content, and normalized `running` state, then releases its lease.
The synchronous SDK constructor runs on the service's dedicated
resource-owning subscription runner, never through a deployment/controller
mutation executor. A post-construction probe repeats every exact check before
the iterator is published; failure closes and discards that iterator first.
Every synchronous iterator `next()` follows the same pre/read/post shape: the
SDK HTTP read occurs with no PostgreSQL advisory lease, and the post-read probe
must pass before yielding the buffered batch. Exclusive mutation may complete
during either unfenced SDK call. A failed post-read probe discards the batch and
fails closed, so data from a stale generation is never yielded. Iterator close
is not fenced. The service does not hold a lease for an entire async stream or
multipage scan.

The Feldera SDK client MUST have finite positive HTTP connection and read
timeouts; the pinned defaults are 10 and 30 seconds. `None`, zero, negative,
NaN, or infinity is rejected, including on injected clients whose configuration
is observable. A positive listener timeout is an additional bound and cannot
replace either client transport timeout.

The concrete JSON/FastAPI/SSE/WebSocket wire encoding is versioned. Native
`bytes`, `bytearray`, and `memoryview` values are normalized to immutable bytes
and encoded recursively as
`{"$pgviewkit.binary.v1":"<padded RFC 4648 base64>"}`. Dates, times,
timestamps, UUIDs, and finite decimals use precision-preserving strings.
`$pgviewkit.binary.v1` is a reserved property name at every object depth,
including the outer database row. A source JSON/JSONB object or SQL column
using that property fails validation, regardless of its value or sibling
properties. This fail-closed reservation makes the versioned binary envelope
unambiguous without heuristically interpreting legitimate JSON objects.
Non-finite floats/decimals, non-string mapping keys, reference cycles, and
unsupported scalar types fail model validation; they are never coerced to
`null`, UTF-8 text, or non-standard JSON numbers. Invalid backend snapshot data
maps to redacted HTTP 502 `PGVK_BACKEND_DATA_INVALID`.

### 4.7 Deliberately unsupported v1 writes

The v1 public surface is PostgreSQL-CDC input plus read/query/subscription
output. It does not expose direct insert/update/delete ingestion and it does
not persist output back to PostgreSQL. A request for either feature fails
validation with `UnsupportedFeature`; it is never silently approximated.

This boundary avoids undefined ordering between direct ingress and CDC and
avoids implying transactional or exactly-once output behavior that the
underlying open-source runtime contract does not provide.

### 4.8 Implemented async architecture for `0.4.0a1`

This alpha release adds a mode-pure async control plane. The implementation is
validated by the unit, real-PostgreSQL, FastAPI, cancellation, Quint, package,
and fail-closed admission gates described below. The Podman overlay E2E is a
separate non-release diagnostic. This is alpha conformance evidence, not a
claim of production readiness. This design does not add Kafka, Debezium,
polling, or any other CDC path. Native PostgreSQL logical replication through
Feldera `postgres_cdc_input` and DBSP remains the only data plane.

The public pairs are deliberately explicit:

- `NativePostgresPipeline.plan_async()` returns the same immutable plan/report
  contract as `plan()`, but accepts only async SQLAlchemy connectables and
  performs reflection, preflight, and state observations with native awaited
  database I/O. It requires an explicit application-owned
  `AsyncExecutionPool`;
- `NativePostgresPipeline.prepare_async()` returns
  `AsyncPreparedNativePostgresPipeline` and requires that same explicit pool;
- `AsyncPreparedNativePostgresPipeline.inspect()`, `.apply()`,
  `.reset_for_resnapshot()`, `.status()`, `.start()`, `.pause()`, `.resume()`,
  `.shutdown()`, and `.decommission()` are awaited operations. Low-level async
  controller, inspector, lock, and ledger implementations support that facade
  but are not the stable root-package orchestration surface;
- the synchronous facade and protocols remain synchronous. Passing an
  `AsyncEngine`, `AsyncConnection`, async lock, async ledger, or async resolver
  to the synchronous facade—or a synchronous counterpart to the async
  facade—is a configuration error before connection, locking, worker
  dispatch, or remote mutation. PgViewKit never guesses a mode and never
  reaches through `AsyncEngine.sync_engine`.

`AsyncExecutionPool` is owned by the application lifespan, not by a planning
attempt or prepared facade. Planning borrows one temporary lease; a prepared
facade retains a lease until its own operation gate and service have drained.
Closing one prepared facade releases only that lease and MUST NOT close the
shared pool. Application shutdown closes the pool after all leases and both
worker budgets are idle. A close deadline leaves it truthfully `DRAINING` with
live worker and lease counts; it never fabricates `CLOSED`. This explicit
ownership keeps a synchronous observation worker reachable and drainable even
when planning fails before returning a prepared object.

PostgreSQL control work is native async. `AsyncEngine` and `AsyncConnection`
calls, SQLAlchemy reflection through the supported async bridge, transaction
begin/commit/rollback, advisory locking, ledger reads/writes, schema
revalidation, strict preflight, and connector-state inspection MUST execute on
the event loop through awaited driver calls. None may run in an AnyIO worker
thread. The synchronous Feldera SDK and bounded pure CPU work are the only
synchronous island. Each bounded runner has finite capacity, retains its token
until the dispatched call actually returns, and rejects awaitable results. The
service owns a unary runner independently from controller execution.

The high-level async SQLAlchemy orchestration surface is asyncio-only because
its `AsyncEngine`/driver bridge is asyncio-bound. The separate synchronous
facade remains supported and does not require an `AsyncExecutionPool`. PgViewKit
does not claim public Trio support for the async surface. The service's
AnyIO-native lifecycle and worker primitives are tested under asyncio and Trio
where they do not cross into SQLAlchemy orchestration. This portability of the
service layer MUST NOT be advertised as end-to-end Trio compatibility.
Subscription construction, blocking `next()`, and iterator close all use the
service's separately bounded resource-owning subscription runner, so a silent
constructor or listener cannot consume unary or controller-mutation capacity.

Mutation and observation workers have deliberately different deadline
semantics. Once a synchronous mutation is dispatched, it is non-abandoning:
caller cancellation waits for the worker, post-verification, ledger
finalization, transaction cleanup, and unlock before it can surface. A
read-only synchronous observation has a cooperative caller deadline. The
awaiter may receive a typed timeout while the underlying thread is still
blocked, but that worker retains its observation permit and remains counted
until it actually returns; later observations cannot exceed the configured
bound, and pool close waits or times out in `DRAINING`. Native-async database
observations receive cooperative cancellation and surface their typed deadline
only after cancellation-safe connection/session cleanup returns. These are
cleanup-first deadlines, not a claim that a driver which suppresses
cancellation can be forcibly interrupted at a wall-clock instant.

Connection ownership is exact:

- an `AsyncEngine` created by PgViewKit is closed by PgViewKit after its owned
  scope; a caller-supplied `AsyncEngine` is borrowed and never disposed;
- a caller-supplied `AsyncConnection` is borrowed, never closed, and MUST be
  idle at mutation admission. A caller-owned active transaction is rejected
  before advisory locking because PgViewKit cannot safely commit or roll it
  back;
- SQLAlchemy autobegin caused by a read, advisory operation, or failed
  comparison is always ended before a borrowed connection is returned. Success
  commits only the transaction whose durable effects are part of the
  operation; read-only, rejected, failed, and cancelled paths roll back their
  implicit transaction;
- cancellation, rollback, unlock, connection release, and owned-engine close
  are completion-shielded. Cleanup failure is detached and cannot mask a
  primary body exception or cancellation.

One session owns each session-level advisory lock from successful acquire
through unlock. When the built-in async lock, ledger, schema inspector,
preflight/state resolver, or ledger reader resolve to the identical
`AsyncEngine` or `AsyncConnection`, every applicable ledger/schema/preflight/
state read uses the lock-owning `AsyncConnection`; no path performs a second
pool checkout. This makes a capacity-one pool safe and preserves PostgreSQL
session affinity. Operations targeting genuinely different databases retain
their own explicit connectables, but they MUST NOT masquerade as the
lock-owning session. A borrowed connection is never shared concurrently across
tasks.

Async mutation cancellation has two phases:

1. advisory-lock acquisition is cancellable. Cancellation before successful
   acquisition surfaces immediately and performs no backend mutation;
2. after acquisition, the operation is a shielded protocol. If cancellation
   arrives before or after SDK dispatch, the dispatched child completes,
   post-verification executes, the ledger transaction commits or rolls back,
   the advisory lock is released, all implicit transactions are ended, and
   only then is cancellation re-surfaced at an explicit checkpoint.

This shield is a state-consistency boundary, not an infinite-liveness claim.
All SDK connection/read/compilation waits remain finite and positive. If the
SDK call may have changed Feldera but its result is lost, the outcome is
uncertain. A retry takes the same exclusive lock, observes the durable ledger
and exact live UUID/core-version/content/state tuple, and either recognizes the
already-committed target or causally reasserts the exact idempotent body. It
never increments generation, claims ownership, starts twice, or adopts a
matching GET observation as causal authority.

`PGViewService` has one monotonic lifecycle:
`OPEN -> DRAINING -> CLOSED`. Unary calls and subscriptions are admitted only
while `OPEN`; each admission consumes its applicable bounded slot. `drain()`
atomically enters `DRAINING`, rejects all new work, signals every active
subscription, and waits for admitted work without closing the service.
`aclose()` performs the same transition and closes only after every unary call
and subscription has completed its cleanup. A timeout raises a typed lifecycle
error and leaves the service in `DRAINING`; it never lies by setting `CLOSED`.

A subscription observes its stop signal at permit acquisition, before each
generation probe, after each blocking `next()`, and immediately before each
yield. A consumer suspended while owning a yielded item remains consumer-owned:
shutdown signals it but cannot execute the generator's `finally` block on
another task. Close therefore waits or times out until the consumer resumes or
explicitly closes the iterator. Worker and subscription limiter tokens remain
held through actual SDK completion/close, and counts never exceed their
configured bounds.

FastAPI awaits an async inspection provider directly; it never places that
provider, an `AsyncEngine`, or an `AsyncConnection` in a worker thread. Service
dependencies reject a `DRAINING` or `CLOSED` service with redacted HTTP 503.
The lifespan `finally` path always calls `service.aclose()` with a finite
shutdown timeout. If both the application body and service close fail, the
application-body exception and traceback remain primary and the close failure
is detached; without a primary body failure, the close failure is raised.
Deployment and lifecycle mutation remain absent from the public FastAPI router.

## 5. SQLAlchemy contract

SQLAlchemy is used for metadata, safe identifiers, PostgreSQL type discovery,
and application ergonomics. PgViewKit does not participate in the ORM identity
map and does not make DBSP output objects persistent ORM entities.

A v1 view is supplied as reviewed `ProgramSql` in a structured
`MaterializedView`. Plain strings at that public construction boundary are
validated and converted to `ProgramSql`. `AdHocSql` is a distinct type used
only for bounded read-only Feldera runtime queries. Cross-dialect values and
SQLAlchemy expressions are rejected at every program and ad-hoc boundary,
including copied/reconstructed models and manually constructed schema values.
SQLAlchemy is used only to reflect/register PostgreSQL source
metadata and to map source types. PgViewKit does not accept SQLAlchemy Core
`Select` objects, ORM queries, or a package expression builder: PostgreSQL and
Feldera have different SQL dialects, and silently lowering one expression tree
would make semantic drift difficult to detect. Applications may generate a SQL
string outside PgViewKit, but that string is then treated as explicit Feldera
SQL and validated by Feldera's compiler.

User text is never concatenated into an identifier or generated SQL fragment by
PgViewKit. Schema-qualified and quoted source identifiers retain their
PostgreSQL meaning. Feldera remains the only compiler for both SQL types;
PgViewKit never sends either through a SQLAlchemy compiler.

### 5.1 Query feature classes

Required relational coverage includes:

- selection and projection;
- inner joins and supported outer joins;
- multi-way and many-to-many joins;
- `UNION ALL` and supported set operations;
- `DISTINCT`;
- grouping and `COUNT`, `SUM`, `MIN`, `MAX`, and `AVG`;
- scalar expressions, casts, null predicates, and supported string/date
  functions;
- supported windows when accepted by the backend compiler.

The high-level native facade does not expose recursive SQL. A low-level caller
can place recursive Feldera SQL in opaque `ProgramSql`, but that pass-through is
experimental and outside managed support; PgViewKit does not claim to classify
or reject every recursive form. The repository's isolated recursive tutorial
programs are compiler/runtime conformance fixtures, not a supported pipeline
feature. Managed recursion still needs an upstream-qualified semantic profile,
recursive output schema and key rules, strongly connected component/dependency
planning, and explicit nontermination/resource policy before it can join the
stable catalogue.

Backend SQL is the source of truth. PgViewKit MUST reject `AdHocSql`,
SQLAlchemy expressions, arbitrary string subclasses, and other cross-dialect
view expressions rather than attempting to translate or change their meaning.
Ordering without a deterministic key is not a durable property of a relation.
`LIMIT`/top-k and windows require explicit backend support and deterministic
tie-breaking.

### 5.2 Type mapping

The type adapter must have an explicit mapping for:

- booleans and all supported integer widths;
- floating-point values, including the package policy for NaN and infinity;
- `NUMERIC`/`DECIMAL` using Python `Decimal`, never binary float coercion;
- text, fixed/variable character, and binary values;
- `DATE`, `TIME`, `TIMESTAMP`, and timezone-aware timestamps;
- UUID;
- nullable values;
- arrays, JSON/JSONB, intervals, enums, domains, ranges, and composites only
  when the backend and adapter both support a lossless representation.

Unsupported types fail at compile time with the table and column named. The
Quint abstraction encodes money as integer cents and time as bounded integers
because Quint's executable core has integers but no decimal or timestamp
primitive.

PostgreSQL generated columns are not part of the v1 CDC source contract.
Registration and reflection reject them as hard schema errors even when primary
key enforcement was not separately requested. An operator must omit the
generated column and derive it in Feldera, or expose the value through an
ordinary stored PostgreSQL column.

### 5.3 Schema compatibility

Compilation records immutable source/view origin metadata in addition to a
connector-secret-free source schema fingerprint over normalized source
relation identity, ordered columns, types, nullability, keys, materialization
behavior, and only whether a default is present on a caller-authored
`SourceTable`.
Generic compilation may retain complete-DDL and
prelude/epilogue escape hatches, but v1 manifest construction rejects them all.
It also rejects raw materialized-view DDL, every view/output connector,
missing/additional/duplicate/mixed source connectors, duplicate connector names
or bindings, and any source transport other than exactly
`postgres_cdc_input`. These decisions use immutable provenance and canonical
connector objects, never SQL substring recognition. Deployment binds the
fingerprint into the immutable manifest and re-observes it under the controller
lock before ledger admission and backend mutation.
For a structured native source, the source-schema SHA-256 payload contains its
Feldera source name and connector name plus the effective PostgreSQL database,
normalized schema, and table, as well as ordered columns, keys, and
materialization behavior. It excludes URI credentials. SQLAlchemy registration
and live reflection intentionally do not copy PostgreSQL server defaults into
the Feldera source: CDC carries the value already materialized by PostgreSQL.
The live facade therefore MUST NOT claim to fingerprint or detect server-default
drift. A live inspector MUST reattach the declared `PostgresCDCConfig` to each
freshly reflected registration before recomputing the fingerprint; reflecting
only an identically shaped table without its source binding fails closed.
`CompiledSourceContract` is the operator-facing, secret-free schema identity.
It contains source/connector identity, a SHA-256 fingerprint of the effective
PostgreSQL host/port, database/schema/table/publication/materialization identity,
and ordered column type/nullability/key/`has_default` facts. The endpoint digest retains no
host or port text, URI, credentials, query parameters, or TLS contents. For a
generic caller-authored `SourceTable`, `has_default` is true exactly when
`default_sql` is not `None`; no raw or guessable digest of the expression is
retained. Live-reflected facade contracts record `has_default=false`. It does
not contain an executable connector URI or default expression. A
contract-set fingerprint is deterministic in case-insensitive source-name
order.

`diff_source_contracts()` MUST sort every change deterministically and MUST NOT
guess source or column renames. A case-only column-name change is a removal plus
an addition. Its compatibility result is:

- `IDENTICAL` when there is no change and no newer generation is required;
- `RECOMPILE` for source/column additions, plus changes between
  default-present and default-absent in generic contracts compiled from
  caller-authored `SourceTable` values; changing one expression to another
  while both remain present is not detectable;
- `REBUILD_RESNAPSHOT` for `ENDPOINT_CHANGED`, source/column removal,
  source/connector/database/schema/table/publication/materialization rebinding,
  column type/nullability/key changes, and column or primary-key reordering.

Every non-identical result requires explicit re-reflection, recompile, and a
strictly newer deployment generation. `REBUILD_RESNAPSHOT` additionally
requires an explicit replacement/resnapshot; the wrapper MUST NOT resume an
old connector/materialized state against the destructive contract. Runtime
schema drift fails closed even if an earlier plan or inspection said `APPLY`.

The runtime never assumes that a cached SQLAlchemy `MetaData` is current merely
because the Python process is alive. Operators re-reflect, recompile, or resync
explicitly.

## 6. PostgreSQL source and CDC

Each PostgreSQL source table uses a Feldera `postgres-cdc`
logical-replication connector. Each connector performs its own initial table
snapshot and then consumes ordered committed changes for that table. PgViewKit
does not synthesize one cross-table connector cursor.

Before deployment, preflight probes the exact bound runtime identity for its
native PostgreSQL-CDC capability and checks the exact connector URI session,
each source table, each dedicated publication, and connector state-store DDL
authority. Each successful report is reduced to credential-free facts and
cryptographically bound to the immutable manifest together with its source
alias, connector name, URI role/database, source schema/table, publication,
server version, WAL level, and observed PostgreSQL system/timeline/database/
table/publication identity. Passwords, hosts, query parameters, messages, and
hints are not evidence fields.

Manifest evidence is necessary but not sufficient. Under the controller owner
lock, after live schema/identity reflection and before opening the generation
ledger, apply MUST invoke the package's concrete
`validate_logical_replication()` for every compiled native connector through a
trusted connection resolver. The resolver selects a real connection from the
supplied `PostgresCDCConfig`; it cannot supply a caller-authored report or
validator. All mandatory facts must pass again and the revalidated stable
identity must match the manifest. Capacity warnings may change without changing
admission, but their planning-time values remain covered by the complete
manifest/report hash.

A package version or SDK method existing is not evidence that the runtime build
has the required connector feature. Inconclusive probe evidence is `UNKNOWN`,
never optimistically `VERIFIED`; an authentication rejection is `AUTH_FAILED`,
never collapsed into `UNKNOWN`. Even a verified probe is rejected unless the
exact identity is source-control qualified and absent from the known-broken
registry.

### 6.1 Canonical URI and pinned physical state identity

The exact Supabase ETL dependency embedded in Feldera `0.324.0` computes an
unsigned physical pipeline ID with XXH3-64 over these UTF-8 bytes:

```text
host ":" decimal_port "/" database_path NUL publication NUL normalized_source_table
```

Port defaults to decimal `5432`. Scheme, username, password, effective role,
and TLS fields are excluded. PgViewKit MUST use
`xxhash.xxh3_64_intdigest` over that exact sequence. The unsigned ID names apply
slot `supabase_etl_apply_<id>` and every snapshot slot beginning
`supabase_etl_table_sync_<id>_`. The same bit pattern converted to signed
two's-complement `BIGINT` selects rows in:

- `etl.replication_state`;
- `etl.table_schemas`;
- `etl.destination_tables_metadata`;
- `etl.replication_progress`.

Duplicate physical IDs MUST be rejected within one state-store group, one
facade, one manifest, and one ledger target; two logical connectors may not
silently control the same slots/rows.

Because this identity selects destructive state, `PostgresCDCConfig` accepts
only a strict canonical URI subset:

- exact lower-case scheme `postgres` or `postgresql`;
- nonempty unescaped ASCII username matching
  `[A-Za-z_][A-Za-z0-9._~-]*` and optional unescaped nonempty ASCII password
  matching `[A-Za-z0-9._~-]+`;
- lower-case canonical ASCII DNS labels, each nonempty, at most 63 characters,
  and without leading/trailing hyphen, or exactly four canonical decimal IPv4
  octets in `0..255`;
- optional canonical unsigned-decimal port in `1..65535`, without leading
  zeroes;
- exactly one nonempty unescaped ASCII database path segment matching
  `[A-Za-z0-9._~-]+`, other than `.` or `..`.

Queries, fragments, percent escapes in user information/database, encoded
hosts, IPv6, Unicode/IDN hosts, upper-case DNS, empty or repeated DNS labels,
abbreviated/integer/leading-zero IPv4, DNS names whose final label is numeric,
multi-segment/dot database paths, and noncanonical ports MUST fail
configuration. Python MUST NOT guess how the pinned Rust URL library would
canonicalize any excluded syntax.

The `endpoint_fingerprint` is SHA-256 over normalized host and port. Strict
source/preflight evidence additionally binds role, database, schema, table,
publication, server version, WAL mode, mandatory check results, and one
`PostgresCDCObservedIdentity` containing PostgreSQL `system_identifier`,
current `timeline_id`, database OID, source-table OID, and publication OID.
Every observed identity member MUST be a positive integer in its PostgreSQL
width; absence, invalid width, or inability to execute
`pg_control_system()`/`pg_control_checkpoint()` fails strict preflight.
The stable mandatory check codes are `control_system_identity`,
`control_checkpoint_identity`, `database_oid_identity`,
`source_table_oid_identity`, and `publication_oid_identity`.

The synchronous and asynchronous validators perform two read-only queries on
the same supplied connectable: first a `has_function_privilege` probe, then the
complete catalog/identity query, which invokes each control function only when
the probe reported authority. A privilege change between the queries still
fails closed. Neither query changes session state, grants privileges, creates a
slot, or executes DDL.

The configured-name identity and observed physical identity have distinct
SHA-256 fingerprints. The complete physical identity fingerprint is part of
`PostgresPreflightEvidence`, its strict report fingerprint, and ultimately the
keyed immutable manifest identity. Apply, reset-for-resnapshot, start, resume,
and decommission MUST re-observe the full identity inside the exclusive
control/destructive fence and compare the resulting strict fingerprint before
backend or connector-state mutation. DNS retargeting, failover, restore,
database recreation, table replacement, or publication replacement that
changes any member therefore fails closed. The endpoint-derived Feldera
physical ID alone never supplies this guarantee.

`postgres_cdc_state_is_reset()` proves that no exact slots or state rows remain.
`reset_postgres_cdc_state(..., destructive_acknowledged=True)` additionally
requires all four state tables to exist, groups only one
endpoint/database/role, transaction-advisory-locks each signed ID, refuses any
active exact slot, drops inactive exact slots, deletes exact rows, commits, and
rechecks cleanliness. Slot drops are nontransactional. A later failure MUST
report possible partial reset and instruct the stopped caller to retry the
identical operation.

### 6.2 Setup is generated, never silently executed

PgViewKit generates and displays the required setup SQL. It MUST NOT
automatically execute privileged statements such as:

- `CREATE PUBLICATION`;
- replication-slot management;
- replication-role grants;
- `GRANT EXECUTE` on `pg_control_system()` or `pg_control_checkpoint()`;
- `ALTER TABLE ... REPLICA IDENTITY`.
- an exact table-level `ENABLE ALWAYS BEFORE TRUNCATE` guard trigger.

The operator applies reviewed SQL through normal migration or administration
processes. Generated SQL is deterministic and safe to rerun where PostgreSQL
allows it.

Every registered table needs a stable primary key for source identity and MUST
use `REPLICA IDENTITY FULL` so old row values required for arbitrary
update/delete retractions are present. This is intentionally stricter than
PostgreSQL's default primary-key replica identity. A failed or unknown check is
an admission error.

The validation connection MUST be the same effective role and database encoded
by the connector URI. Each source table MUST have its own named publication:
it is not `FOR ALL TABLES`, contains exactly that table through explicit
relation membership, has zero rows in `pg_publication_namespace`, and publishes
`insert`, `update`, and `delete`. A PostgreSQL 15+
`FOR TABLES IN SCHEMA` publication is rejected even when its current expanded
table count happens to be one, because future tables could join it dynamically.
Shared/all-table/schema publications are rejected because they broaden WAL work
and data exposure and make connector ownership ambiguous.

The connector's own state store is a separate readiness dependency. The
specification distinguishes `MISSING`, `SCHEMA_PREPARED`, `READY`, and
`UNKNOWN`. `SCHEMA_PREPARED` means the exact connector login has executed
PgViewKit's reviewed helper and only the shared `etl` schema is known to exist;
it says nothing about upstream migration tables, enums, indexes, or metadata.
The DDL decision is unconditional: every non-`UNKNOWN` state requires database
`CREATE`; an existing `etl` schema also requires `USAGE, CREATE` and ownership
compatibility for every state-store object.

`generate_postgres_state_store_setup()` emits the one idempotent
advisory-locked statement described in section 4.2. The operator executes it
once per source database as the exact connector login before starting multiple
connectors, then runs the normal read-only preflight for every source.
`SCHEMA_PREPARED + GRANTED` is provisionable: validation remains observational,
then the exact upstream connector runs its owned migrations during backend
provisioning and readiness becomes `READY` before initialization.

Precreating `etl` does not make `DENIED` admissible, because the upstream
connector still executes `CREATE SCHEMA IF NOT EXISTS etl`. PgViewKit never
runs these migrations, and it never executes generated setup SQL during import,
validation, controller apply, or FastAPI lifespan.

### 6.3 Connector ownership and resume limits

Publication names are explicit. The exact replication-slot and state-row names
are derived from the pinned physical ID in section 6.1, collision checked, and
globally claimed in `cdc_source_ownership`. Resume positions belong to the
connector and runtime and are opaque to PgViewKit. The wrapper MUST NOT claim
that it durably checkpoints DBSP state, report a cursor/lag value it cannot
observe, combine positions across tables, or provide exactly-once recovery.

After a restart on a runtime that can establish checkpoint continuity,
duplicate delivery is allowed: the wrapper treats already integrated per-table
positions as harmless replay. When continuity is unknown, the affected table
fails closed and is resnapshotted. This is a lower-layer recovery rule, not a
claim that Community 0.324 forced stop preserves DBSP state. Long outages can
retain WAL, but this package's public status does not expose a trustworthy
slot-lag measurement; operators need independent PostgreSQL monitoring to
intervene before storage is exhausted.

### 6.4 Per-table snapshot/WAL boundary

For each table, the source connector establishes a boundary `b`, reads a table
snapshot corresponding to `b`, and retains changes after `b`. Commits after the
boundary may be queued while the snapshot is copied; installing the snapshot
MUST retain and subsequently apply those later changes. Two table connectors
may choose different boundaries.

For a transaction that changes two tables, one connector may snapshot the
post-transaction table while the other snapshots the pre-transaction table and
later receives its WAL batch. This is safe if each boundary is internally
coherent and both streams eventually drain. It is not cross-table atomic
visibility.

If required WAL has been recycled, if a slot is recreated without a trustworthy
resume position, or if backend resume state is otherwise uncertain, PgViewKit
marks only the affected table `resync_required`, stops claiming freshness, and
performs a new snapshot/WAL handoff. It does not manufacture missing deltas.

The Python subscription API cannot infer the precise egress snapshot boundary
from the SDK. Subscription envelopes therefore expose `snapshot=None`
(`SnapshotUnknown` in the formal vocabulary), never a guessed boolean.

### 6.5 DDL and constraints

CDC contains row changes, not a substitute for schema migration events.
Constraint failures and rollbacks remain invisible. DDL that invalidates a
compiled circuit changes the schema fingerprint and moves the pipeline to
`failed` until recompiled or explicitly resynchronized.

`TRUNCATE` is outside the v1 CDC source contract. Applications and operators
MUST NOT truncate a registered source table, including `TRUNCATE ... CASCADE`;
they must issue keyed `DELETE` statements if row-removal deltas are required.
PgViewKit generates one idempotent table-level `ENABLE ALWAYS BEFORE TRUNCATE`
trigger that raises an exception. The guard is operator-reviewed setup SQL,
must cover every registered source independently, and is not evidence that the
connector can process truncation. Strict preflight authenticates its trigger,
function body, owner, security attributes, configuration, dependency, overload,
and catalog identity. A missing, disabled, replaced, differently owned, or
otherwise non-exact guard blocks native deployment. This current-catalog check
cannot prove that no historical truncate occurred before the guard existed.

## 7. DBSP circuit and materialization

Each deployed view compiles to a DBSP circuit. Shared sources SHOULD be reused
where the backend safely supports sharing, but one view's failure MUST NOT
corrupt another view's catalog metadata or Python handles.

Applying one table batch updates all dependent operators as one logical engine
step. Outputs are emitted only after that step succeeds. Another table batch
from the same PostgreSQL transaction can be a later engine step.

The package distinguishes:

- per-table source position: newest known position for that source table;
- per-table connector cursor: newest position integrated for that table in the
  current trustworthy runtime state;
- snapshot boundary: the per-table position paired with the installed table
  snapshot;
- subscriber sequence/cursor: transport progress, not source truth.

There is no meaningful inequality across positions belonging to different
tables. Freshness is a vector predicate: every required table snapshot is
captured, every per-table queue is empty, every connector cursor equals that
table's latest known source position, the compiled schema still matches, and
the deployment remains admitted for its validated immutable runtime identity.
No quiescent-equivalence or eventual-convergence claim applies to a validation
that was blocked or to a deployment that was never enabled.

## 8. No PostgreSQL output sink in v1

PostgreSQL output sinks are deferred. V1 MUST reject sink configuration before
remote deployment and return `UnsupportedFeature`. It MUST NOT advertise
transactional sink apply, durable sink checkpoints, idempotency epochs, or
exactly-once output.

This restriction also removes source/sink feedback loops from the public v1
state space. A future sink design would require a separate specification for
its failure atomicity, replay semantics, origin filtering, and interaction with
CDC; none of those properties may be inferred from this document.

## 9. Subscription protocol

`subscribe` is an asynchronous iterator over bounded envelopes. Configuration
includes relation name, requested initial snapshot behavior, queue capacity,
backpressure timeout, total timeout, and optional `max_batches`.

Every envelope has:

- a strictly increasing sequence within the stream;
- a kind;
- the originating table and that connector's opaque position when meaningful;
- typed rows or a structured control payload;
- `snapshot: bool | None`, with `None` used when the backend does not identify
  the boundary.

The normalized kinds are:

| Kind | Meaning |
| --- | --- |
| `data` | A relation delta or initial materialized data batch. |
| `overflow` | A lossy adapter discarded buffered data and continuity is lost. |
| `resync_required` | The consumer must obtain a fresh snapshot before applying more deltas. |
| `heartbeat` | Liveness signal; it does not change relation state. |
| `end` | Normal or explained terminal signal. |

Delivery mode is explicit:

- internal-service `reliable` MUST NOT drop an old data envelope to fit a newer
  one. A full bounded queue backpressures source application until the in-process
  consumer advances, disconnects, or a configured timeout ends the stream.
- `lossy` MAY continue source application when its queue is full, but MUST
  replace ambiguous buffered state with an explicit `overflow`, mark the
  subscriber as needing resynchronization, and emit `resync_required` before a
  fresh snapshot is accepted. Silent loss is forbidden.

Reliable mode is an internal `PGViewService` contract only. HTTP SSE and
WebSocket adapters are always best-effort/lossy, even when the internal
subscription they consume can backpressure. HTTP proxies, socket buffers,
worker termination, reconnects, and client disconnect detection prevent the
server from proving end-to-end acknowledgement. HTTP adapters MUST bound their
queues, surface overflow/resync when the protocol is still writable, and
terminate when continuity cannot be represented. `Last-Event-ID` or a
WebSocket application acknowledgement MAY help diagnostics or trigger a fresh
snapshot, but neither resumes a PostgreSQL connector cursor. An HTTP parameter
requesting `reliable=true` is rejected or ignored in favor of documented
best-effort semantics; it is never advertised as reliable delivery.

Cancellation unregisters the backend subscription and releases its producer
task. `max_batches` terminates cleanly after the explicit positive bound.
Heartbeats do not change relation state. Reconnection never assumes a transport
cursor is a connector resume position; when continuity is uncertain it requires
resynchronization.

The pinned Feldera HTTP output endpoint supports one upstream sender. Alpha
therefore permits at most one live SDK listener globally for a pipeline/view;
multiple worker processes and public clients MUST share application-managed
fan-out rather than opening competing upstream listeners. A second listener can
replace the first sender. Exhaustion of an unbounded iterator, unexpected EOF,
timeout, transport closure, or sender eviction is not proof of complete
delivery: the adapter MUST emit one terminal `resync_required` envelope with
`lossless=false`. Every public consumer MUST obtain a fresh materialized
snapshot before applying later deltas. Only termination caused by reaching the
requested `max_batches` count is normal completion without that terminal
resynchronization envelope.

The concrete process-local hub does not claim cross-process coordination.
Streaming is disabled until the host explicitly declares one dedicated
streaming worker process and routes all stream requests for that pipeline to
it; other processes are unary-only workers. Omitting the ownership strategy or
attempting to stream from a unary-only worker fails closed. Arbitrary
multi-worker routing requires an external fan-out design and is not supported
by this package contract.

Requests-layer timeout exceptions, SDK communication errors, truncated chunked
responses, and request-timeout exceptions are transport-continuity failures,
not ordinary terminal completion and not row-decoding failures. The adapter
translates each into the same terminal `resync_required`, `lossless=false`
record as clean unexpected EOF and then closes the stream. Other malformed
envelopes and non-transport SDK errors remain typed subscription errors.

The finite Quint model represents all five kinds as `StreamEnvelope` and labels
each subscriber as internal service, HTTP SSE, or HTTP WebSocket. Only an
internal reliable full queue blocks `applyNextTableBatch`; both HTTP surfaces
are invariantly lossy. A lossy full queue becomes an `Overflow` envelope and
sets `subscriberNeedsResync`. `Heartbeat`,
`ResyncRequired`, and `End` are explicit control transitions that do not mutate
the modeled relation. A separate global upstream-sender state proves a second
sender is refused by the operator contract, explicit-limit completion is
normal, and unexpected termination produces terminal non-lossless
resynchronization.

## 10. FastAPI integration

FastAPI integration is part of the core alpha package and contains no global
singleton.

### 10.1 Lifespan

The concrete alpha `create_lifespan` helper receives an already-created,
read-only `PGViewService`, stores it in application state, and can require that
its pipeline is ready. It deliberately neither creates nor closes backend or
database resources and never validates, deploys, or starts a pipeline. It does
own the service lifecycle: its `finally` path awaits `service.aclose()` with a
finite timeout so admitted unary work and subscriptions drain before the
service becomes `CLOSED`. A larger application-owned lifespan may bind runtime
identity and run non-mutating validation, but deployment/start remain explicit
operator policy choices and require the alpha admission predicate. Validation
failure does not become an import-time deployment attempt.

When an application lifespan owns the corresponding resources, its shutdown
sequence MUST:

1. atomically enter `DRAINING` and reject every new unary call or subscription;
2. signal active subscriptions at their defined permit/probe/post-read/yield
   boundaries and await their producer/consumer cleanup;
3. close public backend iterator/client resources where the pinned SDK exposes
   a close operation;
4. close only database resources owned by the application;
5. not drop publications, slots, or pipelines unless an
   explicit destructive operation requested that behavior.

Worker processes MUST NOT deploy from lifespan. Every prepared worker uses the
same deployment-identity key, cursor key, advisory-lock namespace, and global
ledger database/schema/tables. Shared read leases coexist and exclude every
exclusive mutation; the physical ownership table, not worker-local state,
prevents overlapping logical pipelines.

### 10.2 Dependencies and cancellation

An application can expose a dependency provider that returns the
lifespan-owned service. Native async SQLAlchemy work remains on the event loop;
only synchronous Feldera SDK calls enter bounded workers. Every unary status,
query, and pre/post deployment probe has one positive finite service
observation deadline. The deadline includes waiting for bounded worker
capacity. Deadline or request cancellation abandons the read waiter, not the
live synchronous SDK thread: that worker retains its limiter token until it
actually returns. A silent transport can therefore consume only the configured
finite worker capacity; later observations fail at their own deadline instead
of creating unbounded threads. A timed-out result is discarded, its SDK details
are not attached to the public exception, and FastAPI maps the stable timeout
to 504 rather than backend unavailability.

Resource-owning calls have a different cancellation contract. Subscription
construction, blocking `next()`, iterator close, controller mutation, ledger
finalization, and lock release use cleanup-safe execution and cannot be
detached after ownership is acquired. Subscription SDK calls retain their
dedicated limiter token until construction/read/close returns. Construction is
bracketed by exact verifier calls and an iterator whose post-probe fails is
closed before the failure is published. Native-async verifier and read-fence
callbacks receive cooperative cleanup-first cancellation at the same
observation deadline; a prepared controller MUST consequently dispatch its
synchronous read-only SDK observations in abandonable observation mode,
not through its mutation-safe runner. No outer async deadline may detach a
callback while it holds a database session or shared deployment lock. Direct
`asyncio.Task.cancel()` and AnyIO cancellation may release an observation
waiter, while mutation and resource cleanup remain completion-shielded.

Operators MUST still configure SDK, reverse-proxy, and subscription transport
timeouts. Service `drain` and `aclose` accept either `None` or a positive finite
deadline and reject booleans, NaN, infinities, zero, and negative values before
changing lifecycle state. Timeout errors remain differentiated from backend
unavailability.

### 10.3 Suggested HTTP mapping

Applications retain authorization policy. The concrete alpha router is
read-only and exposes, under the configurable `/pgviewkit` default prefix:

- `GET /health` and `GET /ready`;
- `GET /views` for the allowlist;
- optional `GET /deployment`, when an application supplies exactly one
  synchronous or async inspection provider. The synchronous provider runs in a
  bounded worker; the async provider is awaited directly and returns the same
  non-authoritative `DeploymentInspection`;
- `GET /views/{view_name}?limit=&cursor=` for one deterministic keyset page;
- `GET /views/{view_name}/events` for best-effort SSE;
- `WS /views/{view_name}/ws` for best-effort WebSocket delivery.

It intentionally has no lifecycle, arbitrary-query, ingest, or mutating
deployment route. `GET /deployment` is observation only and cannot invoke
apply. Applications that build control routes call the typed backend or
deployment controller explicitly and retain their authorization policy; doing
so does not upgrade public streams to reliable delivery.

Router construction requires application-supplied FastAPI authorization
dependencies, which apply to HTTP, SSE, and WebSocket routes before view or
pipeline details are disclosed. An empty dependency set is rejected unless the
host explicitly passes `allow_unauthenticated=true`; that opt-out is intended
only for controlled development deployments.

Invalid cursor/request data maps to 422; an unexposed view maps to 404;
ordinary invalid pipeline state maps to 409; a `DRAINING` or `CLOSED` service
maps to redacted 503; controller
ownership/compatibility/drift during prepared status/query/subscription maps to
503 `PGVK_DEPLOYMENT_UNAVAILABLE`; a missing pipeline and backend unavailability
also map to 503; timeout maps to 504; and backend authentication, query, or
generic backend failure maps to a redacted 502. If an SSE response has already
started, a fence failure emits one terminal redacted error; an open WebSocket
closes with 1011. Failed or unready health observations return 503.
Authentication and authorization happen before pipeline details or SQL errors
are disclosed.

### 10.4 Health

Process liveness is distinct from pipeline readiness. A live process may report
not ready because a required pipeline is provisioning, unavailable, failed,
schema-incompatible, not alpha-accepted, native-CDC
`UNKNOWN`/`AUTH_FAILED`/`UNSUPPORTED`, a strict PostgreSQL preflight failure, a
state-store DDL denial, an active or poisoned durable operation, or a stale
generation-ledger expectation. The package MUST NOT use a replication-slot LSN
or transport queue depth as an end-to-end view-lag measurement.

Readiness has three deliberately non-equivalent dimensions. Structural catalog
readiness is `READY` only while within-TTL evidence, bound to the exact serving
generation/manifest, still matches all source catalog facts: database/table
physical identity, publication OID and exact membership/operation set,
`REPLICA IDENTITY FULL`, persistence/tablespace/relfilenode, and the exact
enabled-always truncate guard where required. Missing, expired, mismatched, or
unobservable evidence is `UNKNOWN`, never optimistically ready. Explicit
plan/apply/reset/start/resume and point-in-time inspection can produce such
evidence; the current package does not claim a continuously authoritative
catalog monitor merely because one inspection passed. `READY` is a current
attestation, never evidence that no incompatible catalog state occurred between
polls.

Continuity is modeled separately as `NO_LOSS_DETECTED` or the sticky
`RESNAPSHOT_REQUIRED`. A current matching catalog observation cannot clear
`RESNAPSHOT_REQUIRED`; only successful finalization of the exact authorized
resnapshot can. Prepared reads reject the sticky state even when the latest
catalog evidence matches.

End-to-end freshness is a different fact and remains `UNKNOWN`. Feldera 0.324
does not expose an authenticated, manifest-bound PostgreSQL source frontier
that proves snapshot completion and integration of a per-source WAL position
through every output. Consequently structural `READY`, backend `running`, an
exact prepared-read fence, and a successful query still cannot prove connector
continuity/catch-up, snapshot completion, or freshness. No public health,
status, cursor, lag, SSE, or WebSocket field may manufacture `READY`, zero lag,
or a global cursor from weaker observations. The production freshness gate
remains closed until the runtime supplies that authenticated frontier and the
controller binds it to the exact durable admission.

Prepared status/query/subscription fences still verify the exact serving head,
absence of an active operation, generation, keyed identities, physical
ownership, backend state, and one-observation live executable content before
and after unfenced work. Inspection is point-in-time and non-authoritative:
runtime/schema/preflight mismatch MUST be `BLOCKED` (`SCHEMA_DRIFT` or
`PREFLIGHT_DRIFT` as applicable), while durable ledger/backend/
physical-ownership disagreement MUST be `DRIFT`.

A known or suspected source-contract violation invalidates prepared reads.
Operators MUST pause or shut down the pipeline, reconcile the source and
publication, and execute a full resnapshot unless continuity is independently
proven. Applications requiring prompt structural detection MUST schedule
explicit inspection or an independently operated catalog monitor. Such a
monitor still does not convert end-to-end freshness from `UNKNOWN`; continuous
structural detection and authenticated runtime freshness remain separate
production gates.

## 11. Errors

Errors are structured and preserve the primary causal category. Secret-bearing
driver/SDK causes are deliberately detached. Required categories include:

- configuration and unsupported SQL/type errors;
- native CDC capability unknown, authentication failed, or unsupported;
- runtime identity missing required version/revision/build ID/platform or
  mismatching the deployment manifest;
- validation session identity, unavailable/mismatched PostgreSQL
  system/timeline/database/table/publication identity,
  `REPLICA IDENTITY FULL`, dedicated explicit-table publication, and
  state-store DDL failures;
- missing, incomplete, failed, reordered, or identity-mismatched native-CDC
  preflight evidence, and apply-time preflight revalidation failure;
- source `TRUNCATE` forbidden;
- alpha release gate closed and validation stale for runtime/schema identity;
- generation-ledger CAS conflict, generation regression, keyed manifest
  identity conflict, deployment-key authentication failure, foreign physical-ID
  ownership, duplicate ID, and permanent pipeline-name tombstone;
- replayable-tag/live-executable mismatch, incomplete live executable
  observation, unauthenticated runtime-version/platform-compiler override, and
  non-finite or non-positive SDK connection/read timeout;
- missing/stale/mismatched reset token, dirty changed target, active connector
  slot, incomplete ETL state store, and possibly partial nontransactional reset;
- lifecycle conflict, timeout, and edition-specific unsupported capability
  (including Community graceful stop);
- pipeline not found, unavailable, unknown, or failed;
- PostgreSQL connection, privilege, publication, slot, and schema errors;
- WAL unavailable, cursor continuity uncertain, and resynchronization required;
- unsupported direct-ingestion or output-sink configuration;
- subscription overflow, timeout, cancellation, decode errors, competing
  upstream sender, and terminal resynchronization after unexpected EOF/eviction;
- query syntax, keyset cursor/order/bound, timeout, and decoding errors.

Setup/preflight reports, public exceptions, and serialized errors redact
passwords, tokens, complete DSNs, authorization headers, and arbitrary row
payloads. Redaction recursively scans mapping keys and ordinary diagnostic
strings for PostgreSQL URI DSNs, libpq keyword credentials such as
`password=...`, authorization headers, and standalone bearer tokens. A
translated public backend exception MUST retain neither the raw SDK exception
as `__cause__` nor as `__context__`; only detached redacted details remain.
Facade planning/reflection/preflight and connector-reset failures MUST apply
the same rule to PostgreSQL driver exceptions before exposing a public package
error.
Retryability is explicit. Callers do not infer retryability from message text.
Advisory-lock acquisition/release and ledger connection/transaction lifecycle
failures follow the same rule: emit only bounded redacted controller/ledger
errors with no retained driver context. If the controlled body is already
raising any `BaseException`, a later unlock, rollback, connection-exit, or
cleanup failure MUST NOT replace it; the original body exception and traceback
remain primary together with its original cause, context, and suppress-context
state; the later cleanup exception is detached. Failure to execute an advisory
acquire or unlock, failure to
read its scalar result, or a false unlock result leaves the session's lock state
uncertain. The implementation MUST invalidate that connection before pool
reuse; invalidation is best effort and MUST NOT mask the primary error. A known
false try-lock result is ordinary contention and does not invalidate the
session.

## 12. Concurrency and ownership

Controller mutations use an exclusive per-name advisory lease. Prepared reads
use its shared counterpart: concurrent shared calls coexist, while any shared
lease excludes an exclusive mutation and vice versa. The lease is fail-fast and
session-scoped. Status, each snapshot backend boundary, and the pre/post probes
around subscription construction and each synchronous iterator advance
independently verify the exact manifest against the ledger and backend while
holding one shared lease. The constructor and blocking iterator/HTTP read
between those probes hold no lease, so an exclusive mutation can proceed and
make the post-probe close an unpublished iterator or discard a buffered stale
batch. No read lease is held across an entire async stream or multipage scan.
With the built-in
PostgreSQL lock and ledger on the identical connectable object, ledger
verification uses the lock-owning session. A prepared read therefore performs
one pool checkout; pool capacity bounds the number of simultaneous prepared
reads rather than requiring a second checkout for each read.

The async controller strengthens that rule into connection affinity. One
borrowed or engine-checked-out `AsyncConnection` performs advisory acquire,
applicable live schema/preflight/state observations, ledger admission or
verification, durable finalize/rollback, and advisory release whenever those
components share a connectable. A capacity-one pool therefore cannot deadlock
itself through a hidden second checkout. SQLAlchemy autobegin is explicitly
committed or rolled back before release. The synchronous Feldera SDK is invoked
only after the native async database phase through a finite shared worker
limiter; no database object crosses that worker boundary.

Locking alone is not the correctness boundary. A shared durable PostgreSQL
ledger is authoritative for the logical generation and global physical IDs.
Each deployment transaction selects the logical row and current/target
ownership rows `FOR UPDATE`, obtains transaction advisory locks for the union of
old and target IDs, and compares generation/keyed manifest identity. A lower
generation or equal generation with another identity is rejected before backend
mutation; an exact generation/identity/ID set is an idempotent no-apply
candidate. A target ID owned by another name raises `ControllerOwnershipError`.
A higher generation invokes the backend while still holding the exclusive
lease and transaction, then atomically upserts the logical row, claims target
IDs, and releases removed IDs only after backend success. All controllers that
could overlap MUST use the same ledger database/schema and complete attested v3
relation set; independent
ledgers cannot provide global ownership.

The logical row additionally binds Feldera's immutable UUIDv7 and positive
monotonic core version from the direct causal exact-PUT response. A pending
target seen after uncertainty is never adopted; each retry reasserts the full
body before commit. Legacy rows missing either identity field fail closed even
when the caller requests a newer generation and require an explicit operator
maintenance migration/reset.

An exact ledger match is only a candidate for no-apply. The controller then
observes the backend pipeline, rejects unusable/error states, requires exactly
one valid `pgviewkit.di1` and `pgviewkit.di2` 32-hex part, reconstructs the full
keyed `program_identity`, and compares it with the authenticated manifest. The
legacy `pgviewkit.ph1`/`pgviewkit.ph2` tags have no authority. Any absent,
duplicate, malformed, or mismatched part is explicit controller drift. Even
exact tags are only hints: the same admission compares SQL, Rust UDF, UDF TOML,
exact program configuration, complete normalized runtime configuration, UUIDv7,
and core version from one live executable observation. PgViewKit derives and
explicitly submits the full pinned 0.324 runtime root; exact root equality
admits no expansion, omission, or changed default. A mixed/partial observation,
any mapping difference, tag-stable bound-content mismatch, UUID change, or
core-version change is drift; the retry
does not mutate the backend. Environment-derived non-null
`runtime_version` and enabled `use_platform_compiler` builder settings are
rejected before deployment.

The ledger survives controller restarts. Decommission removes physical
ownership but retains the logical row with `decommissioned=true`, so an old or
new controller cannot recreate that name. Released IDs may be claimed by
another non-tombstoned pipeline.

SQLAlchemy sessions and connections remain request/task scoped. PgViewKit never
shares a mutable ORM `Session` or borrowed `AsyncConnection` concurrently
across async tasks. Caller-owned resources are not disposed or closed, and an
active caller transaction on a borrowed connection is rejected for mutation
rather than silently nested, committed, or rolled back.

Two PostgreSQL transactions may commit concurrently. Each table connector
preserves its own source order, while different table connectors may interleave
independently. Subscribers see engine-step order, not one reconstructed global
transaction order and not the order in which Python callers began
transactions.

Duplicate source delivery may happen concurrently with status and query
requests. Per-table replay handling keeps one trustworthy runtime state safe;
cursor uncertainty triggers resnapshot rather than a guessed recovery.

## 13. Security

- The API may receive the real PostgreSQL URI. Runtime compilation can embed
  that URI in executable SQL or connector manifests, so those artifacts and
  backend request bodies MUST be stored, transported, and access-controlled as
  secrets.
- Setup/preflight reports and public errors redact credentials. Status, logs,
  reprs, and trace attributes MUST NOT automatically serialize connector
  configuration. This is a redaction boundary, not a claim that executable
  runtime artifacts are credential-free.
- PostgreSQL source users receive only required read/replication privileges.
- The connector role nevertheless requires database `CREATE` for its upstream
  state-store migration contract; isolate it to the intended database and
  dedicated `etl` schema rather than pretending preprovisioning removes that
  authority.
- The state-store setup plan is credential-free and reviewable, but only the
  exact connector login may execute it. Its advisory lock scopes concurrent
  setup; it is not a substitute for migration ownership, object-owner checks,
  or the subsequent read-only preflight.
- TLS verification is on by default.
- Arbitrary SQL query endpoints are not exposed without authentication,
  authorization, statement validation, row limits, and timeouts.
- Generated identifier validation/quoting, trusted `ProgramSql`, and bounded
  read-only `AdHocSql` boundaries prevent PgViewKit from reclassifying SQL
  across dialects; SQLAlchemy does not compile Feldera SQL.
- Generated privileged setup SQL is reviewable and not auto-executed.
- FastAPI streaming endpoints enforce connection, duration, and buffer quotas.

## 14. Observability

Structured logs include pipeline, generation, action, normalized state,
table/connector identity, opaque position when available, duration, and stable
error code. They exclude secrets and row values by default.

The dependency-free `OperationObserver` is invoked synchronously in the
caller's control path. The `0.4.0a1` facade emits one field-bounded completion
event for planning (`PREPARE`), inspect, apply, status, start, pause, resume, and
shutdown, plus `RESET_RESNAPSHOT` and `DECOMMISSION`. The observer passed to `prepare()` is also installed on
`PGViewService`: asynchronous status/readiness emits `STATUS`, snapshots emit
`QUERY`, and a subscription emits `SUBSCRIBE` across its entire iterator
lifetime. FastAPI inherits those events for its read-only service paths and
optional advisory inspection route; it MUST NOT expose lifecycle mutation
routes. The event contains only pipeline name, optional positive generation,
action, `SUCCEEDED`/`FAILED`/`CANCELLED` outcome, bounded millisecond duration,
optional normalized state/disposition/stable reason, and optional
runtime-identity fingerprint. It MUST NOT contain SQL, connector configuration,
URI, rows, cursors, or raw exception text. An observer can delay caller
completion, cancellation propagation, and subscription teardown; callbacks
MUST therefore be nonblocking, return promptly, and offload export
asynchronously within the observer implementation. A callback exception,
including a `BaseException` subclass, MUST be swallowed and cannot replace the
operation result or original failure. No latency or liveness isolation is
claimed.

Metrics should include:

- validation outcomes by capability/store/alpha reason without connector
  credentials;
- immutable runtime identity/version/revision/build-ID/platform/image-digest
  labels with bounded cardinality or a stable identity fingerprint;
- generation-ledger applied generation, physical-ownership
  conflict/stale/idempotent admission counts, lock/apply duration, and observed
  keyed-identity agreement without exporting the identity;
- native-CDC capability probe age and state-store readiness;
- strict session/replica/publication/DDL preflight outcomes and optional
  truncate-guard presence;
- lifecycle transition counts and durations;
- compile/deploy/start failures;
- independently collected PostgreSQL slot/WAL lag, clearly separated from the
  package's unknown public connector freshness fields;
- source and subscriber queue depth;
- applied rows and output rows by relation;
- duplicate/replayed table batches and targeted resnapshots;
- active subscriptions, overflow, resync, timeout, and cancellation;
- query count, latency, row count, and failure category.
- keyset-page count, cursor rejection reason, and last-key cardinality without
  logging cursor payloads or user row values.

Trace spans connect a FastAPI action to the backend request. CDC work that
cannot retain the originating request trace still carries pipeline generation,
table identity, and connector position when known.

## 15. Failure and recovery matrix

| Failure | Required behavior | Recovery |
| --- | --- | --- |
| Native CDC capability `UNKNOWN` | Validation fails closed; no provisioning request; status remains not found. | Obtain conclusive evidence for the same immutable image, then revalidate. |
| Native CDC capability `AUTH_FAILED` | Validation fails closed with a non-ambiguous authentication category; it is not retried as capability uncertainty. | Correct backend credentials/authorization, then run a new probe. |
| Native CDC capability `UNSUPPORTED` | Clean typed validation failure; no fallback and no deployment enablement. | Use a runtime image built with native PostgreSQL CDC, bind its new identity, and validate anew. |
| Opaque relation SQL, prelude/epilogue SQL, missing/additional/mixed source connectors, duplicate connector names/bindings, or a view/output connector | Manifest construction rejects the v1 deployment contract from compiler provenance and canonical connector metadata; SQL text is not scanned for tokens. | Use structured sources/views, exactly one uniquely named `postgres_cdc_input` connector per source, and no output connector. |
| Missing runtime version, revision, build ID, or platform | Manifest/runtime binding fails before ledger mutation. | Configure all four required fields. A digest remains optional in the general API and mandatory in pinned container conformance. |
| Validation session role/database mismatch | Strict preflight fails; no connector starts. | Execute preflight through the exact URI identity and correct the URI or session. |
| PostgreSQL control identity is unavailable, non-positive, or outside its unsigned width | Strict preflight fails; no evidence can be bound. This includes missing `EXECUTE` authority for `pg_control_system()` or `pg_control_checkpoint()` and absent database/table/publication OIDs. | Grant only the required control-function execution authority to the connector login, restore the named objects, and rerun strict preflight. |
| Replica identity not FULL, or drifts away from FULL after admission | Strict preflight fails when observed, even if a primary key exists. The unchanged-TOAST E2E result supplies no support under default/key-only identity; without continuous inspection, out-of-band drift may not immediately change readiness. | Stop serving the affected view, restore `REPLICA IDENTITY FULL`, run explicit inspection/preflight, and revalidate before resuming. |
| Publication shared, all-tables, schema-based, incomplete, or wrong membership | Strict preflight fails. A PostgreSQL 15+ `FOR TABLES IN SCHEMA` publication cannot pass merely because it currently expands to one table. | Give each source one dedicated explicit `FOR TABLE` publication with zero namespace memberships and insert/update/delete enabled. |
| Connector state store `UNKNOWN` | Validation fails closed; no DDL is attempted. | Establish readiness and DDL facts, then revalidate. |
| Store missing with DDL granted | Validation itself remains read-only, but connector startup is not yet permitted by the operational sequence. | Review and execute `generate_postgres_state_store_setup()` once as the exact connector login, then rerun preflight for every source. |
| Reviewed state-store setup fails | No connector starts; the transaction rolls back, and the helper neither runs nor repairs upstream migrations. | Resolve schema ownership/`USAGE, CREATE` or database `CREATE`, then rerun the same idempotent advisory-locked plan. |
| Schema prepared with DDL granted | Validation may pass without mutation; backend remains provisioning until connector-owned `etl` migrations make the store ready. | Connector starts, runs its migrations, then initialization continues. |
| State-store DDL denied or unknown | Validation fails whether the store is missing, schema-prepared, or ready; preprovisioning does not bypass unconditional database `CREATE`. | Grant the isolated connector role the exact database/schema/object authority required by the upstream migration, then revalidate. |
| Alpha gate closed | Validation records `ValidationBlockedAlpha`; deployment remains disabled. | Explicitly accept the alpha risk and rerun validation. |
| Runtime identity changes | Existing validation is not reusable, even if version and revision match. | Bind a new `(version, revision, build_id, platform, image_digest?)`, select a newer manifest generation, and validate it. |
| Positive E2E database-reset acknowledgement absent or inexact | Refuse before reading the sentinel or opening a destructive transaction. The pipeline-deletion acknowledgement cannot substitute for it. | Supply exact `RESET_EXPLICIT_SENTINEL_DATABASE` only for the intended disposable target. |
| Positive E2E database sentinel absent, unreadable, or mismatched | Refuse before opening a destructive transaction; redact both token values; never create or repair the guard. | Independently provision the exact guard row in the disposable target and supply its opaque token. |
| Concurrent positive E2E run on the same database | Prohibited because tables, publications, and control schemas have fixed names. | Serialize through one non-cancelling workflow group or an equivalent external lease. |
| Deployment identity key is absent, shorter than 32 bytes, wrong, or rotated | Manifest construction/authentication or exact reconciliation fails closed; raw compiler hashes are never substituted. | Restore the shared key, or execute an explicit migration/decommission-recreate plan. |
| Generation is stale or reuses a generation with another keyed manifest identity | Comparison fails while the ledger row is locked; no backend apply occurs. | Reconcile the ledger and submit a strictly newer immutable manifest. |
| Duplicate physical ID or a target ID owned by another logical pipeline | Facade/manifest/ledger admission fails before backend mutation; ownership is not stolen. | Correct duplicate bindings or decommission/migrate the exact current owner using the shared global ledger. |
| DNS retarget, failover, restore, or named-object recreation changes the observed PostgreSQL system/timeline/database/table/publication identity | Strict preflight fingerprint comparison fails inside apply/reset/start/resume/decommission's exclusive fence before backend or destructive connector-state mutation. | Reconcile the source explicitly; compile and validate a new immutable manifest/generation and perform the required full resnapshot rather than reusing prior continuity. |
| Source schema, publication membership/operation, ownership, or privilege changes out of band while the backend remains running | Prepared status/readiness/query/subscription checks can continue to pass because they verify control-plane identity and backend serving state, not source stability, connector continuity/catch-up, snapshot completion, or freshness. Once inspected, source/runtime/preflight mismatch is `BLOCKED` (`SCHEMA_DRIFT`/`PREFLIGHT_DRIFT`), not ownership `DRIFT`; durable ledger/backend/physical-ownership disagreement is `DRIFT`. | Treat known or suspected violation as invalidating reads: pause or shut down, reconcile with the operator, and perform a full resnapshot unless continuity is independently proven. Schedule point-in-time inspection plus independent PostgreSQL/runtime monitoring; do not promote it to authenticated end-to-end freshness. No per-read source validation exists. |
| Controllers use different ledger databases/schemas or any different v3 relation name/layout | Global ownership and recovery history are not established; operation is outside the contract. | Reconfigure every potentially overlapping controller to share the complete attested v3 relation set before deployment. |
| Inspector sees orphaned, missing, generation/identity-mismatched, or wrong physical-ID ownership claims | Reconcile as `DRIFT` with `CDC_OWNERSHIP_DRIFT`; never return `NOOP` and never serialize keyed row identities. | Repair or explicitly decommission the exact ledger/backend state; inspection itself remains read-only. |
| Advisory-lock or ledger driver lifecycle fails | Raise a detached, redacted controller/ledger error. A cleanup failure never masks an exception already raised by the controlled body. An uncertain advisory acquire/release invalidates its connection before pool reuse; known lock contention does not. | Diagnose the database/driver out of band, then retry only an operation whose recovery rule permits it. |
| Exact ledger retry finds a missing, unusable, untagged, keyed-program-identity-mismatched, UUID-mismatched, or version-mismatched backend | Raise redacted `ControllerDriftError`; do not return `applied=false` and do not mutate the backend. | Reconcile backend and ledger explicitly, then submit an authorized newer generation if replacement is intended. |
| Legacy ledger row lacks a trusted UUIDv7/core-version pair | Every no-op, read, lifecycle, reset, decommission, and higher-generation admission fails closed; a newer generation cannot bootstrap trust from an untrusted prior row. | Execute an explicit operator maintenance migration/reset that establishes a fresh trusted admission; never patch the values from a later GET. |
| Backend preserves keyed tags and executable content but delete/recreate changes UUID, or mutate/restore advances core version | Every pre/post-data, read, lifecycle, reset, decommission, reuse, and inspection fence detects ABA and fails closed. | Reconcile the out-of-band mutation and establish a fresh authorized admission/resnapshot. |
| Backend preserves keyed tags while SQL, UDFs, exact program configuration, or the full normalized runtime root changes | One-observation exact comparison fails every admission/inspection and pre/post-data check; no runtime-default expansion is admitted. | Stop serving, reconcile the mutation, and apply an authenticated newer generation or restore the exact immutable program. |
| Prepared data callback returns after an out-of-band stop or transition | Post-callback verification requires the exact content and a concrete `running` or `paused` state, discards the buffered result, and raises drift. | Reconcile backend/control state and repeat the read only against an exact serving deployment. |
| SDK builder observes a runtime-version or platform-compiler environment override | Deployment is rejected before backend mutation because the effective compiler input is absent from the authenticated program. | Remove the override and rebuild/redeploy from the declared immutable inputs. |
| SDK HTTP connection/read timeout is missing, non-positive, NaN, or infinite | Backend construction fails; no listener or request can begin with an unbounded transport configuration. | Supply finite positive bounds; retain a separate positive listener timeout where needed. |
| Backend apply fails under ledger lock | The ledger transaction rolls back and does not record the candidate generation. | Correct the backend failure and retry the same manifest. |
| First-create ledger commit fails after exact stopped target deployment | Durable ledger remains absent; the stopped target is evidence but not identity authority. | Retry generation-one apply; causally reassert the complete desired PUT and commit only that retry response's UUIDv7/core version. |
| Transition ledger commit fails after exact stopped target deployment | Durable ledger/ownership remain prior while backend is target and the process-local token may be lost. | Keep it stopped, remint the token, then apply it; apply causally reasserts the complete desired PUT and binds only the new direct response before commit. |
| Higher-generation boolean acknowledgement supplied without verified reset/token | Plan may record intent, but apply/start fail before mutation. | Stop the exact backend, perform target-bound reset, and pass its matching token to both apply and start. |
| Resnapshot-token target binding or retained prior `CompiledProgram` is changed, including through `object.__setattr__` | Domain-separated HMAC authentication, reconstructed-program validation, or recomputed keyed prior identity fails before apply/start mutation. | Discard the tampered object and repeat the exact verified reset to mint a fresh authenticated token. |
| Changed target physical identity contains slots or ETL rows | Reset refuses to delete target-only state and does not mint a token. | Prove/arrange the changed target clean out of band; rerun the exact prior reset. |
| Reset fails after one or more replication-slot drops | SQL row deletion rolls back but nontransactional slot drops may remain; operation reports possible partial completion. | Keep backend stopped and retry the identical reset until final state verification succeeds. |
| Process fails after external connector reset but before target apply or backend deletion/finalization | The v3 operation remains at `RESET_VERIFIED`; its head is `POISONED`, so status and every prepared data path reject reads even if the prior backend still exists. | Keep the backend stopped, inspect the transition, and explicitly resume with its UUID plus current owner/state epochs. Never create a second operation or infer authority from backend state. |
| Source `TRUNCATE` attempted | The mandatory authenticated guard rejects it in PostgreSQL; Feldera never receives a truncate event. A missing or altered guard blocks admission. | Use keyed `DELETE`, or remove the source from PgViewKit before an operator-managed rebuild/resnapshot. |
| PostgreSQL temporarily unavailable | No fabricated changes; report affected connector unhealthy. | Resume only if connector continuity is established; otherwise resnapshot that table. |
| Runtime unavailable | Normalize as `unavailable`; snapshot/query fails typed; live streams terminate or require resync. | Re-read backend state; replay duplicates may occur; resnapshot on uncertainty. |
| Lifecycle mutation wins while a subscription HTTP read is blocked | The mutation proceeds because the read owns no advisory lease. The post-read exact `RUNNING`/identity/content probe fails and discards the buffered stale batch. | Reconcile the new deployment state and open a fresh subscription/snapshot; never apply the discarded batch. |
| Community graceful stop returns HTTP 501 | Raise `UnsupportedRuntimeCapabilityError`; do not retry with forced stop and do not change the requested semantics. | Pause if retained state is required, or explicitly authorize a terminal forced stop. |
| Community pipeline is force-stopped | Report `stopped`; ETL state may remain although DBSP storage is gone, and boolean-only restart is refused. | Perform a verified full reset; use its token for a native transition, or explicitly decommission. |
| Start reaches requested `running`/`paused` state but the response is lost | Exact retry still validates acknowledgement, target-bound token when required, ledger/ownership, and keyed backend program identity; matching target returns `changed=false` without reissuing start or testing now-dirty connector state. | Retry the identical start request and token. Any identity/state mismatch fails closed; a real stopped-to-target retry must still prove clean connector state. |
| Decommission backend delete succeeds but ledger release fails | Backend may be absent while exact ledger/ownership remain; no tombstone was committed. | Retry exact decommission; absence is accepted, then ownership is released and the permanent tombstone committed. |
| Decommission release commit succeeds but its result is lost | Retry observes the exact permanent tombstone, no physical ownership, and no backend, and returns idempotent completion without repeating deletion. Any other combination is drift. | Retry the same exact acknowledged decommission; never infer success from backend absence alone. |
| Tombstoned name is planned, applied, or read | Ledger verification/admission fails closed even if the backend is absent and physical IDs are free. | Choose a new logical pipeline name; tombstones are permanent. |
| Unknown backend state | Normalize as `unknown`, never `running`. | Refresh status or require operator action. |
| Duplicate table batch | Discard at or behind that table's trustworthy cursor. | Continue with the next unseen position. |
| WAL no longer retained | Fail affected table closed; emit `resync_required`; do not infer missing rows. | Establish a new table snapshot/WAL boundary. |
| Cursor continuity uncertain | Stop claiming freshness for the affected table. | Targeted table resnapshot. |
| Schema mismatch | Move to `failed`; reject query/stream as configured. | Re-reflect, validate, recompile, then resnapshot. |
| Reliable subscriber queue full | Backpressure without silent data loss. | Consumer catches up, disconnects, or times out into resync. |
| Lossy subscriber queue full | Continue engine progress but emit `overflow` and require resync. | Consumer accepts a fresh snapshot. |
| A second upstream listener is attempted for the same pipeline/view | The alpha operator contract refuses it; if opened outside the contract it can evict the existing sender. | Keep one global listener and fan out its bounded normalized stream. |
| Unbounded upstream iterator reaches clean EOF, raises a requests/SDK timeout, returns a truncated chunked response, loses transport, or is evicted | Emit one terminal `resync_required` with `lossless=false`; transport exceptions are normalized to this record rather than exposed as successful end or silent loss. | Every consumer obtains a fresh materialized snapshot before accepting later deltas. |
| Explicit positive `max_batches` count is reached | Complete normally after exactly that many data batches; do not append a synthetic resynchronization record. | Caller may deliberately open another bounded observation, subject to the single-listener rule. |
| HTTP SSE/WebSocket disconnect or overflow | Treat delivery as best-effort; never claim reliable acknowledgement or connector-cursor resume. | Reconnect and obtain a fresh snapshot/keyset page before consuming new deltas. |
| Keyset cursor stale or malformed | Reject it; never reinterpret it as an offset. | Restart pagination from the first page for the current pipeline generation and key order. |
| Async mutation is cancelled before advisory acquire | Surface cancellation without dispatching Feldera or changing ledger/backend state. | Retry the idempotent operation normally. |
| Async mutation is cancelled after advisory acquire or SDK dispatch | Retain the fence; finish the dispatched child, post-verification, ledger commit/rollback, implicit-transaction cleanup, and unlock before surfacing cancellation. | Reconcile exact durable/live state under a new exclusive fence before retrying. |
| Feldera may have mutated but its SDK response is lost | Mark the result uncertain; never infer success from tags or advance the ledger speculatively. | Under the same lock domain, accept an exact committed target or causally reassert the exact idempotent desired body and bind its direct response. |
| Service drain/close timeout | Keep lifecycle `DRAINING`, keep rejecting new unary calls/subscriptions, and report a typed lifecycle error; never report `CLOSED`. | Resume or explicitly close consumer-owned suspended iterators, then retry close. |
| FastAPI application body and lifespan service close both fail | Preserve the application-body exception and traceback as primary; detach the close failure. | Diagnose the primary failure, then inspect bounded close diagnostics and the still-draining service. |
| Process crash during a durable operation | Do not infer completion from an in-flight request or merely matching backend. The operation UUID, kind, checkpoint, and epochs remain the sole ledger-recovery authority and exclude reads. | First establish independently that the former worker has terminated. Then call `inspect_transition()`, reconcile the recorded checkpoint, and present the complete UUID/owner-epoch/state-epoch tuple. Epochs stop stale ledger advancement; they do not cancel an old live SDK request. |
| FastAPI request cancelled | Cancel owned work and release streams. | Client retries only idempotent operations. |
| WAL retention threatens disk | PgViewKit exposes no trustworthy view-lag metric. Independently monitor PostgreSQL retained WAL, replication slots, and disk, keeping those observations separate from end-to-end freshness. | Restore consumer progress or perform deliberate slot intervention; resnapshot whenever continuity becomes uncertain. |

Explicit resynchronization replaces one affected engine table from a coherent
PostgreSQL table snapshot at a recorded boundary and retains later WAL changes.
Other healthy table state may remain installed. Subscribers receive
`resync_required` and must accept a fresh materialized snapshot. Repair is never
invisible underneath a stream that still claims continuity.

## 16. Safety invariants

The executable model checks these named invariants:

1. `TypeOK`: every finite map has exactly its declared domain; runtime
   version/revision/build-ID/platform values, positions, sequences, and
   materialized totals are well shaped.
2. `transactionInvariant`: staged batches are bounded and typed; failed
   transactions remain open until rollback; closed transactions retain no
   staged changes.
3. `connectorInvariant`: each table queue is bounded and strictly ordered;
   cursors never exceed that table's source position; snapshots record
   per-table boundaries; replay metadata belongs to the same table.
4. `viewInvariant`: PostgreSQL obeys its constraints; partial engine prefixes
   obey domain constraints; the grouped view equals the from-scratch oracle
   over the current engine prefix.
5. `runtimeAdmissionInvariant`: the structured exact-one source connector
   contract and required runtime
   version/revision/build-ID/platform are bound before validation; completed
   validation matches runtime/schema/generation and manifest; every native
   connector has successful evidence bound into that manifest and was
   revalidated before ledger admission; enabled deployment implies probe-level
   CDC `VERIFIED`, exact-runtime `QUALIFIED`, no known-broken registration,
   exact session identity, and matching positive
   system/timeline/database/table/publication identity for every source, every
   table's replica/explicit-publication contract (including zero schema
   publication memberships), unconditional
   `DDL_GRANTED`, and alpha acceptance. `UNKNOWN`, `AUTH_FAILED`,
   `UNSUPPORTED`, and any failed strict preflight cannot enable deployment.
6. `generationLedgerInvariant`: the keyed-identity ledger abstraction advances
   only after
   backend success while the ledger lock is held and only from the causal
   create/update response's UUIDv7/core version; no in-flight backend apply
   advances it; an enabled deployment equals the current durable record and
   exact deployed program identity; stale/conflicting admission is state
   preserving except for its typed error; legacy rows without identity
   authority and idempotent UUID/version/content drift fail closed.
7. `durableControlV3Invariant` (included by `vNextControlInvariant`): immutable
   revisions only append; one operation carries UUID/intent/checkpoint and
   owner/state CAS epochs; source locks use one exact global order; every active
   or reset operation poisons read authority; explicit inspection/takeover
   fences stale PostgreSQL checkpoint/finalization writes only after the former
   SDK worker is independently known terminated; only finalization returns the
   head to `SERVING` or
   makes it permanently `TOMBSTONED`; current structural catalog `READY`,
   sticky `RESNAPSHOT_REQUIRED` continuity, and end-to-end freshness
   `UNKNOWN` remain separate. The surrounding vNext
   invariant also preserves keyed identities, exact reset tokens, exclusive
   physical ownership, and backend/current-ID tombstone rules.
8. `backendExecutableInvariant`: a missing backend has no executable
   observation; backend apply records one atomic executable-content, complete
   normalized runtime-root, UUIDv7, and core-version observation from a causal
   response. Replayable tags never replace exact program/runtime-root equality
   or the durable UUID/version comparison; default expansion and ABA are not
   admitted.
9. `subscriptionReadInvariant`: the blocking HTTP read never owns a shared
   PostgreSQL lease; only a successful pre/post exact probe can deliver a
   buffered batch, while any post-probe mismatch records discard. Prepared
   snapshot/query callback results likewise require a post-check whose serving
   state is still `running` or `paused`.
10. `planningInspectionInvariant`: planning and inspection change only their
   observation metadata, execute no setup DDL, and never become authoritative;
   `resnapshot_required` is exactly `generation > 1`, an unacknowledged
   required plan reports `RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED`, and the
   generation acknowledgement remains distinct from the per-start
   acknowledgement;
   a stale observation cannot bypass a fresh apply-time revalidation captured
   under the existing lock.
11. `sourceContractInvariant`: no modeled transition applies source `TRUNCATE`;
   every schema change requires recompile at a newer generation, and a
   destructive contract change retains an outstanding resnapshot obligation
   until every source is captured again.
12. `observerSafetyInvariant`: an observer failure is recorded only as an
   instrumentation fact and cannot change the operation outcome. The finite
   model does not claim callback latency or liveness isolation.
13. `e2eDatabaseSafetyInvariant`: destructive database reset admission requires
   the exact independent acknowledgement, a matching operator-provisioned
   pre-existing sentinel, and one held serialization lease; failed attempts
   cannot create sentinel evidence or admit reset.
14. `lifecycleInvariant`: serving states require an admitted, deployed,
   initialized,
   schema-compatible generation; deleted programs are not found.
15. `subscriberInvariant`: buffers are bounded, ordered, ahead of the
   subscriber cursor, empty when inactive, and HTTP SSE/WebSocket subscribers
   are always lossy while reliable mode remains available internally. It also
   preserves the one-active-upstream-sender and terminal-resynchronization
   refinement checked independently below.
16. `upstreamSenderInvariant`: one global sender has one owner; owner
   disconnect or runtime stop cancels it, while unexpected clean EOF, requests
   timeout, truncated chunk, or sender eviction fans terminal non-lossless
   `ResyncRequired` to every active subscriber. Normal
   completion requires the explicit one-batch model limit and emits no terminal
   resynchronization.
17. `queryInvariant`: a successful query bound to the current cursor vector
    equals the current materialized view and returns an exact strictly ordered
    keyset page after its cursor. The public page and one-row lookahead form one
    bounded, unique `ViewKey` validation window; a duplicate split across that
    boundary is observed and rejected without emitting a successful snapshot.
    No offset exists in the model.
18. `asyncArchitectureInvariant`: sync and async public modes never mix; the
   high-level async facade requires an explicit application-owned execution
   pool whose lease is released without closing the shared pool;
   PostgreSQL work uses native awaited I/O with zero database worker threads;
   synchronous Feldera calls remain within their finite worker bound; borrowed
   engines/connections are never closed; active caller transactions are
   rejected; same-connectable fenced work uses one checkout and one session;
   every implicit transaction ends before return; mutation cancellation after
   acquire cannot surface until worker, post-verification, ledger finalization,
   transaction cleanup, and unlock complete; and an observation deadline may
   return only while its still-live worker retains its counted permit.
19. `asyncServiceLifecycleInvariant`: service state moves only
   `OPEN -> DRAINING -> CLOSED`; only `OPEN` admits work; active unary and
   subscription counts remain bounded; timeout remains `DRAINING`; close
   signals every active subscription; and a consumer-owned suspended yield
   cannot be closed from another task.
20. `fastApiAsyncInvariant`: async providers are awaited without a worker;
   lifespan shutdown requests service close; and a simultaneous application
   body/close failure preserves the application-body error as primary.
21. `quiescentEquivalence`: only for an admitted deployment, when every table
   connector is caught up, must engine relations and the view equal PostgreSQL
   and its reference query.
22. `safety`: conjunction of all invariants above.

The finite queue limits are model cutoffs, not production limits. Production
limits are configuration values. No-drop applies only to internal-service
`reliable` mode; `lossy` mode, including both HTTP surfaces, must make overflow
and the need for resynchronization explicit.

## 17. Liveness and fairness

Safety does not imply progress. `eventuallyQuiescent` requires:

- deployment was admitted for the immutable runtime/schema/manifest identity,
  applied under the held ledger lock, and successfully recorded afterward;
- native CDC remains verified, connector-owned provisioning reaches a ready
  state store before initialization, hash-bound strict PostgreSQL preflight
  evidence remains valid, apply-time revalidation succeeds before ledger
  admission, and the alpha gate remains accepted;
- source commits eventually quiesce;
- the runtime remains running;
- each table apply worker is scheduled fairly;
- required WAL remains available and connector continuity is known, or required
  resnapshots complete;
- no permanent schema mismatch exists;
- reliable subscribers acknowledge or disconnect so bounded buffers can drain.

Without these assumptions, backpressure is allowed to pause progress. The
package reports the condition rather than claiming freshness.

## 18. Dataset and reproducible fixtures

Integration tests use [Chinook 1.4.5](https://github.com/lerocha/chinook-database/releases/tag/v1.4.5),
an MIT-licensed sample digital-media store designed for database and ORM tests.
The license is retained with derived fixtures.

Pinned source:

```text
URL: https://github.com/lerocha/chinook-database/releases/download/v1.4.5/ChinookData.json
SHA-256: 2998161de437518e3447e779c7ce7418f081895e388081bff315f3c258752d8c
Size: 1,897,482 bytes
Rows: 15,607
```

The upstream PostgreSQL SQL asset is 600,200 bytes with SHA-256
`e3fde5c1a5b51a2a91429a702c9ca6e69ba56e6c7f5e112724d70c3d03db695e`.
Tests prefer JSON plus SQLAlchemy-created tables because that SQL script
contains `DROP DATABASE`, `CREATE DATABASE`, and psql `\c`.

### 18.1 Micro-Chinook

The fast fixture selects invoice IDs `1, 12, 13, 14, 88, 98`, then computes
foreign-key closure in deterministic primary-key order:

- 6 invoices;
- 30 invoice lines;
- 30 tracks;
- 17 albums;
- 14 artists;
- 10 genres;
- 3 media types;
- 5 customers;
- 5 employees, including recursive `reports_to` ancestors.

This 120-row core covers Brazil, Chile, Germany, and the USA; two customers in
one country group; repeated invoices for one customer; Unicode names; null and
empty optional values; ten genres; three media types; and exact prices 0.99 and
1.99.

The many-to-many extension adds the 72 playlist-track rows that reference those
tracks and their 6 playlists, for 198 rows total. It exercises a composite
primary key and duplicate-producing joins.

`tests/data/SOURCE.json` records dataset name/version/license, source URL and
SHA-256, selected invoice IDs, the foreign-key-closure and playlist-extension
flags, per-table and total row counts, fixture SHA-256, money encoding, and the
generator script path. It does not record a generator version or a
primary-key-uniqueness field.

The generator verifies the pinned source hash, builds the selected closure,
normalizes money to decimal strings, sorts every table by its declared primary
key, and raises on duplicate primary keys before writing the fixture. Tests
never download data at run time.

### 18.2 Reference-query scope and current live conformance

The `0.4.0a1` positive catalogue reflects and registers all eleven live tables
and binds one strict native PostgreSQL CDC connector per table. Generation one
maintains these ten views over the complete 198-row baseline:

| View | Source relations | Required semantics |
| --- | --- | --- |
| `customer_sales` | `Customer`, `Invoice`, `InvoiceLine` | left join, per-customer line and unit counts plus exact-decimal revenue, including a new customer with no invoice |
| `invoice_totals` | `Invoice`, `InvoiceLine` | declared versus recomputed total and line count |
| `track_catalog` | `Track`, `Album`, `Artist`, `Genre`, `MediaType` | five-table filter/projection with null, binary-size, Unicode, and decimal fields |
| `country_revenue` | `Invoice`, `InvoiceLine` | billing-country grouping with invoice count, line count, and exact revenue |
| `genre_sales` | `Genre`, `Track`, `InvoiceLine` | distinct-track and line/unit counts, exact revenue sum, and track-unit-price min/max/average through a wider accumulator plus explicit four-place rounding |
| `playlist_tracks` | `Playlist`, `PlaylistTrack`, `Track` | many-to-many membership through the composite primary key |
| `customer_support` | `Customer`, `Employee`, `Invoice` | support relationship with manager/hire-date fields, invoice count, declared revenue, nulls, empty strings, and Unicode |
| `sales_statistics` | `InvoiceLine` | global line/invoice/distinct-track/unit counts plus unit-price min/max/average with explicit four-place rounding |
| `employee_directory` | `Employee` | employee identity, title, nullable manager, birth/hire timestamps, state, country, email, and Unicode |
| `source_cardinality` | all 11 relations | deterministic `UNION ALL` count for every source, proving the 198-row snapshot cardinality but not column coverage |

Generation two is a real program change and adds:

| View | Source relations | Required semantics |
| --- | --- | --- |
| `album_track_summary` | `Album`, `Track` | one left-joined row per album with `album_id`, `album_title`, `track_count`, and `total_milliseconds`, retaining zero-track albums |

The current positive live Feldera E2E diagnostic is restricted to the exact,
attested two-patch v2 overlay. A passing run is required to check:

1. all eleven secret-free source contracts and all 198 baseline rows;
2. initial convergence of all ten materialized views;
3. a committed mutation adding dimension, fact, and playlist-edge rows;
4. widening only the disposable `track.composer` column from `VARCHAR(220)` to
   `TEXT` with `STORAGE EXTERNAL`, priming an exactly 32,768-byte deterministic
   composer, awaiting oracle equality, then changing `genre_id` and requiring
   exact composer preservation plus complete oracle equality;
5. group-moving updates and aggregate retractions;
6. delete convergence and rollback invisibility;
7. writes remain absent from maintained output while paused;
8. pause/resume convergence after those writes;
9. FastAPI deployment inspection, view discovery, and deterministic keyset
   snapshot pages, plus a direct best-effort `PGViewService.subscribe()` check
   for the initial resynchronization envelope;
10. terminal forced stop of generation one and explicit refusal of a
   boolean-only restart while ETL state remains;
11. generation-two preparation using the same global ledger, deployment key,
    and cursor key, followed by
    `generation_two.reset_for_resnapshot(prior=generation_one, ...)`;
12. verified removal of all prior ETL rows/slots and cleanliness of every
    target ID, then token-bound apply and token/acknowledgement-bound start;
13. full-snapshot convergence of all eleven views and one
    `album_track_summary` row per album;
14. HTTP 503 from the old generation-one FastAPI service and successful
    generation-two discovery/query of the added view;
15. generation-two forced stop and explicit decommission, leaving ledger row
    `(generation=2, decommissioned=true)`, zero owned physical IDs, and a
    permanent name tombstone.

The 32 KiB probe is the concatenation of 512 deterministic SHA-256 hex
digests. It first converges as a normal composer update; the subsequent
`genre_id` update leaves it untouched and exercises reconstruction of
PostgreSQL's unchanged-TOAST marker. This is narrow evidence for the pinned
connector only while every table retains the mandatory
`REPLICA IDENTITY FULL` contract. It MUST NOT be cited as support for
default/key-only replica identity, and any drift away from `FULL` fails strict
preflight/admission.

For each live phase, the test repeatedly queries all maintained views and fresh
PostgreSQL references. It declares convergence only after full normalized
output equality remains true for several consecutive polls. Mismatched polls
and distinct intermediate output states are retained as diagnostics.

This polling loop does not read per-table connector positions, prove that all
WAL available at a particular instant has drained, or require a deliberately
split delivery to be observed. “Convergence” in this live test therefore means
stable output equality; the stronger cursor-vector/quiescence and
split-delivery statements are model/refinement requirements.

Before starting any connector, the live test executes the reviewed,
advisory-locked `generate_postgres_state_store_setup()` plan once as the exact
connector login. It then exercises the concrete read-only PostgreSQL preflight,
including session identity, `REPLICA IDENTITY FULL`, dedicated publication, and
state-store DDL checks, and binds explicit runtime
version/revision/build-ID/platform/digest in its positive profile. That profile
also requires complete build provenance, exact and separate
destructive-runtime and destructive-database acknowledgements, a pre-existing
matching database sentinel, and a unique run-specific pipeline name. It refuses
to replace an existing pipeline and cleans up only the name that the current
run first proved absent, while its PostgreSQL database is explicitly
disposable. It does not exercise concurrent generation-ledger contention, capability
`AUTH_FAILED`, source `TRUNCATE` rejection/guard installation, a digest-absent
runtime, a PostgreSQL constraint violation, the FastAPI SSE/WebSocket routes,
or checkpointed restart. SSE/WebSocket behavior is unit-tested; constraint
rejection is an executable Quint scenario rather than a successful live-lane
claim.

Constraint failure is covered by an executable Quint scenario. Schema drift,
generation CAS, capability failures, strict preflight rejection,
no-`TRUNCATE`, deterministic pagination, reliable/lossy overflow, duplicate
delivery, concurrent ordering, snapshot/WAL interleavings, WAL loss, uncertain
resume state, targeted resynchronization, mutation-free planning/inspection,
stale-inspection revalidation, source-contract compatibility, and
observer-exception outcome isolation (not callback latency/liveness isolation)
belong to the appropriate Quint, unit, or
PostgreSQL-integration layers. Community 0.324 graceful stop returns HTTP 501
and forced stop makes no checkpoint. The live lane exercises restart refusal
and a full resnapshot, not checkpoint restore. Positive checkpointed
stop/restart is deferred to an unmodified enterprise or otherwise supportable
runtime.

The database reset safety contract is normative:

- `PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE` MUST exactly equal
  `RESET_EXPLICIT_SENTINEL_DATABASE`;
- `PGVIEWKIT_E2E_DATABASE_SENTINEL` MUST be an opaque printable token of 16–256
  characters without surrounding whitespace;
- before a destructive transaction begins, the harness MUST read
  `sentinel_value` from
  `pgviewkit_e2e_guard.database_sentinel` where `sentinel_name` is exactly
  `pgviewkit-verified-positive-v1` and constant-time compare it with the supplied
  token;
- the test MUST NOT create, update, or repair the guard schema, table, or row;
- missing, unreadable, malformed, or mismatched sentinel evidence MUST fail
  closed with expected and observed values redacted;
- `PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME` MUST separately equal
  `DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE`; neither acknowledgement grants
  the other authority;
- all positive runs sharing a database MUST be serialized because Chinook
  tables, publications, `etl`, and `pgviewkit_control` have fixed names.

The verified Compose database provisions its local sentinel during first
initialization; external targets require independent provisioning. The
protected diagnostic workflow uses seven self-contained `ubuntu-24.04-arm`
Podman shards in a non-cancelling matrix with parallelism capped at seven; it
does not consume remote
connection, sentinel, or acknowledgement secrets. Every shard starts a fresh
Compose stack and volumes, then generates and immediately verifies complete
JUnit XML, a deterministic CycloneDX 1.6 SBOM, and an in-toto attestation whose
subject is the pulled Podman OCI manifest digest and whose predicate binds and
revalidates the JUnit and SBOM hashes. A final job validates all 21 exact files,
the source-controlled testcase identities and commands, every matrix result,
and the common digest and image observations before upload. The supported local
reproduction path is Podman-only:

```sh
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper validates the built image, supplies the Compose token and both
acknowledgements, uses `podman compose`, and tears down volumes by default.

The retained 2026-07-25 pre-0.4 local runner completed in `216.38` seconds with one
passing positive test, one expected profile skip, 685 deselections, and one
third-party Starlette warning. JUnit records `tests=2`, `passed=1`,
`skipped=1`, `failures=0`, `errors=0`, suite time `216.375` seconds, and
SHA-256
`244a9c03b372f1aae66624c8f3daac5f229599292c7acb19db70340c82ce0ac7`,
its CycloneDX SHA-256 is
`873687bd84822aa4be783ce5571ecc175ec3b1d1c9e8518c5423d2dfd602fd12`,
and its in-toto attestation SHA-256 is
`5b709c7fe26eb33f7900fb572060aef9f11a342282976f4db189f4601a37f071`.
The attestation subject is OCI manifest
`sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`;
the auxiliary config digest is
`sha256:2602eac16a8defdcf6c2f8c3a36fd2a6c2a58db3288dcbebafb984be1c4ed343`,
and the pipeline-manager binary SHA-256 is
`967c24de72c6c5c5c3fd063b8a37294b45022e6a8f074532198f37f5caf95d3b`.
`verify --require-passed` succeeded and the predicate explicitly records
`production_eligible=false`. This historical one-shard result does not satisfy
the historical classifier-v1 0.4 six-shard, 18-file GHCR diagnostic evidence
set or the current v2 seven-shard, 21-file set.

The paired official-negative and overlay-positive diagnostics are optional
runtime-investigation evidence, not alpha package conformance or publication
gates. When both pass, they show that PgViewKit rejects the exact unmodified
image without mutation and that the exact diagnostic build can compile,
deploy, snapshot, process the declared mutations, preserve state across
pause/write/resume, converge to the ten generation-one PostgreSQL oracles,
reject boolean-only restart, perform the full token-bound transition, converge
to all eleven generation-two oracles, fence the old read surface, and
decommission with released physical ownership plus a permanent tombstone. They
do not prove checkpointed
stop/restart, upstream support, production security or operations, another
platform, arbitrary SQL/datasets, a true connector-cursor quiescence barrier,
cross-table atomic visibility, exactly-once recovery, long-running reliability,
or scale. The production gate remains closed until an unmodified, supportable
upstream runtime passes the positive lane; checkpointed stop/restart additionally
requires an unmodified enterprise or otherwise supportable implementation.

## 19. Test strategy

The package test pyramid is:

- pure unit tests for configuration, required runtime
  version/revision/build-ID/platform and optional digest, four-state capability
  normalization, non-mutating plan/inspection/validation, inspection
  dispositions and reason codes, safe report serialization, observer failure
  isolation, source-contract fingerprint/diff compatibility, strict
  session/replica/publication/state-store DDL preflight,
  keyed-identity authentication, generation/physical-ownership CAS,
  shared/exclusive leases, HMAC-authenticated reset tokens and
  `object.__setattr__` tamper rejection, partial reset retries, decommission
  tombstones, atomic live executable-content comparison independent of tags,
  rejection of runtime/compiler environment overrides, finite positive SDK
  connection/read timeouts, no-`TRUNCATE`, HMAC keyset cursor binding, alpha
  gating, naming, SQL/type validation, per-table replay handling, redaction,
  and state normalization;
- generated micro-Chinook fixture integrity tests;
- Quint deterministic scenario tests below;
- Quint randomized invariant simulation over the finite model;
- release-gate tests proving `UNKNOWN`, `AUTH_FAILED`, official stock-runtime
  `UNSUPPORTED`, any strict PostgreSQL preflight failure, denied/unknown DDL,
  and a closed alpha gate cannot enable deployment, while the reviewed
  state-store helper is idempotent/advisory-locked and
  `SCHEMA_PREPARED + DDL_GRANTED` permits connector-owned migrations during
  startup;
- destructive-E2E safety tests proving an exact independent database reset
  acknowledgement and a pre-existing matching sentinel are required before the
  reset transaction, the test never creates that evidence, and fixed database
  objects require serialized positive runs;
- plan/inspection/validation side-effect tests proving PostgreSQL, engine,
  connector queues, lifecycle state, ledger, backend, and privileges are
  unchanged, plus a stale-inspection race proving apply revalidates under lock;
- the diagnostic attested-overlay live PostgreSQL/Feldera E2E described above,
  which is neither necessary nor sufficient for alpha package publication:
  all eleven sources, ten generation-one and eleven generation-two views over
  198 baseline rows, dimension/fact/playlist insert, group-moving update,
  deterministic 32 KiB unchanged-TOAST preservation under
  `REPLICA IDENTITY FULL`, delete/rollback, pause/write/resume convergence, FastAPI
  deployment/list/snapshot/keyset checks, one direct best-effort
  service-subscription check, forced-stop restart refusal, full connector
  reset, token-bound transition, old-generation fencing, and decommission;
- lower-layer snapshot/WAL-boundary, duplicate-delivery, schema-drift,
  concurrent-ordering, overflow, WAL-loss, and
  targeted-resnapshot tests;
- async subscription tests for internal reliable ordering/backpressure,
  cancellation, bounds, finite transport/listener timeouts, pre/post exact
  probes around an unfenced blocking read, concurrent-mutation stale-batch
  discard, prepared callback post-check in `RUNNING`/`PAUSED`, one upstream
  sender, explicit-limit completion, clean EOF/requests-timeout/truncated-chunk/
  eviction terminal resynchronization, heartbeat, overflow, resync, and end;
- mode-pure async facade tests proving sync/async lock, ledger, connectable,
  resolver, and provider combinations fail before I/O, plus native
  `AsyncEngine`/`AsyncConnection` planning, inspection, controller, reset,
  lifecycle, and decommission tests with borrowed-resource ownership;
- real async PostgreSQL tests using a capacity-one SQLAlchemy async pool to
  prove lock/ledger/schema/preflight/state-read session affinity, contention,
  implicit-transaction cleanup, unsigned advisory-key mapping, cancellation
  before acquire, cancellation after dispatch, and exact uncertain-result
  reconciliation without duplicate mutation;
- bounded-runner and service lifecycle tests proving SDK work survives direct
  task cancellation through cleanup, database objects never enter workers,
  `OPEN -> DRAINING -> CLOSED`, drain/close timeout remains `DRAINING`, new
  admission is rejected, consumer-owned suspended yields delay close, and all
  worker/subscription tokens are eventually released;
- FastAPI lifespan, dependency, HMAC keyset-only HTTP mapping, prepared
  generation-fence 503/SSE-terminal/WS-1011 behavior, explicitly best-effort
  SSE/WebSocket, directly awaited async inspection providers, service shutdown,
  primary application-error precedence, and multi-worker shared-key/ownership
  unit tests;
- lower-layer restart/resume-uncertainty and schema-drift tests, without a
  Community checkpointed-restart claim.

No integration test reports success merely because a request returned 2xx.
Tests with cursor observability must establish the required cursor vector. The
current live Feldera test instead checks runtime admission/state and requires
stable normalized equality between all ten maintained outputs and their
PostgreSQL references for generation one and all eleven outputs for generation
two across consecutive polls.

## 20. Executable abstraction

The finite Quint model uses two clients, customers, orders, country groups, and
subscribers; five positive amounts; bounded source positions and stream
sequences; and small queues. Small carriers make interleavings executable while
retaining the hard behaviors:

- immutable required runtime version/revision/build ID/platform and optional
  image digest, with stock and overlay represented as distinct executable
  identities even when upstream source identity and platform match;
- destructive E2E database admission requiring an exact reset acknowledgement,
  independently provisioned matching sentinel, and one serialized active run;
- narrowly scoped native CDC `validate_program` endpoint-generation
  `VERIFIED`/`AUTH_FAILED`/`UNSUPPORTED`/`UNKNOWN` admission;
- structured relation provenance with exactly one uniquely named
  `postgres_cdc_input` connector per source and no SQL/output escape hatch;
- non-mutating validation bound to runtime identity, schema, generation, and
  keyed manifest identity;
- domain-separated HMAC program/manifest identities shared across controllers,
  with no raw compiler hash in durable/backend/public artifacts;
- replayable identity tags separated from one-observation live executable
  content covering SQL, Rust UDF, UDF TOML, program config, and runtime config,
  including tag-stable drift and incomplete-observation rejection;
- rejection of environment-derived runtime-version/platform-compiler inputs and
  mandatory finite positive SDK HTTP connection/read timeouts;
- mutation-free native pipeline planning and non-authoritative inspection with
  all six reconciliation dispositions;
- stale point-in-time inspection followed by mandatory fresh apply-time
  revalidation under the existing controller lock;
- secret-free structural source-contract compatibility: all changes require
  recompile at a newer generation and destructive changes retain a resnapshot
  obligation;
- observer callback exceptions isolated from operation results, with no
  callback latency/liveness guarantee;
- strict session identity, per-table `REPLICA IDENTITY FULL`, dedicated
  publication, and unconditional state-store DDL facts;
- advisory-locked schema-only setup from `MISSING` to `SCHEMA_PREPARED`, followed
  by connector-owned migrations to `READY`; neither phase bypasses a denied
  unconditional database-`CREATE` check;
- a persistent generation ledger with locked comparison, in-lock backend
  apply, post-success commit, idempotent replay, conflict, abort, and
  indeterminate commit-failure transitions, global physical-ID ownership,
  permanent tombstones, plus exact deployed keyed-program-identity observation
  and explicit controller drift;
- the v3 split between append-only revisions, a mutable
  `SERVING`/`POISONED`/`TOMBSTONED` head, and one UUID-addressed operation with
  immutable intent, monotonic checkpoints, explicit epoch-fenced ledger takeover
  only after independently established former-worker termination,
  exact globally ordered source locks, reset poisoning, and prepared-read
  exclusion, plus append-only operation completion receipts that make exact
  retries idempotent and reject conflicting UUID reuse;
- generation/manifest-bound structural catalog evidence that may be `READY` or
  `UNKNOWN`, sticky `RESNAPSHOT_REQUIRED` continuity cleared only by completed
  resnapshot, and end-to-end freshness that remains `UNKNOWN` without an
  authenticated Feldera source frontier;
- shared read versus exclusive mutation leases and generation-fenced prepared
  status/query calls, plus subscription pre/post probes around an unfenced
  blocking HTTP read with stale-batch discard;
- intent-only higher-generation acknowledgement, verified prior reset,
  HMAC-authenticated prior/target-bound apply/start token with reconstructed
  prior-program validation, dirty-target refusal, partial slot-drop retry,
  stopped crash recovery, and explicit decommission;
- a hard no-`TRUNCATE` source invariant plus mandatory exact guard attestation;
- explicit alpha acceptance before deployment enablement;
- atomic PostgreSQL transactions split into independent table deliveries;
- per-table source positions, connector cursors, and queues;
- rollback and constraint failure;
- dimension updates that move aggregates between groups;
- delete retractions;
- duplicate source replay without an exactly-once claim;
- per-table snapshot/WAL handoff with concurrent commits;
- WAL loss and uncertain-cursor targeted resnapshot;
- schema drift, newer-generation recompile, and destructive resnapshot;
- lifecycle failure and lower-layer recovery, plus the concrete Community rule
  that graceful stop is unsupported and forced stop is terminal with no retained
  DBSP checkpoint;
- deterministic keyset query consistency over one engine prefix with no
  positional offset, including one-row lookahead validation and fail-closed
  rejection of a duplicate `ViewKey` split across the page boundary;
- internal reliable backpressure, explicit lossy overflow, and invariantly
  best-effort HTTP SSE/WebSocket surfaces;
- one global upstream sender, owner-disconnect/runtime-stop cleanup,
  competing-sender rejection, normal explicit-limit completion, and terminal
  non-lossless resynchronization to every active subscriber after clean
  unexpected EOF, requests timeout, truncated chunk, or eviction;
- all data/overflow/resync/heartbeat/end stream kinds;
- explicit rejection of a v1 PostgreSQL output sink.
- mode-pure synchronous/async API admission; native awaited PostgreSQL work
  separated from finitely bounded synchronous Feldera workers;
- explicit application ownership and lifetime leasing of separate mutation and
  observation execution budgets; exact async connectable ownership;
  one-checkout same-session fenced control; implicit-transaction cleanup;
  non-abandoning mutations; cooperative observation deadlines that retain live
  permits; uncertain-result reconciliation; monotonic service draining;
  consumer-owned suspended yields; and FastAPI async-provider/lifespan error
  precedence.

The model deliberately abstracts transport codecs, actual SQL parsing,
PostgreSQL WAL bytes, network timing, and DBSP operator internals. Those are
covered at the appropriate unit, PostgreSQL-integration, or live-E2E layer
where the concrete backend exposes them. The refinement obligation is that
every concrete implementation event maps to one formal action without
weakening an invariant; the current live polling test alone does not discharge
every refinement obligation.

### 20.1 Executable system model

```quint pgviewkit.qnt +=
module PgViewKit {
  // This is a finite refinement model of pgviewkit v1. PostgreSQL has two
  // source tables and DBSP maintains one joined aggregate. Small carriers keep
  // deterministic tests and random simulation tractable without weakening the
  // ordering, replay, snapshot, lifecycle, or backpressure properties.
  pure val CLIENTS = Set(0, 1)
  pure val CUSTOMER_IDS = Set(0, 1)
  pure val ORDER_IDS = Set(0, 1)
  pure val GROUPS = Set(0, 1)
  pure val SUBSCRIBERS = Set(0, 1)
  pure val AMOUNTS = Set(1, 5, 10, 15, 20)
  pure val PHYSICAL_PIPELINE_IDS = Set(0, 1)
  pure val KEYED_IDENTITIES = Set(0, 1, 2, 3)
  // UUIDs are interned as positive integers in the finite durable-v3 model.
  // Zero is the absence sentinel and can never authorize recovery.
  pure val DURABLE_OPERATION_IDS = Set(1, 2)
  // Concrete Feldera-generated canonical UUIDv7 strings and core versions are
  // interned as small positive integers. Zero means "no trusted identity". A
  // core version is monotonic for one immutable UUID; changing the UUID models
  // delete/recreate.
  pure val FELDERA_PIPELINE_UUIDS = Set(0, 1, 2, 3)
  pure val FELDERA_CORE_VERSIONS = Set(0, 1, 2, 3, 4, 5, 6)
  // The pinned Feldera 0.324 RuntimeConfig schema is normalized locally.
  // Identity one is the exact desired full root; identity two represents any
  // extra, missing, or changed default leaf.
  pure val NORMALIZED_RUNTIME_CONFIG_IDENTITIES = Set(0, 1, 2)
  pure val PINNED_NORMALIZED_RUNTIME_CONFIG = 1
  pure val MAX_SHARED_READ_LEASES = 2
  // Zero means an unbounded upstream observation; one is the finite explicit
  // max_batches case exercised by the model.
  pure val UPSTREAM_BATCH_LIMITS = Set(0, 1)

  pure val NO_TABLE = -1
  pure val CUSTOMERS = 0
  pure val ORDERS = 1
  pure val TABLES = Set(CUSTOMERS, ORDERS)
  pure val TABLE_OR_CONTROL = Set(NO_TABLE, CUSTOMERS, ORDERS)

  pure val POSITIONS = Set(-1, 0, 1, 2, 3, 4, 5, 6)
  pure val SEQUENCES =
    Set(-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)
  pure val MAX_POSITION = 6
  pure val MAX_SEQUENCE = 16
  pure val MAX_TX_CHANGES = 3
  pure val MAX_SOURCE_QUEUE = 4
  pure val MAX_SUBSCRIBER_QUEUE = 2
  pure val GENERATIONS = Set(0, 1, 2, 3)
  pure val MANIFEST_IDENTITIES = Set(0, 1, 2, 3)
  // These finite values intern domain-separated keyed identities. Raw compiler
  // and manifest hashes never cross the modeled durable/backend boundary.
  pure val PROGRAM_IDENTITIES = Set(0, 1, 2, 3)
  pure val QUERY_AFTER_KEYS = Set(-1, 0, 1)

  // Values are the exact normalized strings exposed by the Python lifecycle
  // API. The SDK may add backend-specific raw status detail separately.
  type RuntimeStatus =
    | NotFound
    | Stopped
    | Provisioning
    | Unavailable
    | Standby
    | AwaitingApproval
    | Initializing
    | Bootstrapping
    | ConcurrentBootstrapping
    | Synchronizing
    | Replaying
    | Paused
    | Running
    | Suspended
    | Stopping
    | Failed
    | Unknown

  type DeliveryMode =
    | Reliable
    | Lossy

  type DeliverySurface =
    | InternalService
    | HttpSse
    | HttpWebSocket

  type StreamKind =
    | Data
    | Overflow
    | ResyncRequired
    | Heartbeat
    | End

  type UpstreamTerminationCause =
    | CleanEof
    | RequestsTimeout
    | TruncatedChunk
    | SenderEviction

  // The implemented 0.4.0a1 async refinement is kept orthogonal to the relation
  // model. It makes public-mode purity, database/worker placement, resource
  // ownership, cancellation, service drain, and FastAPI lifespan ordering
  // executable without changing the PostgreSQL -> Feldera/DBSP data plane.
  type ApiExecutionMode =
    | ApiModeUnset
    | ApiSync
    | ApiAsync

  type AsyncConnectableOwnership =
    | OwnedAsyncEngine
    | BorrowedAsyncEngine
    | BorrowedAsyncConnection

  type AsyncOperationPhase =
    | AsyncIdle
    | AsyncWaitingForLock
    | AsyncFencedPreflight
    | AsyncFelderaDispatched
    | AsyncPostVerify
    | AsyncLedgerFinalize
    | AsyncUnlockCleanup
    | AsyncCompleted
    | AsyncCancellationSurfaced

  type AsyncServiceLifecycle =
    | ServiceOpen
    | ServiceDraining
    | ServiceClosed

  type AsyncSubscriptionBoundary =
    | SubscriptionAtPermit
    | SubscriptionAtProbe
    | SubscriptionAtPostNext
    | SubscriptionAtYield
    | SubscriptionConsumerSuspendedYield

  type FastApiLifespanPhase =
    | LifespanNotEntered
    | LifespanServing
    | LifespanClosing
    | LifespanExited

  type AsyncExecutionPoolOwnership =
    | ExecutionPoolNotSupplied
    | ExecutionPoolApplicationOwned

  type AsyncExecutionPoolLifecycle =
    | ExecutionPoolOpen
    | ExecutionPoolDraining
    | ExecutionPoolClosed

  // The durable-v3 abstraction deliberately separates a mutable serving head
  // from its operation row. Concrete APPLYING/RESETTING/DECOMMISSIONING head
  // spellings all refine HeadPoisoned because none can authorize a read.
  type DurableHeadState =
    | HeadAbsent
    | HeadServing
    | HeadPoisoned
    | HeadTombstoned

  type DurableOperationKind =
    | DurableNoOperation
    | DurableApply
    | DurableResnapshot
    | DurableDecommission

  type DurableOperationPhase =
    | DurableNoPhase
    | DurableApplying
    | DurableResetting
    | DurableDecommissioning
    | DurableOperationPoisoned

  type DurableCheckpoint =
    | DurableNoCheckpoint
    | DurableIntentRecorded
    | DurableResetVerified
    | DurableBackendVerified

  type DurableCompletionResult =
    | DurableNoCompletion
    | DurableServingCompletion
    | DurableTombstoneCompletion

  type StructuralCatalogReadiness =
    | StructuralUnknown
    | StructuralReady

  type SourceContinuity =
    | NoLossDetected
    | ResnapshotRequired

  type EndToEndFreshness =
    | FreshnessUnknown

  type DurableControlV3 = {
    // Parallel lists model one append-only relation. Finalization may append;
    // no action can replace or remove an earlier index.
    revisionGenerations: List[int],
    revisionManifestIdentities: List[int],
    headState: DurableHeadState,
    headGeneration: int,
    headManifestIdentity: int,
    currentSourceIds: Set[int],
    targetGeneration: int,
    targetManifestIdentity: int,
    targetSourceIds: Set[int],
    operationPresent: bool,
    operationId: int,
    operationKind: DurableOperationKind,
    operationPhase: DurableOperationPhase,
    operationCheckpoint: DurableCheckpoint,
    ownerEpoch: int,
    stateEpoch: int,
    operationSourceGeneration: int,
    operationSourceManifestIdentity: int,
    operationSourceIds: Set[int],
    completionPresent: int -> bool,
    completionKind: int -> DurableOperationKind,
    completionSourceGeneration: int -> int,
    completionSourceManifestIdentity: int -> int,
    completionSourceIds: int -> Set[int],
    completionTargetGeneration: int -> int,
    completionTargetManifestIdentity: int -> int,
    completionTargetIds: int -> Set[int],
    completionResult: int -> DurableCompletionResult,
    completionRetryMatched: bool,
    completionConflictRejected: bool,
    recoveryInspectionPresent: bool,
    recoveryOperationId: int,
    recoveryOwnerEpoch: int,
    recoveryStateEpoch: int,
    formerWorkerTerminationEstablished: bool,
    staleRecoveryAuthorityRejected: bool,
    sourceLocksHeld: bool,
    sourceLockOrder: List[int],
    readAttempted: bool,
    readAdmitted: bool,
    structuralReadiness: StructuralCatalogReadiness,
    structuralEvidenceCurrent: bool,
    structuralCatalogMatches: bool,
    structuralEvidenceGeneration: int,
    structuralEvidenceManifestIdentity: int,
    sourceContinuity: SourceContinuity,
    authenticatedSourceFrontier: bool,
    freshnessReadiness: EndToEndFreshness,
  }

  type AsyncSystem = {
    apiMode: ApiExecutionMode,
    mixedModeRejected: bool,
    connectableOwnership: AsyncConnectableOwnership,
    connectableAdmitted: bool,
    callerTransactionPresent: bool,
    callerTransactionRejected: bool,
    connectableClosedByWrapper: bool,
    nativeAsyncDbAwaited: bool,
    databaseWorkerThreads: int,
    felderaWorkers: int,
    maxFelderaWorkers: int,
    sameConnectable: bool,
    poolCapacity: int,
    controlCheckouts: int,
    secondCheckoutRejected: bool,
    poolDeadlocked: bool,
    controlSession: int,
    lockSession: int,
    ledgerSession: int,
    schemaSession: int,
    preflightSession: int,
    stateReadSession: int,
    implicitTransactionOpen: bool,
    implicitTransactionCleaned: bool,
    advisoryLockHeld: bool,
    phase: AsyncOperationPhase,
    cancellationRequested: bool,
    cancellationAfterAcquire: bool,
    felderaWorkerDispatched: bool,
    felderaWorkerCompleted: bool,
    postVerificationCompleted: bool,
    ledgerFinalized: bool,
    unlockCompleted: bool,
    cancellationSurfaced: bool,
    externalMutationUncertain: bool,
    reconciliationCompleted: bool,
    felderaMutationDispatches: int,
    serviceLifecycle: AsyncServiceLifecycle,
    serviceCloseRequested: bool,
    unaryActive: int,
    maxUnary: int,
    subscriptionsActive: int,
    maxSubscriptions: int,
    newAdmissionRejected: bool,
    subscriptionStopSignalled: bool,
    subscriptionBoundary: AsyncSubscriptionBoundary,
    subscriptionWorkerActive: bool,
    drainTimedOut: bool,
    fastApiAsyncProviderAwaited: bool,
    fastApiProviderWorkerUsed: bool,
    lifespanPhase: FastApiLifespanPhase,
    lifespanPrimaryError: bool,
    lifespanCloseError: bool,
    lifespanPrimaryErrorPreserved: bool,
    executionPoolOwnership: AsyncExecutionPoolOwnership,
    executionPoolLifecycle: AsyncExecutionPoolLifecycle,
    executionPoolLeases: int,
    executionPoolMissingRejected: bool,
    preparedFacadeClosedPool: bool,
    observationWorkerActive: bool,
    observationPermitHeld: bool,
    observationDeadlineExpired: bool,
    observationCallerReturned: bool,
    observationWorkerCompleted: bool,
  }

  // Feldera's public egress does not identify the last snapshot record. V1
  // therefore refuses to invent a true/false snapshot boundary marker.
  type SnapshotMarker =
    | SnapshotUnknown

  type ErrorCode =
    | NoError
    | UnsupportedFeature
    | DuplicateViewKey
    | NativeCdcUnknown
    | NativeCdcAuthFailed
    | NativeCdcUnsupported
    | RuntimeCapabilityMissing
    | RuntimeIdentityMismatch
    | PostgresPhysicalIdentityMismatch
    | SessionIdentityMismatch
    | ReplicaIdentityNotFull
    | PublicationNotDedicated
    | PreflightEvidenceMissing
    | PreflightRevalidationFailed
    | StateStoreUnknown
    | StateStoreMissing
    | StateStoreDdlDenied
    | GenerationConflict
    | ResnapshotAcknowledgementRequired
    | DeploymentContractRejected
    | ControllerDrift
    | LedgerUpdateFailed
    | TruncateForbidden
    | TruncateGuardMissing
    | DestructiveDatabaseRefused
    | AlphaGateClosed
    | ConstraintViolation
    | SchemaMismatch
    | QueueFull
    | BackendUnavailable
    | WalUnavailable
    | CursorUncertain
    | RuntimeOverrideRejected
    | HttpTimeoutInvalid
    | UpstreamSenderConflict

  type NativeCdcCapability =
    | CdcVerified
    | CdcAuthFailed
    | CdcUnsupported
    | CdcUnknown

  // Endpoint-generation is only a probe. Deployment admission additionally
  // requires an exact runtime identity in the active qualification registry.
  // These variants mirror the stable structured reason codes exposed by the
  // concrete package; QualificationQualified is the sole admitting result.
  type RuntimeQualificationReason =
    | QualificationQualified
    | QualificationKnownBroken
    | QualificationUnqualifiedRuntime
    | QualificationUnknownRuntime
    | QualificationProbeFailed
    | QualificationIdentityMismatch

  // The alpha registry is deliberately empty. The second variant exists only
  // so the finite model can continue checking post-qualification lifecycle
  // behavior against one hypothetical future official runtime.
  type RuntimeQualificationRegistry =
    | AlphaEmptyQualificationRegistry
    | FutureQualifiedFixtureRegistry

  type PreflightFact =
    | FactVerified
    | FactFailed
    | FactUnknown

  // The concrete evidence carries unsigned PostgreSQL-width integers. This
  // finite model keeps two positive tuples so equality/drift is executable
  // without exposing real cluster or object identifiers.
  type PostgresObservedIdentity = {
    systemIdentifier: int,
    timelineId: int,
    databaseOid: int,
    tableOid: int,
    publicationOid: int,
  }

  type ConnectorStateStore =
    | StoreReady
    | StoreSchemaPrepared
    | StoreMissing
    | StoreUnknown

  type DdlPrivilege =
    | DdlGranted
    | DdlDenied
    | DdlUnknown

  type AlphaReleaseGate =
    | AlphaAccepted
    | AlphaClosed

  type InspectionDisposition =
    | InspectionNotRun
    | InspectionApply
    | InspectionNoop
    | InspectionBlocked
    | InspectionDrift
    | InspectionStale
    | InspectionConflict

  // The concrete report retains the full stable reason-code tuple. This finite
  // abstraction records the primary reason class needed to check reconciliation.
  type InspectionReason =
    | InspectionNoReason
    | InspectionApplyAbsent
    | InspectionExactDeployment
    | InspectionRuntimeBlocked
    | InspectionSchemaBlocked
    | InspectionPreflightBlocked
    | InspectionBackendDrift
    | InspectionCdcOwnershipDrift
    | InspectionGenerationStale
    | InspectionGenerationConflict

  type SourceContractCompatibility =
    | ContractIdentical
    | ContractRecompile
    | ContractRebuildResnapshot

  type PhysicalOwner =
    | PhysicalUnowned
    | PhysicalOwnedByCurrent
    | PhysicalOwnedByForeign

  // Exact stopped backend identities needed by first-create and transition
  // recovery. Target means the backend changed but the ledger may still be
  // prior; Unrelated is never admissible.
  type ControlBackendIdentity =
    | ControlBackendMissing
    | ControlBackendPrior
    | ControlBackendTarget
    | ControlBackendUnrelated

  // Validation is an observational, non-deploying phase. Blocked variants are
  // explicit so callers never mistake UNKNOWN for a transient success.
  type ProgramValidation =
    | ValidationNotRun
    | ValidationPassed
    | ValidationBlockedResnapshotAcknowledgement
    | ValidationBlockedCdcUnknown
    | ValidationBlockedCdcAuthFailed
    | ValidationBlockedCdcUnsupported
    | ValidationBlockedRuntimeQualification
    | ValidationBlockedRuntimeIdentity
    | ValidationBlockedPostgresPhysicalIdentity
    | ValidationBlockedDeploymentContract
    | ValidationBlockedSessionIdentity
    | ValidationBlockedReplicaIdentity
    | ValidationBlockedPublication
    | ValidationBlockedTruncateGuard
    | ValidationBlockedPreflightEvidence
    | ValidationBlockedStoreUnknown
    | ValidationBlockedStoreMissing
    | ValidationBlockedDdl
    | ValidationBlockedAlpha
    | ValidationBlockedRuntimeOverride

  // Strings are interned as finite integers in the executable abstraction.
  // Version, revision, build ID, and platform are mandatory. The expected
  // digest is optional and participates only when the expectation supplies it.
  type RuntimeIdentity = {
    version: int,
    revision: int,
    buildId: int,
    platform: int,
    imageDigestPresent: bool,
    imageDigest: int,
  }

  type CustomerRow = { id: int, country: int }
  type OrderRow = { id: int, customerId: int, amount: int }

  // Updates are normalized at the adapter boundary to a keyed replacement.
  // DBSP's differential implementation may use retractions and insertions;
  // this state model records their integrated relation.
  type Change =
    | PutCustomer(CustomerRow)
    | RemoveCustomer(int)
    | PutOrder(OrderRow)
    | RemoveOrder(int)

  type Database = {
    customerPresent: int -> bool,
    customerCountry: int -> int,
    orderPresent: int -> bool,
    orderCustomer: int -> int,
    orderAmount: int -> int,
  }

  // position is an opaque per-connector resume position. txid only correlates
  // batches split from the same PostgreSQL commit; it is not a global apply
  // cursor and it does not make the two connector deliveries atomic.
  type SourceBatch = {
    table: int,
    position: int,
    txid: int,
    changes: List[Change],
  }

  type StreamEnvelope = {
    sequence: int,
    kind: StreamKind,
    sourceTable: int,
    sourcePosition: int,
    snapshot: SnapshotMarker,
    totals: int -> int,
  }

  pure val ZERO_TOTALS = GROUPS.mapBy(_ => 0)

  // 79 interns the shared 79b56b76... upstream revision; 64 interns
  // linux/arm64. Build IDs 324000, 665201, and 665202 distinguish the official
  // stock executable, historical classifier-v1 overlay, and atomic-completion-
  // v2 overlay. The future identity is a formal fixture only: it lets the model
  // check lifecycle behavior after an official runtime eventually qualifies
  // without claiming that one exists in the alpha registry. The extra stock
  // observation models a control plane that reports a digest when the manifest
  // did not require one.
  pure val STOCK_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 324000,
    platform: 64,
    imageDigestPresent: false,
    imageDigest: 0,
  }

  pure val CDC_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665201,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324001,
  }

  pure val ATOMIC_CDC_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665202,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324004,
  }

  pure val QUALIFIED_RUNTIME: RuntimeIdentity = {
    version: 325,
    revision: 80,
    buildId: 325001,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 325001,
  }

  pure val UNATTESTED_RUNTIME: RuntimeIdentity = {
    version: 326,
    revision: 81,
    buildId: 326001,
    platform: 64,
    imageDigestPresent: false,
    imageDigest: 0,
  }

  pure val CDC_RUNTIME_WRONG_DIGEST_EXPECTATION: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665201,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324003,
  }

  pure val STOCK_RUNTIME_WITH_OBSERVED_DIGEST: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 324000,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324002,
  }

  pure val RUNTIME_IDENTITIES =
    Set(
      STOCK_RUNTIME,
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
      CDC_RUNTIME,
      ATOMIC_CDC_RUNTIME,
      CDC_RUNTIME_WRONG_DIGEST_EXPECTATION,
      QUALIFIED_RUNTIME,
      UNATTESTED_RUNTIME
    )

  // No runtime identity is qualified for native CDC in 0.4.0a1. Stock 0.324.0
  // plus the classifier-only PR-6652 and atomic-completion-v2 overlays are
  // explicitly known broken. The non-empty fixture registry is unreachable
  // until a test-only policy action selects it; production alpha has no
  // corresponding transition.
  pure val ALPHA_QUALIFIED_RUNTIME_IDENTITIES:
    Set[RuntimeIdentity] = Set()

  pure val FUTURE_QUALIFIED_RUNTIME_IDENTITIES =
    Set(QUALIFIED_RUNTIME)

  pure val KNOWN_BROKEN_RUNTIME_IDENTITIES =
    Set(
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
      CDC_RUNTIME,
      ATOMIC_CDC_RUNTIME
    )

  pure val POSTGRES_IDENTITY_A: PostgresObservedIdentity = {
    systemIdentifier: 1,
    timelineId: 1,
    databaseOid: 1,
    tableOid: 1,
    publicationOid: 1,
  }

  pure val POSTGRES_IDENTITY_B: PostgresObservedIdentity = {
    systemIdentifier: 2,
    timelineId: 2,
    databaseOid: 2,
    tableOid: 2,
    publicationOid: 2,
  }

  pure val INITIAL_POSTGRES_IDENTITIES =
    TABLES.mapBy(_ => POSTGRES_IDENTITY_A)

  pure val EMPTY_DATABASE: Database = {
    customerPresent: CUSTOMER_IDS.mapBy(_ => false),
    customerCountry: CUSTOMER_IDS.mapBy(_ => 0),
    orderPresent: ORDER_IDS.mapBy(_ => false),
    orderCustomer: ORDER_IDS.mapBy(_ => 0),
    orderAmount: ORDER_IDS.mapBy(_ => 0),
  }

  pure val EMPTY_SOURCE_BATCH: SourceBatch = {
    table: CUSTOMERS,
    position: -1,
    txid: -1,
    changes: List(),
  }

  pure def applyChange(db, change) =
    match change {
      | PutCustomer(row) => {
          customerPresent: db.customerPresent.set(row.id, true),
          customerCountry: db.customerCountry.set(row.id, row.country),
          ...db
        }
      | RemoveCustomer(id) => {
          customerPresent: db.customerPresent.set(id, false),
          ...db
        }
      | PutOrder(row) => {
          orderPresent: db.orderPresent.set(row.id, true),
          orderCustomer: db.orderCustomer.set(row.id, row.customerId),
          orderAmount: db.orderAmount.set(row.id, row.amount),
          ...db
        }
      | RemoveOrder(id) => {
          orderPresent: db.orderPresent.set(id, false),
          ...db
        }
    }

  pure def applyBatch(db, changes) =
    changes.foldl(db, (integrated, change) =>
      applyChange(integrated, change)
    )

  pure def changeTable(change) =
    match change {
      | PutCustomer(_) => CUSTOMERS
      | RemoveCustomer(_) => CUSTOMERS
      | PutOrder(_) => ORDERS
      | RemoveOrder(_) => ORDERS
    }

  pure def changesForTable(
    changes: List[Change],
    table: int
  ): List[Change] =
    changes.foldl(List(), (selected, change) =>
      if (changeTable(change) == table)
        selected.append(change)
      else
        selected
    )

  pure def hasChangesForTable(
    changes: List[Change],
    table: int
  ): bool =
    changesForTable(changes, table).length() > 0

  // A table snapshot replaces only that connector's relation. The other table
  // deliberately remains at its independently observed prefix.
  pure def replaceTable(target, image, table) =
    if (table == CUSTOMERS)
      {
        customerPresent: image.customerPresent,
        customerCountry: image.customerCountry,
        ...target
      }
    else
      {
        orderPresent: image.orderPresent,
        orderCustomer: image.orderCustomer,
        orderAmount: image.orderAmount,
        ...target
      }

  // From-scratch oracle for:
  //
  //   SELECT c.country, SUM(o.amount)
  //   FROM customer c JOIN orders o ON o.customer_id = c.id
  //   GROUP BY c.country
  //
  // It is evaluated over the connector-observed engine prefix. It is not
  // required to equal a fresh PostgreSQL query while connectors are split.
  pure def evaluateView(db) =
    GROUPS.mapBy(group =>
      ORDER_IDS
        .filter(orderId =>
          db.orderPresent.get(orderId)
            and db.customerPresent.get(db.orderCustomer.get(orderId))
            and db.customerCountry.get(db.orderCustomer.get(orderId)) == group
        )
        .fold(0, (total, orderId) =>
          total + db.orderAmount.get(orderId)
        )
    )

  pure def databaseShapeOK(db) = and {
    db.customerPresent.keys() == CUSTOMER_IDS,
    db.customerCountry.keys() == CUSTOMER_IDS,
    db.orderPresent.keys() == ORDER_IDS,
    db.orderCustomer.keys() == ORDER_IDS,
    db.orderAmount.keys() == ORDER_IDS,
  }

  // Partial connector prefixes can temporarily contain an order whose customer
  // table change has not arrived. Domain validity is safe at every prefix;
  // referential integrity is required only in committed PostgreSQL and at
  // quiescence.
  pure def databaseDomainOK(db) = and {
    databaseShapeOK(db),
    CUSTOMER_IDS.forall(customerId =>
      not(db.customerPresent.get(customerId))
        or db.customerCountry.get(customerId).in(GROUPS)
    ),
    ORDER_IDS.forall(orderId =>
      not(db.orderPresent.get(orderId))
        or and {
          db.orderCustomer.get(orderId).in(CUSTOMER_IDS),
          db.orderAmount.get(orderId).in(AMOUNTS),
        }
    ),
  }

  pure def postgresConstraintsOK(db) = and {
    databaseDomainOK(db),
    ORDER_IDS.forall(orderId =>
      not(db.orderPresent.get(orderId))
        or db.customerPresent.get(db.orderCustomer.get(orderId))
    ),
  }

  pure def changeShapeOK(change) =
    match change {
      | PutCustomer(row) =>
          row.id.in(CUSTOMER_IDS) and row.country.in(GROUPS)
      | RemoveCustomer(id) => id.in(CUSTOMER_IDS)
      | PutOrder(row) =>
          row.id.in(ORDER_IDS)
            and row.customerId.in(CUSTOMER_IDS)
            and row.amount.in(AMOUNTS)
      | RemoveOrder(id) => id.in(ORDER_IDS)
    }

  pure def sourceBatchOK(batch) = and {
    batch.table.in(TABLES),
    batch.position.in(POSITIONS),
    batch.txid.in(POSITIONS),
    batch.position == batch.txid,
    batch.changes.length() > 0,
    batch.changes.length() <= MAX_TX_CHANGES,
    batch.changes.indices().forall(index => and {
      changeShapeOK(batch.changes.nth(index)),
      changeTable(batch.changes.nth(index)) == batch.table,
    }),
  }

  pure def sourcePositionsStrictlyIncrease(queue) =
    queue.indices().forall(index =>
      index == 0
        or queue.nth(index - 1).position
          < queue.nth(index).position
    )

  pure def batchesAfter(
    queue: List[SourceBatch],
    boundary: int
  ): List[SourceBatch] =
    queue.foldl(List(), (retained, batch) =>
      if (batch.position > boundary)
        retained.append(batch)
      else
        retained
    )

  pure def envelopeOK(envelope) = and {
    envelope.sequence.in(SEQUENCES),
    envelope.sourceTable.in(TABLE_OR_CONTROL),
    envelope.sourcePosition.in(POSITIONS),
    envelope.totals.keys() == GROUPS,
    GROUPS.forall(group => envelope.totals.get(group) >= 0),
    (envelope.kind == Data)
      .implies(envelope.sourceTable.in(TABLES)),
    (envelope.kind != Data)
      .implies(envelope.sourceTable == NO_TABLE),
  }

  pure def envelopeSequencesStrictlyIncrease(queue) =
    queue.indices().forall(index =>
      index == 0
        or queue.nth(index - 1).sequence
          < queue.nth(index).sequence
    )

  // The modeled materialized relation is keyed by GROUPS. A page contains at
  // most one key to make exact keyset behavior observable in small traces.
  // -1 is the first-page sentinel; there is deliberately no offset carrier.
  pure def keysetPage(afterKey) =
    if (afterKey == -1)
      List(0)
    else if (afterKey == 0)
      List(1)
    else
      List()

  pure def keysetPageOK(afterKey, pageKeys) = and {
    afterKey.in(QUERY_AFTER_KEYS),
    pageKeys == keysetPage(afterKey),
    pageKeys.indices().forall(index => and {
      pageKeys.nth(index).in(GROUPS),
      pageKeys.nth(index) > afterKey,
      index == 0
        or pageKeys.nth(index - 1)
          < pageKeys.nth(index),
    }),
  }

  // A snapshot fetches one row beyond the public page. The lookahead is part
  // of key validation even though it is not returned to the caller. This
  // makes a duplicate ViewKey split across the page boundary observable.
  pure def keysetLookahead(afterKey) =
    if (afterKey == -1)
      List(1)
    else
      List()

  pure def viewKeysUnique(viewKeyWindow) =
    viewKeyWindow.indices().forall(left =>
      viewKeyWindow.indices().forall(right =>
        left == right
          or viewKeyWindow.nth(left)
            != viewKeyWindow.nth(right)
      )
    )

  pure def keysetPageAndLookaheadOK(
    afterKey,
    pageKeys,
    lookaheadKeys
  ) = {
    val validationWindow = pageKeys.concat(lookaheadKeys)
    and {
      keysetPageOK(afterKey, pageKeys),
      lookaheadKeys == keysetLookahead(afterKey),
      validationWindow.length() <= 2,
      validationWindow.indices().forall(index =>
        validationWindow.nth(index).in(GROUPS)
      ),
      viewKeysUnique(validationWindow),
    }
  }

  pure val INITIAL_DURABLE_CONTROL_V3: DurableControlV3 = {
    revisionGenerations: List(),
    revisionManifestIdentities: List(),
    headState: HeadAbsent,
    headGeneration: 0,
    headManifestIdentity: 0,
    currentSourceIds: Set(),
    targetGeneration: 1,
    targetManifestIdentity: 1,
    targetSourceIds: Set(0),
    operationPresent: false,
    operationId: 0,
    operationKind: DurableNoOperation,
    operationPhase: DurableNoPhase,
    operationCheckpoint: DurableNoCheckpoint,
    ownerEpoch: 0,
    stateEpoch: 0,
    operationSourceGeneration: 0,
    operationSourceManifestIdentity: 0,
    operationSourceIds: Set(),
    completionPresent:
      DURABLE_OPERATION_IDS.mapBy(_ => false),
    completionKind:
      DURABLE_OPERATION_IDS.mapBy(_ => DurableNoOperation),
    completionSourceGeneration:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionSourceManifestIdentity:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionSourceIds:
      DURABLE_OPERATION_IDS.mapBy(_ => Set()),
    completionTargetGeneration:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionTargetManifestIdentity:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionTargetIds:
      DURABLE_OPERATION_IDS.mapBy(_ => Set()),
    completionResult:
      DURABLE_OPERATION_IDS.mapBy(_ => DurableNoCompletion),
    completionRetryMatched: false,
    completionConflictRejected: false,
    recoveryInspectionPresent: false,
    recoveryOperationId: 0,
    recoveryOwnerEpoch: 0,
    recoveryStateEpoch: 0,
    formerWorkerTerminationEstablished: false,
    staleRecoveryAuthorityRejected: false,
    sourceLocksHeld: false,
    sourceLockOrder: List(),
    readAttempted: false,
    readAdmitted: false,
    structuralReadiness: StructuralUnknown,
    structuralEvidenceCurrent: false,
    structuralCatalogMatches: false,
    structuralEvidenceGeneration: 0,
    structuralEvidenceManifestIdentity: 0,
    sourceContinuity: NoLossDetected,
    authenticatedSourceFrontier: false,
    freshnessReadiness: FreshnessUnknown,
  }

  pure val INITIAL_ASYNC_SYSTEM: AsyncSystem = {
    apiMode: ApiModeUnset,
    mixedModeRejected: false,
    connectableOwnership: BorrowedAsyncEngine,
    connectableAdmitted: false,
    callerTransactionPresent: false,
    callerTransactionRejected: false,
    connectableClosedByWrapper: false,
    nativeAsyncDbAwaited: false,
    databaseWorkerThreads: 0,
    felderaWorkers: 0,
    maxFelderaWorkers: 2,
    sameConnectable: true,
    poolCapacity: 1,
    controlCheckouts: 0,
    secondCheckoutRejected: false,
    poolDeadlocked: false,
    controlSession: 1,
    lockSession: 0,
    ledgerSession: 0,
    schemaSession: 0,
    preflightSession: 0,
    stateReadSession: 0,
    implicitTransactionOpen: false,
    implicitTransactionCleaned: true,
    advisoryLockHeld: false,
    phase: AsyncIdle,
    cancellationRequested: false,
    cancellationAfterAcquire: false,
    felderaWorkerDispatched: false,
    felderaWorkerCompleted: false,
    postVerificationCompleted: false,
    ledgerFinalized: false,
    unlockCompleted: false,
    cancellationSurfaced: false,
    externalMutationUncertain: false,
    reconciliationCompleted: false,
    felderaMutationDispatches: 0,
    serviceLifecycle: ServiceOpen,
    serviceCloseRequested: false,
    unaryActive: 0,
    maxUnary: 2,
    subscriptionsActive: 0,
    maxSubscriptions: 1,
    newAdmissionRejected: false,
    subscriptionStopSignalled: false,
    subscriptionBoundary: SubscriptionAtPermit,
    subscriptionWorkerActive: false,
    drainTimedOut: false,
    fastApiAsyncProviderAwaited: false,
    fastApiProviderWorkerUsed: false,
    lifespanPhase: LifespanNotEntered,
    lifespanPrimaryError: false,
    lifespanCloseError: false,
    lifespanPrimaryErrorPreserved: true,
    executionPoolOwnership: ExecutionPoolNotSupplied,
    executionPoolLifecycle: ExecutionPoolOpen,
    executionPoolLeases: 0,
    executionPoolMissingRejected: false,
    preparedFacadeClosedPool: false,
    observationWorkerActive: false,
    observationPermitHeld: false,
    observationDeadlineExpired: false,
    observationCallerReturned: false,
    observationWorkerCompleted: false,
  }

  type System = {
    asyncSystem: AsyncSystem,
    durableV3: DurableControlV3,
    status: RuntimeStatus,
    deployed: bool,
    deploymentEnabled: bool,
    initialized: bool,
    deleted: bool,
    sourceSchemaVersion: int,
    compiledSchemaVersion: int,
    desiredCompiledSchemaVersion: int,
    sourceContractCompatibility: SourceContractCompatibility,
    sourceContractChangePending: bool,
    sourceContractGenerationFloor: int,
    destructiveResnapshotOutstanding: bool,
    structuredRelationProvenance: bool,
    exactSourceConnectorContract: bool,

    runtimeIdentityBound: bool,
    runtimeIdentity: RuntimeIdentity,
    observedRuntimeIdentity: RuntimeIdentity,
    nativeCdcCapability: NativeCdcCapability,
    runtimeQualificationRegistry: RuntimeQualificationRegistry,
    runtimeQualificationReason: RuntimeQualificationReason,
    connectorStateStore: ConnectorStateStore,
    connectorDdlPrivilege: DdlPrivilege,
    preflightEvidenceBound: bool,
    preflightRevalidated: bool,
    alphaReleaseGate: AlphaReleaseGate,
    programValidation: ProgramValidation,
    validatedRuntimeIdentity: RuntimeIdentity,
    validatedSchemaVersion: int,
    desiredGeneration: int,
    desiredManifestIdentity: int,
    desiredProgramIdentity: int,
    desiredNormalizedRuntimeConfigIdentity: int,
    submittedNormalizedRuntimeConfigIdentity: int,
    runtimeConfigDerivedLocally: bool,
    runtimeConfigSubmittedExplicitly: bool,
    generationResnapshotRequired: bool,
    generationResnapshotAcknowledged: bool,
    startResnapshotAcknowledged: bool,
    validatedGeneration: int,
    validatedManifestIdentity: int,
    ledgerGeneration: int,
    ledgerManifestIdentity: int,
    ledgerRuntimeIdentity: RuntimeIdentity,
    desiredPostgresPhysicalIds: List[int],
    ledgerPostgresPhysicalIds: List[int],
    ledgerOwnershipRowsConsistent: bool,
    ledgerLockHeld: bool,
    pendingLedgerGeneration: int,
    pendingLedgerManifestIdentity: int,
    pendingProgramIdentity: int,
    pendingBackendPipelineUuid: int,
    pendingBackendCoreVersion: int,
    pendingBackendResponseCausal: bool,
    backendApplySucceeded: bool,
    deployedGeneration: int,
    deployedManifestIdentity: int,
    deployedProgramIdentity: int,
    // The identity tag above is replayable metadata. These fields abstract one
    // selector=all observation of SQL, Rust UDF, UDF TOML, program config, and
    // runtime config.
    deployedExecutableContentIdentity: int,
    deployedExecutableObservationAtomic: bool,
    deployedNormalizedRuntimeConfigIdentity: int,
    deployedBackendPipelineUuid: int,
    deployedBackendCoreVersion: int,
    deployedRuntimeIdentity: RuntimeIdentity,
    ledgerBackendPipelineUuid: int,
    ledgerBackendCoreVersion: int,
    ledgerBackendIdentityTrusted: bool,
    runtimeVersionOverridePresent: bool,
    platformCompilerOverridePresent: bool,

    // vNext controller refinement: all identities below are domain-separated
    // HMAC values, never the raw compiled-program or manifest hashes.
    deploymentIdentityKeyShared: bool,
    keyedIdentitiesAuthenticated: bool,
    rawCompilerHashPersisted: bool,
    controlDurableGeneration: int,
    controlDurableManifestIdentity: int,
    controlPriorProgramIdentity: int,
    controlDurableBackendPipelineUuid: int,
    controlDurableBackendCoreVersion: int,
    controlDurableBackendIdentityTrusted: bool,
    controlTargetGeneration: int,
    controlTargetManifestIdentity: int,
    controlTargetProgramIdentity: int,
    controlBackendIdentity: ControlBackendIdentity,
    controlBackendExecutableContentIdentity: int,
    controlBackendExecutableObservationAtomic: bool,
    controlBackendNormalizedRuntimeConfigIdentity: int,
    controlBackendPipelineUuid: int,
    controlBackendCoreVersion: int,
    controlCausalPipelineUuid: int,
    controlCausalCoreVersion: int,
    controlDeployResponseCausal: bool,
    controlDesiredBodyCausallyReasserted: bool,
    controlBackendRunning: bool,
    controlBackendPaused: bool,
    controlStartPausedRequested: bool,
    controlStartMutationIssued: bool,
    controlStartResponseUncertain: bool,
    controlStartRetryRecovered: bool,
    physicalOwner: int -> PhysicalOwner,
    controlPriorPhysicalIds: Set[int],
    controlTargetPhysicalIds: Set[int],
    connectorSlotsPresent: int -> bool,
    connectorRowsPresent: int -> bool,
    resetDestructiveAcknowledged: bool,
    controlStartAcknowledged: bool,
    decommissionDestructiveAcknowledged: bool,
    verifiedResetCompleted: bool,
    resetMayBePartial: bool,
    resnapshotTokenPresent: bool,
    resnapshotTokenAuthenticationValid: bool,
    tokenPriorProgramRevalidated: bool,
    tokenPriorGeneration: int,
    tokenPriorManifestIdentity: int,
    tokenPriorProgramIdentity: int,
    tokenPriorCompiledProgramIdentity: int,
    tokenPriorPhysicalIds: Set[int],
    tokenTargetGeneration: int,
    tokenTargetManifestIdentity: int,
    tokenTargetProgramIdentity: int,
    tokenTargetPhysicalIds: Set[int],
    pipelineNameTombstoned: bool,
    sharedReadLeases: int,
    exclusiveMutationLease: bool,
    controlLiveValidationRevision: int,
    lastPreparedReadGeneration: int,
    lastPreparedReadAdmitted: bool,
    sharedLockLedgerSameConnectable: bool,
    lastPreparedReadUsedLockSession: bool,
    httpReadTimeoutFinitePositive: bool,
    httpConnectTimeoutFinitePositive: bool,
    subscriptionReadInFlight: bool,
    subscriptionReadOwnsSharedLease: bool,
    subscriptionReadExpectedGeneration: int,
    subscriptionReadPreProbeExact: bool,
    subscriptionReadBatchBuffered: bool,
    subscriptionReadPostProbeExact: bool,
    subscriptionReadBatchDelivered: bool,
    subscriptionReadBatchDiscarded: bool,
    preparedDataCallbackExpectedGeneration: int,
    preparedDataCallbackResultBuffered: bool,
    preparedDataCallbackPostProbeExact: bool,
    preparedDataCallbackResultDelivered: bool,
    preparedDataCallbackResultDiscarded: bool,
    pendingTargetBackendObservedBeforeReassert: bool,
    decommissionCommitOutcomeUncertain: bool,
    decommissionRetryObservedCommittedTombstone: bool,

    controlObservationRevision: int,
    ledgerOwnershipTableId: int,
    inspectionReaderOwnershipTableId: int,
    planCompleted: bool,
    planObservedRevision: int,
    planMutationFree: bool,
    planExecutedSetupDdl: bool,
    planResnapshotBlocked: bool,
    inspectionCompleted: bool,
    inspectionDisposition: InspectionDisposition,
    inspectionReason: InspectionReason,
    inspectionObservedRevision: int,
    inspectionMutationFree: bool,
    inspectionAuthoritative: bool,
    applyRevalidationObservedRevision: int,
    observerFailureObserved: bool,
    observerChangedOperationOutcome: bool,
    controllerBodyErrorActive: bool,
    controllerCleanupErrorObserved: bool,
    controllerPrimaryBodyErrorPreserved: bool,
    controllerLifecycleErrorDetached: bool,
    controllerDriverDetailExposed: bool,
    controllerAdvisoryStateUncertain: bool,
    controllerConnectionInvalidated: bool,
    controllerKnownLockContention: bool,

    sessionIdentity: PreflightFact,
    postgresIdentityObservable: int -> bool,
    manifestPostgresIdentity: int -> PostgresObservedIdentity,
    observedPostgresIdentity: int -> PostgresObservedIdentity,
    replicaIdentityFull: int -> PreflightFact,
    dedicatedPublication: int -> PreflightFact,
    truncateGuardInstalled: int -> bool,
    sourceTruncateApplied: bool,
    lastTruncateAttemptGuarded: bool,
    e2eDatabaseResetAckAccepted: bool,
    e2eDatabaseSentinelPreexisting: bool,
    e2eDatabaseSentinelMatches: bool,
    e2eRunLeaseHeld: bool,
    e2eDatabaseResetAdmitted: bool,

    pg: Database,
    txOpen: int -> bool,
    txFailed: int -> bool,
    txStaged: int -> List[Change],
    committedTxid: int,
    sourcePosition: int -> int,

    sourceQueues: int -> List[SourceBatch],
    connectorCursor: int -> int,
    connectorWalAvailable: int -> bool,
    snapshotRequired: int -> bool,
    snapshotInProgress: int -> bool,
    snapshotCaptured: int -> bool,
    snapshotBoundary: int -> int,
    snapshotImage: int -> Database,

    engine: Database,
    hasLastApplied: int -> bool,
    lastApplied: int -> SourceBatch,
    viewTotals: int -> int,

    outputSequence: int,
    subscriberActive: int -> bool,
    subscriberEnding: int -> bool,
    subscriberMode: int -> DeliveryMode,
    subscriberSurface: int -> DeliverySurface,
    subscriberNeedsResync: int -> bool,
    subscriberCursor: int -> int,
    subscriberQueues: int -> List[StreamEnvelope],
    // One modeled pipeline/view has exactly one upstream HTTP sender.
    // Public subscriber fan-out remains separate from this global lease.
    upstreamSenderActive: bool,
    upstreamSenderOwner: int,
    upstreamSenderMaxBatches: int,
    upstreamSenderBatches: int,
    upstreamTerminalEmitted: bool,
    upstreamTerminalKind: StreamKind,
    upstreamTerminalLossless: bool,
    upstreamTerminationCause: UpstreamTerminationCause,
    upstreamCompletedByLimit: bool,
    upstreamConcurrentSenderRejected: bool,

    queryOK: int -> bool,
    queryCustomerCursor: int -> int,
    queryOrderCursor: int -> int,
    queryTotals: int -> (int -> int),
    queryAfterKey: int -> int,
    queryKeys: int -> List[int],
    queryLookaheadKeys: int -> List[int],
    queryDuplicateViewKeyObserved: int -> bool,
    queryDuplicateViewKeyRejected: int -> bool,
    lastError: ErrorCode,
  }

  pure val EMPTY_SOURCE_QUEUES =
    TABLES.mapBy(_ => List())

  pure val EMPTY_SUBSCRIBER_QUEUES =
    SUBSCRIBERS.mapBy(_ => List())

  pure val NO_ACTIVE_SUBSCRIBERS =
    SUBSCRIBERS.mapBy(_ => false)

  pure val INITIAL_SYSTEM: System = {
    asyncSystem: INITIAL_ASYNC_SYSTEM,
    durableV3: INITIAL_DURABLE_CONTROL_V3,
    status: NotFound,
    deployed: false,
    deploymentEnabled: false,
    initialized: false,
    deleted: false,
    sourceSchemaVersion: 0,
    compiledSchemaVersion: 0,
    desiredCompiledSchemaVersion: 0,
    sourceContractCompatibility: ContractIdentical,
    sourceContractChangePending: false,
    sourceContractGenerationFloor: 0,
    destructiveResnapshotOutstanding: false,
    structuredRelationProvenance: true,
    exactSourceConnectorContract: true,

    runtimeIdentityBound: false,
    runtimeIdentity: STOCK_RUNTIME,
    observedRuntimeIdentity: STOCK_RUNTIME,
    nativeCdcCapability: CdcUnknown,
    runtimeQualificationRegistry:
      AlphaEmptyQualificationRegistry,
    runtimeQualificationReason: QualificationUnknownRuntime,
    connectorStateStore: StoreUnknown,
    connectorDdlPrivilege: DdlUnknown,
    preflightEvidenceBound: false,
    preflightRevalidated: false,
    alphaReleaseGate: AlphaClosed,
    programValidation: ValidationNotRun,
    validatedRuntimeIdentity: STOCK_RUNTIME,
    validatedSchemaVersion: -1,
    desiredGeneration: 1,
    desiredManifestIdentity: 1,
    desiredProgramIdentity: 1,
    desiredNormalizedRuntimeConfigIdentity:
      PINNED_NORMALIZED_RUNTIME_CONFIG,
    submittedNormalizedRuntimeConfigIdentity:
      PINNED_NORMALIZED_RUNTIME_CONFIG,
    runtimeConfigDerivedLocally: true,
    runtimeConfigSubmittedExplicitly: true,
    generationResnapshotRequired: false,
    generationResnapshotAcknowledged: false,
    startResnapshotAcknowledged: false,
    validatedGeneration: 0,
    validatedManifestIdentity: 0,
    ledgerGeneration: 0,
    ledgerManifestIdentity: 0,
    ledgerRuntimeIdentity: STOCK_RUNTIME,
    desiredPostgresPhysicalIds: List(0),
    ledgerPostgresPhysicalIds: List(),
    ledgerOwnershipRowsConsistent: true,
    ledgerLockHeld: false,
    pendingLedgerGeneration: 0,
    pendingLedgerManifestIdentity: 0,
    pendingProgramIdentity: 0,
    pendingBackendPipelineUuid: 0,
    pendingBackendCoreVersion: 0,
    pendingBackendResponseCausal: false,
    backendApplySucceeded: false,
    deployedGeneration: 0,
    deployedManifestIdentity: 0,
    deployedProgramIdentity: 0,
    deployedExecutableContentIdentity: 0,
    deployedExecutableObservationAtomic: false,
    deployedNormalizedRuntimeConfigIdentity: 0,
    deployedBackendPipelineUuid: 0,
    deployedBackendCoreVersion: 0,
    deployedRuntimeIdentity: STOCK_RUNTIME,
    ledgerBackendPipelineUuid: 0,
    ledgerBackendCoreVersion: 0,
    ledgerBackendIdentityTrusted: false,
    runtimeVersionOverridePresent: false,
    platformCompilerOverridePresent: false,

    deploymentIdentityKeyShared: true,
    keyedIdentitiesAuthenticated: true,
    rawCompilerHashPersisted: false,
    controlDurableGeneration: 0,
    controlDurableManifestIdentity: 0,
    controlPriorProgramIdentity: 0,
    controlDurableBackendPipelineUuid: 0,
    controlDurableBackendCoreVersion: 0,
    controlDurableBackendIdentityTrusted: false,
    controlTargetGeneration: 1,
    controlTargetManifestIdentity: 1,
    controlTargetProgramIdentity: 1,
    controlBackendIdentity: ControlBackendMissing,
    controlBackendExecutableContentIdentity: 0,
    controlBackendExecutableObservationAtomic: false,
    controlBackendNormalizedRuntimeConfigIdentity: 0,
    controlBackendPipelineUuid: 0,
    controlBackendCoreVersion: 0,
    controlCausalPipelineUuid: 0,
    controlCausalCoreVersion: 0,
    controlDeployResponseCausal: false,
    controlDesiredBodyCausallyReasserted: false,
    controlBackendRunning: false,
    controlBackendPaused: false,
    controlStartPausedRequested: false,
    controlStartMutationIssued: false,
    controlStartResponseUncertain: false,
    controlStartRetryRecovered: false,
    physicalOwner:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => PhysicalUnowned),
    controlPriorPhysicalIds: Set(),
    controlTargetPhysicalIds: Set(0),
    connectorSlotsPresent:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => false),
    connectorRowsPresent:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => false),
    resetDestructiveAcknowledged: false,
    controlStartAcknowledged: false,
    decommissionDestructiveAcknowledged: false,
    verifiedResetCompleted: false,
    resetMayBePartial: false,
    resnapshotTokenPresent: false,
    resnapshotTokenAuthenticationValid: false,
    tokenPriorProgramRevalidated: false,
    tokenPriorGeneration: 0,
    tokenPriorManifestIdentity: 0,
    tokenPriorProgramIdentity: 0,
    tokenPriorCompiledProgramIdentity: 0,
    tokenPriorPhysicalIds: Set(),
    tokenTargetGeneration: 0,
    tokenTargetManifestIdentity: 0,
    tokenTargetProgramIdentity: 0,
    tokenTargetPhysicalIds: Set(),
    pipelineNameTombstoned: false,
    sharedReadLeases: 0,
    exclusiveMutationLease: false,
    controlLiveValidationRevision: -1,
    lastPreparedReadGeneration: 0,
    lastPreparedReadAdmitted: false,
    sharedLockLedgerSameConnectable: true,
    lastPreparedReadUsedLockSession: false,
    httpReadTimeoutFinitePositive: true,
    httpConnectTimeoutFinitePositive: true,
    subscriptionReadInFlight: false,
    subscriptionReadOwnsSharedLease: false,
    subscriptionReadExpectedGeneration: 0,
    subscriptionReadPreProbeExact: false,
    subscriptionReadBatchBuffered: false,
    subscriptionReadPostProbeExact: false,
    subscriptionReadBatchDelivered: false,
    subscriptionReadBatchDiscarded: false,
    preparedDataCallbackExpectedGeneration: 0,
    preparedDataCallbackResultBuffered: false,
    preparedDataCallbackPostProbeExact: false,
    preparedDataCallbackResultDelivered: false,
    preparedDataCallbackResultDiscarded: false,
    pendingTargetBackendObservedBeforeReassert: false,
    decommissionCommitOutcomeUncertain: false,
    decommissionRetryObservedCommittedTombstone: false,

    controlObservationRevision: 0,
    ledgerOwnershipTableId: 0,
    inspectionReaderOwnershipTableId: 0,
    planCompleted: false,
    planObservedRevision: -1,
    planMutationFree: true,
    planExecutedSetupDdl: false,
    planResnapshotBlocked: false,
    inspectionCompleted: false,
    inspectionDisposition: InspectionNotRun,
    inspectionReason: InspectionNoReason,
    inspectionObservedRevision: -1,
    inspectionMutationFree: true,
    inspectionAuthoritative: false,
    applyRevalidationObservedRevision: -1,
    observerFailureObserved: false,
    observerChangedOperationOutcome: false,
    controllerBodyErrorActive: false,
    controllerCleanupErrorObserved: false,
    controllerPrimaryBodyErrorPreserved: true,
    controllerLifecycleErrorDetached: true,
    controllerDriverDetailExposed: false,
    controllerAdvisoryStateUncertain: false,
    controllerConnectionInvalidated: false,
    controllerKnownLockContention: false,

    sessionIdentity: FactUnknown,
    postgresIdentityObservable: TABLES.mapBy(_ => true),
    manifestPostgresIdentity: INITIAL_POSTGRES_IDENTITIES,
    observedPostgresIdentity: INITIAL_POSTGRES_IDENTITIES,
    replicaIdentityFull: TABLES.mapBy(_ => FactUnknown),
    dedicatedPublication: TABLES.mapBy(_ => FactUnknown),
    truncateGuardInstalled: TABLES.mapBy(_ => false),
    sourceTruncateApplied: false,
    lastTruncateAttemptGuarded: false,
    e2eDatabaseResetAckAccepted: false,
    e2eDatabaseSentinelPreexisting: false,
    e2eDatabaseSentinelMatches: false,
    e2eRunLeaseHeld: false,
    e2eDatabaseResetAdmitted: false,

    pg: EMPTY_DATABASE,
    txOpen: CLIENTS.mapBy(_ => false),
    txFailed: CLIENTS.mapBy(_ => false),
    txStaged: CLIENTS.mapBy(_ => List()),
    committedTxid: 0,
    sourcePosition: TABLES.mapBy(_ => 0),

    sourceQueues: EMPTY_SOURCE_QUEUES,
    connectorCursor: TABLES.mapBy(_ => -1),
    connectorWalAvailable: TABLES.mapBy(_ => false),
    snapshotRequired: TABLES.mapBy(_ => true),
    snapshotInProgress: TABLES.mapBy(_ => false),
    snapshotCaptured: TABLES.mapBy(_ => false),
    snapshotBoundary: TABLES.mapBy(_ => -1),
    snapshotImage: TABLES.mapBy(_ => EMPTY_DATABASE),

    engine: EMPTY_DATABASE,
    hasLastApplied: TABLES.mapBy(_ => false),
    lastApplied: TABLES.mapBy(_ => EMPTY_SOURCE_BATCH),
    viewTotals: ZERO_TOTALS,

    outputSequence: 0,
    subscriberActive: NO_ACTIVE_SUBSCRIBERS,
    subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
    subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
    subscriberSurface:
      SUBSCRIBERS.mapBy(_ => InternalService),
    subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
    subscriberCursor: SUBSCRIBERS.mapBy(_ => -1),
    subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
    upstreamSenderActive: false,
    upstreamSenderOwner: -1,
    upstreamSenderMaxBatches: 0,
    upstreamSenderBatches: 0,
    upstreamTerminalEmitted: false,
    upstreamTerminalKind: End,
    upstreamTerminalLossless: false,
    upstreamTerminationCause: CleanEof,
    upstreamCompletedByLimit: false,
    upstreamConcurrentSenderRejected: false,

    queryOK: CLIENTS.mapBy(_ => false),
    queryCustomerCursor: CLIENTS.mapBy(_ => -1),
    queryOrderCursor: CLIENTS.mapBy(_ => -1),
    queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
    queryAfterKey: CLIENTS.mapBy(_ => -1),
    queryKeys: CLIENTS.mapBy(_ => List()),
    queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
    queryDuplicateViewKeyObserved:
      CLIENTS.mapBy(_ => false),
    queryDuplicateViewKeyRejected:
      CLIENTS.mapBy(_ => false),
    lastError: NoError,
  }

  var state: System

  pure def runtimeIdentityOK(identity) =
    identity.in(RUNTIME_IDENTITIES)
      and identity.version > 0
      and identity.revision >= 0
      and identity.buildId > 0
      and identity.platform > 0
      and (
        identity.imageDigestPresent
          or identity.imageDigest == 0
      )

  // Required fields always compare exactly. Digest comparison is conditional
  // on the manifest expectation, not on whether the runtime observed one.
  pure def runtimeIdentityMatchesExpected(expected, observed) = and {
    expected.version == observed.version,
    expected.revision == observed.revision,
    expected.buildId == observed.buildId,
    expected.platform == observed.platform,
    not(expected.imageDigestPresent)
      or and {
        observed.imageDigestPresent,
        expected.imageDigest == observed.imageDigest,
      },
  }

  // Probe consistency is intentionally weaker than deployment qualification.
  // The diagnostic overlay and the hypothetical future runtime may both
  // compile the endpoint-generation probe; only the latter can appear in a
  // non-empty future qualification fixture.
  pure def pinnedCapabilityObservationOK(identity, capability) =
    (capability == CdcVerified)
      .implies(identity.in(Set(
        CDC_RUNTIME,
        ATOMIC_CDC_RUNTIME,
        QUALIFIED_RUNTIME,
        UNATTESTED_RUNTIME
      )))

  pure def runtimeInActiveQualificationRegistry(s, identity) =
    match s.runtimeQualificationRegistry {
      | AlphaEmptyQualificationRegistry =>
          identity.in(ALPHA_QUALIFIED_RUNTIME_IDENTITIES)
      | FutureQualifiedFixtureRegistry =>
          identity.in(FUTURE_QUALIFIED_RUNTIME_IDENTITIES)
    }

  // Qualification is computed independently from probe compilation. The
  // expected manifest may omit its digest, but qualification still looks up
  // the complete observed identity (including its digest) in the exact
  // registry. Known-broken identity always wins over registry membership, so
  // a bad digest can never be accidentally admitted by adding it to a
  // registry.
  pure def expectedRuntimeQualification(s) =
    if (not(s.runtimeIdentityBound))
      QualificationUnknownRuntime
    else if (not(runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    )))
      QualificationIdentityMismatch
    else if (
      s.observedRuntimeIdentity
        .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)
    )
      QualificationKnownBroken
    else if (s.nativeCdcCapability != CdcVerified)
      QualificationProbeFailed
    else if (not(s.observedRuntimeIdentity.imageDigestPresent))
      QualificationUnknownRuntime
    else if (
      runtimeInActiveQualificationRegistry(
        s,
        s.observedRuntimeIdentity
      )
    )
      QualificationQualified
    else
      QualificationUnqualifiedRuntime

  pure def runtimeQualificationAdmits(s) = and {
    expectedRuntimeQualification(s)
      == QualificationQualified,
    runtimeInActiveQualificationRegistry(
      s,
      s.observedRuntimeIdentity
    ),
    not(
      s.observedRuntimeIdentity
        .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)
    ),
    runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    ),
  }

  pure def deploymentEnvironmentOverridesAbsent(s) = and {
    not(s.runtimeVersionOverridePresent),
    not(s.platformCompilerOverridePresent),
  }

  pure def felderaHttpTimeoutsAdmissible(s) = and {
    s.httpReadTimeoutFinitePositive,
    s.httpConnectTimeoutFinitePositive,
  }

  pure def stateStoreAdmissible(s) = and {
    or {
      s.connectorStateStore == StoreReady,
      s.connectorStateStore == StoreSchemaPrepared,
      s.connectorStateStore == StoreMissing,
    },
    s.connectorDdlPrivilege == DdlGranted,
  }

  pure def deploymentIdentitiesAdmissible(s) = and {
    s.deploymentIdentityKeyShared,
    s.keyedIdentitiesAuthenticated,
    not(s.rawCompilerHashPersisted),
    deploymentEnvironmentOverridesAbsent(s),
    pinnedRuntimeConfigurationExact(s),
    s.controlTargetManifestIdentity.in(KEYED_IDENTITIES),
    s.controlTargetManifestIdentity > 0,
    s.controlTargetProgramIdentity.in(KEYED_IDENTITIES),
    s.controlTargetProgramIdentity > 0,
  }

  // PgViewKit derives the complete pinned 0.324 RuntimeConfig object locally,
  // submits that object explicitly, and compares the observed root by exact
  // equality. There is no server-default wildcard: an extra, missing, or
  // changed default is a different identity.
  pure def pinnedRuntimeConfigurationExact(s) = and {
    s.runtimeConfigDerivedLocally,
    s.runtimeConfigSubmittedExplicitly,
    s.desiredNormalizedRuntimeConfigIdentity
      == PINNED_NORMALIZED_RUNTIME_CONFIG,
    s.submittedNormalizedRuntimeConfigIdentity
      == s.desiredNormalizedRuntimeConfigIdentity,
  }

  pure def deployedRuntimeConfigurationExact(s) = and {
    pinnedRuntimeConfigurationExact(s),
    s.deployedNormalizedRuntimeConfigIdentity
      == s.desiredNormalizedRuntimeConfigIdentity,
  }

  pure def durableBackendIdentityPresent(s) = and {
    s.ledgerBackendIdentityTrusted,
    s.ledgerBackendPipelineUuid > 0,
    s.ledgerBackendCoreVersion > 0,
  }

  pure def deployedBackendIdentityMatchesLedger(s) = and {
    durableBackendIdentityPresent(s),
    s.deployedBackendPipelineUuid
      == s.ledgerBackendPipelineUuid,
    s.deployedBackendCoreVersion
      == s.ledgerBackendCoreVersion,
  }

  // A pre-amendment row has no identity authority. It cannot be upgraded in
  // place by asking for a higher generation; only an explicit out-of-band
  // maintenance migration/reset can establish a fresh trusted admission.
  pure def durableLedgerBackendIdentityAdmissible(s) =
    s.ledgerGeneration == 0
      or durableBackendIdentityPresent(s)

  pure def controlDurableBackendIdentityPresent(s) = and {
    s.controlDurableBackendIdentityTrusted,
    s.controlDurableBackendPipelineUuid > 0,
    s.controlDurableBackendCoreVersion > 0,
  }

  pure def controlBackendIdentityMatchesDurable(s) = and {
    controlDurableBackendIdentityPresent(s),
    s.controlBackendPipelineUuid
      == s.controlDurableBackendPipelineUuid,
    s.controlBackendCoreVersion
      == s.controlDurableBackendCoreVersion,
  }

  pure def controlBackendIdentityMatchesCausalTarget(s) = and {
    s.controlDeployResponseCausal,
    s.controlDesiredBodyCausallyReasserted,
    s.controlCausalPipelineUuid > 0,
    s.controlCausalCoreVersion > 0,
    s.controlBackendPipelineUuid == s.controlCausalPipelineUuid,
    s.controlBackendCoreVersion == s.controlCausalCoreVersion,
  }

  pure def controlBackendAtRequestedStartState(s) =
    if (s.controlStartPausedRequested)
      s.controlBackendPaused
    else
      s.controlBackendRunning

  pure def controlBackendContentMatchesClassifiedIdentity(s) =
    match s.controlBackendIdentity {
      | ControlBackendMissing =>
          and {
            s.controlBackendExecutableContentIdentity == 0,
            not(s.controlBackendExecutableObservationAtomic),
            s.controlBackendNormalizedRuntimeConfigIdentity == 0,
            s.controlBackendPipelineUuid == 0,
            s.controlBackendCoreVersion == 0,
          }
      | ControlBackendPrior =>
          and {
            s.controlBackendExecutableObservationAtomic,
            s.controlBackendExecutableContentIdentity
              == s.controlPriorProgramIdentity,
            s.controlBackendNormalizedRuntimeConfigIdentity
              == s.desiredNormalizedRuntimeConfigIdentity,
          }
      | ControlBackendTarget =>
          and {
            s.controlBackendExecutableObservationAtomic,
            s.controlBackendExecutableContentIdentity
              == s.controlTargetProgramIdentity,
            s.controlBackendNormalizedRuntimeConfigIdentity
              == s.desiredNormalizedRuntimeConfigIdentity,
          }
      | ControlBackendUnrelated => false
    }

  // Content and tags do not defeat ABA. Every fence over a durable admission
  // additionally compares the immutable UUID and exact core version. A pending
  // target can authorize ledger commit only from the direct response to the
  // exact PUT issued by this attempt.
  pure def controlBackendExecutableMatchesClassifiedIdentity(s) = and {
    controlBackendContentMatchesClassifiedIdentity(s),
    match s.controlBackendIdentity {
      | ControlBackendMissing => true
      | ControlBackendPrior =>
          controlBackendIdentityMatchesDurable(s)
      | ControlBackendTarget =>
          controlBackendIdentityMatchesCausalTarget(s)
      | ControlBackendUnrelated => false
    },
  }

  // Apply is allowed to observe an exact stopped pending target after an
  // uncertain earlier attempt, but that observation is never commit authority.
  // deployControlTargetBackend must reassert the complete desired body and
  // replace these observed values with a fresh causal response.
  pure def controlBackendEligibleForCausalReassert(s) = and {
    controlBackendContentMatchesClassifiedIdentity(s),
    match s.controlBackendIdentity {
      | ControlBackendMissing => true
      | ControlBackendPrior =>
          controlBackendIdentityMatchesDurable(s)
      | ControlBackendTarget =>
          and {
            s.controlBackendPipelineUuid > 0,
            s.controlBackendCoreVersion > 0,
          }
      | ControlBackendUnrelated => false
    },
  }

  pure def physicalIdsClean(s, ids) =
    ids.forall(pipelineId => and {
      pipelineId.in(PHYSICAL_PIPELINE_IDS),
      not(s.connectorSlotsPresent.get(pipelineId)),
      not(s.connectorRowsPresent.get(pipelineId)),
    })

  pure def targetOwnershipAvailable(s) =
    s.controlTargetPhysicalIds.forall(pipelineId =>
      s.physicalOwner.get(pipelineId)
        != PhysicalOwnedByForeign
    )

  pure def ownershipAfterTargetCommit(s) =
    PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
      if (pipelineId.in(s.controlTargetPhysicalIds))
        PhysicalOwnedByCurrent
      else if (
        pipelineId.in(s.controlPriorPhysicalIds)
          and s.physicalOwner.get(pipelineId)
            == PhysicalOwnedByCurrent
      )
        PhysicalUnowned
      else
        s.physicalOwner.get(pipelineId)
    )

  pure def resnapshotTokenWellFormed(s) = and {
    s.resnapshotTokenPresent,
    s.resnapshotTokenAuthenticationValid,
    s.tokenPriorProgramRevalidated,
    s.deploymentIdentityKeyShared,
    s.keyedIdentitiesAuthenticated,
    s.verifiedResetCompleted,
    s.tokenPriorGeneration.in(GENERATIONS),
    s.tokenPriorGeneration > 0,
    s.tokenPriorManifestIdentity.in(KEYED_IDENTITIES),
    s.tokenPriorManifestIdentity > 0,
    s.tokenPriorProgramIdentity.in(KEYED_IDENTITIES),
    s.tokenPriorProgramIdentity > 0,
    s.tokenPriorCompiledProgramIdentity
      == s.tokenPriorProgramIdentity,
    s.tokenPriorPhysicalIds.size() > 0,
    s.tokenTargetGeneration.in(GENERATIONS),
    s.tokenTargetGeneration > 0,
    s.tokenTargetManifestIdentity.in(KEYED_IDENTITIES),
    s.tokenTargetManifestIdentity > 0,
    s.tokenTargetProgramIdentity.in(KEYED_IDENTITIES),
    s.tokenTargetProgramIdentity > 0,
    s.tokenTargetPhysicalIds.size() > 0,
  }

  pure def resnapshotTokenMatchesTransition(s) = and {
    resnapshotTokenWellFormed(s),
    s.tokenPriorGeneration == s.controlDurableGeneration,
    s.tokenPriorManifestIdentity
      == s.controlDurableManifestIdentity,
    s.tokenPriorProgramIdentity
      == s.controlPriorProgramIdentity,
    s.tokenPriorPhysicalIds == s.controlPriorPhysicalIds,
    s.tokenTargetGeneration == s.controlTargetGeneration,
    s.tokenTargetManifestIdentity
      == s.controlTargetManifestIdentity,
    s.tokenTargetProgramIdentity
      == s.controlTargetProgramIdentity,
    s.tokenTargetPhysicalIds == s.controlTargetPhysicalIds,
  }

  pure def resnapshotTokenMatchesTarget(s) = and {
    resnapshotTokenWellFormed(s),
    s.tokenTargetGeneration == s.controlTargetGeneration,
    s.tokenTargetManifestIdentity
      == s.controlTargetManifestIdentity,
    s.tokenTargetProgramIdentity
      == s.controlTargetProgramIdentity,
    s.tokenTargetPhysicalIds == s.controlTargetPhysicalIds,
  }

  pure def resetForResnapshotAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    s.resetDestructiveAcknowledged,
    not(s.pipelineNameTombstoned),
    s.controlDurableGeneration > 0,
    s.controlTargetGeneration.in(Set(
      s.controlDurableGeneration,
      s.controlDurableGeneration + 1
    )),
    (s.controlTargetGeneration == s.controlDurableGeneration)
      .implies(
        s.controlTargetManifestIdentity
          == s.controlDurableManifestIdentity
      ),
    s.controlBackendIdentity.in(Set(
      ControlBackendMissing,
      ControlBackendPrior,
      ControlBackendTarget
    )),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
    targetOwnershipAvailable(s),
    physicalIdsClean(
      s,
      s.controlTargetPhysicalIds
        .filter(pipelineId =>
          not(pipelineId.in(s.controlPriorPhysicalIds))
        )
    ),
  }

  pure def controlApplyAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    deploymentIdentitiesAdmissible(s),
    controlBackendEligibleForCausalReassert(s),
    not(s.pipelineNameTombstoned),
    targetOwnershipAvailable(s),
    physicalIdsClean(s, s.controlTargetPhysicalIds),
    if (s.controlDurableGeneration == 0)
      s.controlTargetGeneration == 1
    else
      and {
        s.controlTargetGeneration
          == s.controlDurableGeneration + 1,
        resnapshotTokenMatchesTransition(s),
      },
  }

  pure def controlStartAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.pipelineNameTombstoned),
    s.controlStartAcknowledged,
    s.controlDurableGeneration == s.controlTargetGeneration,
    s.controlDurableManifestIdentity
      == s.controlTargetManifestIdentity,
    s.controlBackendIdentity == ControlBackendPrior,
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
    physicalIdsClean(s, s.controlPriorPhysicalIds),
    (s.controlTargetGeneration == 1)
      or resnapshotTokenMatchesTarget(s),
  }

  pure def controlResumeAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(s),
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.pipelineNameTombstoned),
    s.controlDurableGeneration == s.controlTargetGeneration,
    s.controlDurableManifestIdentity
      == s.controlTargetManifestIdentity,
    s.controlPriorProgramIdentity
      == s.controlTargetProgramIdentity,
    s.controlBackendIdentity == ControlBackendPrior,
    not(s.controlBackendRunning),
    s.controlBackendPaused,
  }

  pure def controlDecommissionAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(s),
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    s.decommissionDestructiveAcknowledged,
    s.controlDurableGeneration > 0,
    not(s.pipelineNameTombstoned),
    s.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
  }

  pure def preparedReadAdmissible(s, generation) = and {
    s.sharedReadLeases > 0,
    not(s.exclusiveMutationLease),
    deploymentIdentitiesAdmissible(s),
    not(s.pipelineNameTombstoned),
    generation == s.controlDurableGeneration,
    s.controlDurableGeneration > 0,
    s.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(s),
    s.controlPriorPhysicalIds.forall(pipelineId =>
      s.physicalOwner.get(pipelineId)
        == PhysicalOwnedByCurrent
    ),
  }

  // Exact prepared status may observe a stopped admission. Data callbacks add
  // the concrete facade's independent serving-state check, so reset-before-
  // transition failures cannot execute a snapshot against a stopped backend.
  pure def preparedDataReadAdmissible(s, generation) = and {
    preparedReadAdmissible(s, generation),
    s.controlBackendRunning or s.controlBackendPaused,
  }

  // Subscription probes are stricter than snapshot probes: both the pre-read
  // and post-read observations require RUNNING and finite client transport
  // bounds. The socket read itself is deliberately outside this predicate's
  // shared lease.
  pure def preparedSubscriptionReadAdmissible(s, generation) = and {
    preparedReadAdmissible(s, generation),
    s.controlBackendRunning,
    felderaHttpTimeoutsAdmissible(s),
  }

  // The live positive harness uses fixed database objects. Reset authority is
  // independent from pipeline deletion: one serialized run must hold the
  // lease, present the exact reset acknowledgement, and match an
  // operator-provisioned sentinel that existed before the test began.
  pure def e2eDatabaseResetAdmissible(s) = and {
    s.e2eRunLeaseHeld,
    s.e2eDatabaseResetAckAccepted,
    s.e2eDatabaseSentinelPreexisting,
    s.e2eDatabaseSentinelMatches,
  }

  pure def e2eRunCanBegin(s) =
    not(s.e2eRunLeaseHeld)

  pure def postgresObservedIdentityOK(identity) = and {
    identity.systemIdentifier > 0,
    identity.timelineId > 0,
    identity.databaseOid > 0,
    identity.tableOid > 0,
    identity.publicationOid > 0,
  }

  pure def postgresObservedIdentityMatchesManifest(s) =
    TABLES.forall(table => and {
      s.postgresIdentityObservable.get(table),
      postgresObservedIdentityOK(
        s.manifestPostgresIdentity.get(table)
      ),
      postgresObservedIdentityOK(
        s.observedPostgresIdentity.get(table)
      ),
      s.observedPostgresIdentity.get(table)
        == s.manifestPostgresIdentity.get(table),
    })

  // dedicatedPublication is the finite aggregate of the concrete facts:
  // source exists and is an ordinary table, schema USAGE/table SELECT/RLS are
  // safe, the publication exists, contains exactly this table by explicit
  // relation membership, has zero pg_publication_namespace rows, has no row
  // filter or column list, is not FOR ALL TABLES, and publishes
  // insert/update/delete. Unknown or failed component facts map to non-verified.
  pure def strictPostgresPreflightAdmissible(s) = and {
    s.sessionIdentity == FactVerified,
    postgresObservedIdentityMatchesManifest(s),
    TABLES.forall(table => and {
      s.replicaIdentityFull.get(table) == FactVerified,
      s.dedicatedPublication.get(table) == FactVerified,
      s.truncateGuardInstalled.get(table),
    }),
  }

  // This boolean pair is the finite abstraction of immutable compiler
  // provenance plus exact connector admission: no raw source/view DDL or
  // prelude/epilogue SQL, exactly one uniquely named postgres_cdc_input
  // connector per source, unique bindings, and no view/output connector.
  pure def compiledDeploymentContractAdmissible(s) = and {
    s.structuredRelationProvenance,
    s.exactSourceConnectorContract,
    s.desiredCompiledSchemaVersion == s.sourceSchemaVersion,
    not(s.sourceContractChangePending)
      or s.desiredGeneration > s.sourceContractGenerationFloor,
  }

  pure def nativeCdcPrerequisites(s) = and {
    s.runtimeIdentityBound,
    runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    ),
    pinnedCapabilityObservationOK(
      s.observedRuntimeIdentity,
      s.nativeCdcCapability
    ),
    s.nativeCdcCapability == CdcVerified,
    runtimeQualificationAdmits(s),
    strictPostgresPreflightAdmissible(s),
    stateStoreAdmissible(s),
  }

  pure def validationCanPass(s) = and {
    compiledDeploymentContractAdmissible(s),
    pinnedRuntimeConfigurationExact(s),
    deploymentEnvironmentOverridesAbsent(s),
    not(s.generationResnapshotRequired)
      or s.generationResnapshotAcknowledged,
    nativeCdcPrerequisites(s),
    s.preflightEvidenceBound,
    s.alphaReleaseGate == AlphaAccepted,
  }

  pure def expectedValidation(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      ValidationBlockedDeploymentContract
    else if (not(pinnedRuntimeConfigurationExact(s)))
      ValidationBlockedDeploymentContract
    else if (not(deploymentEnvironmentOverridesAbsent(s)))
      ValidationBlockedRuntimeOverride
    else if (
      s.generationResnapshotRequired
        and not(s.generationResnapshotAcknowledged)
    )
      ValidationBlockedResnapshotAcknowledgement
    else if (not(s.runtimeIdentityBound))
      ValidationBlockedCdcUnknown
    else if (
      expectedRuntimeQualification(s)
        == QualificationIdentityMismatch
    )
      ValidationBlockedRuntimeIdentity
    else if (s.nativeCdcCapability == CdcUnknown)
      ValidationBlockedCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      ValidationBlockedCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      ValidationBlockedCdcUnsupported
    else if (
      expectedRuntimeQualification(s)
        != QualificationQualified
    )
      ValidationBlockedRuntimeQualification
    else if (s.sessionIdentity != FactVerified)
      ValidationBlockedSessionIdentity
    else if (not(postgresObservedIdentityMatchesManifest(s)))
      ValidationBlockedPostgresPhysicalIdentity
    else if (
      TABLES.exists(table =>
        s.replicaIdentityFull.get(table) != FactVerified
      )
    )
      ValidationBlockedReplicaIdentity
    else if (
      TABLES.exists(table =>
        s.dedicatedPublication.get(table) != FactVerified
      )
    )
      ValidationBlockedPublication
    else if (
      TABLES.exists(table =>
        not(s.truncateGuardInstalled.get(table))
      )
    )
      ValidationBlockedTruncateGuard
    else if (s.connectorStateStore == StoreUnknown)
      ValidationBlockedStoreUnknown
    else if (s.connectorDdlPrivilege == DdlDenied)
      ValidationBlockedDdl
    else if (s.connectorDdlPrivilege == DdlUnknown)
      ValidationBlockedStoreMissing
    else if (not(s.preflightEvidenceBound))
      ValidationBlockedPreflightEvidence
    else if (s.alphaReleaseGate == AlphaClosed)
      ValidationBlockedAlpha
    else
      ValidationPassed

  pure def validationError(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      DeploymentContractRejected
    else if (not(pinnedRuntimeConfigurationExact(s)))
      DeploymentContractRejected
    else if (not(deploymentEnvironmentOverridesAbsent(s)))
      RuntimeOverrideRejected
    else if (
      s.generationResnapshotRequired
        and not(s.generationResnapshotAcknowledged)
    )
      ResnapshotAcknowledgementRequired
    else if (not(s.runtimeIdentityBound))
      NativeCdcUnknown
    else if (
      expectedRuntimeQualification(s)
        == QualificationIdentityMismatch
    )
      RuntimeIdentityMismatch
    else if (s.nativeCdcCapability == CdcUnknown)
      NativeCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      NativeCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      NativeCdcUnsupported
    else if (
      expectedRuntimeQualification(s)
        != QualificationQualified
    )
      RuntimeCapabilityMissing
    else if (s.sessionIdentity != FactVerified)
      SessionIdentityMismatch
    else if (not(postgresObservedIdentityMatchesManifest(s)))
      PostgresPhysicalIdentityMismatch
    else if (
      TABLES.exists(table =>
        s.replicaIdentityFull.get(table) != FactVerified
      )
    )
      ReplicaIdentityNotFull
    else if (
      TABLES.exists(table =>
        s.dedicatedPublication.get(table) != FactVerified
      )
    )
      PublicationNotDedicated
    else if (
      TABLES.exists(table =>
        not(s.truncateGuardInstalled.get(table))
      )
    )
      TruncateGuardMissing
    else if (s.connectorStateStore == StoreUnknown)
      StateStoreUnknown
    else if (s.connectorDdlPrivilege == DdlDenied)
      StateStoreDdlDenied
    else if (s.connectorDdlPrivilege == DdlUnknown)
      StateStoreMissing
    else if (not(s.preflightEvidenceBound))
      PreflightEvidenceMissing
    else if (s.alphaReleaseGate == AlphaClosed)
      AlphaGateClosed
    else
      NoError

  pure def deploymentAdmitted(s) = and {
    s.programValidation == ValidationPassed,
    s.runtimeQualificationReason == QualificationQualified,
    validationCanPass(s),
    s.validatedRuntimeIdentity == s.runtimeIdentity,
    s.validatedSchemaVersion == s.sourceSchemaVersion,
    s.validatedGeneration == s.desiredGeneration,
    s.validatedManifestIdentity
      == s.desiredManifestIdentity,
  }

  pure def physicalIdListStrictlyIncreasing(ids) =
    ids.indices().forall(index =>
      index == 0
        or ids.nth(index - 1) < ids.nth(index)
    )

  // The advisory ledger reader orders rows by physical ID. Each row must carry
  // the logical ledger generation and keyed manifest identity; the boolean
  // abstracts that per-row equality without exposing the identities.
  pure def inspectionOwnershipInternallyConsistent(s) = and {
    physicalIdListStrictlyIncreasing(
      s.ledgerPostgresPhysicalIds
    ),
    s.ledgerOwnershipRowsConsistent,
    (s.ledgerGeneration == 0).implies(
      s.ledgerPostgresPhysicalIds.length() == 0
    ),
    (s.ledgerGeneration > 0).implies(
      s.ledgerPostgresPhysicalIds.length() > 0
    ),
  }

  pure def inspectionOwnershipExact(s) = and {
    inspectionOwnershipInternallyConsistent(s),
    s.ledgerPostgresPhysicalIds
      == s.desiredPostgresPhysicalIds,
  }

  pure def admittedDeployment(s) = and {
    s.deployed,
    s.deploymentEnabled,
    s.preflightRevalidated,
    deploymentAdmitted(s),
  }

  // ExecutableContentIdentity is the result of one atomic observation. The
  // pinned full runtime root is independently compared by exact equality:
  // PgViewKit locally materializes all 0.324 defaults and does not admit extra,
  // missing, or server-resolved runtime leaves.
  pure def backendUsableForIdempotentReuse(s) = and {
    s.deployed,
    s.status.in(Set(
      Stopped,
      Standby,
      Initializing,
      Bootstrapping,
      ConcurrentBootstrapping,
      Synchronizing,
      Replaying,
      Paused,
      Running,
      Suspended
    )),
    s.deployedGeneration == s.ledgerGeneration,
    s.deployedManifestIdentity
      == s.ledgerManifestIdentity,
    s.deployedRuntimeIdentity == s.ledgerRuntimeIdentity,
    s.deployedProgramIdentity == s.desiredProgramIdentity,
    s.deployedExecutableObservationAtomic,
    s.deployedExecutableContentIdentity
      == s.desiredProgramIdentity,
    deployedRuntimeConfigurationExact(s),
    deployedBackendIdentityMatchesLedger(s),
    inspectionOwnershipExact(s),
  }

  pure def expectedInspectionDisposition(s) =
    if (not(deploymentAdmitted(s)))
      InspectionBlocked
    else if (not(inspectionOwnershipInternallyConsistent(s)))
      InspectionDrift
    else if (s.desiredGeneration < s.ledgerGeneration)
      InspectionStale
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and s.desiredManifestIdentity
          != s.ledgerManifestIdentity
    )
      InspectionConflict
    else if (s.ledgerGeneration == 0 and not(s.deployed))
      InspectionApply
    else if (s.ledgerGeneration == 0 and s.deployed)
      InspectionDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and not(inspectionOwnershipExact(s))
    )
      InspectionDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and backendUsableForIdempotentReuse(s)
    )
      InspectionNoop
    else if (s.desiredGeneration > s.ledgerGeneration)
      InspectionApply
    else
      InspectionDrift

  pure def expectedInspectionReason(s) =
    if (not(deploymentAdmitted(s)))
      if (
        s.desiredCompiledSchemaVersion
          != s.sourceSchemaVersion
      )
        InspectionSchemaBlocked
      else if (
        not(s.runtimeIdentityBound)
          or not(runtimeIdentityMatchesExpected(
            s.runtimeIdentity,
            s.observedRuntimeIdentity
          ))
          or s.nativeCdcCapability != CdcVerified
          or not(runtimeQualificationAdmits(s))
      )
        InspectionRuntimeBlocked
      else if (
        not(strictPostgresPreflightAdmissible(s))
          or not(stateStoreAdmissible(s))
      )
        InspectionPreflightBlocked
      else
        InspectionRuntimeBlocked
    else if (not(inspectionOwnershipInternallyConsistent(s)))
      InspectionCdcOwnershipDrift
    else if (s.desiredGeneration < s.ledgerGeneration)
      InspectionGenerationStale
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and s.desiredManifestIdentity
          != s.ledgerManifestIdentity
    )
      InspectionGenerationConflict
    else if (s.ledgerGeneration == 0 and not(s.deployed))
      InspectionApplyAbsent
    else if (s.ledgerGeneration == 0 and s.deployed)
      InspectionBackendDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and not(inspectionOwnershipExact(s))
    )
      InspectionCdcOwnershipDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and backendUsableForIdempotentReuse(s)
    )
      InspectionExactDeployment
    else if (
      s.ledgerGeneration == 0
        or s.desiredGeneration > s.ledgerGeneration
    )
      InspectionApplyAbsent
    else
      InspectionBackendDrift

  pure def connectorWatching(s, table) = and {
    admittedDeployment(s),
    s.connectorWalAvailable.get(table),
    or {
      s.snapshotInProgress.get(table),
      s.snapshotCaptured.get(table),
    },
  }

  pure def queueAfterCommit(s, table, txid, staged) = {
    val changes = changesForTable(staged, table)
    if (changes.length() == 0 or not(connectorWatching(s, table)))
      s.sourceQueues.get(table)
    else
      s.sourceQueues.get(table).append({
        table: table,
        position: txid,
        txid: txid,
        changes: changes,
      })
  }

  pure def positionAfterCommit(s, table, txid, staged) =
    if (hasChangesForTable(staged, table))
      txid
    else
      s.sourcePosition.get(table)

  pure def commitCanBeBuffered(s, table, staged) =
    not(
      connectorWatching(s, table)
        and hasChangesForTable(staged, table)
    )
      or s.sourceQueues.get(table).length() < MAX_SOURCE_QUEUE

  pure def allTablesReadyAfter(s, completingTable) =
    TABLES.forall(table =>
      if (table == completingTable)
        true
      else
        and {
          s.snapshotCaptured.get(table),
          not(s.snapshotRequired.get(table)),
          not(s.snapshotInProgress.get(table)),
          s.connectorWalAvailable.get(table),
        }
    )

  pure def dataEnvelope(sequence, table, position, totals) = {
    sequence: sequence,
    kind: Data,
    sourceTable: table,
    sourcePosition: position,
    snapshot: SnapshotUnknown,
    totals: totals,
  }

  pure def controlEnvelope(sequence, kind, totals) = {
    sequence: sequence,
    kind: kind,
    sourceTable: NO_TABLE,
    sourcePosition: -1,
    snapshot: SnapshotUnknown,
    totals: totals,
  }

  pure def reliableSubscribersCanAccept(s) =
    SUBSCRIBERS.forall(subscriber =>
      not(s.subscriberActive.get(subscriber))
        or s.subscriberEnding.get(subscriber)
        or s.subscriberNeedsResync.get(subscriber)
        or s.subscriberMode.get(subscriber) == Lossy
        or s.subscriberQueues.get(subscriber).length()
          < MAX_SUBSCRIBER_QUEUE
    )

  pure def publishDataQueues(s, sequence, table, position, totals) =
    SUBSCRIBERS.fold(s.subscriberQueues, (queues, subscriber) =>
      if (
        not(s.subscriberActive.get(subscriber))
          or s.subscriberEnding.get(subscriber)
          or s.subscriberNeedsResync.get(subscriber)
      )
        queues
      else if (
        s.subscriberMode.get(subscriber) == Lossy
          and queues.get(subscriber).length()
            >= MAX_SUBSCRIBER_QUEUE
      )
        queues.set(
          subscriber,
          List(controlEnvelope(sequence, Overflow, totals))
        )
      else
        queues.set(
          subscriber,
          queues.get(subscriber).append(
            dataEnvelope(sequence, table, position, totals)
          )
        )
    )

  pure def publishDataResyncFlags(s) =
    SUBSCRIBERS.fold(
      s.subscriberNeedsResync,
      (flags, subscriber) =>
        if (
          s.subscriberActive.get(subscriber)
            and not(s.subscriberEnding.get(subscriber))
            and not(s.subscriberNeedsResync.get(subscriber))
            and s.subscriberMode.get(subscriber) == Lossy
            and s.subscriberQueues.get(subscriber).length()
              >= MAX_SUBSCRIBER_QUEUE
        )
          flags.set(subscriber, true)
        else
          flags
    )

  pure def activeControlQueues(s, sequence, kind) =
    SUBSCRIBERS.fold(s.subscriberQueues, (queues, subscriber) =>
      if (s.subscriberActive.get(subscriber))
        queues.set(
          subscriber,
          List(controlEnvelope(
            sequence,
            kind,
            s.viewTotals
          ))
        )
      else
        queues
    )

  pure def activeResyncFlags(s) =
    SUBSCRIBERS.fold(
      s.subscriberNeedsResync,
      (flags, subscriber) =>
        if (s.subscriberActive.get(subscriber))
          flags.set(subscriber, true)
        else
          flags
    )

  pure def engineAfterTableHead(s, table) =
    applyBatch(
      s.engine,
      s.sourceQueues.get(table).head().changes
    )

  pure def tableCaughtUp(s, table) = and {
    s.snapshotCaptured.get(table),
    not(s.snapshotRequired.get(table)),
    not(s.snapshotInProgress.get(table)),
    s.connectorWalAvailable.get(table),
    s.sourceQueues.get(table).length() == 0,
    s.connectorCursor.get(table)
      == s.sourcePosition.get(table),
  }

  pure def canonicalV3SourceLockOrder(currentIds, targetIds) = {
    val hasZero = 0.in(currentIds) or 0.in(targetIds)
    val hasOne = 1.in(currentIds) or 1.in(targetIds)
    if (hasZero and hasOne)
      List(0, 1)
    else if (hasZero)
      List(0)
    else if (hasOne)
      List(1)
    else
      List()
  }

  pure def v3SourceLockOrderExact(s) =
    s.durableV3.sourceLockOrder
      == canonicalV3SourceLockOrder(
        s.durableV3.currentSourceIds,
        s.durableV3.targetSourceIds
      )

  pure def v3SourceLocksStrictlyIncrease(s) =
    s.durableV3.sourceLockOrder.indices().forall(index =>
      and {
        s.durableV3.sourceLockOrder.nth(index)
          .in(PHYSICAL_PIPELINE_IDS),
        index == 0
          or s.durableV3.sourceLockOrder.nth(index - 1)
            < s.durableV3.sourceLockOrder.nth(index),
      }
    )

  pure def v3RecoveryAuthorityCurrent(s) = and {
    s.durableV3.operationPresent,
    s.durableV3.recoveryInspectionPresent,
    s.durableV3.recoveryOperationId
      == s.durableV3.operationId,
    s.durableV3.recoveryOwnerEpoch
      == s.durableV3.ownerEpoch,
    s.durableV3.recoveryStateEpoch
      == s.durableV3.stateEpoch,
  }

  // This boolean is environmental evidence supplied by the recovery caller.
  // The package does not derive it from time or from the epoch tuple.
  pure def v3CrossProcessTakeoverAdmissible(s) = and {
    v3RecoveryAuthorityCurrent(s),
    s.durableV3.formerWorkerTerminationEstablished,
    s.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(s),
    v3SourceLocksStrictlyIncrease(s),
    s.durableV3.operationPhase
      != DurableOperationPoisoned,
  }

  pure def v3CompletionReceiptMatches(
    v3,
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = and {
    operationId.in(DURABLE_OPERATION_IDS),
    v3.completionPresent.get(operationId),
    v3.completionKind.get(operationId) == kind,
    v3.completionSourceGeneration.get(operationId)
      == sourceGeneration,
    v3.completionSourceManifestIdentity.get(operationId)
      == sourceManifestIdentity,
    v3.completionSourceIds.get(operationId) == sourceIds,
    v3.completionTargetGeneration.get(operationId)
      == targetGeneration,
    v3.completionTargetManifestIdentity.get(operationId)
      == targetManifestIdentity,
    v3.completionTargetIds.get(operationId) == targetIds,
    v3.completionResult.get(operationId) == result,
  }

  pure def v3OperationShapeOK(v3) =
    if (v3.operationPresent)
      and {
        v3.operationId.in(DURABLE_OPERATION_IDS),
        v3.operationKind != DurableNoOperation,
        v3.operationPhase != DurableNoPhase,
        v3.operationCheckpoint != DurableNoCheckpoint,
        v3.ownerEpoch > 0,
        v3.stateEpoch > 0,
        v3.operationSourceIds.forall(id =>
          id.in(PHYSICAL_PIPELINE_IDS)
        ),
        match v3.operationKind {
          | DurableApply => and {
              v3.operationPhase.in(Set(
                DurableApplying,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableBackendVerified
              )),
            }
          | DurableResnapshot => and {
              v3.operationPhase.in(Set(
                DurableResetting,
                DurableApplying,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableResetVerified,
                DurableBackendVerified
              )),
            }
          | DurableDecommission => and {
              v3.operationPhase.in(Set(
                DurableDecommissioning,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableResetVerified,
                DurableBackendVerified
              )),
            }
          | DurableNoOperation => false
        },
      }
    else
      and {
        v3.operationId == 0,
        v3.operationKind == DurableNoOperation,
        v3.operationPhase == DurableNoPhase,
        v3.operationCheckpoint == DurableNoCheckpoint,
        v3.ownerEpoch == 0,
        v3.stateEpoch == 0,
        v3.operationSourceGeneration == 0,
        v3.operationSourceManifestIdentity == 0,
        v3.operationSourceIds.size() == 0,
      }

  val TypeOK = and {
    state.asyncSystem.databaseWorkerThreads == 0,
    state.asyncSystem.maxFelderaWorkers == 2,
    state.asyncSystem.felderaWorkers >= 0,
    state.asyncSystem.felderaWorkers
      <= state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.poolCapacity == 1,
    state.asyncSystem.controlCheckouts.in(Set(0, 1)),
    state.asyncSystem.controlSession.in(Set(1)),
    state.asyncSystem.lockSession.in(Set(0, 1)),
    state.asyncSystem.ledgerSession.in(Set(0, 1)),
    state.asyncSystem.schemaSession.in(Set(0, 1)),
    state.asyncSystem.preflightSession.in(Set(0, 1)),
    state.asyncSystem.stateReadSession.in(Set(0, 1)),
    state.asyncSystem.felderaMutationDispatches.in(Set(0, 1)),
    state.asyncSystem.maxUnary == 2,
    state.asyncSystem.unaryActive >= 0,
    state.asyncSystem.unaryActive
      <= state.asyncSystem.maxUnary,
    state.asyncSystem.maxSubscriptions == 1,
    state.asyncSystem.subscriptionsActive.in(Set(0, 1)),
    state.asyncSystem.executionPoolLeases >= 0,
    state.asyncSystem.executionPoolLeases <= 1,
    state.durableV3.targetGeneration.in(GENERATIONS),
    state.durableV3.targetGeneration > 0,
    state.durableV3.targetManifestIdentity.in(KEYED_IDENTITIES),
    state.durableV3.targetManifestIdentity > 0,
    state.durableV3.currentSourceIds.forall(id =>
      id.in(PHYSICAL_PIPELINE_IDS)
    ),
    state.durableV3.targetSourceIds.forall(id =>
      id.in(PHYSICAL_PIPELINE_IDS)
    ),
    state.durableV3.targetSourceIds.size() > 0,
    v3OperationShapeOK(state.durableV3),
    state.sourceSchemaVersion.in(Set(0, 1)),
    state.compiledSchemaVersion.in(Set(0, 1)),
    state.desiredCompiledSchemaVersion.in(Set(0, 1)),
    state.validatedSchemaVersion.in(Set(-1, 0, 1)),
    state.committedTxid.in(POSITIONS),
    state.outputSequence.in(SEQUENCES),
    state.desiredGeneration.in(GENERATIONS),
    state.desiredGeneration > 0,
    state.desiredManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.desiredManifestIdentity > 0,
    state.desiredProgramIdentity.in(PROGRAM_IDENTITIES),
    state.desiredProgramIdentity > 0,
    state.desiredNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.submittedNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.validatedGeneration.in(GENERATIONS),
    state.validatedManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.ledgerGeneration.in(GENERATIONS),
    state.ledgerManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.desiredPostgresPhysicalIds.length() > 0,
    state.desiredPostgresPhysicalIds.length()
      <= PHYSICAL_PIPELINE_IDS.size(),
    state.desiredPostgresPhysicalIds.indices().forall(index =>
      state.desiredPostgresPhysicalIds
        .nth(index)
        .in(PHYSICAL_PIPELINE_IDS)
    ),
    state.ledgerPostgresPhysicalIds.length()
      <= PHYSICAL_PIPELINE_IDS.size(),
    state.ledgerPostgresPhysicalIds.indices().forall(index =>
      state.ledgerPostgresPhysicalIds
        .nth(index)
        .in(PHYSICAL_PIPELINE_IDS)
    ),
    state.deployedGeneration.in(GENERATIONS),
    state.deployedManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.deployedProgramIdentity.in(PROGRAM_IDENTITIES),
    state.deployedExecutableContentIdentity
      .in(PROGRAM_IDENTITIES),
    state.deployedNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.deployedBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.deployedBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.ledgerBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.ledgerBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.pendingLedgerGeneration.in(GENERATIONS),
    state.pendingLedgerManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.pendingProgramIdentity.in(PROGRAM_IDENTITIES),
    state.pendingBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.pendingBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.sourceContractGenerationFloor.in(GENERATIONS),
    state.controlObservationRevision.in(POSITIONS),
    state.controlObservationRevision >= 0,
    state.controlLiveValidationRevision.in(POSITIONS),
    state.ledgerOwnershipTableId.in(Set(0, 1, 2)),
    state.inspectionReaderOwnershipTableId.in(Set(0, 1, 2)),
    state.planObservedRevision.in(POSITIONS),
    state.inspectionObservedRevision.in(POSITIONS),
    state.applyRevalidationObservedRevision.in(POSITIONS),
    runtimeIdentityOK(state.runtimeIdentity),
    runtimeIdentityOK(state.observedRuntimeIdentity),
    runtimeIdentityOK(state.validatedRuntimeIdentity),
    runtimeIdentityOK(state.ledgerRuntimeIdentity),
    runtimeIdentityOK(state.deployedRuntimeIdentity),

    state.controlDurableGeneration.in(GENERATIONS),
    state.controlTargetGeneration.in(GENERATIONS),
    state.controlTargetGeneration > 0,
    state.controlDurableManifestIdentity.in(KEYED_IDENTITIES),
    state.controlPriorProgramIdentity.in(KEYED_IDENTITIES),
    state.controlTargetManifestIdentity.in(KEYED_IDENTITIES),
    state.controlTargetManifestIdentity > 0,
    state.controlTargetProgramIdentity.in(KEYED_IDENTITIES),
    state.controlTargetProgramIdentity > 0,
    state.controlBackendExecutableContentIdentity
      .in(KEYED_IDENTITIES),
    state.controlBackendNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.controlDurableBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlDurableBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.controlBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.controlCausalPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlCausalCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.physicalOwner.keys() == PHYSICAL_PIPELINE_IDS,
    state.controlPriorPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.controlTargetPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.connectorSlotsPresent.keys()
      == PHYSICAL_PIPELINE_IDS,
    state.connectorRowsPresent.keys()
      == PHYSICAL_PIPELINE_IDS,
    state.tokenPriorGeneration.in(GENERATIONS),
    state.tokenPriorManifestIdentity.in(KEYED_IDENTITIES),
    state.tokenPriorProgramIdentity.in(KEYED_IDENTITIES),
    state.tokenPriorCompiledProgramIdentity
      .in(KEYED_IDENTITIES),
    state.tokenPriorPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.tokenTargetGeneration.in(GENERATIONS),
    state.tokenTargetManifestIdentity.in(KEYED_IDENTITIES),
    state.tokenTargetProgramIdentity.in(KEYED_IDENTITIES),
    state.tokenTargetPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.sharedReadLeases >= 0,
    state.sharedReadLeases <= MAX_SHARED_READ_LEASES,
    state.lastPreparedReadGeneration.in(GENERATIONS),
    state.subscriptionReadExpectedGeneration.in(GENERATIONS),
    state.preparedDataCallbackExpectedGeneration.in(GENERATIONS),
    state.upstreamSenderOwner.in(Set(-1, 0, 1)),
    state.upstreamSenderMaxBatches.in(UPSTREAM_BATCH_LIMITS),
    state.upstreamSenderBatches.in(UPSTREAM_BATCH_LIMITS),

    state.postgresIdentityObservable.keys() == TABLES,
    state.manifestPostgresIdentity.keys() == TABLES,
    state.observedPostgresIdentity.keys() == TABLES,
    TABLES.forall(table => and {
      postgresObservedIdentityOK(
        state.manifestPostgresIdentity.get(table)
      ),
      postgresObservedIdentityOK(
        state.observedPostgresIdentity.get(table)
      ),
    }),
    state.replicaIdentityFull.keys() == TABLES,
    state.dedicatedPublication.keys() == TABLES,
    state.truncateGuardInstalled.keys() == TABLES,

    state.txOpen.keys() == CLIENTS,
    state.txFailed.keys() == CLIENTS,
    state.txStaged.keys() == CLIENTS,
    state.sourcePosition.keys() == TABLES,
    state.sourceQueues.keys() == TABLES,
    state.connectorCursor.keys() == TABLES,
    state.connectorWalAvailable.keys() == TABLES,
    state.snapshotRequired.keys() == TABLES,
    state.snapshotInProgress.keys() == TABLES,
    state.snapshotCaptured.keys() == TABLES,
    state.snapshotBoundary.keys() == TABLES,
    state.snapshotImage.keys() == TABLES,
    state.hasLastApplied.keys() == TABLES,
    state.lastApplied.keys() == TABLES,

    state.subscriberActive.keys() == SUBSCRIBERS,
    state.subscriberEnding.keys() == SUBSCRIBERS,
    state.subscriberMode.keys() == SUBSCRIBERS,
    state.subscriberSurface.keys() == SUBSCRIBERS,
    state.subscriberNeedsResync.keys() == SUBSCRIBERS,
    state.subscriberCursor.keys() == SUBSCRIBERS,
    state.subscriberQueues.keys() == SUBSCRIBERS,

    state.queryOK.keys() == CLIENTS,
    state.queryCustomerCursor.keys() == CLIENTS,
    state.queryOrderCursor.keys() == CLIENTS,
    state.queryTotals.keys() == CLIENTS,
    state.queryAfterKey.keys() == CLIENTS,
    state.queryKeys.keys() == CLIENTS,
    state.queryLookaheadKeys.keys() == CLIENTS,
    state.queryDuplicateViewKeyObserved.keys() == CLIENTS,
    state.queryDuplicateViewKeyRejected.keys() == CLIENTS,

    databaseShapeOK(state.pg),
    databaseShapeOK(state.engine),
    TABLES.forall(table =>
      databaseShapeOK(state.snapshotImage.get(table))
    ),
    state.viewTotals.keys() == GROUPS,
    CLIENTS.forall(client =>
      and {
        state.queryTotals.get(client).keys() == GROUPS,
        state.queryAfterKey.get(client).in(
          QUERY_AFTER_KEYS
        ),
      }
    ),
  }

  val asyncArchitectureInvariant = and {
    state.asyncSystem.connectableAdmitted.implies(and {
      state.asyncSystem.executionPoolOwnership
        == ExecutionPoolApplicationOwned,
      state.asyncSystem.executionPoolLifecycle
        == ExecutionPoolOpen,
      state.asyncSystem.executionPoolLeases == 1,
    }),
    (state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied).implies(and {
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.executionPoolLeases == 0,
      }),
    (state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolClosed).implies(and {
        state.asyncSystem.executionPoolLeases == 0,
        not(state.asyncSystem.observationWorkerActive),
        not(state.asyncSystem.observationPermitHeld),
        state.asyncSystem.felderaWorkers == 0,
      }),
    not(state.asyncSystem.preparedFacadeClosedPool),
    state.asyncSystem.observationWorkerActive
      .implies(and {
        state.asyncSystem.observationPermitHeld,
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolApplicationOwned,
        state.asyncSystem.executionPoolLifecycle
          == ExecutionPoolOpen,
      }),
    state.asyncSystem.observationDeadlineExpired.implies(
      state.asyncSystem.observationCallerReturned
    ),
    and {
      state.asyncSystem.observationCallerReturned,
      state.asyncSystem.observationWorkerActive,
    }.implies(
      state.asyncSystem.observationPermitHeld
    ),
    state.asyncSystem.observationWorkerCompleted.implies(and {
      not(state.asyncSystem.observationWorkerActive),
      not(state.asyncSystem.observationPermitHeld),
    }),
    state.asyncSystem.databaseWorkerThreads == 0,
    state.asyncSystem.felderaWorkers
      <= state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.connectableAdmitted.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      not(state.asyncSystem.callerTransactionPresent),
      not(state.asyncSystem.callerTransactionRejected),
    }),
    and {
      state.asyncSystem.connectableOwnership
        == BorrowedAsyncConnection,
      state.asyncSystem.callerTransactionPresent,
    }.implies(and {
      state.asyncSystem.callerTransactionRejected,
      not(state.asyncSystem.connectableAdmitted),
      not(state.asyncSystem.advisoryLockHeld),
      state.asyncSystem.felderaMutationDispatches == 0,
    }),
    state.asyncSystem.connectableOwnership
      .in(Set(BorrowedAsyncEngine, BorrowedAsyncConnection))
      .implies(
        not(state.asyncSystem.connectableClosedByWrapper)
      ),
    state.asyncSystem.advisoryLockHeld.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      state.asyncSystem.connectableAdmitted,
      state.asyncSystem.controlCheckouts == 1,
      state.asyncSystem.implicitTransactionOpen,
      not(state.asyncSystem.implicitTransactionCleaned),
      state.asyncSystem.phase.in(Set(
        AsyncFencedPreflight,
        AsyncFelderaDispatched,
        AsyncPostVerify,
        AsyncLedgerFinalize,
        AsyncUnlockCleanup
      )),
    }),
    not(state.asyncSystem.advisoryLockHeld).implies(and {
      state.asyncSystem.controlCheckouts == 0,
      not(state.asyncSystem.implicitTransactionOpen),
      state.asyncSystem.implicitTransactionCleaned,
    }),
    and {
      state.asyncSystem.sameConnectable,
      state.asyncSystem.advisoryLockHeld,
    }.implies(and {
      state.asyncSystem.lockSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.ledgerSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.schemaSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.preflightSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.stateReadSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.controlCheckouts
        <= state.asyncSystem.poolCapacity,
      not(state.asyncSystem.poolDeadlocked),
    }),
    state.asyncSystem.secondCheckoutRejected.implies(and {
      state.asyncSystem.sameConnectable,
      not(state.asyncSystem.poolDeadlocked),
    }),
    (state.asyncSystem.felderaWorkers > 0).implies(and {
      state.asyncSystem.felderaWorkerDispatched,
      not(state.asyncSystem.felderaWorkerCompleted),
      state.asyncSystem.phase == AsyncFelderaDispatched,
    }),
    state.asyncSystem.felderaWorkerCompleted.implies(
      state.asyncSystem.felderaWorkers == 0
    ),
    state.asyncSystem.cancellationAfterAcquire.implies(
      state.asyncSystem.cancellationRequested
    ),
    and {
      state.asyncSystem.cancellationAfterAcquire,
      not(state.asyncSystem.unlockCompleted),
    }.implies(
      not(state.asyncSystem.cancellationSurfaced)
    ),
    and {
      state.asyncSystem.cancellationAfterAcquire,
      state.asyncSystem.cancellationSurfaced,
    }.implies(and {
      state.asyncSystem.felderaWorkerDispatched,
      state.asyncSystem.felderaWorkerCompleted,
      state.asyncSystem.postVerificationCompleted,
      state.asyncSystem.ledgerFinalized,
      state.asyncSystem.unlockCompleted,
      not(state.asyncSystem.advisoryLockHeld),
      not(state.asyncSystem.implicitTransactionOpen),
      state.asyncSystem.felderaWorkers == 0,
    }),
    state.asyncSystem.externalMutationUncertain.implies(and {
      state.asyncSystem.felderaWorkerCompleted,
      state.asyncSystem.felderaMutationDispatches == 1,
    }),
    state.asyncSystem.reconciliationCompleted.implies(and {
      state.asyncSystem.externalMutationUncertain,
      state.asyncSystem.unlockCompleted,
      state.asyncSystem.felderaMutationDispatches == 1,
      not(state.asyncSystem.advisoryLockHeld),
    }),
  }

  val asyncServiceLifecycleInvariant = and {
    (state.asyncSystem.serviceLifecycle == ServiceOpen)
      .implies(and {
        not(state.asyncSystem.serviceCloseRequested),
        not(state.asyncSystem.newAdmissionRejected),
        not(state.asyncSystem.subscriptionStopSignalled),
        not(state.asyncSystem.drainTimedOut),
      }),
    (state.asyncSystem.serviceLifecycle == ServiceDraining)
      .implies(state.asyncSystem.newAdmissionRejected),
    (state.asyncSystem.serviceLifecycle == ServiceClosed)
      .implies(and {
        state.asyncSystem.serviceCloseRequested,
        state.asyncSystem.newAdmissionRejected,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.unaryActive == 0,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
      }),
    state.asyncSystem.drainTimedOut.implies(
      state.asyncSystem.serviceLifecycle == ServiceDraining
    ),
    (state.asyncSystem.subscriptionsActive > 0).implies(
      state.asyncSystem.subscriptionWorkerActive
    ),
    (state.asyncSystem.subscriptionsActive == 0).implies(
      not(state.asyncSystem.subscriptionWorkerActive)
    ),
    (state.asyncSystem.subscriptionBoundary
      == SubscriptionConsumerSuspendedYield).implies(and {
        state.asyncSystem.subscriptionsActive == 1,
        state.asyncSystem.subscriptionWorkerActive,
      }),
    state.asyncSystem.subscriptionStopSignalled.implies(
      state.asyncSystem.serviceLifecycle
        .in(Set(ServiceDraining, ServiceClosed))
    ),
  }

  val fastApiAsyncInvariant = and {
    state.asyncSystem.fastApiAsyncProviderAwaited.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      not(state.asyncSystem.fastApiProviderWorkerUsed),
    }),
    state.asyncSystem.lifespanPhase
      .in(Set(LifespanClosing, LifespanExited))
      .implies(state.asyncSystem.serviceCloseRequested),
    and {
      state.asyncSystem.lifespanPrimaryError,
      state.asyncSystem.lifespanCloseError,
    }.implies(
      state.asyncSystem.lifespanPrimaryErrorPreserved
    ),
    and {
      state.asyncSystem.lifespanPhase == LifespanExited,
      not(state.asyncSystem.lifespanCloseError),
    }.implies(
      state.asyncSystem.serviceLifecycle == ServiceClosed
    ),
  }

  val transactionInvariant =
    CLIENTS.forall(client => and {
      state.txStaged.get(client).length()
        <= MAX_TX_CHANGES,
      state.txStaged.get(client).indices().forall(index =>
        changeShapeOK(state.txStaged.get(client).nth(index))
      ),
      state.txFailed.get(client)
        .implies(state.txOpen.get(client)),
      not(state.txOpen.get(client)).implies(and {
        not(state.txFailed.get(client)),
        state.txStaged.get(client).length() == 0,
      }),
    })

  val connectorInvariant =
    TABLES.forall(table => {
      val queue = state.sourceQueues.get(table)
      and {
        state.sourcePosition.get(table).in(POSITIONS),
        state.connectorCursor.get(table).in(POSITIONS),
        state.snapshotBoundary.get(table).in(POSITIONS),
        state.connectorCursor.get(table)
          <= state.sourcePosition.get(table),
        state.snapshotInProgress.get(table)
          .implies(state.connectorWalAvailable.get(table)),
        state.snapshotRequired.get(table)
          .implies(not(state.snapshotCaptured.get(table))),
        queue.length() <= MAX_SOURCE_QUEUE,
        sourcePositionsStrictlyIncrease(queue),
        queue.indices().forall(index => and {
          sourceBatchOK(queue.nth(index)),
          queue.nth(index).table == table,
          queue.nth(index).position
            <= state.sourcePosition.get(table),
        }),
        not(state.hasLastApplied.get(table))
          or sourceBatchOK(state.lastApplied.get(table)),
        not(state.hasLastApplied.get(table))
          or state.lastApplied.get(table).table == table,
        not(state.hasLastApplied.get(table))
          or state.lastApplied.get(table).position
            <= state.connectorCursor.get(table),
      }
    })

  val viewInvariant = and {
    postgresConstraintsOK(state.pg),
    databaseDomainOK(state.engine),
    state.viewTotals == evaluateView(state.engine),
    GROUPS.forall(group =>
      state.viewTotals.get(group) >= 0
    ),
  }

  // Admission is metadata-only until compileDeploy. A completed validation is
  // bound to one immutable runtime/schema/generation/manifest tuple. Any CDC,
  // strict PostgreSQL preflight, state-store DDL, or alpha failure prevents
  // deployment enablement.
  val runtimeAdmissionInvariant = and {
    not(state.runtimeIdentityBound).implies(and {
      state.programValidation == ValidationNotRun,
      not(state.deploymentEnabled),
    }),
    (state.programValidation != ValidationNotRun)
      .implies(and {
        state.runtimeIdentityBound,
        state.programValidation == expectedValidation(state),
        state.runtimeQualificationReason
          == expectedRuntimeQualification(state),
        state.validatedRuntimeIdentity == state.runtimeIdentity,
        state.validatedSchemaVersion == state.sourceSchemaVersion,
        state.validatedGeneration == state.desiredGeneration,
        state.validatedManifestIdentity
          == state.desiredManifestIdentity,
      }),
    (state.programValidation == ValidationPassed)
      .implies(validationCanPass(state)),
    state.deploymentEnabled.implies(and {
      state.deployed,
      deploymentAdmitted(state),
      pinnedRuntimeConfigurationExact(state),
      not(state.generationResnapshotRequired)
        or state.generationResnapshotAcknowledged,
      compiledDeploymentContractAdmissible(state),
      nativeCdcPrerequisites(state),
      state.runtimeQualificationReason
        == QualificationQualified,
      state.preflightEvidenceBound,
      state.preflightRevalidated,
    }),
    (state.nativeCdcCapability == CdcUnknown)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcAuthFailed)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcUnsupported)
      .implies(not(state.deploymentEnabled)),
    state.runtimeQualificationReason.in(Set(
      QualificationKnownBroken,
      QualificationUnqualifiedRuntime,
      QualificationUnknownRuntime,
      QualificationProbeFailed,
      QualificationIdentityMismatch
    )).implies(not(state.deploymentEnabled)),
    state.deploymentEnabled.implies(and {
      state.runtimeQualificationReason
        == QualificationQualified,
      runtimeQualificationAdmits(state),
    }),
    pinnedCapabilityObservationOK(
      state.observedRuntimeIdentity,
      state.nativeCdcCapability
    ),
    not(strictPostgresPreflightAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(stateStoreAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(state.preflightEvidenceBound)
      .implies(not(state.deploymentEnabled)),
    not(compiledDeploymentContractAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(deploymentEnvironmentOverridesAbsent(state))
      .implies(not(state.deploymentEnabled)),
  }

  // This invariant is intentionally specific to the production PgViewKit
  // init/step relation. No production transition can replace the empty alpha
  // registry with the formal future fixture, so probe success alone can never
  // produce validation or deployment admission.
  val alphaFailClosedQualificationInvariant = and {
    ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
    state.runtimeQualificationRegistry
      == AlphaEmptyQualificationRegistry,
    not(runtimeQualificationAdmits(state)),
    not(deploymentAdmitted(state)),
    not(admittedDeployment(state)),
    not(state.deploymentEnabled),
  }

  val generationLedgerInvariant = and {
    (state.ledgerGeneration == 0).implies(and {
      state.ledgerManifestIdentity == 0,
      state.ledgerBackendPipelineUuid == 0,
      state.ledgerBackendCoreVersion == 0,
      not(state.ledgerBackendIdentityTrusted),
    }),
    (state.ledgerGeneration > 0).implies(
      state.ledgerManifestIdentity > 0
    ),
    state.ledgerBackendIdentityTrusted.implies(and {
      state.ledgerGeneration > 0,
      state.ledgerBackendPipelineUuid > 0,
      state.ledgerBackendCoreVersion > 0,
    }),
    not(state.ledgerBackendIdentityTrusted).implies(
      not(state.deploymentEnabled)
    ),
    not(state.ledgerLockHeld).implies(and {
      not(state.backendApplySucceeded),
      state.pendingLedgerGeneration == 0,
      state.pendingLedgerManifestIdentity == 0,
      state.pendingProgramIdentity == 0,
      state.pendingBackendPipelineUuid == 0,
      state.pendingBackendCoreVersion == 0,
      not(state.pendingBackendResponseCausal),
    }),
    state.ledgerLockHeld.implies(and {
      state.preflightRevalidated,
      state.pendingLedgerGeneration
        > state.ledgerGeneration,
      state.pendingLedgerManifestIdentity > 0,
      state.pendingProgramIdentity > 0,
      not(state.deploymentEnabled),
    }),
    state.backendApplySucceeded.implies(and {
      state.ledgerLockHeld,
      state.deployed,
      state.status == Provisioning,
      state.pendingBackendResponseCausal,
      state.pendingBackendPipelineUuid > 0,
      state.pendingBackendCoreVersion > 0,
      state.deployedGeneration
        == state.pendingLedgerGeneration,
      state.deployedManifestIdentity
        == state.pendingLedgerManifestIdentity,
      state.deployedProgramIdentity
        == state.pendingProgramIdentity,
      state.deployedBackendPipelineUuid
        == state.pendingBackendPipelineUuid,
      state.deployedBackendCoreVersion
        == state.pendingBackendCoreVersion,
      deployedRuntimeConfigurationExact(state),
    }),
    state.deploymentEnabled.implies(and {
      not(state.ledgerLockHeld),
      state.deployed,
      state.ledgerGeneration > 0,
      state.deployedGeneration == state.ledgerGeneration,
      state.deployedManifestIdentity
        == state.ledgerManifestIdentity,
      state.deployedRuntimeIdentity
        == state.ledgerRuntimeIdentity,
      state.deployedProgramIdentity
        == state.desiredProgramIdentity,
    }),
    and {
      state.deploymentEnabled,
      state.programValidation == ValidationPassed,
    }.implies(and {
      state.deployedGeneration == state.desiredGeneration,
      state.deployedManifestIdentity
        == state.desiredManifestIdentity,
      state.deployedProgramIdentity == state.desiredProgramIdentity,
      state.deployedRuntimeIdentity == state.runtimeIdentity,
    }),
  }

  val durableControlV3Invariant = {
    val v3 = state.durableV3
    and {
      v3.revisionGenerations.length()
        == v3.revisionManifestIdentities.length(),
      v3.completionPresent.keys() == DURABLE_OPERATION_IDS,
      v3.completionKind.keys() == DURABLE_OPERATION_IDS,
      v3.completionSourceGeneration.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionSourceManifestIdentity.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionSourceIds.keys() == DURABLE_OPERATION_IDS,
      v3.completionTargetGeneration.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionTargetManifestIdentity.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionTargetIds.keys() == DURABLE_OPERATION_IDS,
      v3.completionResult.keys() == DURABLE_OPERATION_IDS,
      DURABLE_OPERATION_IDS.forall(operationId =>
        if (v3.completionPresent.get(operationId))
          and {
            v3.completionKind.get(operationId).in(Set(
              DurableApply,
              DurableResnapshot,
              DurableDecommission
            )),
            v3.completionSourceGeneration.get(operationId)
              .in(GENERATIONS),
            v3.completionSourceManifestIdentity.get(operationId)
              .in(KEYED_IDENTITIES),
            v3.completionSourceIds.get(operationId)
              .forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
            v3.completionTargetGeneration.get(operationId)
              .in(GENERATIONS),
            v3.completionTargetGeneration.get(operationId) > 0,
            v3.completionTargetManifestIdentity.get(operationId)
              .in(KEYED_IDENTITIES),
            v3.completionTargetManifestIdentity.get(operationId) > 0,
            v3.completionTargetIds.get(operationId)
              .forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
            (v3.completionKind.get(operationId)
              == DurableDecommission)
              == (v3.completionResult.get(operationId)
                == DurableTombstoneCompletion),
            (v3.completionKind.get(operationId)
              != DurableDecommission)
              == (v3.completionResult.get(operationId)
                == DurableServingCompletion),
          }
        else
          and {
            v3.completionKind.get(operationId)
              == DurableNoOperation,
            v3.completionSourceGeneration.get(operationId) == 0,
            v3.completionSourceManifestIdentity.get(operationId) == 0,
            v3.completionSourceIds.get(operationId).size() == 0,
            v3.completionTargetGeneration.get(operationId) == 0,
            v3.completionTargetManifestIdentity.get(operationId) == 0,
            v3.completionTargetIds.get(operationId).size() == 0,
            v3.completionResult.get(operationId)
              == DurableNoCompletion,
          }
      ),
      v3.revisionGenerations.indices().forall(index => and {
        v3.revisionGenerations.nth(index).in(GENERATIONS),
        v3.revisionGenerations.nth(index) > 0,
        v3.revisionManifestIdentities.nth(index)
          .in(KEYED_IDENTITIES),
        v3.revisionManifestIdentities.nth(index) > 0,
        index == 0
          or and {
            v3.revisionGenerations.nth(index - 1)
              <= v3.revisionGenerations.nth(index),
            (v3.revisionGenerations.nth(index - 1)
              == v3.revisionGenerations.nth(index))
              .implies(
                v3.revisionManifestIdentities.nth(index - 1)
                  == v3.revisionManifestIdentities.nth(index)
              ),
          },
      }),
      v3OperationShapeOK(v3),
      v3.formerWorkerTerminationEstablished.implies(and {
        v3.operationPresent,
        v3.recoveryInspectionPresent,
      }),
      not(v3.operationPresent).implies(
        not(v3.formerWorkerTerminationEstablished)
      ),
      (v3.headState == HeadAbsent).implies(and {
        v3.revisionGenerations.length() == 0,
        v3.headGeneration == 0,
        v3.headManifestIdentity == 0,
        v3.currentSourceIds.size() == 0,
      }),
      (v3.headState == HeadServing).implies(and {
        not(v3.operationPresent),
        v3.revisionGenerations.length() > 0,
        v3.headGeneration
          == v3.revisionGenerations.nth(
            v3.revisionGenerations.length() - 1
          ),
        v3.headManifestIdentity
          == v3.revisionManifestIdentities.nth(
            v3.revisionManifestIdentities.length() - 1
          ),
      }),
      (v3.headState == HeadPoisoned).implies(
        v3.operationPresent
      ),
      (v3.headState == HeadTombstoned).implies(and {
        not(v3.operationPresent),
        v3.currentSourceIds.size() == 0,
        v3.revisionGenerations.length() > 0,
      }),
      v3.operationPresent.implies(
        v3.headState == HeadPoisoned
      ),
      (v3.operationCheckpoint == DurableResetVerified)
        .implies(and {
          v3.operationKind.in(Set(
            DurableResnapshot,
            DurableDecommission
          )),
          v3.headState == HeadPoisoned,
        }),
      (v3.operationCheckpoint == DurableBackendVerified)
        .implies(v3.headState == HeadPoisoned),
      v3.sourceLocksHeld.implies(and {
        v3SourceLockOrderExact(state),
        v3SourceLocksStrictlyIncrease(state),
      }),
      v3.readAdmitted.implies(and {
        v3.readAttempted,
        v3.headState == HeadServing,
        not(v3.operationPresent),
        v3.sourceContinuity == NoLossDetected,
      }),
      (v3.structuralReadiness == StructuralReady)
        .implies(and {
          v3.structuralEvidenceCurrent,
          v3.structuralCatalogMatches,
          v3.headState == HeadServing,
          not(v3.operationPresent),
          v3.sourceContinuity == NoLossDetected,
          v3.structuralEvidenceGeneration
            == v3.headGeneration,
          v3.structuralEvidenceManifestIdentity
            == v3.headManifestIdentity,
        }),
      not(v3.authenticatedSourceFrontier),
      v3.freshnessReadiness == FreshnessUnknown,
    }
  }

  val vNextControlInvariant = and {
    durableControlV3Invariant,
    not(state.rawCompilerHashPersisted),
    not(
      state.exclusiveMutationLease
        and state.sharedReadLeases > 0
    ),
    not(state.exclusiveMutationLease).implies(
      state.controlLiveValidationRevision == -1
    ),
    state.controlTargetPhysicalIds.size() > 0,
    (state.controlDurableGeneration == 0).implies(and {
      state.controlDurableManifestIdentity == 0,
      state.controlPriorProgramIdentity == 0,
      state.controlDurableBackendPipelineUuid == 0,
      state.controlDurableBackendCoreVersion == 0,
      not(state.controlDurableBackendIdentityTrusted),
      state.controlPriorPhysicalIds.size() == 0,
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        state.physicalOwner.get(pipelineId)
          != PhysicalOwnedByCurrent
      ),
    }),
    and {
      state.controlDurableGeneration > 0,
      not(state.pipelineNameTombstoned),
    }.implies(and {
      state.controlDurableManifestIdentity > 0,
      state.controlPriorProgramIdentity > 0,
      state.controlPriorPhysicalIds.size() > 0,
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        (state.physicalOwner.get(pipelineId)
          == PhysicalOwnedByCurrent)
          == pipelineId.in(state.controlPriorPhysicalIds)
      ),
    }),
    state.controlDurableBackendIdentityTrusted.implies(and {
      state.controlDurableGeneration > 0,
      state.controlDurableBackendPipelineUuid > 0,
      state.controlDurableBackendCoreVersion > 0,
    }),
    and {
      state.controlDurableGeneration > 0,
      not(state.controlDurableBackendIdentityTrusted),
    }.implies(and {
      state.controlDurableBackendPipelineUuid == 0,
      state.controlDurableBackendCoreVersion == 0,
      not(state.lastPreparedReadAdmitted),
    }),
    state.pipelineNameTombstoned.implies(and {
      state.controlDurableGeneration > 0,
      state.controlBackendIdentity == ControlBackendMissing,
      not(state.controlBackendRunning),
      not(state.controlBackendPaused),
      state.controlPriorPhysicalIds.size() == 0,
      not(state.resnapshotTokenPresent),
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        state.physicalOwner.get(pipelineId)
          != PhysicalOwnedByCurrent
      ),
    }),
    state.decommissionCommitOutcomeUncertain.implies(and {
      state.pipelineNameTombstoned,
      state.controlBackendIdentity == ControlBackendMissing,
      state.controlPriorPhysicalIds.size() == 0,
      not(state.decommissionRetryObservedCommittedTombstone),
    }),
    state.decommissionRetryObservedCommittedTombstone.implies(and {
      state.pipelineNameTombstoned,
      state.controlBackendIdentity == ControlBackendMissing,
      state.controlPriorPhysicalIds.size() == 0,
      not(state.decommissionCommitOutcomeUncertain),
    }),
    state.controlBackendRunning.implies(and {
      state.controlBackendIdentity == ControlBackendPrior,
      state.controlDurableGeneration > 0,
      state.controlPriorPhysicalIds.exists(pipelineId => or {
        state.connectorSlotsPresent.get(pipelineId),
        state.connectorRowsPresent.get(pipelineId),
      }),
    }),
    state.controlBackendPaused.implies(and {
      state.controlBackendIdentity == ControlBackendPrior,
      state.controlDurableGeneration > 0,
      state.controlPriorPhysicalIds.exists(pipelineId => or {
        state.connectorSlotsPresent.get(pipelineId),
        state.connectorRowsPresent.get(pipelineId),
      }),
    }),
    not(
      state.controlBackendRunning
        and state.controlBackendPaused
    ),
    (state.controlBackendIdentity == ControlBackendMissing)
      .implies(and {
        not(state.controlBackendRunning),
        not(state.controlBackendPaused),
        state.controlBackendExecutableContentIdentity == 0,
        not(state.controlBackendExecutableObservationAtomic),
        state.controlBackendNormalizedRuntimeConfigIdentity == 0,
        state.controlBackendPipelineUuid == 0,
        state.controlBackendCoreVersion == 0,
      }),
    (state.controlBackendIdentity == ControlBackendTarget)
      .implies(and {
        controlBackendExecutableMatchesClassifiedIdentity(state),
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
      }),
    state.controlDeployResponseCausal.implies(and {
      state.controlDesiredBodyCausallyReasserted,
      state.controlCausalPipelineUuid > 0,
      state.controlCausalCoreVersion > 0,
      state.controlBackendIdentity == ControlBackendTarget,
      state.controlBackendPipelineUuid
        == state.controlCausalPipelineUuid,
      state.controlBackendCoreVersion
        == state.controlCausalCoreVersion,
    }),
    state.controlStartResponseUncertain.implies(and {
      state.controlStartMutationIssued,
      controlBackendAtRequestedStartState(state),
      not(state.controlStartRetryRecovered),
    }),
    state.controlStartRetryRecovered.implies(and {
      state.controlStartMutationIssued,
      controlBackendAtRequestedStartState(state),
      not(state.controlStartResponseUncertain),
    }),
    and {
      state.resnapshotTokenPresent,
      state.resnapshotTokenAuthenticationValid,
      state.tokenPriorProgramRevalidated,
    }.implies(resnapshotTokenWellFormed(state)),
    not(state.resnapshotTokenPresent).implies(and {
      state.tokenPriorGeneration == 0,
      state.tokenPriorManifestIdentity == 0,
      state.tokenPriorProgramIdentity == 0,
      state.tokenPriorPhysicalIds.size() == 0,
      state.tokenTargetGeneration == 0,
      state.tokenTargetManifestIdentity == 0,
      state.tokenTargetProgramIdentity == 0,
      state.tokenTargetPhysicalIds.size() == 0,
    }),
    state.resetMayBePartial.implies(and {
      not(state.verifiedResetCompleted),
      not(state.resnapshotTokenPresent),
      state.controlPriorPhysicalIds.exists(pipelineId =>
        state.connectorRowsPresent.get(pipelineId)
      ),
    }),
    state.lastPreparedReadAdmitted.implies(and {
      state.lastPreparedReadGeneration
        == state.controlDurableGeneration,
      not(state.pipelineNameTombstoned),
      state.controlBackendExecutableObservationAtomic,
      state.controlBackendExecutableContentIdentity
        == state.controlPriorProgramIdentity,
      controlBackendIdentityMatchesDurable(state),
    }),
    state.lastPreparedReadUsedLockSession
      == and {
        state.lastPreparedReadAdmitted,
        state.sharedLockLedgerSameConnectable,
      },
    not(state.subscriptionReadOwnsSharedLease),
    not(
      state.subscriptionReadBatchDelivered
        and state.subscriptionReadBatchDiscarded
    ),
    state.subscriptionReadInFlight.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadBatchBuffered),
    }),
    state.subscriptionReadBatchDelivered.implies(and {
      state.subscriptionReadPreProbeExact,
      state.subscriptionReadPostProbeExact,
    }),
    state.subscriptionReadBatchDiscarded.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
    }),
    not(
      state.preparedDataCallbackResultDelivered
        and state.preparedDataCallbackResultDiscarded
    ),
    state.preparedDataCallbackResultDelivered.implies(
      state.preparedDataCallbackPostProbeExact
    ),
    state.preparedDataCallbackResultDiscarded.implies(
      not(state.preparedDataCallbackPostProbeExact)
    ),
    not(state.deployed).implies(and {
      state.deployedExecutableContentIdentity == 0,
      not(state.deployedExecutableObservationAtomic),
    }),
  }

  // A deployed tag is never sufficient for admission. One selector=all read
  // supplies content, the full normalized runtime root, immutable UUID, and
  // core version. Exact runtime-root and UUID/version equality are separate
  // obligations so mutate/restore and delete/recreate cannot create ABA.
  val backendExecutableInvariant = and {
    not(state.deployed).implies(and {
      state.deployedExecutableContentIdentity == 0,
      not(state.deployedExecutableObservationAtomic),
      state.deployedNormalizedRuntimeConfigIdentity == 0,
      state.deployedBackendPipelineUuid == 0,
      state.deployedBackendCoreVersion == 0,
    }),
    state.backendApplySucceeded.implies(and {
      state.deployedExecutableObservationAtomic,
      state.deployedExecutableContentIdentity
        == state.pendingProgramIdentity,
      deployedRuntimeConfigurationExact(state),
      state.pendingBackendResponseCausal,
      state.deployedBackendPipelineUuid
        == state.pendingBackendPipelineUuid,
      state.deployedBackendCoreVersion
        == state.pendingBackendCoreVersion,
    }),
  }

  val subscriptionReadInvariant = and {
    not(state.subscriptionReadOwnsSharedLease),
    not(
      state.subscriptionReadBatchDelivered
        and state.subscriptionReadBatchDiscarded
    ),
    state.subscriptionReadInFlight.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadBatchBuffered),
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchDelivered),
      not(state.subscriptionReadBatchDiscarded),
    }),
    state.subscriptionReadBatchBuffered.implies(and {
      not(state.subscriptionReadInFlight),
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchDelivered),
      not(state.subscriptionReadBatchDiscarded),
    }),
    state.subscriptionReadPostProbeExact.implies(
      state.subscriptionReadPreProbeExact
    ),
    state.subscriptionReadBatchDelivered.implies(and {
      state.subscriptionReadPreProbeExact,
      state.subscriptionReadPostProbeExact,
      not(state.subscriptionReadBatchBuffered),
    }),
    state.subscriptionReadBatchDiscarded.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchBuffered),
    }),
    or {
      not(state.subscriptionReadPreProbeExact),
      state.subscriptionReadExpectedGeneration > 0,
    },
    not(
      state.preparedDataCallbackResultDelivered
        and state.preparedDataCallbackResultDiscarded
    ),
    state.preparedDataCallbackResultBuffered.implies(and {
      state.preparedDataCallbackExpectedGeneration > 0,
      not(state.preparedDataCallbackPostProbeExact),
      not(state.preparedDataCallbackResultDelivered),
      not(state.preparedDataCallbackResultDiscarded),
    }),
    state.preparedDataCallbackResultDelivered.implies(and {
      state.preparedDataCallbackPostProbeExact,
      not(state.preparedDataCallbackResultBuffered),
    }),
    state.preparedDataCallbackResultDiscarded.implies(and {
      not(state.preparedDataCallbackPostProbeExact),
      not(state.preparedDataCallbackResultBuffered),
    }),
  }

  val planningInspectionInvariant = and {
    state.generationResnapshotRequired
      == (state.desiredGeneration > 1),
    state.inspectionReaderOwnershipTableId
      == state.ledgerOwnershipTableId,
    state.planCompleted.implies(and {
      state.planMutationFree,
      not(state.planExecutedSetupDdl),
      state.planObservedRevision >= 0,
      state.planResnapshotBlocked
        == and {
          state.generationResnapshotRequired,
          not(state.generationResnapshotAcknowledged),
        },
    }),
    state.planResnapshotBlocked.implies(
      state.planCompleted
    ),
    state.inspectionCompleted.implies(and {
      state.inspectionMutationFree,
      not(state.inspectionAuthoritative),
      state.inspectionObservedRevision >= 0,
      state.inspectionDisposition != InspectionNotRun,
    }),
    state.ledgerLockHeld.implies(
      state.applyRevalidationObservedRevision
        == state.controlObservationRevision
    ),
    and {
      state.inspectionCompleted,
      state.inspectionObservedRevision
        != state.controlObservationRevision,
      state.ledgerLockHeld,
    }.implies(
      state.applyRevalidationObservedRevision
        != state.inspectionObservedRevision
    ),
  }

  val sourceContractInvariant = and {
    not(state.sourceTruncateApplied),
    state.sourceContractChangePending.implies(
      state.sourceContractCompatibility
        != ContractIdentical
    ),
    and {
      state.sourceContractChangePending,
      state.desiredCompiledSchemaVersion
        == state.sourceSchemaVersion,
    }.implies(
      state.desiredGeneration
        > state.sourceContractGenerationFloor
    ),
    state.deploymentEnabled.implies(
      not(state.sourceContractChangePending)
    ),
    state.destructiveResnapshotOutstanding.implies(and {
      state.sourceContractCompatibility
        == ContractRebuildResnapshot,
      not(state.initialized),
      TABLES.exists(table => or {
        state.snapshotRequired.get(table),
        state.snapshotInProgress.get(table),
      }),
    }),
  }

  val observerSafetyInvariant =
    not(state.observerChangedOperationOutcome)

  val controllerLifecycleInvariant = and {
    not(state.controllerDriverDetailExposed),
    state.controllerLifecycleErrorDetached,
    state.controllerAdvisoryStateUncertain.implies(
      state.controllerConnectionInvalidated
    ),
    state.controllerKnownLockContention.implies(and {
      not(state.controllerAdvisoryStateUncertain),
      not(state.controllerConnectionInvalidated),
    }),
    and {
      state.controllerBodyErrorActive,
      state.controllerCleanupErrorObserved,
    }.implies(state.controllerPrimaryBodyErrorPreserved),
  }

  val e2eDatabaseSafetyInvariant = and {
    state.e2eDatabaseSentinelMatches.implies(
      state.e2eDatabaseSentinelPreexisting
    ),
    state.e2eDatabaseResetAdmitted.implies(
      e2eDatabaseResetAdmissible(state)
    ),
    not(state.e2eRunLeaseHeld).implies(
      not(state.e2eDatabaseResetAdmitted)
    ),
  }

  val lifecycleInvariant = and {
    (state.status == Running).implies(and {
      admittedDeployment(state),
      state.initialized,
      state.compiledSchemaVersion
        == state.sourceSchemaVersion,
      state.connectorStateStore == StoreReady,
      TABLES.forall(table => and {
        state.snapshotCaptured.get(table),
        not(state.snapshotRequired.get(table)),
        state.connectorWalAvailable.get(table),
      }),
    }),
    (state.status == Paused).implies(and {
      admittedDeployment(state),
      state.initialized,
      state.compiledSchemaVersion
        == state.sourceSchemaVersion,
      state.connectorStateStore == StoreReady,
    }),
    state.deleted.implies(and {
      not(state.deployed),
      not(state.initialized),
      state.status == NotFound,
    }),
    (state.status == NotFound)
      .implies(not(state.deployed)),
  }

  val subscriberInvariant = and {
    SUBSCRIBERS.forall(subscriber => {
      val queue = state.subscriberQueues.get(subscriber)
      and {
        queue.length() <= MAX_SUBSCRIBER_QUEUE,
        state.subscriberCursor.get(subscriber)
          .in(SEQUENCES),
        state.subscriberSurface.get(subscriber)
          .in(Set(
            InternalService,
            HttpSse,
            HttpWebSocket
          )),
        (state.subscriberSurface.get(subscriber)
          != InternalService)
          .implies(
            state.subscriberMode.get(subscriber) == Lossy
          ),
        not(state.subscriberActive.get(subscriber))
          .implies(and {
            not(state.subscriberEnding.get(subscriber)),
            queue.length() == 0,
          }),
        state.subscriberEnding.get(subscriber)
          .implies(state.subscriberActive.get(subscriber)),
        envelopeSequencesStrictlyIncrease(queue),
        queue.indices().forall(index => and {
          envelopeOK(queue.nth(index)),
          queue.nth(index).sequence
            > state.subscriberCursor.get(subscriber),
          queue.nth(index).sequence
            <= state.outputSequence,
        }),
      }
    }),
    state.upstreamSenderActive.implies(and {
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      not(state.upstreamTerminalEmitted),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamTerminalEmitted.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamTerminalKind == ResyncRequired,
      not(state.upstreamTerminalLossless),
    }),
    state.upstreamCompletedByLimit.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderMaxBatches == 1,
      state.upstreamSenderBatches == 1,
      not(state.upstreamTerminalEmitted),
    }),
  }

  val upstreamSenderInvariant = and {
    state.upstreamSenderActive.implies(and {
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      not(state.upstreamTerminalEmitted),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamTerminalEmitted.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      state.upstreamTerminalKind == ResyncRequired,
      not(state.upstreamTerminalLossless),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamCompletedByLimit.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      state.upstreamSenderMaxBatches == 1,
      state.upstreamSenderBatches == 1,
      not(state.upstreamTerminalEmitted),
    }),
    (state.upstreamSenderOwner == -1).implies(
      not(state.upstreamSenderActive)
    ),
  }

  val queryInvariant =
    CLIENTS.forall(client => and {
      state.queryCustomerCursor.get(client)
        <= state.connectorCursor.get(CUSTOMERS),
      state.queryOrderCursor.get(client)
        <= state.connectorCursor.get(ORDERS),
      and {
        state.queryOK.get(client),
        state.queryCustomerCursor.get(client)
          == state.connectorCursor.get(CUSTOMERS),
        state.queryOrderCursor.get(client)
          == state.connectorCursor.get(ORDERS),
      }.implies(
        and {
          state.queryTotals.get(client) == state.viewTotals,
          keysetPageAndLookaheadOK(
            state.queryAfterKey.get(client),
            state.queryKeys.get(client),
            state.queryLookaheadKeys.get(client)
          ),
          not(state.queryDuplicateViewKeyObserved.get(client)),
          not(state.queryDuplicateViewKeyRejected.get(client)),
        }
      ),
      state.queryDuplicateViewKeyObserved.get(client)
        .implies(and {
          not(state.queryOK.get(client)),
          state.queryDuplicateViewKeyRejected.get(client),
          not(viewKeysUnique(
            state.queryKeys.get(client).concat(
              state.queryLookaheadKeys.get(client)
            )
          )),
        }),
      state.queryDuplicateViewKeyRejected.get(client)
        .implies(
          state.queryDuplicateViewKeyObserved.get(client)
        ),
    })

  // The core correctness property is quiescent equivalence. Per-table prefixes
  // may differ from PostgreSQL after one half of a cross-table transaction has
  // arrived. Once both connectors have captured snapshots, retained WAL is
  // drained, and both opaque cursors reach their source positions, the engine
  // and its view must equal a fresh relational evaluation of PostgreSQL.
  val connectorsCaughtUp = and {
    admittedDeployment(state),
    state.initialized,
    TABLES.forall(table => tableCaughtUp(state, table)),
  }

  val quiescentEquivalence =
    connectorsCaughtUp.implies(and {
      state.engine == state.pg,
      state.viewTotals == evaluateView(state.pg),
      postgresConstraintsOK(state.engine),
    })

  val safety = and {
    TypeOK,
    asyncArchitectureInvariant,
    asyncServiceLifecycleInvariant,
    fastApiAsyncInvariant,
    transactionInvariant,
    connectorInvariant,
    viewInvariant,
    runtimeAdmissionInvariant,
    generationLedgerInvariant,
    vNextControlInvariant,
    backendExecutableInvariant,
    subscriptionReadInvariant,
    planningInspectionInvariant,
    sourceContractInvariant,
    observerSafetyInvariant,
    controllerLifecycleInvariant,
    e2eDatabaseSafetyInvariant,
    lifecycleInvariant,
    subscriberInvariant,
    upstreamSenderInvariant,
    queryInvariant,
    quiescentEquivalence,
  }

  val caughtUp = and {
    connectorsCaughtUp,
    state.engine == state.pg,
    state.viewTotals == evaluateView(state.pg),
  }

  pure def tableBackpressured(s, table) = and {
    s.status == Running,
    s.sourceQueues.get(table).length() > 0,
    not(reliableSubscribersCanAccept(s)),
  }

  val backpressured =
    TABLES.exists(table =>
      tableBackpressured(state, table)
    )

  action init = state' = INITIAL_SYSTEM

  // A state-preserving assertion action lets deterministic runs use the same
  // single-state update effect as every other transition.
  action check(condition) = all {
    assert(condition),
    state' = state,
  }

  action selectAsyncApi = all {
    state.asyncSystem.apiMode == ApiModeUnset,
    state' = {
      asyncSystem: {
        apiMode: ApiAsync,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action supplyApplicationOwnedExecutionPool = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        executionPoolOwnership:
          ExecutionPoolApplicationOwned,
        executionPoolMissingRejected: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectAsyncFacadeWithoutExecutionPool = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied,
    not(state.asyncSystem.connectableAdmitted),
    state' = {
      asyncSystem: {
        executionPoolMissingRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action selectSyncApi = all {
    state.asyncSystem.apiMode == ApiModeUnset,
    state' = {
      asyncSystem: {
        apiMode: ApiSync,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectAsyncApiFromSyncMode = all {
    state.asyncSystem.apiMode == ApiSync,
    state' = {
      asyncSystem: {
        mixedModeRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectSyncApiFromAsyncMode = all {
    state.asyncSystem.apiMode == ApiAsync,
    state' = {
      asyncSystem: {
        mixedModeRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitBorrowedAsyncEngine = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncEngine,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitOwnedAsyncEngine = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: OwnedAsyncEngine,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitBorrowedIdleAsyncConnection = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncConnection,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectBorrowedAsyncConnectionWithTransaction = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncConnection,
        connectableAdmitted: false,
        callerTransactionPresent: true,
        callerTransactionRejected: true,
        connectableClosedByWrapper: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action closePreparedAsyncFacade = all {
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state.asyncSystem.executionPoolLeases == 1,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state' = {
      asyncSystem: {
        connectableAdmitted: false,
        executionPoolLeases: 0,
        preparedFacadeClosedPool: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginCooperativeAsyncObservation = all {
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state.asyncSystem.executionPoolLeases == 1,
    not(state.asyncSystem.observationWorkerActive),
    state' = {
      asyncSystem: {
        observationWorkerActive: true,
        observationPermitHeld: true,
        observationDeadlineExpired: false,
        observationCallerReturned: false,
        observationWorkerCompleted: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action expireCooperativeAsyncObservationDeadline = all {
    state.asyncSystem.observationWorkerActive,
    state.asyncSystem.observationPermitHeld,
    not(state.asyncSystem.observationCallerReturned),
    state' = {
      asyncSystem: {
        observationDeadlineExpired: true,
        observationCallerReturned: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishTimedOutAsyncObservationWorker = all {
    state.asyncSystem.observationWorkerActive,
    state.asyncSystem.observationPermitHeld,
    state' = {
      asyncSystem: {
        observationWorkerActive: false,
        observationPermitHeld: false,
        observationWorkerCompleted: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncMutation = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.connectableAdmitted,
    state.asyncSystem.phase == AsyncIdle,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: false,
        phase: AsyncWaitingForLock,
        cancellationRequested: false,
        cancellationAfterAcquire: false,
        felderaWorkerDispatched: false,
        felderaWorkerCompleted: false,
        postVerificationCompleted: false,
        ledgerFinalized: false,
        unlockCompleted: false,
        cancellationSurfaced: false,
        externalMutationUncertain: false,
        reconciliationCompleted: false,
        felderaMutationDispatches: 0,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action cancelAsyncMutationBeforeAcquire = all {
    state.asyncSystem.phase == AsyncWaitingForLock,
    not(state.asyncSystem.advisoryLockHeld),
    state' = {
      asyncSystem: {
        cancellationRequested: true,
        cancellationAfterAcquire: false,
        cancellationSurfaced: true,
        phase: AsyncCancellationSurfaced,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action acquireAsyncMutationLock = all {
    state.asyncSystem.phase == AsyncWaitingForLock,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        controlCheckouts: 1,
        lockSession: state.asyncSystem.controlSession,
        ledgerSession: state.asyncSystem.controlSession,
        schemaSession: state.asyncSystem.controlSession,
        preflightSession: state.asyncSystem.controlSession,
        stateReadSession: state.asyncSystem.controlSession,
        implicitTransactionOpen: true,
        implicitTransactionCleaned: false,
        advisoryLockHeld: true,
        phase: AsyncFencedPreflight,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectSecondSameConnectableCheckout = all {
    state.asyncSystem.sameConnectable,
    state.asyncSystem.advisoryLockHeld,
    state.asyncSystem.controlCheckouts
      == state.asyncSystem.poolCapacity,
    state' = {
      asyncSystem: {
        secondCheckoutRejected: true,
        poolDeadlocked: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action requestAsyncCancellationAfterAcquire = all {
    state.asyncSystem.advisoryLockHeld,
    state.asyncSystem.phase.in(Set(
      AsyncFencedPreflight,
      AsyncFelderaDispatched,
      AsyncPostVerify,
      AsyncLedgerFinalize,
      AsyncUnlockCleanup
    )),
    state' = {
      asyncSystem: {
        cancellationRequested: true,
        cancellationAfterAcquire: true,
        cancellationSurfaced: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action dispatchAsyncFelderaMutation = all {
    state.asyncSystem.phase == AsyncFencedPreflight,
    state.asyncSystem.nativeAsyncDbAwaited,
    state.asyncSystem.felderaWorkers
      < state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.felderaMutationDispatches == 0,
    state' = {
      asyncSystem: {
        felderaWorkers: state.asyncSystem.felderaWorkers + 1,
        felderaWorkerDispatched: true,
        felderaWorkerCompleted: false,
        felderaMutationDispatches: 1,
        phase: AsyncFelderaDispatched,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncFelderaMutation = all {
    state.asyncSystem.phase == AsyncFelderaDispatched,
    state.asyncSystem.felderaWorkers == 1,
    state' = {
      asyncSystem: {
        felderaWorkers: 0,
        felderaWorkerCompleted: true,
        phase: AsyncPostVerify,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncFelderaMutationUncertain = all {
    state.asyncSystem.phase == AsyncFelderaDispatched,
    state.asyncSystem.felderaWorkers == 1,
    state' = {
      asyncSystem: {
        felderaWorkers: 0,
        felderaWorkerCompleted: true,
        externalMutationUncertain: true,
        phase: AsyncPostVerify,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncPostVerification = all {
    state.asyncSystem.phase == AsyncPostVerify,
    state.asyncSystem.felderaWorkerCompleted,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        postVerificationCompleted: true,
        phase: AsyncLedgerFinalize,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finalizeAsyncLedger = all {
    state.asyncSystem.phase == AsyncLedgerFinalize,
    state.asyncSystem.postVerificationCompleted,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        ledgerFinalized: true,
        phase: AsyncUnlockCleanup,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action cleanupAsyncMutation = all {
    state.asyncSystem.phase == AsyncUnlockCleanup,
    state.asyncSystem.ledgerFinalized,
    state.asyncSystem.advisoryLockHeld,
    state' = {
      asyncSystem: {
        controlCheckouts: 0,
        implicitTransactionOpen: false,
        implicitTransactionCleaned: true,
        advisoryLockHeld: false,
        unlockCompleted: true,
        cancellationSurfaced:
          state.asyncSystem.cancellationRequested,
        phase:
          if (state.asyncSystem.cancellationRequested)
            AsyncCancellationSurfaced
          else
            AsyncCompleted,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action closeOwnedAsyncEngine = all {
    state.asyncSystem.connectableOwnership
      == OwnedAsyncEngine,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state.asyncSystem.phase.in(Set(
      AsyncCompleted,
      AsyncCancellationSurfaced
    )),
    state' = {
      asyncSystem: {
        connectableClosedByWrapper: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reconcileUncertainAsyncMutation = all {
    state.asyncSystem.externalMutationUncertain,
    not(state.asyncSystem.reconciliationCompleted),
    state.asyncSystem.unlockCompleted,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.felderaMutationDispatches == 1,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        reconciliationCompleted: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitAsyncServiceUnary = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state.asyncSystem.unaryActive
      < state.asyncSystem.maxUnary,
    state' = {
      asyncSystem: {
        unaryActive: state.asyncSystem.unaryActive + 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncServiceUnary = all {
    state.asyncSystem.unaryActive > 0,
    state' = {
      asyncSystem: {
        unaryActive: state.asyncSystem.unaryActive - 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitAsyncServiceSubscription = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state.asyncSystem.subscriptionsActive
      < state.asyncSystem.maxSubscriptions,
    state' = {
      asyncSystem: {
        subscriptionsActive:
          state.asyncSystem.subscriptionsActive + 1,
        subscriptionBoundary: SubscriptionAtPermit,
        subscriptionWorkerActive: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionProbe = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtProbe,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionPostNext = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtPostNext,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionYield = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action suspendAsyncConsumerAtYield = all {
    state.asyncSystem.subscriptionsActive == 1,
    state.asyncSystem.subscriptionBoundary
      == SubscriptionAtYield,
    state' = {
      asyncSystem: {
        subscriptionBoundary:
          SubscriptionConsumerSuspendedYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action resumeAsyncConsumerFromYield = all {
    state.asyncSystem.subscriptionBoundary
      == SubscriptionConsumerSuspendedYield,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncServiceDrain = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceDraining,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncServiceClose = all {
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceOpen, ServiceDraining)),
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceDraining,
        serviceCloseRequested: true,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectNewAsyncServiceAdmission = all {
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceDraining, ServiceClosed)),
    state' = {
      asyncSystem: {
        newAdmissionRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action timeoutAsyncServiceDrain = all {
    state.asyncSystem.serviceLifecycle == ServiceDraining,
    or {
      state.asyncSystem.unaryActive > 0,
      state.asyncSystem.subscriptionsActive > 0,
    },
    state' = {
      asyncSystem: {
        drainTimedOut: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action stopAsyncSubscriptionAtBoundary = all {
    state.asyncSystem.subscriptionStopSignalled,
    state.asyncSystem.subscriptionsActive == 1,
    state.asyncSystem.subscriptionBoundary.in(Set(
      SubscriptionAtPermit,
      SubscriptionAtProbe,
      SubscriptionAtPostNext,
      SubscriptionAtYield
    )),
    state' = {
      asyncSystem: {
        subscriptionsActive: 0,
        subscriptionWorkerActive: false,
        subscriptionBoundary: SubscriptionAtPermit,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishAsyncServiceClose = all {
    state.asyncSystem.serviceLifecycle == ServiceDraining,
    state.asyncSystem.serviceCloseRequested,
    state.asyncSystem.unaryActive == 0,
    state.asyncSystem.subscriptionsActive == 0,
    not(state.asyncSystem.subscriptionWorkerActive),
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceClosed,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action awaitFastApiAsyncProvider = all {
    state.asyncSystem.apiMode == ApiAsync,
    state' = {
      asyncSystem: {
        fastApiAsyncProviderAwaited: true,
        fastApiProviderWorkerUsed: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action enterFastApiLifespan = all {
    state.asyncSystem.lifespanPhase == LifespanNotEntered,
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanServing,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action raiseFastApiLifespanBodyError = all {
    state.asyncSystem.lifespanPhase == LifespanServing,
    state' = {
      asyncSystem: {
        lifespanPrimaryError: true,
        lifespanPrimaryErrorPreserved: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginFastApiLifespanShutdown = all {
    state.asyncSystem.lifespanPhase == LifespanServing,
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceOpen, ServiceDraining)),
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanClosing,
        serviceLifecycle: ServiceDraining,
        serviceCloseRequested: true,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action raiseFastApiServiceCloseError = all {
    state.asyncSystem.lifespanPhase == LifespanClosing,
    state' = {
      asyncSystem: {
        lifespanCloseError: true,
        lifespanPrimaryErrorPreserved:
          state.asyncSystem.lifespanPrimaryError,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishFastApiLifespan = all {
    state.asyncSystem.lifespanPhase == LifespanClosing,
    or {
      state.asyncSystem.serviceLifecycle == ServiceClosed,
      state.asyncSystem.lifespanCloseError,
    },
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanExited,
        lifespanPrimaryErrorPreserved:
          not(state.asyncSystem.lifespanPrimaryError)
            or state.asyncSystem.lifespanPrimaryErrorPreserved,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action configureDurableV3Target(
    generation,
    manifestIdentity,
    sourceIds
  ) = all {
    not(state.durableV3.operationPresent),
    state.durableV3.headState != HeadTombstoned,
    generation.in(GENERATIONS),
    generation > 0,
    manifestIdentity.in(KEYED_IDENTITIES),
    manifestIdentity > 0,
    sourceIds.forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
    sourceIds.size() > 0,
    generation >= state.durableV3.headGeneration,
    (generation == state.durableV3.headGeneration)
      .implies(
        manifestIdentity
          == state.durableV3.headManifestIdentity
      ),
    state' = {
      durableV3: {
        targetGeneration: generation,
        targetManifestIdentity: manifestIdentity,
        targetSourceIds: sourceIds,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        sourceLocksHeld: false,
        sourceLockOrder: List(),
        ...state.durableV3
      },
      ...state
    },
  }

  // This action is the finite abstraction of each v3 ledger transaction's
  // outermost advisory-xact-lock loop. The canonical order is independent of
  // which logical pipeline currently owns the IDs.
  action acquireExactDurableV3SourceLocks = all {
    not(state.durableV3.sourceLocksHeld),
    state' = {
      durableV3: {
        sourceLocksHeld: true,
        sourceLockOrder:
          canonicalV3SourceLockOrder(
            state.durableV3.currentSourceIds,
            state.durableV3.targetSourceIds
          ),
        ...state.durableV3
      },
      ...state
    },
  }

  action beginDurableV3Operation(kind, operationId) = all {
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    v3SourceLocksStrictlyIncrease(state),
    not(state.durableV3.operationPresent),
    state.durableV3.headState != HeadTombstoned,
    operationId.in(DURABLE_OPERATION_IDS),
    not(state.durableV3.completionPresent.get(operationId)),
    kind.in(Set(
      DurableApply,
      DurableResnapshot,
      DurableDecommission
    )),
    (kind == DurableApply).implies(or {
      state.durableV3.headState == HeadAbsent,
      and {
        state.durableV3.headState == HeadServing,
        state.durableV3.targetGeneration
          > state.durableV3.headGeneration,
      },
    }),
    (kind == DurableResnapshot).implies(and {
      state.durableV3.headState == HeadServing,
      state.durableV3.targetGeneration
        >= state.durableV3.headGeneration,
      state.durableV3.targetGeneration
        <= state.durableV3.headGeneration + 1,
    }),
    (kind == DurableDecommission).implies(and {
      state.durableV3.headState == HeadServing,
      state.durableV3.targetGeneration
        == state.durableV3.headGeneration,
      state.durableV3.targetManifestIdentity
        == state.durableV3.headManifestIdentity,
    }),
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationPresent: true,
        operationId: operationId,
        operationKind: kind,
        operationPhase:
          if (kind == DurableApply)
            DurableApplying
          else if (kind == DurableResnapshot)
            DurableResetting
          else
            DurableDecommissioning,
        operationCheckpoint: DurableIntentRecorded,
        ownerEpoch: 1,
        stateEpoch: 1,
        operationSourceGeneration:
          state.durableV3.headGeneration,
        operationSourceManifestIdentity:
          state.durableV3.headManifestIdentity,
        operationSourceIds:
          state.durableV3.currentSourceIds,
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        staleRecoveryAuthorityRejected: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // Inspection copies recovery authority but does not increment either epoch
  // and does not claim ownership.
  action inspectDurableV3RecoveryAuthority = all {
    state.durableV3.operationPresent,
    state' = {
      durableV3: {
        recoveryInspectionPresent: true,
        recoveryOperationId: state.durableV3.operationId,
        recoveryOwnerEpoch: state.durableV3.ownerEpoch,
        recoveryStateEpoch: state.durableV3.stateEpoch,
        ...state.durableV3
      },
      ...state
    },
  }

  // An operator/recovery coordinator supplies this fact only after proving the
  // former SDK worker or process ended. It is intentionally not inferred from
  // elapsed time, a stopped backend observation, or operation epochs.
  action establishFormerDurableV3WorkerTermination = all {
    state.durableV3.operationPresent,
    state.durableV3.recoveryInspectionPresent,
    state' = {
      durableV3: {
        formerWorkerTerminationEstablished: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action explicitlyTakeOverDurableV3Operation = all {
    v3CrossProcessTakeoverAdmissible(state),
    state' = {
      durableV3: {
        ownerEpoch: state.durableV3.ownerEpoch + 1,
        stateEpoch: state.durableV3.stateEpoch + 1,
        formerWorkerTerminationEstablished: false,
        staleRecoveryAuthorityRejected: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action rejectStaleDurableV3RecoveryAuthority = all {
    state.durableV3.operationPresent,
    state.durableV3.recoveryInspectionPresent,
    not(v3RecoveryAuthorityCurrent(state)),
    state' = {
      durableV3: {
        staleRecoveryAuthorityRejected: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3ResetVerified = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind.in(Set(
      DurableResnapshot,
      DurableDecommission
    )),
    state.durableV3.operationCheckpoint
      == DurableIntentRecorded,
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationCheckpoint: DurableResetVerified,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceContinuity: ResnapshotRequired,
        sourceLocksHeld: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        readAdmitted: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // RESETTING -> APPLYING is itself an explicit takeover of the same
  // resnapshot UUID; the incremented epochs fence the reset worker.
  action resumeDurableV3ResnapshotApply = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.formerWorkerTerminationEstablished,
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind == DurableResnapshot,
    state.durableV3.operationPhase == DurableResetting,
    state.durableV3.operationCheckpoint
      == DurableResetVerified,
    state' = {
      durableV3: {
        operationPhase: DurableApplying,
        ownerEpoch: state.durableV3.ownerEpoch + 1,
        stateEpoch: state.durableV3.stateEpoch + 1,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3BackendVerified = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    or {
      and {
        state.durableV3.operationKind == DurableApply,
        state.durableV3.operationPhase == DurableApplying,
        state.durableV3.operationCheckpoint
          == DurableIntentRecorded,
      },
      and {
        state.durableV3.operationKind == DurableResnapshot,
        state.durableV3.operationPhase == DurableApplying,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
      },
      and {
        state.durableV3.operationKind == DurableDecommission,
        state.durableV3.operationPhase
          == DurableDecommissioning,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
      },
    },
    state' = {
      durableV3: {
        operationCheckpoint: DurableBackendVerified,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action poisonDurableV3Operation = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationPhase: DurableOperationPoisoned,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceLocksHeld: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action finalizeDurableV3ServingRevision = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind.in(Set(
      DurableApply,
      DurableResnapshot
    )),
    state.durableV3.operationPhase == DurableApplying,
    state.durableV3.operationCheckpoint
      == DurableBackendVerified,
    not(state.durableV3.completionPresent.get(
      state.durableV3.operationId
    )),
    state' = {
      durableV3: {
        revisionGenerations:
          state.durableV3.revisionGenerations.append(
            state.durableV3.targetGeneration
          ),
        revisionManifestIdentities:
          state.durableV3.revisionManifestIdentities.append(
            state.durableV3.targetManifestIdentity
          ),
        completionPresent:
          state.durableV3.completionPresent.set(
            state.durableV3.operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            state.durableV3.operationId,
            state.durableV3.operationKind
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            state.durableV3.operationId,
            state.durableV3.targetGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.targetManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            state.durableV3.operationId,
            state.durableV3.targetSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            state.durableV3.operationId,
            DurableServingCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        headState: HeadServing,
        headGeneration: state.durableV3.targetGeneration,
        headManifestIdentity:
          state.durableV3.targetManifestIdentity,
        currentSourceIds: state.durableV3.targetSourceIds,
        operationPresent: false,
        operationId: 0,
        operationKind: DurableNoOperation,
        operationPhase: DurableNoPhase,
        operationCheckpoint: DurableNoCheckpoint,
        ownerEpoch: 0,
        stateEpoch: 0,
        operationSourceGeneration: 0,
        operationSourceManifestIdentity: 0,
        operationSourceIds: Set(),
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        sourceContinuity:
          if (
            state.durableV3.operationKind
              == DurableResnapshot
          )
            NoLossDetected
          else
            state.durableV3.sourceContinuity,
        ...state.durableV3
      },
      ...state
    },
  }

  action finalizeDurableV3Tombstone = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind
      == DurableDecommission,
    state.durableV3.operationPhase
      == DurableDecommissioning,
    state.durableV3.operationCheckpoint
      == DurableBackendVerified,
    not(state.durableV3.completionPresent.get(
      state.durableV3.operationId
    )),
    state' = {
      durableV3: {
        completionPresent:
          state.durableV3.completionPresent.set(
            state.durableV3.operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            state.durableV3.operationId,
            state.durableV3.operationKind
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            state.durableV3.operationId,
            state.durableV3.targetGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.targetManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            state.durableV3.operationId,
            state.durableV3.targetSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            state.durableV3.operationId,
            DurableTombstoneCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        headState: HeadTombstoned,
        currentSourceIds: Set(),
        operationPresent: false,
        operationId: 0,
        operationKind: DurableNoOperation,
        operationPhase: DurableNoPhase,
        operationCheckpoint: DurableNoCheckpoint,
        ownerEpoch: 0,
        stateEpoch: 0,
        operationSourceGeneration: 0,
        operationSourceManifestIdentity: 0,
        operationSourceIds: Set(),
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // A caller-keyed apply against an already-serving exact deployment records
  // its result inside the existing admission transaction. It creates no
  // operation row, revision, ownership change, or backend dispatch.
  action recordIdempotentDurableV3ServingReceipt(operationId) = all {
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    v3SourceLocksStrictlyIncrease(state),
    state.durableV3.headState == HeadServing,
    not(state.durableV3.operationPresent),
    operationId.in(DURABLE_OPERATION_IDS),
    not(state.durableV3.completionPresent.get(operationId)),
    state.durableV3.targetGeneration
      == state.durableV3.headGeneration,
    state.durableV3.targetManifestIdentity
      == state.durableV3.headManifestIdentity,
    state.durableV3.targetSourceIds
      == state.durableV3.currentSourceIds,
    state' = {
      durableV3: {
        completionPresent:
          state.durableV3.completionPresent.set(
            operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            operationId,
            DurableApply
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            operationId,
            state.durableV3.headGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            operationId,
            state.durableV3.headManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            operationId,
            state.durableV3.currentSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            operationId,
            state.durableV3.headGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            operationId,
            state.durableV3.headManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            operationId,
            state.durableV3.currentSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            operationId,
            DurableServingCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action retryExactDurableV3Completion(
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = all {
    v3CompletionReceiptMatches(
      state.durableV3,
      operationId,
      kind,
      sourceGeneration,
      sourceManifestIdentity,
      sourceIds,
      targetGeneration,
      targetManifestIdentity,
      targetIds,
      result
    ),
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        completionRetryMatched: true,
        completionConflictRejected: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action rejectConflictingDurableV3CompletionReuse(
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = all {
    operationId.in(DURABLE_OPERATION_IDS),
    state.durableV3.completionPresent.get(operationId),
    not(v3CompletionReceiptMatches(
      state.durableV3,
      operationId,
      kind,
      sourceGeneration,
      sourceManifestIdentity,
      sourceIds,
      targetGeneration,
      targetManifestIdentity,
      targetIds,
      result
    )),
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        completionRetryMatched: false,
        completionConflictRejected: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action attemptDurableV3PreparedRead = all {
    state' = {
      durableV3: {
        readAttempted: true,
        readAdmitted: and {
          state.durableV3.headState == HeadServing,
          not(state.durableV3.operationPresent),
          state.durableV3.sourceContinuity
            == NoLossDetected,
        },
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3StructuralEvidence(catalogMatches) = all {
    state.durableV3.headState == HeadServing,
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        structuralReadiness:
          if (
            catalogMatches
              and state.durableV3.sourceContinuity
                == NoLossDetected
          )
            StructuralReady
          else
            StructuralUnknown,
        structuralEvidenceCurrent: true,
        structuralCatalogMatches: catalogMatches,
        structuralEvidenceGeneration:
          state.durableV3.headGeneration,
        structuralEvidenceManifestIdentity:
          state.durableV3.headManifestIdentity,
        ...state.durableV3
      },
      ...state
    },
  }

  action expireDurableV3StructuralEvidence = all {
    state.durableV3.structuralEvidenceCurrent,
    state' = {
      durableV3: {
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action detectDurableV3ContinuityLoss = all {
    state.durableV3.headState != HeadTombstoned,
    state' = {
      durableV3: {
        sourceContinuity: ResnapshotRequired,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        readAdmitted: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action observeFreshnessWithoutAuthenticatedFrontier = all {
    not(state.durableV3.authenticatedSourceFrontier),
    state' = {
      durableV3: {
        freshnessReadiness: FreshnessUnknown,
        ...state.durableV3
      },
      ...state
    },
  }

  // Shared leases fence one synchronous prepared read. Exclusive leases fence
  // reset/apply/start/decommission. Neither kind can overlap the other.
  action acquireSharedReadLease = all {
    not(state.exclusiveMutationLease),
    state.sharedReadLeases < MAX_SHARED_READ_LEASES,
    state' = {
      sharedReadLeases: state.sharedReadLeases + 1,
      ...state
    },
  }

  action releaseSharedReadLease = all {
    state.sharedReadLeases > 0,
    state' = {
      sharedReadLeases: state.sharedReadLeases - 1,
      ...state
    },
  }

  action acquireExclusiveMutationLease = all {
    not(state.exclusiveMutationLease),
    state.sharedReadLeases == 0,
    state' = {
      exclusiveMutationLease: true,
      controlLiveValidationRevision: -1,
      ...state
    },
  }

  action releaseExclusiveMutationLease = all {
    state.exclusiveMutationLease,
    state' = {
      exclusiveMutationLease: false,
      controlLiveValidationRevision: -1,
      ...state
    },
  }

  pure def controlLiveRevalidationAdmissible(s) = and {
    s.exclusiveMutationLease,
    postgresObservedIdentityMatchesManifest(s),
  }

  // The revision abstracts Feldera runtime identity, native-CDC capability,
  // schema, and strict preflight. Physical PostgreSQL identity equality is
  // explicit. Apply/reset/start/resume/decommission perform this observation
  // only after acquiring the exclusive lease and before ledger, backend, or
  // destructive connector-state work.
  action revalidateControlRuntimeUnderExclusiveLease = all {
    controlLiveRevalidationAdmissible(state),
    state' = {
      controlLiveValidationRevision:
        state.controlObservationRevision,
      ...state
    },
  }

  action attemptPreparedRead(generation) = all {
    generation.in(GENERATIONS),
    state' = {
      lastPreparedReadGeneration: generation,
      lastPreparedReadAdmitted:
        preparedReadAdmissible(state, generation),
      lastPreparedReadUsedLockSession:
        preparedReadAdmissible(state, generation)
          and state.sharedLockLedgerSameConnectable,
      ...state
    },
  }

  // execute_for_manifest retains its shared lease across the synchronous data
  // callback, then re-observes both executable content and a concrete
  // RUNNING/PAUSED serving state before releasing the buffered result.
  action bufferPreparedDataCallbackResult(generation) = all {
    generation.in(GENERATIONS),
    not(state.preparedDataCallbackResultBuffered),
    preparedDataReadAdmissible(state, generation),
    state' = {
      preparedDataCallbackExpectedGeneration: generation,
      preparedDataCallbackResultBuffered: true,
      preparedDataCallbackPostProbeExact: false,
      preparedDataCallbackResultDelivered: false,
      preparedDataCallbackResultDiscarded: false,
      lastError: NoError,
      ...state
    },
  }

  action postVerifyPreparedDataCallback = all {
    state.preparedDataCallbackResultBuffered,
    state.sharedReadLeases > 0,
    not(state.exclusiveMutationLease),
    state' = {
      preparedDataCallbackResultBuffered: false,
      preparedDataCallbackPostProbeExact:
        preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ),
      preparedDataCallbackResultDelivered:
        preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ),
      preparedDataCallbackResultDiscarded:
        not(preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        )),
      lastError:
        if (preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ))
          NoError
        else
          ControllerDrift,
      ...state
    },
  }

  action configureInvalidHttpReadTimeout = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpReadTimeoutFinitePositive: false,
      lastError: HttpTimeoutInvalid,
      ...state
    },
  }

  action configureInvalidHttpConnectTimeout = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpConnectTimeoutFinitePositive: false,
      lastError: HttpTimeoutInvalid,
      ...state
    },
  }

  action restoreFinitePositiveHttpTimeouts = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpReadTimeoutFinitePositive: true,
      httpConnectTimeoutFinitePositive: true,
      lastError: NoError,
      ...state
    },
  }

  // This transition includes the exact pre-read RUNNING/content probe and
  // releases only this subscription's shared lease before the SDK may block.
  // Another prepared reader may still own a different shared lease.
  action beginSubscriptionHttpRead(generation) = all {
    generation.in(GENERATIONS),
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    preparedSubscriptionReadAdmissible(state, generation),
    state' = {
      sharedReadLeases: state.sharedReadLeases - 1,
      subscriptionReadInFlight: true,
      subscriptionReadOwnsSharedLease: false,
      subscriptionReadExpectedGeneration: generation,
      subscriptionReadPreProbeExact: true,
      subscriptionReadBatchBuffered: false,
      subscriptionReadPostProbeExact: false,
      subscriptionReadBatchDelivered: false,
      subscriptionReadBatchDiscarded: false,
      lastError: NoError,
      ...state
    },
  }

  action completeSubscriptionHttpRead = all {
    state.subscriptionReadInFlight,
    state' = {
      subscriptionReadInFlight: false,
      subscriptionReadOwnsSharedLease: false,
      subscriptionReadBatchBuffered: true,
      ...state
    },
  }

  // The post-read probe owns a newly acquired short shared lease. A mutation
  // or tag-stable executable drift that won during the network read makes the
  // exact predicate false, discarding rather than yielding the buffered batch.
  action postProbeSubscriptionHttpRead = all {
    state.subscriptionReadBatchBuffered,
    state.sharedReadLeases > 0,
    not(state.exclusiveMutationLease),
    state' = {
      subscriptionReadBatchBuffered: false,
      subscriptionReadPostProbeExact:
        preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ),
      subscriptionReadBatchDelivered:
        preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ),
      subscriptionReadBatchDiscarded:
        not(preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        )),
      lastError:
        if (preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ))
          NoError
        else
          ControllerDrift,
      ...state
    },
  }

  // Built-in lock/ledger components share the lock-owning SQLAlchemy session
  // only for object-identical connectables. Distinct connectables retain the
  // generic shared-lock plus independent ledger-pool path.
  action configureDistinctLockAndLedgerConnectables = all {
    state.sharedReadLeases == 0,
    not(state.exclusiveMutationLease),
    state' = {
      sharedLockLedgerSameConnectable: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  // Facade preparation copies every concrete PostgreSQL ledger location into
  // its default reader, including a non-default physical ownership table.
  action configureCustomOwnershipTable(tableId) = all {
    tableId.in(Set(1, 2)),
    state.controlDurableGeneration == 0,
    not(state.exclusiveMutationLease),
    state.sharedReadLeases == 0,
    state' = {
      ledgerOwnershipTableId: tableId,
      inspectionReaderOwnershipTableId: tableId,
      ...state
    },
  }

  // A foreign logical pipeline may claim an otherwise unowned physical ID.
  // Target admission must observe and reject this global conflict.
  action claimPhysicalIdForForeignPipeline(pipelineId) = all {
    pipelineId.in(PHYSICAL_PIPELINE_IDS),
    state.physicalOwner.get(pipelineId) == PhysicalUnowned,
    not(pipelineId.in(state.controlPriorPhysicalIds)),
    state' = {
      physicalOwner: state.physicalOwner.set(
        pipelineId,
        PhysicalOwnedByForeign
      ),
      ...state
    },
  }

  action rotateDeploymentIdentityKeyWithoutMigration = all {
    state' = {
      deploymentIdentityKeyShared: false,
      keyedIdentitiesAuthenticated: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action restoreDeploymentIdentityKey = all {
    state' = {
      deploymentIdentityKeyShared: true,
      keyedIdentitiesAuthenticated: true,
      ...state
    },
  }

  // Feldera's builder can consult process environment outside its constructor.
  // Either effective override changes compiler inputs without changing the
  // authenticated CompiledProgram and is therefore rejected before deploy.
  action observeRuntimeVersionEnvironmentOverride = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      runtimeVersionOverridePresent: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: RuntimeOverrideRejected,
      ...state
    },
  }

  action observePlatformCompilerEnvironmentOverride = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      platformCompilerOverridePresent: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: RuntimeOverrideRejected,
      ...state
    },
  }

  action clearRuntimeCompilerEnvironmentOverrides = all {
    not(state.deployed),
    state' = {
      runtimeVersionOverridePresent: false,
      platformCompilerOverridePresent: false,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  action omitExplicitPinnedRuntimeConfiguration = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      submittedNormalizedRuntimeConfigIdentity: 0,
      runtimeConfigSubmittedExplicitly: false,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: DeploymentContractRejected,
      ...state
    },
  }

  action restoreExplicitPinnedRuntimeConfiguration = all {
    not(state.deployed),
    state' = {
      submittedNormalizedRuntimeConfigIdentity:
        state.desiredNormalizedRuntimeConfigIdentity,
      runtimeConfigDerivedLocally: true,
      runtimeConfigSubmittedExplicitly: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  // The keyed tags remain unchanged while one bound executable input differs.
  // The aggregate covers exact SQL, both UDF inputs, and the pinned program
  // configuration. Full runtime-root equality is modeled independently below.
  action driftDeployedExecutableContentWithoutChangingTags = all {
    state.deployed,
    state.deployedProgramIdentity == state.desiredProgramIdentity,
    state' = {
      deployedExecutableContentIdentity:
        if (state.desiredProgramIdentity == 1) 2 else 1,
      deployedExecutableObservationAtomic: true,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeIncompleteDeployedExecutableContent = all {
    state.deployed,
    state' = {
      deployedExecutableObservationAtomic: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  // The pinned runtime root is exact. These perturbations retain SQL/UDF/tags
  // while changing only a server default leaf or the root shape.
  action driftDeployedNormalizedRuntimeConfigRoot = all {
    state.deployed,
    state.deployedNormalizedRuntimeConfigIdentity
      == state.desiredNormalizedRuntimeConfigIdentity,
    state' = {
      deployedNormalizedRuntimeConfigIdentity: 2,
      lastError: ControllerDrift,
      ...state
    },
  }

  // ABA perturbations restore tags and executable content. UUID change proves
  // delete/recreate; version advance under the same UUID proves mutate/restore.
  action deleteRecreateDeployedBackendWithSameContentAndTags = all {
    state.deployed,
    state.deployedBackendPipelineUuid > 0,
    state' = {
      deployedBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid == 1) 2 else 1,
      deployedBackendCoreVersion: 1,
      lastError: ControllerDrift,
      ...state
    },
  }

  action mutateRestoreDeployedBackendWithSameContentAndTags = all {
    state.deployed,
    state.deployedBackendPipelineUuid > 0,
    state.deployedBackendCoreVersion < 6,
    state' = {
      deployedBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      lastError: ControllerDrift,
      ...state
    },
  }

  // Migration may expose a pre-amendment row with no UUID/version. It remains
  // observable for diagnosis but can authorize neither reuse nor reads.
  action observeLegacyLedgerWithoutBackendIdentity = all {
    state.ledgerGeneration > 0,
    state' = {
      status: Failed,
      initialized: false,
      ledgerBackendPipelineUuid: 0,
      ledgerBackendCoreVersion: 0,
      ledgerBackendIdentityTrusted: false,
      deploymentEnabled: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action driftControlExecutableContentWithoutChangingIdentity = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendExecutableContentIdentity:
        if (state.controlPriorProgramIdentity == 1) 2 else 1,
      controlBackendExecutableObservationAtomic: true,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeIncompleteControlExecutableContent = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendExecutableObservationAtomic: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action driftControlNormalizedRuntimeConfigRoot = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendNormalizedRuntimeConfigIdentity: 2,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action deleteRecreateControlBackendWithSameContentAndTags = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlBackendPipelineUuid > 0,
    state' = {
      controlBackendPipelineUuid:
        if (state.controlBackendPipelineUuid == 1) 2 else 1,
      controlBackendCoreVersion: 1,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action mutateRestoreControlBackendWithSameContentAndTags = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlBackendPipelineUuid > 0,
    state.controlBackendCoreVersion < 6,
    state' = {
      controlBackendCoreVersion:
        state.controlBackendCoreVersion + 1,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeLegacyControlLedgerWithoutBackendIdentity = all {
    state.controlDurableGeneration > 0,
    state.controlBackendIdentity == ControlBackendPrior,
    state' = {
      controlDurableBackendPipelineUuid: 0,
      controlDurableBackendCoreVersion: 0,
      controlDurableBackendIdentityTrusted: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  // Preparing a target changes no backend or ledger state. Same physical IDs
  // model SQL/view changes; changed IDs model publication/table/endpoint
  // identity changes whose target state must already be clean.
  action configureNextSameIdentityControlTarget = all {
    state.controlDurableGeneration > 0,
    state.controlDurableGeneration < 3,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration:
        state.controlDurableGeneration + 1,
      controlTargetManifestIdentity:
        state.controlDurableGeneration + 1,
      controlTargetProgramIdentity:
        state.controlDurableGeneration + 1,
      controlTargetPhysicalIds:
        state.controlPriorPhysicalIds,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      pendingTargetBackendObservedBeforeReassert: false,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      ...state
    },
  }

  action configureNextChangedIdentityControlTarget = all {
    state.controlDurableGeneration == 1,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration: 2,
      controlTargetManifestIdentity: 2,
      controlTargetProgramIdentity: 2,
      controlTargetPhysicalIds: Set(1),
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      pendingTargetBackendObservedBeforeReassert: false,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      ...state
    },
  }

  action configureCurrentGenerationControlReset = all {
    state.controlDurableGeneration > 0,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration: state.controlDurableGeneration,
      controlTargetManifestIdentity:
        state.controlDurableManifestIdentity,
      controlTargetProgramIdentity:
        state.controlPriorProgramIdentity,
      controlTargetPhysicalIds:
        state.controlPriorPhysicalIds,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action acknowledgeControlResetDestruction = all {
    state' = {
      resetDestructiveAcknowledged: true,
      ...state
    },
  }

  action acknowledgeControlStartResnapshot = all {
    state' = {
      controlStartAcknowledged: true,
      ...state
    },
  }

  action acknowledgeControlDecommissionDestruction = all {
    state' = {
      decommissionDestructiveAcknowledged: true,
      ...state
    },
  }

  action makeTargetConnectorStateDirty(pipelineId) = all {
    pipelineId.in(state.controlTargetPhysicalIds),
    state' = {
      connectorSlotsPresent:
        state.connectorSlotsPresent.set(pipelineId, true),
      connectorRowsPresent:
        state.connectorRowsPresent.set(pipelineId, true),
      ...state
    },
  }

  // Slot drops survive SQL rollback. This transition deliberately leaves ETL
  // rows so exact retry is the only safe completion path.
  action failResetAfterNontransactionalSlotDrop = all {
    resetForResnapshotAdmissible(state),
    state.controlPriorPhysicalIds.size() > 0,
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      verifiedResetCompleted: false,
      resetMayBePartial: true,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      ...state
    },
  }

  action finishVerifiedControlReset = all {
    resetForResnapshotAdmissible(state),
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      verifiedResetCompleted: true,
      resetMayBePartial: false,
      resnapshotTokenPresent: true,
      resnapshotTokenAuthenticationValid: true,
      tokenPriorProgramRevalidated: true,
      tokenPriorGeneration: state.controlDurableGeneration,
      tokenPriorManifestIdentity:
        state.controlDurableManifestIdentity,
      tokenPriorProgramIdentity:
        state.controlPriorProgramIdentity,
      tokenPriorCompiledProgramIdentity:
        state.controlPriorProgramIdentity,
      tokenPriorPhysicalIds: state.controlPriorPhysicalIds,
      tokenTargetGeneration: state.controlTargetGeneration,
      tokenTargetManifestIdentity:
        state.controlTargetManifestIdentity,
      tokenTargetProgramIdentity:
        state.controlTargetProgramIdentity,
      tokenTargetPhysicalIds: state.controlTargetPhysicalIds,
      ...state
    },
  }

  action loseProcessLocalResnapshotToken = all {
    state.resnapshotTokenPresent,
    state' = {
      verifiedResetCompleted: false,
      resnapshotTokenPresent: false,
      resnapshotTokenAuthenticationValid: false,
      tokenPriorProgramRevalidated: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorCompiledProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      ...state
    },
  }

  action changeTargetIdentityAfterToken = all {
    state.resnapshotTokenPresent,
    state.controlTargetManifestIdentity < 3,
    state' = {
      controlTargetManifestIdentity:
        state.controlTargetManifestIdentity + 1,
      controlTargetProgramIdentity:
        state.controlTargetProgramIdentity + 1,
      ...state
    },
  }

  // The concrete token HMAC covers every prior/target binding and the
  // serialized prior CompiledProgram facts. These actions model a hostile
  // object.__setattr__ bypass: fields change but the stored authentication tag
  // does not, so admission must reject the token.
  action tamperResnapshotTokenTargetBinding = all {
    state.resnapshotTokenPresent,
    state.tokenTargetManifestIdentity < 3,
    state' = {
      tokenTargetManifestIdentity:
        state.tokenTargetManifestIdentity + 1,
      resnapshotTokenAuthenticationValid: false,
      ...state
    },
  }

  action tamperResnapshotTokenPriorCompiledProgram = all {
    state.resnapshotTokenPresent,
    state' = {
      tokenPriorCompiledProgramIdentity:
        if (state.tokenPriorProgramIdentity == 1) 2 else 1,
      tokenPriorProgramRevalidated: false,
      resnapshotTokenAuthenticationValid: false,
      ...state
    },
  }

  // Backend success does not yet mutate the ledger. Every attempt submits the
  // complete desired body in an exact PUT and retains that direct response as
  // its sole UUID/version authority. Seeing an exact stopped pending target
  // after uncertainty changes only the diagnostic flag: the target is
  // reasserted and its new causal response replaces the observation.
  action deployControlTargetBackend = all {
    controlApplyAdmissible(state),
    state.controlBackendIdentity.in(Set(
      ControlBackendMissing,
      ControlBackendPrior,
      ControlBackendTarget
    )),
    state.controlBackendCoreVersion < 6,
    state' = {
      pendingTargetBackendObservedBeforeReassert:
        state.controlBackendIdentity == ControlBackendTarget,
      controlBackendIdentity: ControlBackendTarget,
      controlBackendExecutableContentIdentity:
        state.controlTargetProgramIdentity,
      controlBackendExecutableObservationAtomic: true,
      controlBackendNormalizedRuntimeConfigIdentity:
        state.submittedNormalizedRuntimeConfigIdentity,
      controlBackendPipelineUuid:
        if (state.controlBackendPipelineUuid > 0)
          state.controlBackendPipelineUuid
        else
          1,
      controlBackendCoreVersion:
        state.controlBackendCoreVersion + 1,
      controlCausalPipelineUuid:
        if (state.controlBackendPipelineUuid > 0)
          state.controlBackendPipelineUuid
        else
          1,
      controlCausalCoreVersion:
        state.controlBackendCoreVersion + 1,
      controlDeployResponseCausal: true,
      controlDesiredBodyCausallyReasserted: true,
      controlBackendRunning: false,
      controlBackendPaused: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action commitControlLedgerAndOwnership = all {
    controlApplyAdmissible(state),
    state.controlBackendIdentity == ControlBackendTarget,
    controlBackendIdentityMatchesCausalTarget(state),
    state' = {
      controlDurableGeneration: state.controlTargetGeneration,
      controlDurableManifestIdentity:
        state.controlTargetManifestIdentity,
      controlPriorProgramIdentity:
        state.controlTargetProgramIdentity,
      controlDurableBackendPipelineUuid:
        state.controlCausalPipelineUuid,
      controlDurableBackendCoreVersion:
        state.controlCausalCoreVersion,
      controlDurableBackendIdentityTrusted: true,
      controlPriorPhysicalIds:
        state.controlTargetPhysicalIds,
      physicalOwner: ownershipAfterTargetCommit(state),
      controlBackendIdentity: ControlBackendPrior,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      controlBackendRunning: false,
      controlBackendPaused: false,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action requestControlStartRunning = all {
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlStartPausedRequested: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  action requestControlStartPaused = all {
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlStartPausedRequested: true,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  action startControlBackend = all {
    controlStartAdmissible(state),
    state' = {
      controlBackendRunning:
        not(state.controlStartPausedRequested),
      controlBackendPaused:
        state.controlStartPausedRequested,
      controlStartMutationIssued: true,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      controlStartAcknowledged: false,
      ...state
    },
  }

  // The server may reach RUNNING or PAUSED before the caller receives the
  // start result. Connector state is now expected to be non-pristine.
  action loseControlStartResponseAfterApplied = all {
    state.controlStartMutationIssued,
    controlBackendAtRequestedStartState(state),
    not(state.controlStartResponseUncertain),
    state' = {
      controlStartResponseUncertain: true,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  // Retry authenticates acknowledgement/token/ledger/backend before checking
  // the target state. Exact already-achieved target is a no-op and deliberately
  // does not re-run the clean-state prerequisite for a real start mutation.
  action retryExactTargetControlStart = all {
    state.exclusiveMutationLease,
    state.controlLiveValidationRevision
      == state.controlObservationRevision,
    state.controlStartResponseUncertain,
    state.controlStartAcknowledged,
    deploymentIdentitiesAdmissible(state),
    controlBackendExecutableMatchesClassifiedIdentity(state),
    state.controlDurableGeneration
      == state.controlTargetGeneration,
    state.controlDurableManifestIdentity
      == state.controlTargetManifestIdentity,
    state.controlPriorProgramIdentity
      == state.controlTargetProgramIdentity,
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendAtRequestedStartState(state),
    (state.controlTargetGeneration == 1)
      or resnapshotTokenMatchesTarget(state),
    state' = {
      controlStartAcknowledged: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: true,
      ...state
    },
  }

  action resumeControlBackend = all {
    controlResumeAdmissible(state),
    state' = {
      controlBackendRunning: true,
      controlBackendPaused: false,
      ...state
    },
  }

  action forceStopControlBackend = all {
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(state),
    state.controlBackendRunning or state.controlBackendPaused,
    state' = {
      controlBackendRunning: false,
      controlBackendPaused: false,
      controlStartMutationIssued: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  // Deletion can succeed before ledger release. Ownership remains until the
  // retry commits the tombstone.
  action deleteBackendBeforeTombstoneCommit = all {
    state.exclusiveMutationLease,
    state.sharedReadLeases == 0,
    state.controlLiveValidationRevision
      == state.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(state),
    state.controlDurableGeneration > 0,
    not(state.pipelineNameTombstoned),
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(state),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlBackendIdentity: ControlBackendMissing,
      controlBackendExecutableContentIdentity: 0,
      controlBackendExecutableObservationAtomic: false,
      controlBackendNormalizedRuntimeConfigIdentity: 0,
      controlBackendPipelineUuid: 0,
      controlBackendCoreVersion: 0,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action decommissionControlPipeline = all {
    controlDecommissionAdmissible(state),
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      physicalOwner:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (
            state.physicalOwner.get(pipelineId)
              == PhysicalOwnedByCurrent
          )
            PhysicalUnowned
          else
            state.physicalOwner.get(pipelineId)
        ),
      controlPriorPhysicalIds: Set(),
      controlBackendIdentity: ControlBackendMissing,
      controlBackendExecutableContentIdentity: 0,
      controlBackendExecutableObservationAtomic: false,
      controlBackendNormalizedRuntimeConfigIdentity: 0,
      controlBackendPipelineUuid: 0,
      controlBackendCoreVersion: 0,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      controlBackendRunning: false,
      controlBackendPaused: false,
      pipelineNameTombstoned: true,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      decommissionCommitOutcomeUncertain: false,
      decommissionRetryObservedCommittedTombstone: false,
      ...state
    },
  }

  // PostgreSQL may commit the release while the client observes an error.
  // Durable state is already the exact ownership-free tombstone; only the
  // acknowledgement of that result is uncertain.
  action loseCommittedDecommissionResult = all {
    state.pipelineNameTombstoned,
    state.controlBackendIdentity == ControlBackendMissing,
    state.controlPriorPhysicalIds.size() == 0,
    not(state.decommissionCommitOutcomeUncertain),
    state' = {
      decommissionCommitOutcomeUncertain: true,
      decommissionRetryObservedCommittedTombstone: false,
      ...state
    },
  }

  // An exact retry probes the ledger before attempting another deletion. It
  // recognizes only the same keyed generation/manifest tombstone, with no
  // physical ownership and no backend, as a completed operation.
  action retryCommittedDecommissionTombstone = all {
    state.exclusiveMutationLease,
    state.decommissionDestructiveAcknowledged,
    state.decommissionCommitOutcomeUncertain,
    state.pipelineNameTombstoned,
    state.controlDurableGeneration
      == state.controlTargetGeneration,
    state.controlDurableManifestIdentity
      == state.controlTargetManifestIdentity,
    state.controlPriorProgramIdentity
      == state.controlTargetProgramIdentity,
    state.controlBackendIdentity == ControlBackendMissing,
    state.controlPriorPhysicalIds.size() == 0,
    PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
      state.physicalOwner.get(pipelineId)
        != PhysicalOwnedByCurrent
    ),
    state' = {
      decommissionDestructiveAcknowledged: false,
      decommissionCommitOutcomeUncertain: false,
      decommissionRetryObservedCommittedTombstone: true,
      ...state
    },
  }

  // The high-level plan may calculate hashes, contracts, preflight summaries,
  // and output-only setup statements. Its frame excludes every modeled
  // PostgreSQL, backend, ledger, lifecycle, queue, and DDL mutation. For a
  // generation above one, its safe report exposes both acknowledgement flags
  // and the exact RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED blocker.
  action planNativePostgresPipeline = all {
    not(state.ledgerLockHeld),
    state' = {
      planCompleted: true,
      planObservedRevision: state.controlObservationRevision,
      planMutationFree: true,
      planExecutedSetupDdl: false,
      planResnapshotBlocked:
        state.generationResnapshotRequired
          and not(state.generationResnapshotAcknowledged),
      lastError:
        if (
          state.generationResnapshotRequired
            and not(state.generationResnapshotAcknowledged)
        )
          ResnapshotAcknowledgementRequired
        else
          NoError,
      ...state
    },
  }

  // plan(...)/prepare(...) receive this literal independently of lifecycle
  // start. It records caller intent for the currently configured generation;
  // it proves no completed resnapshot and grants no mutation authority.
  action acknowledgeGenerationResnapshot = all {
    state.desiredGeneration > 1,
    state.generationResnapshotRequired,
    not(state.ledgerLockHeld),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      generationResnapshotAcknowledged: true,
      planCompleted: false,
      planResnapshotBlocked: false,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Inspection stores advisory point-in-time evidence only. The disposition is
  // recomputed from current observations and can become stale immediately.
  action inspectDeployment = all {
    state.planCompleted,
    not(state.ledgerLockHeld),
    state' = {
      inspectionCompleted: true,
      inspectionDisposition:
        expectedInspectionDisposition(state),
      inspectionReason: expectedInspectionReason(state),
      inspectionObservedRevision:
        state.controlObservationRevision,
      inspectionMutationFree: true,
      inspectionAuthoritative: false,
      lastError: NoError,
      ...state
    },
  }

  // These actions represent each ownership-drift class that the read-only
  // inspector must classify without mutation. Lists are the exact sorted
  // unsigned physical IDs returned by the ledger reader; the consistency flag
  // abstracts each row's generation/keyed-manifest equality with the logical
  // ledger row.
  action observeOrphanInspectionOwnership = all {
    state.ledgerGeneration == 0,
    state.ledgerPostgresPhysicalIds.length() == 0,
    state' = {
      ledgerPostgresPhysicalIds: List(0),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeMissingInspectionOwnership = all {
    state.ledgerGeneration > 0,
    state' = {
      ledgerPostgresPhysicalIds: List(),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeWrongPhysicalInspectionOwnership = all {
    state.ledgerGeneration > 0,
    state.desiredPostgresPhysicalIds == List(0),
    state' = {
      ledgerPostgresPhysicalIds: List(1),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeMismatchedInspectionOwnershipIdentity = all {
    state.ledgerGeneration > 0,
    state.ledgerPostgresPhysicalIds.length() > 0,
    state' = {
      ledgerOwnershipRowsConsistent: false,
      ...state
    },
  }

  // This abstracts any relevant external state change between inspect and
  // apply, or live source/publication drift while a pipeline is serving. It
  // deliberately does not bless or rewrite the old disposition. Prepared
  // reads do not consume this revision; that is the explicit v1 monitoring
  // limitation exercised below.
  action advanceInspectableState = all {
    not(state.ledgerLockHeld),
    state.controlObservationRevision < MAX_POSITION,
    state' = {
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  // Observer callbacks are synchronous and may delay the caller. This action
  // models only exception isolation: failure changes an instrumentation fact,
  // never the operation's outcome.
  action failObserverCallback = all {
    not(state.observerFailureObserved),
    state' = {
      observerFailureObserved: true,
      observerChangedOperationOutcome: false,
      ...state
    },
  }

  action raiseControllerBodyError = all {
    not(state.controllerBodyErrorActive),
    state' = {
      controllerBodyErrorActive: true,
      controllerPrimaryBodyErrorPreserved: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  action failControllerLifecycleCleanup = all {
    not(state.controllerCleanupErrorObserved),
    state' = {
      controllerCleanupErrorObserved: true,
      controllerPrimaryBodyErrorPreserved:
        state.controllerBodyErrorActive,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // Execute/scalar uncertainty during try-lock or unlock, and a false unlock,
  // poison the session. The concrete lock invalidates it before pool return;
  // best-effort invalidation and cleanup never replace a primary body error.
  action failControllerAdvisoryAcquireOrRelease = all {
    not(state.controllerKnownLockContention),
    not(state.controllerAdvisoryStateUncertain),
    state' = {
      controllerAdvisoryStateUncertain: true,
      controllerConnectionInvalidated: true,
      controllerPrimaryBodyErrorPreserved:
        state.controllerPrimaryBodyErrorPreserved,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // A conclusive false try-lock is ordinary contention. No lock was acquired,
  // so the otherwise healthy pooled connection is not invalidated.
  action observeKnownControllerLockContention = all {
    not(state.controllerKnownLockContention),
    not(state.controllerAdvisoryStateUncertain),
    not(state.controllerConnectionInvalidated),
    state' = {
      controllerKnownLockContention: true,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // Formal-test-only transition for exercising the post-alpha lifecycle. The
  // concrete 0.4.0a1 package has no public bypass that can populate its empty
  // qualification registry.
  action selectFutureQualifiedRuntimeFixture = all {
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state.runtimeQualificationRegistry
      == AlphaEmptyQualificationRegistry,
    state' = {
      runtimeQualificationRegistry:
        FutureQualifiedFixtureRegistry,
      runtimeQualificationReason: QualificationUnknownRuntime,
      lastError: NoError,
      ...state
    },
  }

  // Runtime expectation is selected once for this manager/catalog entry.
  // Binding initializes the observation to the same tuple; the observation
  // action below models a control plane reporting an additional digest.
  action bindRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state' = {
      runtimeIdentityBound: true,
      runtimeIdentity: identity,
      observedRuntimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      runtimeQualificationReason: QualificationUnknownRuntime,
      sessionIdentity: FactUnknown,
      postgresIdentityObservable:
        TABLES.mapBy(_ => false),
      manifestPostgresIdentity:
        INITIAL_POSTGRES_IDENTITIES,
      observedPostgresIdentity:
        INITIAL_POSTGRES_IDENTITIES,
      replicaIdentityFull:
        TABLES.mapBy(_ => FactUnknown),
      dedicatedPublication:
        TABLES.mapBy(_ => FactUnknown),
      connectorStateStore: StoreUnknown,
      connectorDdlPrivilege: DdlUnknown,
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedRuntimeIdentity: identity,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action observeRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      observedRuntimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      runtimeQualificationReason: QualificationUnknownRuntime,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action configureDeploymentGeneration(
    generation,
    manifestIdentity
  ) = all {
    generation.in(GENERATIONS),
    generation > 0,
    manifestIdentity.in(MANIFEST_IDENTITIES),
    manifestIdentity > 0,
    state.status.in(Set(NotFound, Failed)),
    not(state.ledgerLockHeld),
    not(state.sourceContractChangePending)
      or state.desiredCompiledSchemaVersion
        != state.sourceSchemaVersion
      or generation > state.sourceContractGenerationFloor,
    state' = {
      desiredGeneration: generation,
      desiredManifestIdentity: manifestIdentity,
      desiredProgramIdentity: manifestIdentity,
      generationResnapshotRequired: generation > 1,
      generationResnapshotAcknowledged: false,
      startResnapshotAcknowledged: false,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      planCompleted: false,
      planResnapshotBlocked: false,
      lastError: NoError,
      ...state
    },
  }

  // Every non-identical source-contract diff requires an explicitly newer
  // desired generation before a freshly reflected contract can be compiled.
  action recompileChangedSourceContract = all {
    state.sourceContractChangePending,
    state.desiredGeneration
      > state.sourceContractGenerationFloor,
    state.desiredCompiledSchemaVersion
      != state.sourceSchemaVersion,
    not(state.ledgerLockHeld),
    state' = {
      desiredCompiledSchemaVersion:
        state.sourceSchemaVersion,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordCompiledDeploymentContract(
    structuredProvenance,
    exactConnectorContract
  ) = all {
    state.status == NotFound,
    not(state.deployed),
    not(state.ledgerLockHeld),
    state' = {
      structuredRelationProvenance: structuredProvenance,
      exactSourceConnectorContract: exactConnectorContract,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // This observation covers Feldera validate_program connector endpoint
  // generation only. It does not model full Rust compilation, creation/start,
  // PostgreSQL connectivity, snapshot, or recovery.
  action recordNativeCdcCapability(capability) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    pinnedCapabilityObservationOK(
      state.observedRuntimeIdentity,
      capability
    ),
    state' = {
      nativeCdcCapability: capability,
      runtimeQualificationReason: QualificationUnknownRuntime,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordSessionIdentity(fact) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      sessionIdentity: fact,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Planning preflight observes the secret-free physical identity and binds
  // that exact tuple into the evidence candidate. The concrete implementation
  // uses one tuple per source connector.
  action recordPostgresObservedIdentity(table, identity) = all {
    table.in(TABLES),
    postgresObservedIdentityOK(identity),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, true),
      manifestPostgresIdentity:
        state.manifestPostgresIdentity.set(table, identity),
      observedPostgresIdentity:
        state.observedPostgresIdentity.set(table, identity),
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Missing control-function privilege or an unobservable catalog OID is a
  // mandatory physical-identity failure, never an unknown-but-admissible fact.
  action observePostgresIdentityUnavailable(table) = all {
    table.in(TABLES),
    not(state.exclusiveMutationLease),
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, false),
      preflightRevalidated: false,
      deploymentEnabled: false,
      programValidation: ValidationNotRun,
      lastError: PostgresPhysicalIdentityMismatch,
      ...state
    },
  }

  // This is a DNS/failover/restore/object-replacement observation. Evidence
  // remains immutable; only the new live tuple changes. The observation makes
  // prior validation unusable and advances the same revision consumed by
  // fenced control revalidation.
  action observePostgresPhysicalIdentityDrift(table) = all {
    table.in(TABLES),
    not(state.exclusiveMutationLease),
    state.controlObservationRevision < MAX_POSITION,
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, true),
      observedPostgresIdentity:
        state.observedPostgresIdentity.set(
          table,
          if (
            state.manifestPostgresIdentity.get(table)
              == POSTGRES_IDENTITY_A
          )
            POSTGRES_IDENTITY_B
          else
            POSTGRES_IDENTITY_A
        ),
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      deploymentEnabled: false,
      programValidation: ValidationNotRun,
      lastError: PostgresPhysicalIdentityMismatch,
      ...state
    },
  }

  action recordTableReplicationPreflight(
    table,
    replicaFact,
    publicationFact
  ) = all {
    table.in(TABLES),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      replicaIdentityFull:
        state.replicaIdentityFull.set(table, replicaFact),
      dedicatedPublication:
        state.dedicatedPublication.set(
          table,
          publicationFact
        ),
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordConnectorStateStore(store, ddlPrivilege) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      connectorStateStore: store,
      connectorDdlPrivilege: ddlPrivilege,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // This action represents constructing one complete, successful,
  // credential-free preflight evidence set in compiled connector order. The
  // desired keyed manifest identity authenticates that evidence.
  action bindPostgresPreflightEvidence = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    state' = {
      preflightEvidenceBound: true,
      manifestPostgresIdentity:
        state.observedPostgresIdentity,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action acceptAlphaRelease = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      alphaReleaseGate: AlphaAccepted,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // The public helper's advisory-locked SQL creates only an empty `etl`
  // schema as the exact connector login. It requires the already observed DDL
  // authority, never runs upstream migrations, and therefore records
  // StoreSchemaPrepared rather than StoreReady.
  action executeReviewedStateStoreSetup = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.connectorStateStore == StoreMissing,
    state.connectorDdlPrivilege == DdlGranted,
    state' = {
      connectorStateStore: StoreSchemaPrepared,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action installTruncateGuard(table) = all {
    table.in(TABLES),
    not(state.deployed),
    state.status == NotFound,
    state' = {
      truncateGuardInstalled:
        state.truncateGuardInstalled.set(table, true),
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // TRUNCATE has no successful transition. A native deployment requires this
  // boolean abstraction of the exact authenticated guard for every source.
  action attemptSourceTruncate(table) = all {
    table.in(TABLES),
    state' = {
      lastTruncateAttemptGuarded:
        state.truncateGuardInstalled.get(table),
      sourceTruncateApplied: false,
      lastError: TruncateForbidden,
      ...state
    },
  }

  // Only infrastructure outside the test harness may provision this evidence.
  // The boolean abstracts an opaque token comparison; token values never enter
  // the model or public diagnostics.
  action operatorProvisionE2eDatabaseSentinel(matches) = all {
    not(state.e2eRunLeaseHeld),
    state' = {
      e2eDatabaseSentinelPreexisting: true,
      e2eDatabaseSentinelMatches: matches,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // This acknowledgement authorizes the database reset only. It is distinct
  // from the concrete pipeline/storage deletion acknowledgement.
  action recordExactE2eDatabaseResetAck = all {
    not(state.e2eRunLeaseHeld),
    state' = {
      e2eDatabaseResetAckAccepted: true,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // Fixed Chinook tables, publications, and control schemas allow one positive
  // run per database. A second begin action is disabled until finish releases
  // this abstract external/CI serialization lease.
  action beginSerializedE2eRun = all {
    e2eRunCanBegin(state),
    state' = {
      e2eRunLeaseHeld: true,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // The real harness checks the exact acknowledgement before it reads the
  // pre-existing sentinel and opens the destructive transaction. Failure is
  // state preserving for database data and never creates sentinel evidence.
  action attemptE2eDatabaseReset = all {
    state.e2eRunLeaseHeld,
    state' =
      if (e2eDatabaseResetAdmissible(state))
        {
          e2eDatabaseResetAdmitted: true,
          lastError: NoError,
          ...state
        }
      else
        {
          e2eDatabaseResetAdmitted: false,
          lastError: DestructiveDatabaseRefused,
          ...state
        },
  }

  action finishSerializedE2eRun = all {
    state.e2eRunLeaseHeld,
    state' = {
      e2eRunLeaseHeld: false,
      e2eDatabaseResetAckAccepted: false,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // Validation records a result and the exact runtime/schema identity only.
  // It never changes status, deployment, PostgreSQL, engine state, connector
  // queues, snapshots, or privileges.
  action validateProgram = all {
    state.runtimeIdentityBound,
    state.status.in(Set(NotFound, Failed)),
    state' = {
      programValidation: expectedValidation(state),
      runtimeQualificationReason:
        expectedRuntimeQualification(state),
      validatedRuntimeIdentity: state.runtimeIdentity,
      validatedSchemaVersion: state.sourceSchemaVersion,
      validatedGeneration: state.desiredGeneration,
      validatedManifestIdentity:
        state.desiredManifestIdentity,
      preflightRevalidated: false,
      lastError: validationError(state),
      ...state
    },
  }

  // PostgreSQL output sinks are not part of v1. Requests fail closed before
  // deployment. This makes it impossible for the public surface to promise
  // transactional sink apply, exactly-once delivery, or feedback-loop safety.
  action requestPostgresOutputSink = all {
    state.status == NotFound,
    not(state.deployed),
    state' = {
      lastError: UnsupportedFeature,
      ...state
    },
  }

  // Under controller ownership, source schema/identity has already matched.
  // This atomic admission step reruns the strict concrete preflight before it
  // opens the ledger row lock. The row lock then remains held through backend
  // apply. The ledger still describes only the last successfully applied
  // generation at this point.
  action beginLedgerAdmission = all {
    state.status.in(Set(NotFound, Failed)),
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    durableLedgerBackendIdentityAdmissible(state),
    state.desiredGeneration > state.ledgerGeneration,
    state' = {
      ledgerLockHeld: true,
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      pendingLedgerGeneration: state.desiredGeneration,
      pendingLedgerManifestIdentity:
        state.desiredManifestIdentity,
      pendingProgramIdentity: state.desiredProgramIdentity,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      deploymentEnabled: false,
      lastError: NoError,
      ...state
    },
  }

  // Backend create-or-replace runs under the still-open ledger transaction.
  // A successful return changes observed remote state, but not the ledger row.
  action applyBackendUnderLedgerLock = all {
    state.ledgerLockHeld,
    not(state.backendApplySucceeded),
    deploymentAdmitted(state),
    state.pendingLedgerGeneration
      == state.desiredGeneration,
    state.pendingLedgerManifestIdentity
      == state.desiredManifestIdentity,
    state.pendingProgramIdentity == state.desiredProgramIdentity,
    state.deployedBackendCoreVersion < 6,
    state' = {
      status: Provisioning,
      deployed: true,
      deploymentEnabled: false,
      initialized: false,
      deleted: false,
      compiledSchemaVersion:
        state.desiredCompiledSchemaVersion,
      deployedGeneration: state.pendingLedgerGeneration,
      deployedManifestIdentity:
        state.pendingLedgerManifestIdentity,
      deployedProgramIdentity: state.pendingProgramIdentity,
      deployedExecutableContentIdentity:
        state.pendingProgramIdentity,
      deployedExecutableObservationAtomic: true,
      deployedNormalizedRuntimeConfigIdentity:
        state.submittedNormalizedRuntimeConfigIdentity,
      deployedBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid > 0)
          state.deployedBackendPipelineUuid
        else
          1,
      deployedBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      deployedRuntimeIdentity: state.runtimeIdentity,
      pendingBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid > 0)
          state.deployedBackendPipelineUuid
        else
          1,
      pendingBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      pendingBackendResponseCausal: true,
      backendApplySucceeded: true,
      lastError: NoError,
      ...state
    },
  }

  // Only normal backend success permits the ledger upsert and transaction
  // commit. This releases both locks and enables the recorded deployment.
  action commitGenerationLedger = all {
    state.ledgerLockHeld,
    state.backendApplySucceeded,
    state.status == Provisioning,
    state.deployed,
    state' = {
      ledgerGeneration: state.pendingLedgerGeneration,
      ledgerManifestIdentity:
        state.pendingLedgerManifestIdentity,
      ledgerRuntimeIdentity: state.deployedRuntimeIdentity,
      ledgerBackendPipelineUuid:
        state.pendingBackendPipelineUuid,
      ledgerBackendCoreVersion:
        state.pendingBackendCoreVersion,
      ledgerBackendIdentityTrusted: true,
      ledgerPostgresPhysicalIds:
        state.desiredPostgresPhysicalIds,
      ledgerOwnershipRowsConsistent: true,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      sourceContractChangePending: false,
      deploymentEnabled: true,
      lastError: NoError,
      ...state
    },
  }

  // A backend exception exits the ledger context abnormally: the transaction
  // rolls back and does not record the candidate generation.
  action abortBackendApplyUnderLedgerLock = all {
    state.ledgerLockHeld,
    not(state.backendApplySucceeded),
    state' = {
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      preflightRevalidated: false,
      lastError: BackendUnavailable,
      ...state
    },
  }

  // If the backend returned successfully but the ledger upsert/commit fails,
  // remote state can be ahead of the last durable ledger record. The wrapper
  // fails closed; retrying the same manifest repeats the idempotent apply.
  action failLedgerCommitAfterBackendSuccess = all {
    state.ledgerLockHeld,
    state.backendApplySucceeded,
    state' = {
      status: Failed,
      initialized: false,
      deploymentEnabled: false,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      preflightRevalidated: false,
      lastError: LedgerUpdateFailed,
      ...state
    },
  }

  // Lower generations and equal generations with another immutable manifest
  // hash are rejected before backend apply.
  action rejectLedgerAdmission = all {
    state.status.in(Set(NotFound, Failed)),
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    or {
      state.desiredGeneration < state.ledgerGeneration,
      and {
        state.desiredGeneration == state.ledgerGeneration,
        state.desiredManifestIdentity
          != state.ledgerManifestIdentity,
      },
    },
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: GenerationConflict,
      ...state
    },
  }

  // An exact generation/manifest retry still reruns strict preflight, then
  // returns a no-apply result only when backend status is usable and the
  // reconstructed two-part Feldera tag equals the full desired keyed program
  // identity.
  action reuseAppliedGeneration = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestIdentity
      == state.ledgerManifestIdentity,
    backendUsableForIdempotentReuse(state),
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: NoError,
      ...state
    },
  }

  // The ledger never authorizes silent repair. Missing/unusable backend state
  // or a missing, duplicate, malformed, or mismatched hash-tag part is
  // redacted controller drift and leaves both ledger and backend unchanged.
  action rejectIdempotentBackendDrift = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestIdentity
      == state.ledgerManifestIdentity,
    not(backendUsableForIdempotentReuse(state)),
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: ControllerDrift,
      ...state
    },
  }

  action compileDeploy =
    beginLedgerAdmission
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)

  // The upstream connector owns its `etl` state-store migrations. This action
  // occurs only after deployment has entered Provisioning; neither validation
  // nor PgViewKit's schema-only helper can produce StoreReady.
  action connectorProvisionStateStore = all {
    state.status == Provisioning,
    admittedDeployment(state),
    state.connectorStateStore == StoreSchemaPrepared,
    state.connectorDdlPrivilege == DdlGranted,
    state' = {
      connectorStateStore: StoreReady,
      lastError: NoError,
      ...state
    },
  }

  action finishProvisioning = all {
    state.status == Provisioning,
    admittedDeployment(state),
    state.connectorStateStore == StoreReady,
    state' = {
      status: Initializing,
      lastError: NoError,
      ...state
    },
  }

  // Initialization begins independent table snapshots. It does not claim that
  // one global checkpoint covers both connectors.
  action finishInitialization = all {
    state.status == Initializing,
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Bootstrapping,
      initialized: false,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      snapshotBoundary: TABLES.mapBy(_ => -1),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
      subscriberSurface:
        SUBSCRIBERS.mapBy(_ => InternalService),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  // The snapshot image and per-table WAL boundary are captured together.
  // Commits after this action enqueue batches with larger positions; finish
  // installs only the image and retains those later batches.
  action beginTableSnapshot(table) = all {
    table.in(TABLES),
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.status.in(Set(
      Bootstrapping,
      Synchronizing,
      Replaying,
      Failed
    )),
    state.snapshotRequired.get(table),
    not(state.snapshotInProgress.get(table)),
    state' = {
      status: Synchronizing,
      snapshotInProgress:
        state.snapshotInProgress.set(table, true),
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, true),
      snapshotBoundary:
        state.snapshotBoundary.set(
          table,
          state.sourcePosition.get(table)
        ),
      snapshotImage:
        state.snapshotImage.set(table, state.pg),
      lastError: NoError,
      ...state
    },
  }

  action finishTableSnapshot(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotInProgress.get(table),
    state.connectorWalAvailable.get(table),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status:
        if (allTablesReadyAfter(state, table))
          Running
        else
          Synchronizing,
      initialized: allTablesReadyAfter(state, table),
      engine: replaceTable(
        state.engine,
        state.snapshotImage.get(table),
        table
      ),
      viewTotals: evaluateView(replaceTable(
        state.engine,
        state.snapshotImage.get(table),
        table
      )),
      connectorCursor: state.connectorCursor.set(
        table,
        state.snapshotBoundary.get(table)
      ),
      sourceQueues: state.sourceQueues.set(
        table,
        batchesAfter(
          state.sourceQueues.get(table),
          state.snapshotBoundary.get(table)
        )
      ),
      snapshotRequired:
        state.snapshotRequired.set(table, false),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, true),
      destructiveResnapshotOutstanding:
        if (allTablesReadyAfter(state, table))
          false
        else
          state.destructiveResnapshotOutstanding,
      hasLastApplied:
        state.hasLastApplied.set(table, false),
      lastError: NoError,
      ...state
    },
  }

  // Every PreparedNativePostgresPipeline.start(...) call has its own literal
  // acknowledgement, including generation one. This is deliberately separate
  // from the higher-generation plan/prepare acknowledgement and is consumed by
  // exactly one modeled start attempt.
  action acknowledgeStartResnapshot = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state' = {
      startResnapshotAcknowledged: true,
      lastError: NoError,
      ...state
    },
  }

  action startRuntime = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.startResnapshotAcknowledged,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      startResnapshotAcknowledged: false,
      lastError: NoError,
      ...state
    },
  }

  action startPaused = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.startResnapshotAcknowledged,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Paused,
      startResnapshotAcknowledged: false,
      lastError: NoError,
      ...state
    },
  }

  action resumeRuntime = all {
    state.deployed,
    state.initialized,
    state.status.in(Set(Paused, Suspended)),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action pauseRuntime = all {
    state.status == Running,
    state' = {
      status: Paused,
      lastError: NoError,
      ...state
    },
  }

  // The positive runtime identity is Community 0.324 plus only the classifier
  // hunk. Its HTTP 501 response to graceful checkpointing stop is a typed
  // capability rejection and MUST NOT be retried with force.
  action rejectCommunityGracefulStop = all {
    state.deployed,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.status.in(Set(Running, Paused)),
    state' = {
      lastError: UnsupportedFeature,
      ...state
    },
  }

  // Caller-authorized force=true is terminal for the Community refinement.
  // It creates no DBSP checkpoint. Model the materialized state and connector
  // continuity as lost so startRuntime cannot pretend to retain them; a later
  // rebuild must establish new snapshot/WAL boundaries.
  action forceStopCommunity = all {
    state.deployed,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.status.in(Set(Running, Paused)),
    state' = {
      status: Stopped,
      initialized: false,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => true),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      upstreamSenderActive: false,
      upstreamSenderOwner: -1,
      upstreamSenderMaxBatches: 0,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  // This abstract stop transition serves two refinements: an explicitly
  // checkpoint-capable stop in a future supportable runtime, plus generic
  // lower-layer lifecycle exploration. It is not the Community force-stop
  // refinement above.
  action stopRuntime = all {
    state.deployed,
    state.status != Stopped,
    state.status != Stopping,
    state.status != NotFound,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Stopping,
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        SUBSCRIBERS.mapBy(subscriber =>
          state.subscriberActive.get(subscriber)
        ),
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        End
      ),
      lastError: NoError,
      ...state
    },
  }

  action finishStopping = all {
    state.deployed,
    state.status == Stopping,
    state' = {
      status: Stopped,
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      upstreamSenderActive: false,
      upstreamSenderOwner: -1,
      upstreamSenderMaxBatches: 0,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      lastError: NoError,
      ...state
    },
  }

  action deleteProgram = all {
    state.deployed,
    state.status == Stopped,
    state' = {
      status: NotFound,
      deployed: false,
      deployedExecutableContentIdentity: 0,
      deployedExecutableObservationAtomic: false,
      deployedNormalizedRuntimeConfigIdentity: 0,
      deployedBackendPipelineUuid: 0,
      deployedBackendCoreVersion: 0,
      deploymentEnabled: false,
      initialized: false,
      deleted: true,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      snapshotBoundary: TABLES.mapBy(_ => -1),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
      subscriberSurface:
        SUBSCRIBERS.mapBy(_ => InternalService),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
      subscriberCursor: SUBSCRIBERS.mapBy(_ => -1),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  action markUnavailable = all {
    state.deployed,
    state.status != Unavailable,
    state' = {
      status: Unavailable,
      lastError: BackendUnavailable,
      ...state
    },
  }

  action markFailed = all {
    state.deployed,
    state.status != Failed,
    state' = {
      status: Failed,
      lastError: BackendUnavailable,
      ...state
    },
  }

  action loseStatus = all {
    state.status != Unknown,
    not(state.deleted),
    state' = { status: Unknown, ...state },
  }

  action resolveUnknown = all {
    state.status == Unknown,
    state' = {
      status:
        if (state.deployed and state.initialized)
          Paused
        else if (state.deployed)
          Initializing
        else
          NotFound,
      lastError: NoError,
      ...state
    },
  }

  action observeStandby = all {
    state.deployed,
    state' = { status: Standby, ...state },
  }

  action observeAwaitingApproval = all {
    state.deployed,
    state' = { status: AwaitingApproval, ...state },
  }

  action observeBootstrapping = all {
    state.deployed,
    state' = { status: Bootstrapping, ...state },
  }

  action observeConcurrentBootstrapping = all {
    state.deployed,
    state' = {
      status: ConcurrentBootstrapping,
      ...state
    },
  }

  action observeSynchronizing = all {
    state.deployed,
    state' = { status: Synchronizing, ...state },
  }

  action observeReplaying = all {
    state.deployed,
    state' = { status: Replaying, ...state },
  }

  action observeSuspended = all {
    state.deployed,
    state.initialized,
    state' = { status: Suspended, ...state },
  }

  action continueInitialization = all {
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.status.in(Set(
      Standby,
      AwaitingApproval,
      Bootstrapping,
      ConcurrentBootstrapping,
      Synchronizing,
      Replaying
    )),
    state' = {
      status: Initializing,
      ...state
    },
  }

  action recoverRuntime = all {
    state.deployed,
    state.initialized,
    state.status.in(Set(Unavailable, Failed)),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    TABLES.forall(table =>
      not(state.snapshotRequired.get(table))
    ),
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action beginTransaction(client) = all {
    client.in(CLIENTS),
    not(state.txOpen.get(client)),
    state' = {
      txOpen: state.txOpen.set(client, true),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action stageChange(client, change) = all {
    client.in(CLIENTS),
    changeShapeOK(change),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length()
      < MAX_TX_CHANGES,
    state' = {
      txStaged: state.txStaged.set(
        client,
        state.txStaged.get(client).append(change)
      ),
      ...state
    },
  }

  // PostgreSQL applies staged rows atomically. CDC exposure is intentionally
  // split into independent table queues carrying the same txid.
  action commitTransaction(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length() > 0,
    state.committedTxid < MAX_POSITION,
    commitCanBeBuffered(
      state,
      CUSTOMERS,
      state.txStaged.get(client)
    ),
    commitCanBeBuffered(
      state,
      ORDERS,
      state.txStaged.get(client)
    ),
    postgresConstraintsOK(applyBatch(
      state.pg,
      state.txStaged.get(client)
    )),
    state' = {
      pg: applyBatch(
        state.pg,
        state.txStaged.get(client)
      ),
      committedTxid: state.committedTxid + 1,
      sourcePosition: TABLES.mapBy(table =>
        positionAfterCommit(
          state,
          table,
          state.committedTxid + 1,
          state.txStaged.get(client)
        )
      ),
      sourceQueues: TABLES.mapBy(table =>
        queueAfterCommit(
          state,
          table,
          state.committedTxid + 1,
          state.txStaged.get(client)
        )
      ),
      txOpen: state.txOpen.set(client, false),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action rejectInvalidCommit(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length() > 0,
    not(postgresConstraintsOK(applyBatch(
      state.pg,
      state.txStaged.get(client)
    ))),
    state' = {
      txFailed: state.txFailed.set(client, true),
      lastError: ConstraintViolation,
      ...state
    },
  }

  action rollbackTransaction(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    state' = {
      txOpen: state.txOpen.set(client, false),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action applyNextTableBatch(table) = all {
    table.in(TABLES),
    state.status == Running,
    state.sourceQueues.get(table).length() > 0,
    state.sourceQueues.get(table).head().position
      > state.connectorCursor.get(table),
    reliableSubscribersCanAccept(state),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      engine: engineAfterTableHead(state, table),
      viewTotals: evaluateView(
        engineAfterTableHead(state, table)
      ),
      connectorCursor: state.connectorCursor.set(
        table,
        state.sourceQueues.get(table).head().position
      ),
      sourceQueues: state.sourceQueues.set(
        table,
        state.sourceQueues.get(table).tail()
      ),
      hasLastApplied:
        state.hasLastApplied.set(table, true),
      lastApplied: state.lastApplied.set(
        table,
        state.sourceQueues.get(table).head()
      ),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: publishDataQueues(
        state,
        state.outputSequence + 1,
        table,
        state.sourceQueues.get(table).head().position,
        evaluateView(engineAfterTableHead(state, table))
      ),
      subscriberNeedsResync:
        publishDataResyncFlags(state),
      lastError: NoError,
      ...state
    },
  }

  // Duplicate delivery is expected. The process-local cursor discards a
  // duplicate within a run, but v1 does not promise a durable, exactly-once
  // checkpoint across arbitrary backend loss.
  action redeliverLastTableBatch(table) = all {
    table.in(TABLES),
    state.hasLastApplied.get(table),
    state.sourceQueues.get(table).length()
      < MAX_SOURCE_QUEUE,
    or {
      state.sourceQueues.get(table).length() == 0,
      state.lastApplied.get(table).position
        < state.sourceQueues.get(table).head().position,
    },
    state' = {
      sourceQueues: state.sourceQueues.set(
        table,
        List(state.lastApplied.get(table))
          .concat(state.sourceQueues.get(table))
      ),
      ...state
    },
  }

  action discardReplayedTableBatch(table) = all {
    table.in(TABLES),
    state.status == Running,
    state.sourceQueues.get(table).length() > 0,
    state.sourceQueues.get(table).head().position
      <= state.connectorCursor.get(table),
    state' = {
      sourceQueues: state.sourceQueues.set(
        table,
        state.sourceQueues.get(table).tail()
      ),
      lastError: NoError,
      ...state
    },
  }

  // Retained WAL can disappear independently for either connector. The model
  // clears the uncertain queue and requires a fresh snapshot for that table.
  action loseTableWal(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotCaptured.get(table),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Failed,
      initialized: false,
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, false),
      sourceQueues:
        state.sourceQueues.set(table, List()),
      snapshotRequired:
        state.snapshotRequired.set(table, true),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, false),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      subscriberNeedsResync: activeResyncFlags(state),
      lastError: WalUnavailable,
      ...state
    },
  }

  // A missing or untrusted connector resume state has the same safe recovery
  // shape as WAL loss: fail closed and resnapshot only the affected table.
  action invalidateConnectorCursor(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotCaptured.get(table),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Failed,
      initialized: false,
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, false),
      sourceQueues:
        state.sourceQueues.set(table, List()),
      snapshotRequired:
        state.snapshotRequired.set(table, true),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, false),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      subscriberNeedsResync: activeResyncFlags(state),
      lastError: CursorUncertain,
      ...state
    },
  }

  action changeSourceSchema(compatibility) = all {
    state.sourceSchemaVersion == 0,
    state.outputSequence < MAX_SEQUENCE,
    state.controlObservationRevision < MAX_POSITION,
    compatibility.in(Set(
      ContractRecompile,
      ContractRebuildResnapshot
    )),
    state' = {
      sourceSchemaVersion: 1,
      sourceContractCompatibility: compatibility,
      sourceContractChangePending: true,
      sourceContractGenerationFloor:
        if (
          state.ledgerGeneration > state.desiredGeneration
        )
          state.ledgerGeneration
        else
          state.desiredGeneration,
      destructiveResnapshotOutstanding:
        compatibility == ContractRebuildResnapshot,
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      deploymentEnabled:
        if (state.deployed)
          false
        else
          state.deploymentEnabled,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      status:
        if (state.deployed)
          Failed
        else
          state.status,
      initialized:
        if (state.deployed)
          false
        else
          state.initialized,
      sourceQueues:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          EMPTY_SOURCE_QUEUES
        else
          state.sourceQueues,
      connectorWalAvailable:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.connectorWalAvailable,
      snapshotRequired:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => true)
        else
          state.snapshotRequired,
      snapshotInProgress:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.snapshotInProgress,
      snapshotCaptured:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.snapshotCaptured,
      outputSequence:
        if (state.deployed)
          state.outputSequence + 1
        else
          state.outputSequence,
      subscriberQueues:
        if (state.deployed)
          activeControlQueues(
            state,
            state.outputSequence + 1,
            ResyncRequired
          )
        else
          state.subscriberQueues,
      subscriberNeedsResync:
        if (state.deployed)
          activeResyncFlags(state)
        else
          state.subscriberNeedsResync,
      lastError:
        if (state.deployed)
          SchemaMismatch
        else
          NoError,
      ...state
    },
  }

  action reportBackpressure = all {
    backpressured,
    state' = {
      lastError: QueueFull,
      ...state
    },
  }

  pure def subscriptionAdmissible(s) = and {
    s.status == Running,
    s.initialized,
  }

  pure def subscriptionAdvanceAdmissible(s) =
    subscriptionAdmissible(s)

  action subscribe(subscriber, mode, surface) = all {
    subscriber.in(SUBSCRIBERS),
    subscriptionAdmissible(state),
    not(state.subscriberActive.get(subscriber)),
    state.outputSequence < MAX_SEQUENCE,
    or {
      surface == InternalService,
      mode == Lossy,
    },
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberActive:
        state.subscriberActive.set(subscriber, true),
      subscriberEnding:
        state.subscriberEnding.set(subscriber, false),
      subscriberMode:
        state.subscriberMode.set(subscriber, mode),
      subscriberSurface:
        state.subscriberSurface.set(subscriber, surface),
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberCursor:
        state.subscriberCursor.set(subscriber, -1),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(dataEnvelope(
          state.outputSequence + 1,
          CUSTOMERS,
          state.connectorCursor.get(CUSTOMERS),
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  // The pinned HTTP endpoint has one sender for this modeled pipeline/view.
  // Multiple public consumers are fan-out subscribers and do not each acquire
  // an upstream sender.
  action openUpstreamSender(subscriber, maxBatches) = all {
    subscriber.in(SUBSCRIBERS),
    maxBatches.in(UPSTREAM_BATCH_LIMITS),
    subscriptionAdmissible(state),
    state.subscriberActive.get(subscriber),
    not(state.upstreamSenderActive),
    state' = {
      upstreamSenderActive: true,
      upstreamSenderOwner: subscriber,
      upstreamSenderMaxBatches: maxBatches,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      lastError: NoError,
      ...state
    },
  }

  action rejectConcurrentUpstreamSender = all {
    state.upstreamSenderActive,
    state' = {
      upstreamConcurrentSenderRejected: true,
      lastError: UpstreamSenderConflict,
      ...state
    },
  }

  action receiveUpstreamDataBatch = all {
    state.upstreamSenderActive,
    state.upstreamSenderBatches == 0,
    state' = {
      upstreamSenderBatches: 1,
      lastError: NoError,
      ...state
    },
  }

  // Reaching the caller's explicit positive max_batches count is the only
  // modeled normal HTTP iterator completion and adds no resync envelope.
  action completeUpstreamAtExplicitBatchLimit = all {
    state.upstreamSenderActive,
    state.upstreamSenderMaxBatches == 1,
    state.upstreamSenderBatches == 1,
    state' = {
      upstreamSenderActive: false,
      upstreamTerminalEmitted: false,
      upstreamCompletedByLimit: true,
      lastError: NoError,
      ...state
    },
  }

  // EOF, timeout, transport closure, and sender eviction are indistinguishable
  // continuity failures in the pinned SDK. An unbounded end is terminal,
  // explicitly non-lossless, and forces every active fan-out consumer to
  // resnapshot. The sender owner identifies the single upstream resource; it
  // is not the only downstream subscriber affected by its failure.
  action terminateUpstreamUnexpectedly(cause) = all {
    cause.in(Set(
      CleanEof,
      RequestsTimeout,
      TruncatedChunk,
      SenderEviction
    )),
    state.upstreamSenderActive,
    not(
      state.upstreamSenderMaxBatches == 1
        and state.upstreamSenderBatches == 1
    ),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      upstreamSenderActive: false,
      upstreamTerminalEmitted: true,
      upstreamTerminalKind: ResyncRequired,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: cause,
      upstreamCompletedByLimit: false,
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        SUBSCRIBERS.mapBy(subscriber =>
          state.subscriberActive.get(subscriber)
        ),
      subscriberNeedsResync: activeResyncFlags(state),
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      lastError: CursorUncertain,
      ...state
    },
  }

  action acknowledgeSubscriber(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state.subscriberQueues.get(subscriber).length() > 0,
    state' = {
      subscriberCursor: state.subscriberCursor.set(
        subscriber,
        state.subscriberQueues.get(subscriber)
          .head().sequence
      ),
      subscriberActive: state.subscriberActive.set(
        subscriber,
        not(
          state.subscriberQueues.get(subscriber)
            .head().kind == End
        )
      ),
      subscriberEnding: state.subscriberEnding.set(
        subscriber,
        false
      ),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        if (
          state.subscriberQueues.get(subscriber)
            .head().kind == End
        )
          List()
        else
          state.subscriberQueues.get(subscriber).tail()
      ),
      lastError: NoError,
      ...state
    },
  }

  action signalResyncRequired(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state.subscriberNeedsResync.get(subscriber),
    state.subscriberQueues.get(subscriber).length() == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(controlEnvelope(
          state.outputSequence + 1,
          ResyncRequired,
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  action completeSubscriberResync(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.status == Running,
    state.subscriberActive.get(subscriber),
    state.subscriberNeedsResync.get(subscriber),
    state.subscriberQueues.get(subscriber).length() == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(dataEnvelope(
          state.outputSequence + 1,
          CUSTOMERS,
          state.connectorCursor.get(CUSTOMERS),
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  action emitHeartbeat(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    not(state.subscriberEnding.get(subscriber)),
    state.subscriberQueues.get(subscriber).length()
      < MAX_SUBSCRIBER_QUEUE,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        state.subscriberQueues.get(subscriber).append(
          controlEnvelope(
            state.outputSequence + 1,
            Heartbeat,
            state.viewTotals
          )
        )
      ),
      ...state
    },
  }

  action endSubscription(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    not(state.subscriberEnding.get(subscriber)),
    state.subscriberQueues.get(subscriber).length()
      < MAX_SUBSCRIBER_QUEUE,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        state.subscriberEnding.set(subscriber, true),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        state.subscriberQueues.get(subscriber).append(
          controlEnvelope(
            state.outputSequence + 1,
            End,
            state.viewTotals
          )
        )
      ),
      ...state
    },
  }

  action disconnectSubscriber(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state' = {
      subscriberActive:
        state.subscriberActive.set(subscriber, false),
      subscriberEnding:
        state.subscriberEnding.set(subscriber, false),
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberQueues:
        state.subscriberQueues.set(subscriber, List()),
      // Consumer cancellation also cancels that consumer's global upstream
      // sender. Leaving it active would let a later transport failure enqueue
      // a terminal envelope for an already inactive subscriber.
      upstreamSenderActive:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamSenderActive,
      upstreamSenderOwner:
        if (state.upstreamSenderOwner == subscriber)
          -1
        else
          state.upstreamSenderOwner,
      upstreamSenderMaxBatches:
        if (state.upstreamSenderOwner == subscriber)
          0
        else
          state.upstreamSenderMaxBatches,
      upstreamSenderBatches:
        if (state.upstreamSenderOwner == subscriber)
          0
        else
          state.upstreamSenderBatches,
      upstreamTerminalEmitted:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamTerminalEmitted,
      upstreamTerminalKind:
        if (state.upstreamSenderOwner == subscriber)
          End
        else
          state.upstreamTerminalKind,
      upstreamTerminalLossless:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamTerminalLossless,
      upstreamCompletedByLimit:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamCompletedByLimit,
      lastError: NoError,
      ...state
    },
  }

  action queryKeysetPage(client, afterKey) = all {
    client.in(CLIENTS),
    afterKey.in(QUERY_AFTER_KEYS),
    state.deployed,
    state.initialized,
    state.status.in(Set(Running, Paused)),
    state' = {
      queryOK: state.queryOK.set(client, true),
      queryCustomerCursor:
        state.queryCustomerCursor.set(
          client,
          state.connectorCursor.get(CUSTOMERS)
        ),
      queryOrderCursor:
        state.queryOrderCursor.set(
          client,
          state.connectorCursor.get(ORDERS)
        ),
      queryTotals:
        state.queryTotals.set(client, state.viewTotals),
      queryAfterKey:
        state.queryAfterKey.set(client, afterKey),
      queryKeys:
        state.queryKeys.set(
          client,
          keysetPage(afterKey)
        ),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(
          client,
          keysetLookahead(afterKey)
        ),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          false
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          false
        ),
      lastError: NoError,
      ...state
    },
  }

  action querySnapshot(client) =
    queryKeysetPage(client, -1)

  action rejectQuery(client) = all {
    client.in(CLIENTS),
    not(
      state.deployed
        and state.initialized
        and state.status.in(Set(Running, Paused))
    ),
    state' = {
      queryOK: state.queryOK.set(client, false),
      queryKeys: state.queryKeys.set(client, List()),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(client, List()),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          false
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          false
        ),
      lastError: BackendUnavailable,
      ...state
    },
  }

  // The backend's public page and one-row lookahead each contain the same
  // otherwise encodable key. The wrapper retains this attempted validation
  // window only for the proof state; it emits no snapshot result.
  action rejectDuplicateViewKeyAcrossBoundary(client) = all {
    client.in(CLIENTS),
    state.deployed,
    state.initialized,
    state.status.in(Set(Running, Paused)),
    state' = {
      queryOK: state.queryOK.set(client, false),
      queryAfterKey: state.queryAfterKey.set(client, -1),
      queryKeys: state.queryKeys.set(client, List(0)),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(client, List(0)),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          true
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          true
        ),
      lastError: DuplicateViewKey,
      ...state
    },
  }

  pure val MODEL_CHANGES = Set(
    PutCustomer({ id: 0, country: 0 }),
    PutCustomer({ id: 0, country: 1 }),
    PutCustomer({ id: 1, country: 0 }),
    PutCustomer({ id: 1, country: 1 }),
    RemoveCustomer(0),
    RemoveCustomer(1),
    PutOrder({ id: 0, customerId: 0, amount: 5 }),
    PutOrder({ id: 0, customerId: 1, amount: 10 }),
    PutOrder({ id: 1, customerId: 0, amount: 15 }),
    PutOrder({ id: 1, customerId: 1, amount: 20 }),
    RemoveOrder(0),
    RemoveOrder(1),
  )

  action beginSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    beginTransaction(client)
  }

  action stageSomeChange = {
    nondet client = CLIENTS.oneOf()
    nondet change = MODEL_CHANGES.oneOf()
    stageChange(client, change)
  }

  action commitSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    commitTransaction(client)
  }

  action rejectSomeCommit = {
    nondet client = CLIENTS.oneOf()
    rejectInvalidCommit(client)
  }

  action rollbackSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    rollbackTransaction(client)
  }

  action beginSomeTableSnapshot = {
    nondet table = TABLES.oneOf()
    beginTableSnapshot(table)
  }

  action finishSomeTableSnapshot = {
    nondet table = TABLES.oneOf()
    finishTableSnapshot(table)
  }

  action applySomeTableBatch = {
    nondet table = TABLES.oneOf()
    applyNextTableBatch(table)
  }

  action redeliverSomeTableBatch = {
    nondet table = TABLES.oneOf()
    redeliverLastTableBatch(table)
  }

  action discardSomeReplay = {
    nondet table = TABLES.oneOf()
    discardReplayedTableBatch(table)
  }

  action loseSomeTableWal = {
    nondet table = TABLES.oneOf()
    loseTableWal(table)
  }

  action invalidateSomeCursor = {
    nondet table = TABLES.oneOf()
    invalidateConnectorCursor(table)
  }

  action subscribeSomeClient = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    nondet mode = Set(Reliable, Lossy).oneOf()
    nondet surface =
      Set(InternalService, HttpSse, HttpWebSocket)
        .oneOf()
    subscribe(subscriber, mode, surface)
  }

  action acknowledgeSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    acknowledgeSubscriber(subscriber)
  }

  action signalSomeResync = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    signalResyncRequired(subscriber)
  }

  action completeSomeResync = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    completeSubscriberResync(subscriber)
  }

  action heartbeatSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    emitHeartbeat(subscriber)
  }

  action endSomeSubscription = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    endSubscription(subscriber)
  }

  action disconnectSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    disconnectSubscriber(subscriber)
  }

  action querySomeClient = {
    nondet client = CLIENTS.oneOf()
    nondet afterKey = QUERY_AFTER_KEYS.oneOf()
    queryKeysetPage(client, afterKey)
  }

  action rejectSomeQuery = {
    nondet client = CLIENTS.oneOf()
    rejectQuery(client)
  }

  action rejectSomeDuplicateViewKeyAcrossBoundary = {
    nondet client = CLIENTS.oneOf()
    rejectDuplicateViewKeyAcrossBoundary(client)
  }

  action step = any {
    selectAsyncApi,
    supplyApplicationOwnedExecutionPool,
    rejectAsyncFacadeWithoutExecutionPool,
    selectSyncApi,
    rejectAsyncApiFromSyncMode,
    rejectSyncApiFromAsyncMode,
    admitBorrowedAsyncEngine,
    admitOwnedAsyncEngine,
    admitBorrowedIdleAsyncConnection,
    rejectBorrowedAsyncConnectionWithTransaction,
    closePreparedAsyncFacade,
    beginCooperativeAsyncObservation,
    expireCooperativeAsyncObservationDeadline,
    finishTimedOutAsyncObservationWorker,
    beginAsyncMutation,
    cancelAsyncMutationBeforeAcquire,
    acquireAsyncMutationLock,
    rejectSecondSameConnectableCheckout,
    requestAsyncCancellationAfterAcquire,
    dispatchAsyncFelderaMutation,
    completeAsyncFelderaMutation,
    completeAsyncFelderaMutationUncertain,
    completeAsyncPostVerification,
    finalizeAsyncLedger,
    cleanupAsyncMutation,
    closeOwnedAsyncEngine,
    reconcileUncertainAsyncMutation,
    admitAsyncServiceUnary,
    completeAsyncServiceUnary,
    admitAsyncServiceSubscription,
    reachAsyncSubscriptionProbe,
    reachAsyncSubscriptionPostNext,
    reachAsyncSubscriptionYield,
    suspendAsyncConsumerAtYield,
    resumeAsyncConsumerFromYield,
    beginAsyncServiceDrain,
    beginAsyncServiceClose,
    rejectNewAsyncServiceAdmission,
    timeoutAsyncServiceDrain,
    stopAsyncSubscriptionAtBoundary,
    finishAsyncServiceClose,
    awaitFastApiAsyncProvider,
    enterFastApiLifespan,
    raiseFastApiLifespanBodyError,
    beginFastApiLifespanShutdown,
    raiseFastApiServiceCloseError,
    finishFastApiLifespan,
    configureDurableV3Target(1, 1, Set(0)),
    configureDurableV3Target(2, 2, Set(1)),
    configureDurableV3Target(3, 3, Set(0, 1)),
    acquireExactDurableV3SourceLocks,
    beginDurableV3Operation(DurableApply, 1),
    beginDurableV3Operation(DurableApply, 2),
    beginDurableV3Operation(DurableResnapshot, 1),
    beginDurableV3Operation(DurableResnapshot, 2),
    beginDurableV3Operation(DurableDecommission, 1),
    beginDurableV3Operation(DurableDecommission, 2),
    inspectDurableV3RecoveryAuthority,
    establishFormerDurableV3WorkerTermination,
    explicitlyTakeOverDurableV3Operation,
    rejectStaleDurableV3RecoveryAuthority,
    recordDurableV3ResetVerified,
    resumeDurableV3ResnapshotApply,
    recordDurableV3BackendVerified,
    poisonDurableV3Operation,
    finalizeDurableV3ServingRevision,
    finalizeDurableV3Tombstone,
    recordIdempotentDurableV3ServingReceipt(1),
    recordIdempotentDurableV3ServingReceipt(2),
    retryExactDurableV3Completion(
      1,
      DurableApply,
      0,
      0,
      Set(),
      1,
      1,
      Set(0),
      DurableServingCompletion
    ),
    rejectConflictingDurableV3CompletionReuse(
      1,
      DurableApply,
      0,
      0,
      Set(),
      2,
      2,
      Set(1),
      DurableServingCompletion
    ),
    attemptDurableV3PreparedRead,
    recordDurableV3StructuralEvidence(true),
    recordDurableV3StructuralEvidence(false),
    expireDurableV3StructuralEvidence,
    detectDurableV3ContinuityLoss,
    observeFreshnessWithoutAuthenticatedFrontier,
    acquireSharedReadLease,
    releaseSharedReadLease,
    acquireExclusiveMutationLease,
    releaseExclusiveMutationLease,
    revalidateControlRuntimeUnderExclusiveLease,
    attemptPreparedRead(1),
    attemptPreparedRead(2),
    bufferPreparedDataCallbackResult(1),
    bufferPreparedDataCallbackResult(2),
    postVerifyPreparedDataCallback,
    configureInvalidHttpReadTimeout,
    configureInvalidHttpConnectTimeout,
    restoreFinitePositiveHttpTimeouts,
    beginSubscriptionHttpRead(1),
    beginSubscriptionHttpRead(2),
    completeSubscriptionHttpRead,
    postProbeSubscriptionHttpRead,
    configureDistinctLockAndLedgerConnectables,
    configureCustomOwnershipTable(1),
    configureCustomOwnershipTable(2),
    claimPhysicalIdForForeignPipeline(0),
    claimPhysicalIdForForeignPipeline(1),
    rotateDeploymentIdentityKeyWithoutMigration,
    restoreDeploymentIdentityKey,
    observeRuntimeVersionEnvironmentOverride,
    observePlatformCompilerEnvironmentOverride,
    clearRuntimeCompilerEnvironmentOverrides,
    omitExplicitPinnedRuntimeConfiguration,
    restoreExplicitPinnedRuntimeConfiguration,
    driftDeployedExecutableContentWithoutChangingTags,
    observeIncompleteDeployedExecutableContent,
    driftDeployedNormalizedRuntimeConfigRoot,
    deleteRecreateDeployedBackendWithSameContentAndTags,
    mutateRestoreDeployedBackendWithSameContentAndTags,
    observeLegacyLedgerWithoutBackendIdentity,
    driftControlExecutableContentWithoutChangingIdentity,
    observeIncompleteControlExecutableContent,
    driftControlNormalizedRuntimeConfigRoot,
    deleteRecreateControlBackendWithSameContentAndTags,
    mutateRestoreControlBackendWithSameContentAndTags,
    observeLegacyControlLedgerWithoutBackendIdentity,
    configureNextSameIdentityControlTarget,
    configureNextChangedIdentityControlTarget,
    configureCurrentGenerationControlReset,
    acknowledgeControlResetDestruction,
    acknowledgeControlStartResnapshot,
    acknowledgeControlDecommissionDestruction,
    makeTargetConnectorStateDirty(0),
    makeTargetConnectorStateDirty(1),
    failResetAfterNontransactionalSlotDrop,
    finishVerifiedControlReset,
    loseProcessLocalResnapshotToken,
    changeTargetIdentityAfterToken,
    tamperResnapshotTokenTargetBinding,
    tamperResnapshotTokenPriorCompiledProgram,
    deployControlTargetBackend,
    commitControlLedgerAndOwnership,
    requestControlStartRunning,
    requestControlStartPaused,
    startControlBackend,
    loseControlStartResponseAfterApplied,
    retryExactTargetControlStart,
    resumeControlBackend,
    forceStopControlBackend,
    deleteBackendBeforeTombstoneCommit,
    decommissionControlPipeline,
    loseCommittedDecommissionResult,
    retryCommittedDecommissionTombstone,
    planNativePostgresPipeline,
    acknowledgeGenerationResnapshot,
    inspectDeployment,
    observeOrphanInspectionOwnership,
    observeMissingInspectionOwnership,
    observeWrongPhysicalInspectionOwnership,
    observeMismatchedInspectionOwnershipIdentity,
    advanceInspectableState,
    failObserverCallback,
    raiseControllerBodyError,
    failControllerLifecycleCleanup,
    failControllerAdvisoryAcquireOrRelease,
    observeKnownControllerLockContention,
    bindRuntimeIdentity(STOCK_RUNTIME),
    bindRuntimeIdentity(CDC_RUNTIME),
    bindRuntimeIdentity(ATOMIC_CDC_RUNTIME),
    bindRuntimeIdentity(QUALIFIED_RUNTIME),
    bindRuntimeIdentity(UNATTESTED_RUNTIME),
    observeRuntimeIdentity(STOCK_RUNTIME),
    observeRuntimeIdentity(
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST
    ),
    observeRuntimeIdentity(CDC_RUNTIME),
    observeRuntimeIdentity(ATOMIC_CDC_RUNTIME),
    observeRuntimeIdentity(QUALIFIED_RUNTIME),
    observeRuntimeIdentity(UNATTESTED_RUNTIME),
    configureDeploymentGeneration(1, 1),
    configureDeploymentGeneration(2, 2),
    configureDeploymentGeneration(3, 3),
    recompileChangedSourceContract,
    recordCompiledDeploymentContract(false, true),
    recordCompiledDeploymentContract(true, false),
    recordCompiledDeploymentContract(true, true),
    recordNativeCdcCapability(CdcUnknown),
    recordNativeCdcCapability(CdcAuthFailed),
    recordNativeCdcCapability(CdcUnsupported),
    recordNativeCdcCapability(CdcVerified),
    recordSessionIdentity(FactUnknown),
    recordSessionIdentity(FactFailed),
    recordSessionIdentity(FactVerified),
    recordPostgresObservedIdentity(
      CUSTOMERS,
      POSTGRES_IDENTITY_A
    ),
    recordPostgresObservedIdentity(
      ORDERS,
      POSTGRES_IDENTITY_A
    ),
    observePostgresIdentityUnavailable(CUSTOMERS),
    observePostgresIdentityUnavailable(ORDERS),
    observePostgresPhysicalIdentityDrift(CUSTOMERS),
    observePostgresPhysicalIdentityDrift(ORDERS),
    recordTableReplicationPreflight(
      CUSTOMERS,
      FactVerified,
      FactVerified
    ),
    recordTableReplicationPreflight(
      ORDERS,
      FactVerified,
      FactVerified
    ),
    recordTableReplicationPreflight(
      CUSTOMERS,
      FactFailed,
      FactVerified
    ),
    recordTableReplicationPreflight(
      ORDERS,
      FactVerified,
      FactFailed
    ),
    recordConnectorStateStore(StoreUnknown, DdlUnknown),
    recordConnectorStateStore(StoreMissing, DdlUnknown),
    recordConnectorStateStore(StoreMissing, DdlDenied),
    recordConnectorStateStore(StoreMissing, DdlGranted),
    recordConnectorStateStore(StoreSchemaPrepared, DdlDenied),
    recordConnectorStateStore(StoreSchemaPrepared, DdlGranted),
    recordConnectorStateStore(StoreReady, DdlDenied),
    bindPostgresPreflightEvidence,
    acceptAlphaRelease,
    executeReviewedStateStoreSetup,
    installTruncateGuard(CUSTOMERS),
    installTruncateGuard(ORDERS),
    attemptSourceTruncate(CUSTOMERS),
    attemptSourceTruncate(ORDERS),
    operatorProvisionE2eDatabaseSentinel(false),
    operatorProvisionE2eDatabaseSentinel(true),
    recordExactE2eDatabaseResetAck,
    beginSerializedE2eRun,
    attemptE2eDatabaseReset,
    finishSerializedE2eRun,
    validateProgram,
    requestPostgresOutputSink,
    beginLedgerAdmission,
    applyBackendUnderLedgerLock,
    commitGenerationLedger,
    abortBackendApplyUnderLedgerLock,
    failLedgerCommitAfterBackendSuccess,
    rejectLedgerAdmission,
    reuseAppliedGeneration,
    rejectIdempotentBackendDrift,
    connectorProvisionStateStore,
    finishProvisioning,
    finishInitialization,
    beginSomeTableSnapshot,
    finishSomeTableSnapshot,
    acknowledgeStartResnapshot,
    startRuntime,
    startPaused,
    resumeRuntime,
    pauseRuntime,
    rejectCommunityGracefulStop,
    forceStopCommunity,
    stopRuntime,
    finishStopping,
    deleteProgram,
    markUnavailable,
    markFailed,
    loseStatus,
    resolveUnknown,
    observeStandby,
    observeAwaitingApproval,
    observeBootstrapping,
    observeConcurrentBootstrapping,
    observeSynchronizing,
    observeReplaying,
    observeSuspended,
    continueInitialization,
    recoverRuntime,
    beginSomeTransaction,
    stageSomeChange,
    commitSomeTransaction,
    rejectSomeCommit,
    rollbackSomeTransaction,
    applySomeTableBatch,
    redeliverSomeTableBatch,
    discardSomeReplay,
    loseSomeTableWal,
    invalidateSomeCursor,
    changeSourceSchema(ContractRecompile),
    changeSourceSchema(ContractRebuildResnapshot),
    reportBackpressure,
    subscribeSomeClient,
    openUpstreamSender(0, 0),
    openUpstreamSender(0, 1),
    openUpstreamSender(1, 0),
    openUpstreamSender(1, 1),
    rejectConcurrentUpstreamSender,
    receiveUpstreamDataBatch,
    completeUpstreamAtExplicitBatchLimit,
    terminateUpstreamUnexpectedly(CleanEof),
    terminateUpstreamUnexpectedly(RequestsTimeout),
    terminateUpstreamUnexpectedly(TruncatedChunk),
    terminateUpstreamUnexpectedly(SenderEviction),
    acknowledgeSomeSubscriber,
    signalSomeResync,
    completeSomeResync,
    heartbeatSomeSubscriber,
    endSomeSubscription,
    disconnectSomeSubscriber,
    querySomeClient,
    rejectSomeQuery,
    rejectSomeDuplicateViewKeyAcrossBoundary,
  }

  // Under the fairness assumptions documented in the literate spec—no new
  // commits, retained WAL, a scheduled running worker, and reliable consumers
  // eventually acknowledging—the independently moving connectors converge.
  temporal eventuallyQuiescent =
    and {
      admittedDeployment(state),
      state.status == Running,
      TABLES.exists(table =>
        not(tableCaughtUp(state, table))
      ),
    }.leadsTo(caughtUp)
}
```

### 20.2 Deterministic scenario tests

```quint pgviewkit_tests.qnt +=
module PgViewKitTests {
  import PgViewKit.* from "pgviewkit"

  action recordVerifiedPostgresPreflight =
    recordSessionIdentity(FactVerified)
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordTableReplicationPreflight(
        CUSTOMERS,
        FactVerified,
        FactVerified
      ))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactVerified
      ))
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))

  action admitVerifiedNativeCdc =
    selectFutureQualifiedRuntimeFixture
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)

  action bootstrapBothTables = admitVerifiedNativeCdc
    .then(compileDeploy)
    .then(finishProvisioning)
    .then(finishInitialization)
    .then(beginTableSnapshot(CUSTOMERS))
    .then(finishTableSnapshot(CUSTOMERS))
    .then(beginTableSnapshot(ORDERS))
    .then(finishTableSnapshot(ORDERS))

  action commitCustomerAndOrder(amount) =
    beginTransaction(0)
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: amount,
        })
      ))
      .then(commitTransaction(0))

  action deployControlGenerationOneStopped =
    acquireExclusiveMutationLease
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(releaseExclusiveMutationLease)

  action startThenForceStopControlGenerationOne =
    acquireExclusiveMutationLease
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(forceStopControlBackend)
      .then(releaseExclusiveMutationLease)

  action startControlGenerationOneRunning =
    deployControlGenerationOneStopped
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartRunning)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)

  action startControlGenerationOnePaused =
    deployControlGenerationOneStopped
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)

  action deployDurableV3GenerationOne =
    acquireExactDurableV3SourceLocks
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3ServingRevision)

  action resnapshotDurableV3GenerationTwo =
    configureDurableV3Target(2, 2, Set(1))
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableResnapshot,
        2
      ))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(resumeDurableV3ResnapshotApply)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3ServingRevision)

  run asyncFacadeRequiresApplicationOwnedExecutionPoolTest =
    init
      .then(selectAsyncApi)
      .then(rejectAsyncFacadeWithoutExecutionPool)
      .then(check(and {
        state.asyncSystem.executionPoolMissingRejected,
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolNotSupplied,
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.executionPoolLeases == 0,
        safety,
      }))

  run preparedFacadeReleasesButDoesNotCloseSharedExecutionPoolTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(closePreparedAsyncFacade)
      .then(check(and {
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolApplicationOwned,
        state.asyncSystem.executionPoolLifecycle
          == ExecutionPoolOpen,
        state.asyncSystem.executionPoolLeases == 0,
        not(state.asyncSystem.preparedFacadeClosedPool),
        safety,
      }))

  run cooperativeObservationDeadlineRetainsWorkerPermitTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginCooperativeAsyncObservation)
      .then(expireCooperativeAsyncObservationDeadline)
      .then(check(and {
        state.asyncSystem.observationDeadlineExpired,
        state.asyncSystem.observationCallerReturned,
        state.asyncSystem.observationWorkerActive,
        state.asyncSystem.observationPermitHeld,
        not(state.asyncSystem.observationWorkerCompleted),
        safety,
      }))
      .then(finishTimedOutAsyncObservationWorker)
      .then(check(and {
        state.asyncSystem.observationWorkerCompleted,
        not(state.asyncSystem.observationWorkerActive),
        not(state.asyncSystem.observationPermitHeld),
        safety,
      }))

  run durableV3ApplyAppendsRevisionAndServesWithoutOperationTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.revisionManifestIdentities
          == List(1),
        state.durableV3.headState == HeadServing,
        not(state.durableV3.operationPresent),
        state.durableV3.readAdmitted,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3CompletionReceiptMakesRetryIdempotentAndRejectsReuseTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(retryExactDurableV3Completion(
        1,
        DurableApply,
        0,
        0,
        Set(),
        1,
        1,
        Set(0),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionRetryMatched,
        not(state.durableV3.completionConflictRejected),
        state.durableV3.completionPresent.get(1),
        not(state.durableV3.operationPresent),
        state.durableV3.revisionGenerations == List(1),
        safety,
      }))
      .then(rejectConflictingDurableV3CompletionReuse(
        1,
        DurableApply,
        0,
        0,
        Set(),
        2,
        2,
        Set(1),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionConflictRejected,
        not(state.durableV3.completionRetryMatched),
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.headGeneration == 1,
        safety,
      }))

  run durableV3ServingNoopReceiptUsesAdmissionTransactionTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordIdempotentDurableV3ServingReceipt(2))
      .then(check(and {
        state.durableV3.headState == HeadServing,
        state.durableV3.headGeneration == 1,
        state.durableV3.revisionGenerations == List(1),
        not(state.durableV3.operationPresent),
        state.durableV3.completionPresent.get(2),
        not(state.durableV3.sourceLocksHeld),
        durableControlV3Invariant,
        safety,
      }))
      .then(retryExactDurableV3Completion(
        2,
        DurableApply,
        1,
        1,
        Set(0),
        1,
        1,
        Set(0),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionRetryMatched,
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.headGeneration == 1,
        not(state.durableV3.operationPresent),
        safety,
      }))

  run durableV3ResetPoisonsAndExcludesReadsUntilExactResumeTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(configureDurableV3Target(2, 2, Set(1)))
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableResnapshot,
        2
      ))
      .then(attemptDurableV3PreparedRead)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(check(and {
        state.durableV3.headState == HeadPoisoned,
        state.durableV3.operationPresent,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
        not(state.durableV3.readAdmitted),
        durableControlV3Invariant,
        safety,
      }))
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(resumeDurableV3ResnapshotApply)
      .then(check(and {
        state.durableV3.operationId == 2,
        state.durableV3.ownerEpoch == 2,
        state.durableV3.stateEpoch == 3,
        state.durableV3.operationPhase == DurableApplying,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3UnknownFormerWorkerCannotAuthorizeTakeoverTest =
    init
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(check(and {
        not(state.durableV3.formerWorkerTerminationEstablished),
        not(v3CrossProcessTakeoverAdmissible(state)),
        state.durableV3.ownerEpoch == 1,
        state.durableV3.stateEpoch == 1,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3TakeoverFencesStaleRecoveryAuthorityTest =
    init
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(explicitlyTakeOverDurableV3Operation)
      .then(rejectStaleDurableV3RecoveryAuthority)
      .then(check(and {
        state.durableV3.ownerEpoch == 2,
        state.durableV3.stateEpoch == 2,
        not(state.durableV3.formerWorkerTerminationEstablished),
        state.durableV3.staleRecoveryAuthorityRejected,
        not(v3RecoveryAuthorityCurrent(state)),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3SourceLocksUseExactGlobalOrderAcrossSwapTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(configureDurableV3Target(2, 2, Set(1)))
      .then(acquireExactDurableV3SourceLocks)
      .then(check(and {
        state.durableV3.currentSourceIds == Set(0),
        state.durableV3.targetSourceIds == Set(1),
        state.durableV3.sourceLockOrder == List(0, 1),
        v3SourceLockOrderExact(state),
        v3SourceLocksStrictlyIncrease(state),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3RevisionsRemainAppendOnlyAcrossResnapshotTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(resnapshotDurableV3GenerationTwo)
      .then(check(and {
        state.durableV3.revisionGenerations
          == List(1, 2),
        state.durableV3.revisionManifestIdentities
          == List(1, 2),
        state.durableV3.headGeneration == 2,
        state.durableV3.headManifestIdentity == 2,
        state.durableV3.headState == HeadServing,
        not(state.durableV3.operationPresent),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3DecommissionFinalizesPermanentTombstoneTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableDecommission,
        2
      ))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3Tombstone)
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.headState == HeadTombstoned,
        not(state.durableV3.operationPresent),
        state.durableV3.currentSourceIds.size() == 0,
        state.durableV3.revisionGenerations == List(1),
        not(state.durableV3.readAdmitted),
        durableControlV3Invariant,
        safety,
      }))

  run structuralReadyNeverInventsEndToEndFreshnessTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(recordDurableV3StructuralEvidence(true))
      .then(observeFreshnessWithoutAuthenticatedFrontier)
      .then(check(and {
        state.durableV3.structuralReadiness
          == StructuralReady,
        not(state.durableV3.authenticatedSourceFrontier),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        durableControlV3Invariant,
        safety,
      }))
      .then(expireDurableV3StructuralEvidence)
      .then(check(and {
        state.durableV3.structuralReadiness
          == StructuralUnknown,
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))

  run continuityLossIsStickyUntilCompletedResnapshotTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(detectDurableV3ContinuityLoss)
      .then(recordDurableV3StructuralEvidence(true))
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.sourceContinuity
          == ResnapshotRequired,
        state.durableV3.structuralReadiness
          == StructuralUnknown,
        not(state.durableV3.readAdmitted),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))
      .then(resnapshotDurableV3GenerationTwo)
      .then(check(and {
        state.durableV3.sourceContinuity
          == NoLossDetected,
        state.durableV3.headState == HeadServing,
        state.durableV3.revisionGenerations
          == List(1, 2),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))

  run syncAndAsyncPublicModesCannotMixTest =
    init
      .then(selectSyncApi)
      .then(rejectAsyncApiFromSyncMode)
      .then(check(and {
        state.asyncSystem.apiMode == ApiSync,
        state.asyncSystem.mixedModeRejected,
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.felderaMutationDispatches == 0,
        state.asyncSystem.databaseWorkerThreads == 0,
        safety,
      }))

  run asyncModeRejectsSynchronousCounterpartsTest =
    init
      .then(selectAsyncApi)
      .then(rejectSyncApiFromAsyncMode)
      .then(check(and {
        state.asyncSystem.apiMode == ApiAsync,
        state.asyncSystem.mixedModeRejected,
        state.asyncSystem.felderaMutationDispatches == 0,
        safety,
      }))

  run borrowedActiveAsyncConnectionTransactionFailsBeforeIoTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(rejectBorrowedAsyncConnectionWithTransaction)
      .then(check(and {
        state.asyncSystem.connectableOwnership
          == BorrowedAsyncConnection,
        state.asyncSystem.callerTransactionPresent,
        state.asyncSystem.callerTransactionRejected,
        not(state.asyncSystem.connectableAdmitted),
        not(state.asyncSystem.nativeAsyncDbAwaited),
        state.asyncSystem.controlCheckouts == 0,
        not(state.asyncSystem.connectableClosedByWrapper),
        safety,
      }))

  run nativeAsyncControlUsesOneSessionAndCleansBorrowedConnectionTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedIdleAsyncConnection)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(rejectSecondSameConnectableCheckout)
      .then(check(and {
        state.asyncSystem.nativeAsyncDbAwaited,
        state.asyncSystem.databaseWorkerThreads == 0,
        state.asyncSystem.controlCheckouts == 1,
        state.asyncSystem.lockSession
          == state.asyncSystem.controlSession,
        state.asyncSystem.ledgerSession
          == state.asyncSystem.controlSession,
        state.asyncSystem.schemaSession
          == state.asyncSystem.controlSession,
        state.asyncSystem.preflightSession
          == state.asyncSystem.controlSession,
        state.asyncSystem.stateReadSession
          == state.asyncSystem.controlSession,
        state.asyncSystem.secondCheckoutRejected,
        not(state.asyncSystem.poolDeadlocked),
        safety,
      }))
      .then(dispatchAsyncFelderaMutation)
      .then(completeAsyncFelderaMutation)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(cleanupAsyncMutation)
      .then(check(and {
        state.asyncSystem.phase == AsyncCompleted,
        state.asyncSystem.unlockCompleted,
        state.asyncSystem.implicitTransactionCleaned,
        not(state.asyncSystem.implicitTransactionOpen),
        state.asyncSystem.controlCheckouts == 0,
        not(state.asyncSystem.connectableClosedByWrapper),
        state.asyncSystem.felderaMutationDispatches == 1,
        safety,
      }))

  run cancellationBeforeAsyncAcquireDispatchesNothingTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginAsyncMutation)
      .then(cancelAsyncMutationBeforeAcquire)
      .then(check(and {
        state.asyncSystem.phase
          == AsyncCancellationSurfaced,
        state.asyncSystem.cancellationSurfaced,
        not(state.asyncSystem.cancellationAfterAcquire),
        not(state.asyncSystem.advisoryLockHeld),
        state.asyncSystem.felderaMutationDispatches == 0,
        state.asyncSystem.felderaWorkers == 0,
        state.asyncSystem.implicitTransactionCleaned,
        safety,
      }))

  run cancellationAfterAcquireWaitsForWorkerLedgerAndUnlockTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(requestAsyncCancellationAfterAcquire)
      .then(dispatchAsyncFelderaMutation)
      .then(check(and {
        state.asyncSystem.felderaWorkers == 1,
        state.asyncSystem.cancellationRequested,
        not(state.asyncSystem.cancellationSurfaced),
        state.asyncSystem.advisoryLockHeld,
        safety,
      }))
      .then(completeAsyncFelderaMutation)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(check(and {
        state.asyncSystem.ledgerFinalized,
        not(state.asyncSystem.cancellationSurfaced),
        state.asyncSystem.advisoryLockHeld,
        state.asyncSystem.implicitTransactionOpen,
        safety,
      }))
      .then(cleanupAsyncMutation)
      .then(check(and {
        state.asyncSystem.phase
          == AsyncCancellationSurfaced,
        state.asyncSystem.cancellationSurfaced,
        state.asyncSystem.felderaWorkerCompleted,
        state.asyncSystem.postVerificationCompleted,
        state.asyncSystem.ledgerFinalized,
        state.asyncSystem.unlockCompleted,
        not(state.asyncSystem.advisoryLockHeld),
        not(state.asyncSystem.implicitTransactionOpen),
        state.asyncSystem.felderaWorkers == 0,
        safety,
      }))

  run uncertainAsyncMutationReconcilesWithoutSecondDispatchTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitOwnedAsyncEngine)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(dispatchAsyncFelderaMutation)
      .then(requestAsyncCancellationAfterAcquire)
      .then(completeAsyncFelderaMutationUncertain)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(cleanupAsyncMutation)
      .then(reconcileUncertainAsyncMutation)
      .then(check(and {
        state.asyncSystem.externalMutationUncertain,
        state.asyncSystem.reconciliationCompleted,
        state.asyncSystem.felderaMutationDispatches == 1,
        state.asyncSystem.nativeAsyncDbAwaited,
        not(state.asyncSystem.advisoryLockHeld),
        state.asyncSystem.cancellationSurfaced,
        safety,
      }))
      .then(closeOwnedAsyncEngine)
      .then(check(and {
        state.asyncSystem.connectableOwnership
          == OwnedAsyncEngine,
        state.asyncSystem.connectableClosedByWrapper,
        safety,
      }))

  run serviceDrainTimeoutStaysDrainingAndRejectsNewWorkTest =
    init
      .then(admitAsyncServiceUnary)
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionProbe)
      .then(beginAsyncServiceDrain)
      .then(rejectNewAsyncServiceAdmission)
      .then(timeoutAsyncServiceDrain)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceDraining,
        state.asyncSystem.newAdmissionRejected,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.drainTimedOut,
        state.asyncSystem.unaryActive == 1,
        state.asyncSystem.subscriptionsActive == 1,
        safety,
      }))
      .then(completeAsyncServiceUnary)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(beginAsyncServiceClose)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.unaryActive == 0,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run consumerOwnedSuspendedYieldDelaysServiceCloseTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionYield)
      .then(suspendAsyncConsumerAtYield)
      .then(beginAsyncServiceClose)
      .then(timeoutAsyncServiceDrain)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceDraining,
        state.asyncSystem.subscriptionBoundary
          == SubscriptionConsumerSuspendedYield,
        state.asyncSystem.subscriptionsActive == 1,
        state.asyncSystem.subscriptionWorkerActive,
        state.asyncSystem.drainTimedOut,
        safety,
      }))
      .then(resumeAsyncConsumerFromYield)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionsActive == 0,
        safety,
      }))

  run serviceStopSignalIsObservedAtPermitBoundaryTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(beginAsyncServiceClose)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run serviceStopSignalIsObservedAfterBlockingNextTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionPostNext)
      .then(beginAsyncServiceClose)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run fastApiAwaitsAsyncProviderAndPreservesPrimaryLifespanErrorTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(awaitFastApiAsyncProvider)
      .then(enterFastApiLifespan)
      .then(raiseFastApiLifespanBodyError)
      .then(beginFastApiLifespanShutdown)
      .then(finishAsyncServiceClose)
      .then(raiseFastApiServiceCloseError)
      .then(finishFastApiLifespan)
      .then(check(and {
        state.asyncSystem.fastApiAsyncProviderAwaited,
        not(state.asyncSystem.fastApiProviderWorkerUsed),
        state.asyncSystem.lifespanPhase == LifespanExited,
        state.asyncSystem.lifespanPrimaryError,
        state.asyncSystem.lifespanCloseError,
        state.asyncSystem.lifespanPrimaryErrorPreserved,
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        safety,
      }))

  run customOwnershipTableIsForwardedToInspectionReaderTest =
    init
      .then(configureCustomOwnershipTable(2))
      .then(check(and {
        state.ledgerOwnershipTableId == 2,
        state.inspectionReaderOwnershipTableId == 2,
        state.inspectionReaderOwnershipTableId
          == state.ledgerOwnershipTableId,
        safety,
      }))

  run exclusiveControlRequiresInFenceRuntimeRevalidationTest =
    init
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        state.controlLiveValidationRevision == -1,
        not(controlApplyAdmissible(state)),
        safety,
      }))
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(check(and {
        state.controlLiveValidationRevision
          == state.controlObservationRevision,
        controlApplyAdmissible(state),
        safety,
      }))

  run postgresPhysicalIdentityDriftBlocksFencedMutationTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(observePostgresPhysicalIdentityDrift(CUSTOMERS))
      .then(acquireExclusiveMutationLease)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(postgresObservedIdentityMatchesManifest(state)),
        not(controlLiveRevalidationAdmissible(state)),
        state.controlLiveValidationRevision == -1,
        not(controlApplyAdmissible(state)),
        not(resetForResnapshotAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        not(state.pipelineNameTombstoned),
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        safety,
      }))

  run postgresPhysicalIdentityDriftBlocksFencedResumeTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)
      .then(observePostgresPhysicalIdentityDrift(ORDERS))
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        not(postgresObservedIdentityMatchesManifest(state)),
        not(controlLiveRevalidationAdmissible(state)),
        not(controlResumeAdmissible(state)),
        state.controlLiveValidationRevision == -1,
        safety,
      }))

  run uncertainPausedStartRetryReconcilesWithoutCleanStateTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(loseControlStartResponseAfterApplied)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        state.controlStartResponseUncertain,
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(retryExactTargetControlStart)
      .then(check(and {
        state.controlBackendPaused,
        state.controlStartRetryRecovered,
        not(state.controlStartResponseUncertain),
        safety,
      }))

  run keyedDeploymentIdentityFailsClosedOnRotationTest =
    init
      .then(check(and {
        deploymentIdentitiesAdmissible(state),
        not(state.rawCompilerHashPersisted),
        safety,
      }))
      .then(rotateDeploymentIdentityKeyWithoutMigration)
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(deploymentIdentitiesAdmissible(state)),
        not(controlApplyAdmissible(state)),
        state.controlDurableGeneration == 0,
        state.controlBackendIdentity == ControlBackendMissing,
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(restoreDeploymentIdentityKey)
      .then(check(and {
        deploymentIdentitiesAdmissible(state),
        safety,
      }))

  run globalPhysicalOwnershipConflictFailsBeforeApplyTest =
    init
      .then(claimPhysicalIdForForeignPipeline(0))
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(targetOwnershipAvailable(state)),
        not(controlApplyAdmissible(state)),
        state.physicalOwner.get(0)
          == PhysicalOwnedByForeign,
        state.controlBackendIdentity == ControlBackendMissing,
        state.controlDurableGeneration == 0,
        safety,
      }))

  run firstCreateUncertainRetryCausallyReassertsBeforeCommitTest =
    init
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendTarget,
        state.controlDurableGeneration == 0,
        not(state.pendingTargetBackendObservedBeforeReassert),
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
        state.controlBackendPipelineUuid == 1,
        state.controlBackendCoreVersion == 1,
        safety,
      }))
      // A controller crash releases the session lease but leaves the exact
      // stopped target backend.
      .then(releaseExclusiveMutationLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.pendingTargetBackendObservedBeforeReassert,
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
        state.controlCausalPipelineUuid == 1,
        state.controlCausalCoreVersion == 2,
        state.controlDurableGeneration == 0,
        safety,
      }))
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableBackendIdentityTrusted,
        state.controlDurableBackendPipelineUuid == 1,
        state.controlDurableBackendCoreVersion == 2,
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        state.pendingTargetBackendObservedBeforeReassert,
        not(state.controlDeployResponseCausal),
        safety,
      }))

  run controlUuidAndCoreVersionBlockDeleteRecreateAbaTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(check(and {
        controlBackendIdentityMatchesDurable(state),
        state.controlDurableBackendIdentityTrusted,
        safety,
      }))
      .then(deleteRecreateControlBackendWithSameContentAndTags)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        state.controlBackendExecutableContentIdentity
          == state.controlPriorProgramIdentity,
        not(controlBackendIdentityMatchesDurable(state)),
        not(state.lastPreparedReadAdmitted),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlResetDestruction)
      .then(acknowledgeControlStartResnapshot)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlResumeAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))

  run controlCoreVersionBlocksMutateRestorePostDataAbaTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      .then(mutateRestoreControlBackendWithSameContentAndTags)
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        state.controlBackendPipelineUuid
          == state.controlDurableBackendPipelineUuid,
        state.controlBackendCoreVersion
          != state.controlDurableBackendCoreVersion,
        state.preparedDataCallbackResultDiscarded,
        not(state.preparedDataCallbackResultDelivered),
        safety,
      }))

  run controlUuidBlocksDeleteRecreateSubscriptionAbaTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(completeSubscriptionHttpRead)
      .then(deleteRecreateControlBackendWithSameContentAndTags)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.subscriptionReadBatchDiscarded,
        not(state.subscriptionReadBatchDelivered),
        not(controlBackendIdentityMatchesDurable(state)),
        safety,
      }))

  run legacyControlLedgerWithoutUuidVersionFailsClosedTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(observeLegacyControlLedgerWithoutBackendIdentity)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        not(state.controlDurableBackendIdentityTrusted),
        state.controlDurableBackendPipelineUuid == 0,
        state.controlDurableBackendCoreVersion == 0,
        not(state.lastPreparedReadAdmitted),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlResetDestruction)
      .then(acknowledgeControlStartResnapshot)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlResumeAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))

  run forcedStopAcknowledgementWithoutResetIsForbiddenTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(startThenForceStopControlGenerationOne)
      .then(configureCurrentGenerationControlReset)
      .then(acknowledgeControlStartResnapshot)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(check(and {
        state.controlStartAcknowledged,
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        not(controlStartAdmissible(state)),
        not(state.resnapshotTokenPresent),
        safety,
      }))
      .then(acknowledgeControlResetDestruction)
      .then(finishVerifiedControlReset)
      .then(check(and {
        physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        ),
        resnapshotTokenMatchesTarget(state),
        controlStartAdmissible(state),
        safety,
      }))

  run staleResnapshotTokenCannotAuthorizeApplyTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        resnapshotTokenMatchesTransition(state),
        state.tokenTargetProgramIdentity
          == state.controlTargetProgramIdentity,
        controlApplyAdmissible(state),
        safety,
      }))
      .then(changeTargetIdentityAfterToken)
      .then(check(and {
        state.resnapshotTokenPresent,
        state.tokenTargetProgramIdentity
          != state.controlTargetProgramIdentity,
        not(resnapshotTokenMatchesTransition(state)),
        not(controlApplyAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableGeneration == 1,
        safety,
      }))

  run resnapshotTokenHmacRejectsBindingAndPriorProgramTamperingTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        resnapshotTokenWellFormed(state),
        state.resnapshotTokenAuthenticationValid,
        state.tokenPriorProgramRevalidated,
        state.tokenPriorCompiledProgramIdentity
          == state.tokenPriorProgramIdentity,
        safety,
      }))
      .then(tamperResnapshotTokenTargetBinding)
      .then(check(and {
        state.resnapshotTokenPresent,
        not(state.resnapshotTokenAuthenticationValid),
        not(resnapshotTokenWellFormed(state)),
        not(controlApplyAdmissible(state)),
        safety,
      }))
      // Repeating the verified reset remints a fresh authenticated token.
      .then(finishVerifiedControlReset)
      .then(tamperResnapshotTokenPriorCompiledProgram)
      .then(check(and {
        state.resnapshotTokenPresent,
        not(state.resnapshotTokenAuthenticationValid),
        not(state.tokenPriorProgramRevalidated),
        state.tokenPriorCompiledProgramIdentity
          != state.tokenPriorProgramIdentity,
        not(resnapshotTokenWellFormed(state)),
        not(controlApplyAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        safety,
      }))

  run partialSlotDropAndTransitionCrashRetryAreRecoverableTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(startThenForceStopControlGenerationOne)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(failResetAfterNontransactionalSlotDrop)
      .then(check(and {
        state.resetMayBePartial,
        not(state.connectorSlotsPresent.get(0)),
        state.connectorRowsPresent.get(0),
        not(state.resnapshotTokenPresent),
        safety,
      }))
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(loseProcessLocalResnapshotToken)
      .then(releaseExclusiveMutationLease)
      // The durable ledger is still prior. Exact stopped target is admissible
      // for a repeated reset that remints process-local authority.
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.pendingTargetBackendObservedBeforeReassert,
        state.controlDesiredBodyCausallyReasserted,
        state.controlDeployResponseCausal,
        state.controlCausalPipelineUuid
          == state.controlBackendPipelineUuid,
        resnapshotTokenMatchesTransition(state),
        state.controlDurableGeneration == 1,
        safety,
      }))
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 2,
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableBackendIdentityTrusted,
        state.controlDurableBackendPipelineUuid
          == state.controlBackendPipelineUuid,
        state.controlDurableBackendCoreVersion
          == state.controlBackendCoreVersion,
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        safety,
      }))

  run sharedReadsExcludeMutationAndFenceOldGenerationTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireSharedReadLease)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        state.sharedReadLeases == 2,
        state.lastPreparedReadAdmitted,
        state.lastPreparedReadUsedLockSession,
        not(state.exclusiveMutationLease),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(releaseSharedReadLease)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.exclusiveMutationLease,
        state.sharedReadLeases == 0,
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        not(state.lastPreparedReadAdmitted),
        not(state.lastPreparedReadUsedLockSession),
        not(preparedReadAdmissible(state, 1)),
        preparedReadAdmissible(state, 2),
        safety,
      }))
      .then(attemptPreparedRead(2))
      .then(check(and {
        state.lastPreparedReadAdmitted,
        state.lastPreparedReadUsedLockSession,
        state.lastPreparedReadGeneration == 2,
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(configureDistinctLockAndLedgerConnectables)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(2))
      .then(check(and {
        state.lastPreparedReadAdmitted,
        not(state.sharedLockLedgerSameConnectable),
        not(state.lastPreparedReadUsedLockSession),
        safety,
      }))

  run subscriptionNetworkReadReleasesLeaseAndDeliversAfterExactPostProbeTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(check(and {
        state.subscriptionReadInFlight,
        state.subscriptionReadPreProbeExact,
        state.sharedReadLeases == 0,
        not(state.subscriptionReadOwnsSharedLease),
        felderaHttpTimeoutsAdmissible(state),
        safety,
      }))
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.subscriptionReadPostProbeExact,
        state.subscriptionReadBatchDelivered,
        not(state.subscriptionReadBatchDiscarded),
        state.subscriptionReadExpectedGeneration == 1,
        safety,
      }))
      .then(releaseSharedReadLease)

  run preparedDataPostProbeAcceptsPausedServingStateTest =
    init
      .then(startControlGenerationOnePaused)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        state.preparedDataCallbackPostProbeExact,
        state.preparedDataCallbackResultDelivered,
        not(state.preparedDataCallbackResultDiscarded),
        safety,
      }))
      .then(releaseSharedReadLease)

  run preparedDataPostProbeDiscardsAfterOutOfBandStopTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      // This is an out-of-band backend stop, not a controller mutation: the
      // shared lease is still held and the post callback must detect it.
      .then(forceStopControlBackend)
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        not(state.controlBackendRunning),
        not(state.controlBackendPaused),
        not(state.preparedDataCallbackPostProbeExact),
        not(state.preparedDataCallbackResultDelivered),
        state.preparedDataCallbackResultDiscarded,
        safety,
      }))
      .then(releaseSharedReadLease)

  run mutationMayProceedDuringBlockedReadAndStaleBatchIsDiscardedTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(forceStopControlBackend)
      .then(check(and {
        state.subscriptionReadInFlight,
        state.exclusiveMutationLease,
        not(state.controlBackendRunning),
        state.sharedReadLeases == 0,
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        not(state.subscriptionReadPostProbeExact),
        not(state.subscriptionReadBatchDelivered),
        state.subscriptionReadBatchDiscarded,
        safety,
      }))
      .then(releaseSharedReadLease)

  run tagStableExecutableDriftFailsPostDataProbeTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(driftControlExecutableContentWithoutChangingIdentity)
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlBackendExecutableContentIdentity
          != state.controlPriorProgramIdentity,
        not(preparedReadAdmissible(state, 1)),
        state.subscriptionReadBatchDiscarded,
        not(state.subscriptionReadBatchDelivered),
        safety,
      }))
      .then(releaseSharedReadLease)

  run finitePositiveSdkTransportTimeoutsAreMandatoryTest =
    init
      .then(startControlGenerationOneRunning)
      .then(configureInvalidHttpReadTimeout)
      .then(acquireSharedReadLease)
      .then(check(and {
        not(felderaHttpTimeoutsAdmissible(state)),
        not(preparedSubscriptionReadAdmissible(state, 1)),
        state.lastError == HttpTimeoutInvalid,
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(restoreFinitePositiveHttpTimeouts)
      .then(configureInvalidHttpConnectTimeout)
      .then(acquireSharedReadLease)
      .then(check(and {
        not(felderaHttpTimeoutsAdmissible(state)),
        not(preparedSubscriptionReadAdmissible(state, 1)),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(restoreFinitePositiveHttpTimeouts)
      .then(check(and {
        felderaHttpTimeoutsAdmissible(state),
        safety,
      }))

  run changedTargetMustAlreadyBeCleanThenOwnershipMovesTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextChangedIdentityControlTarget)
      .then(makeTargetConnectorStateDirty(1))
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        state.controlPriorPhysicalIds == Set(0),
        state.controlTargetPhysicalIds == Set(1),
        safety,
      }))

  run identityChangingTransitionClaimsNewAndReleasesOldTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextChangedIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        state.tokenPriorPhysicalIds == Set(0),
        state.tokenTargetPhysicalIds == Set(1),
        state.tokenTargetProgramIdentity
          == state.controlTargetProgramIdentity,
        resnapshotTokenMatchesTransition(state),
        safety,
      }))
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 2,
        state.physicalOwner.get(0) == PhysicalUnowned,
        state.physicalOwner.get(1)
          == PhysicalOwnedByCurrent,
        state.controlPriorPhysicalIds == Set(1),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(check(and {
        state.controlBackendRunning,
        state.connectorRowsPresent.get(1),
        state.connectorSlotsPresent.get(1),
        safety,
      }))
      .then(loseControlStartResponseAfterApplied)
      .then(check(and {
        state.controlStartResponseUncertain,
        resnapshotTokenMatchesTarget(state),
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(retryExactTargetControlStart)
      .then(check(and {
        state.controlBackendRunning,
        state.controlStartRetryRecovered,
        not(state.controlStartResponseUncertain),
        safety,
      }))

  run decommissionRetryReleasesIdsAndTombstoneBlocksRecreateTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deleteBackendBeforeTombstoneCommit)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendMissing,
        not(state.pipelineNameTombstoned),
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        not(state.decommissionDestructiveAcknowledged),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        controlDecommissionAdmissible(state),
        safety,
      }))
      .then(decommissionControlPipeline)
      .then(check(and {
        state.pipelineNameTombstoned,
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlPriorPhysicalIds == Set(),
        state.physicalOwner.get(0) == PhysicalUnowned,
        state.controlBackendIdentity == ControlBackendMissing,
        not(controlApplyAdmissible(state)),
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))

  run uncertainCommittedDecommissionRetryRecognizesExactTombstoneTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlDecommissionDestruction)
      .then(decommissionControlPipeline)
      .then(loseCommittedDecommissionResult)
      .then(check(and {
        state.decommissionCommitOutcomeUncertain,
        state.pipelineNameTombstoned,
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlPriorProgramIdentity == 1,
        state.controlPriorPhysicalIds == Set(),
        state.controlBackendIdentity == ControlBackendMissing,
        state.physicalOwner.get(0) == PhysicalUnowned,
        safety,
      }))
      .then(acknowledgeControlDecommissionDestruction)
      .then(retryCommittedDecommissionTombstone)
      .then(check(and {
        not(state.decommissionCommitOutcomeUncertain),
        state.decommissionRetryObservedCommittedTombstone,
        state.pipelineNameTombstoned,
        not(controlApplyAdmissible(state)),
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))

  run validationIsNonMutatingAndIdentityBoundTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.validatedRuntimeIdentity == QUALIFIED_RUNTIME,
        state.runtimeQualificationReason
          == QualificationQualified,
        state.validatedRuntimeIdentity
          == state.runtimeIdentity,
        state.validatedSchemaVersion
          == state.sourceSchemaVersion,
        state.validatedGeneration == 1,
        state.validatedManifestIdentity == 1,
        state.runtimeIdentity.version == 325,
        state.runtimeIdentity.revision == 80,
        state.runtimeIdentity.buildId == 325001,
        state.runtimeIdentity.platform == 64,
        state.runtimeIdentity.imageDigestPresent,
        state.status == NotFound,
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        state.sourcePosition.get(CUSTOMERS) == 0,
        state.sourcePosition.get(ORDERS) == 0,
        state.connectorDdlPrivilege == DdlGranted,
        state.ledgerGeneration == 0,
        not(state.ledgerLockHeld),
        state.lastError == NoError,
        safety,
      }))

  run planAndInspectionAreMutationFreeAndAdvisoryTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.planCompleted,
        state.planMutationFree,
        not(state.planExecutedSetupDdl),
        state.planObservedRevision == 0,
        state.inspectionCompleted,
        state.inspectionMutationFree,
        not(state.inspectionAuthoritative),
        state.inspectionDisposition == InspectionApply,
        state.inspectionReason == InspectionApplyAbsent,
        state.inspectionObservedRevision == 0,
        state.status == NotFound,
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        not(state.ledgerLockHeld),
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        safety,
      }))

  run planPrepareAndStartResnapshotAcknowledgementsAreIndependentTest =
    init
      .then(configureDeploymentGeneration(2, 2))
      .then(planNativePostgresPipeline)
      .then(check(and {
        state.generationResnapshotRequired,
        not(state.generationResnapshotAcknowledged),
        state.planCompleted,
        state.planResnapshotBlocked,
        state.planMutationFree,
        not(state.planExecutedSetupDdl),
        state.lastError
          == ResnapshotAcknowledgementRequired,
        not(state.deployed),
        not(state.deploymentEnabled),
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeGenerationResnapshot)
      .then(planNativePostgresPipeline)
      .then(check(and {
        state.generationResnapshotRequired,
        state.generationResnapshotAcknowledged,
        state.planCompleted,
        not(state.planResnapshotBlocked),
        state.lastError == NoError,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(stopRuntime)
      .then(finishStopping)
      .then(check(and {
        state.status == Stopped,
        state.initialized,
        state.generationResnapshotAcknowledged,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeStartResnapshot)
      .then(startPaused)
      .then(check(and {
        state.status == Paused,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(resumeRuntime)
      .then(stopRuntime)
      .then(finishStopping)
      .then(check(and {
        state.status == Stopped,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeStartResnapshot)
      .then(startRuntime)
      .then(check(and {
        state.status == Running,
        not(state.startResnapshotAcknowledged),
        safety,
      }))

  run blockedInspectionRetainsStableReasonTest =
    init
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionBlocked,
        state.inspectionReason == InspectionRuntimeBlocked,
        not(state.inspectionAuthoritative),
        not(state.deployed),
        safety,
      }))

  run postgresPhysicalIdentityDriftInspectsAsBlockedTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(observePostgresPhysicalIdentityDrift(CUSTOMERS))
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(
        state.inspectionDisposition == InspectionBlocked
      ))
      .then(check(
        state.inspectionReason == InspectionPreflightBlocked
      ))
      .then(check(
        inspectionOwnershipInternallyConsistent(state)
      ))
      .then(check(state.inspectionMutationFree))
      .then(check(not(state.inspectionAuthoritative)))
      .then(check(safety))

  run exactDeploymentInspectsAsNoopTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionNoop,
        state.inspectionReason
          == InspectionExactDeployment,
        state.ledgerGeneration == 1,
        state.ledgerPostgresPhysicalIds == List(0),
        inspectionOwnershipExact(state),
        state.deployedProgramIdentity == 1,
        safety,
      }))

  run tagStableLiveExecutableDriftBlocksReuseAndInspectsAsDriftTest =
    init
      .then(bootstrapBothTables)
      .then(driftDeployedExecutableContentWithoutChangingTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedProgramIdentity
          == state.desiredProgramIdentity,
        state.deployedExecutableContentIdentity
          != state.desiredProgramIdentity,
        state.deployedExecutableObservationAtomic,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.lastError == ControllerDrift,
        state.deployed,
        safety,
      }))

  run pinnedRuntimeConfigRequiresExplicitFullRootAndExactEqualityTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(check(and {
        pinnedRuntimeConfigurationExact(state),
        state.runtimeConfigDerivedLocally,
        state.runtimeConfigSubmittedExplicitly,
        state.submittedNormalizedRuntimeConfigIdentity
          == PINNED_NORMALIZED_RUNTIME_CONFIG,
        safety,
      }))
      .then(omitExplicitPinnedRuntimeConfiguration)
      .then(validateProgram)
      .then(check(and {
        not(pinnedRuntimeConfigurationExact(state)),
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(validationCanPass(state)),
        not(deploymentIdentitiesAdmissible(state)),
        safety,
      }))
      .then(restoreExplicitPinnedRuntimeConfiguration)
      .then(validateProgram)
      .then(compileDeploy)
      .then(driftDeployedNormalizedRuntimeConfigRoot)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedExecutableContentIdentity
          == state.desiredProgramIdentity,
        state.deployedNormalizedRuntimeConfigIdentity
          != state.desiredNormalizedRuntimeConfigIdentity,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run backendUuidBlocksDeleteRecreateAbaDespiteExactContentTest =
    init
      .then(bootstrapBothTables)
      .then(deleteRecreateDeployedBackendWithSameContentAndTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedExecutableContentIdentity
          == state.desiredProgramIdentity,
        deployedRuntimeConfigurationExact(state),
        state.deployedBackendPipelineUuid
          != state.ledgerBackendPipelineUuid,
        not(deployedBackendIdentityMatchesLedger(state)),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run backendCoreVersionBlocksMutateRestoreAbaDespiteExactContentTest =
    init
      .then(bootstrapBothTables)
      .then(mutateRestoreDeployedBackendWithSameContentAndTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedBackendPipelineUuid
          == state.ledgerBackendPipelineUuid,
        state.deployedBackendCoreVersion
          != state.ledgerBackendCoreVersion,
        not(deployedBackendIdentityMatchesLedger(state)),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        safety,
      }))

  run legacyLedgerWithoutUuidVersionCannotAuthorizeReuseTest =
    init
      .then(bootstrapBothTables)
      .then(observeLegacyLedgerWithoutBackendIdentity)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 1,
        not(state.ledgerBackendIdentityTrusted),
        state.ledgerBackendPipelineUuid == 0,
        state.ledgerBackendCoreVersion == 0,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.lastError == ControllerDrift,
        state.deployed,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(check(and {
        deploymentAdmitted(state),
        not(durableLedgerBackendIdentityAdmissible(state)),
        state.ledgerGeneration == 1,
        not(state.ledgerLockHeld),
        safety,
      }))

  run incompleteLiveExecutableObservationCannotAuthorizeBackendTest =
    init
      .then(bootstrapBothTables)
      .then(observeIncompleteDeployedExecutableContent)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedProgramIdentity
          == state.desiredProgramIdentity,
        not(state.deployedExecutableObservationAtomic),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run runtimeAndPlatformCompilerEnvironmentOverridesAreRejectedTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(observeRuntimeVersionEnvironmentOverride)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedRuntimeOverride,
        state.lastError == RuntimeOverrideRejected,
        not(validationCanPass(state)),
        not(state.deploymentEnabled),
        safety,
      }))
      .then(clearRuntimeCompilerEnvironmentOverrides)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        validationCanPass(state),
        safety,
      }))
      .then(observePlatformCompilerEnvironmentOverride)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedRuntimeOverride,
        state.lastError == RuntimeOverrideRejected,
        not(validationCanPass(state)),
        safety,
      }))

  run orphanOwnershipInspectsAsCdcDriftTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(observeOrphanInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 0,
        state.ledgerPostgresPhysicalIds == List(0),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run missingOwnershipInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeMissingInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerPostgresPhysicalIds == List(),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run wrongPhysicalOwnershipInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeWrongPhysicalInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerPostgresPhysicalIds == List(1),
        not(inspectionOwnershipExact(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run mismatchedOwnershipIdentityInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeMismatchedInspectionOwnershipIdentity)
      .then(inspectDeployment)
      .then(check(and {
        not(state.ledgerOwnershipRowsConsistent),
        not(inspectionOwnershipInternallyConsistent(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run untrackedBackendInspectsAsDriftTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(beginLedgerAdmission)
      .then(applyBackendUnderLedgerLock)
      .then(failLedgerCommitAfterBackendSuccess)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        state.deployed,
        state.ledgerGeneration == 0,
        not(state.deploymentEnabled),
        safety,
      }))

  run lowerGenerationInspectsAsStaleTest =
    init
      .then(bootstrapBothTables)
      .then(markFailed)
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionStale,
        state.inspectionReason
          == InspectionGenerationStale,
        state.desiredGeneration == 1,
        state.ledgerGeneration == 2,
        safety,
      }))

  run sameGenerationDifferentManifestInspectsAsConflictTest =
    init
      .then(bootstrapBothTables)
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 2))
      .then(validateProgram)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionConflict,
        state.inspectionReason
          == InspectionGenerationConflict,
        state.desiredGeneration == state.ledgerGeneration,
        state.desiredManifestIdentity
          != state.ledgerManifestIdentity,
        safety,
      }))

  run staleInspectionCannotBypassApplyRevalidationTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(advanceInspectableState)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.inspectionObservedRevision == 0,
        state.controlObservationRevision == 1,
        state.inspectionDisposition == InspectionApply,
        not(state.inspectionAuthoritative),
        state.ledgerLockHeld,
        state.preflightRevalidated,
        state.applyRevalidationObservedRevision == 1,
        state.applyRevalidationObservedRevision
          != state.inspectionObservedRevision,
        not(state.deployed),
        state.ledgerGeneration == 0,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)
      .then(check(and {
        state.deployed,
        state.deploymentEnabled,
        state.ledgerGeneration == 1,
        safety,
      }))

  // Readiness is a serving-state/control-plane signal, not a continuous source
  // freshness proof. V1 needs an explicit periodic inspection or an
  // independent freshness monitor to observe this out-of-band change.
  run preparedDataReadDoesNotContinuouslyDetectLiveSourceDriftTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)
      .then(advanceInspectableState)
      .then(acquireSharedReadLease)
      .then(check(and {
        state.controlBackendRunning,
        state.controlObservationRevision == 1,
        state.controlLiveValidationRevision == -1,
        not(state.preflightRevalidated),
        preparedReadAdmissible(state, 1),
        preparedDataReadAdmissible(state, 1),
        safety,
      }))

  run observerFailureCannotChangeOperationOutcomeTest =
    init
      .then(failObserverCallback)
      .then(check(and {
        state.observerFailureObserved,
        not(state.observerChangedOperationOutcome),
        state.status == NotFound,
        not(state.deployed),
        state.ledgerGeneration == 0,
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.lastError == NoError,
        safety,
      }))

  run controllerCleanupFailureCannotMaskBodyErrorTest =
    init
      .then(raiseControllerBodyError)
      .then(failControllerLifecycleCleanup)
      .then(check(and {
        state.controllerBodyErrorActive,
        state.controllerCleanupErrorObserved,
        state.controllerPrimaryBodyErrorPreserved,
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
        safety,
      }))

  run uncertainAdvisoryProtocolInvalidatesSessionAndPreservesBodyTest =
    init
      .then(raiseControllerBodyError)
      .then(failControllerAdvisoryAcquireOrRelease)
      .then(check(and {
        state.controllerAdvisoryStateUncertain,
        state.controllerConnectionInvalidated,
        state.controllerPrimaryBodyErrorPreserved,
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
        safety,
      }))

  run knownTryLockContentionDoesNotInvalidateSessionTest =
    init
      .then(observeKnownControllerLockContention)
      .then(check(and {
        state.controllerKnownLockContention,
        not(state.controllerAdvisoryStateUncertain),
        not(state.controllerConnectionInvalidated),
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
        safety,
      }))

  run runtimeBuildAndPlatformAreIdentityDimensionsTest =
    init
      .then(check(and {
        STOCK_RUNTIME.version == CDC_RUNTIME.version,
        STOCK_RUNTIME.revision == CDC_RUNTIME.revision,
        STOCK_RUNTIME.platform == CDC_RUNTIME.platform,
        STOCK_RUNTIME.buildId != CDC_RUNTIME.buildId,
        STOCK_RUNTIME != CDC_RUNTIME,
        CDC_RUNTIME.version == ATOMIC_CDC_RUNTIME.version,
        CDC_RUNTIME.revision == ATOMIC_CDC_RUNTIME.revision,
        CDC_RUNTIME.platform == ATOMIC_CDC_RUNTIME.platform,
        CDC_RUNTIME.buildId != ATOMIC_CDC_RUNTIME.buildId,
        CDC_RUNTIME != ATOMIC_CDC_RUNTIME,
        runtimeIdentityOK(STOCK_RUNTIME),
        runtimeIdentityOK(CDC_RUNTIME),
        runtimeIdentityOK(ATOMIC_CDC_RUNTIME),
        runtimeIdentityOK(QUALIFIED_RUNTIME),
        runtimeIdentityOK(UNATTESTED_RUNTIME),
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        STOCK_RUNTIME_WITH_OBSERVED_DIGEST
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        CDC_RUNTIME.in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        ATOMIC_CDC_RUNTIME.in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        not(QUALIFIED_RUNTIME
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)),
        not(pinnedCapabilityObservationOK(
          STOCK_RUNTIME,
          CdcVerified
        )),
        pinnedCapabilityObservationOK(
          CDC_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          ATOMIC_CDC_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          QUALIFIED_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          UNATTESTED_RUNTIME,
          CdcVerified
        ),
        safety,
      }))

  run verifiedProbeCannotBypassEmptyAlphaQualificationRegistryTest =
    init
      .then(check(and {
        expectedRuntimeQualification(state)
          == QualificationUnknownRuntime,
        state.runtimeQualificationRegistry
          == AlphaEmptyQualificationRegistry,
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        safety,
      }))
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.nativeCdcCapability == CdcVerified,
        state.runtimeQualificationReason
          == QualificationUnqualifiedRuntime,
        expectedRuntimeQualification(state)
          == QualificationUnqualifiedRuntime,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run knownBrokenRuntimeCannotBeQualifiedByVerifiedProbeTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.nativeCdcCapability == CdcVerified,
        state.observedRuntimeIdentity
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        state.runtimeQualificationReason
          == QualificationKnownBroken,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run atomicCompletionRuntimeRemainsKnownBrokenTest =
    init
      .then(bindRuntimeIdentity(ATOMIC_CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.nativeCdcCapability == CdcVerified,
        state.observedRuntimeIdentity == ATOMIC_CDC_RUNTIME,
        ATOMIC_CDC_RUNTIME
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        state.runtimeQualificationReason
          == QualificationKnownBroken,
        expectedRuntimeQualification(state)
          == QualificationKnownBroken,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run unattestedRuntimeIdentityFailsAsUnknownTest =
    init
      .then(bindRuntimeIdentity(UNATTESTED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.nativeCdcCapability == CdcVerified,
        not(state.observedRuntimeIdentity.imageDigestPresent),
        state.runtimeQualificationReason
          == QualificationUnknownRuntime,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run omittedExpectedDigestAcceptsObservedDigestTest =
    init
      .then(bindRuntimeIdentity(STOCK_RUNTIME))
      .then(observeRuntimeIdentity(
        STOCK_RUNTIME_WITH_OBSERVED_DIGEST
      ))
      .then(check(and {
        state.runtimeIdentity == STOCK_RUNTIME,
        state.observedRuntimeIdentity
          == STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
        not(state.runtimeIdentity.imageDigestPresent),
        state.observedRuntimeIdentity.imageDigestPresent,
        runtimeIdentityMatchesExpected(
          state.runtimeIdentity,
          state.observedRuntimeIdentity
        ),
        not(runtimeIdentityMatchesExpected(
          CDC_RUNTIME,
          STOCK_RUNTIME_WITH_OBSERVED_DIGEST
        )),
        not(runtimeIdentityMatchesExpected(
          {
            imageDigest: 324003,
            ...CDC_RUNTIME
          },
          CDC_RUNTIME
        )),
        safety,
      }))

  run suppliedExpectedDigestMustMatchObservationTest =
    init
      .then(bindRuntimeIdentity(
        CDC_RUNTIME_WRONG_DIGEST_EXPECTATION
      ))
      .then(observeRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(validateProgram)
      .then(check(and {
        not(runtimeIdentityMatchesExpected(
          state.runtimeIdentity,
          state.observedRuntimeIdentity
        )),
        state.programValidation
          == ValidationBlockedRuntimeIdentity,
        state.runtimeQualificationReason
          == QualificationIdentityMismatch,
        state.lastError == RuntimeIdentityMismatch,
        not(state.deploymentEnabled),
        safety,
      }))

  run structuredExactSourceConnectorContractIsMandatoryTest =
    init
      .then(recordCompiledDeploymentContract(false, true))
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        state.lastError == DeploymentContractRejected,
        not(deploymentAdmitted(state)),
        not(state.deploymentEnabled),
        safety,
      }))
      .then(recordCompiledDeploymentContract(true, false))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        state.lastError == DeploymentContractRejected,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordCompiledDeploymentContract(true, true))
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.lastError == NoError,
        deploymentAdmitted(state),
        safety,
      }))

  run unknownNativeCdcCapabilityFailsClosedTest =
    init
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcUnknown))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedCdcUnknown,
        state.runtimeQualificationReason
          == QualificationProbeFailed,
        state.lastError == NativeCdcUnknown,
        not(deploymentAdmitted(state)),
        not(connectorsCaughtUp),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))

  run authenticatedCapabilityProbeFailureIsDistinctTest =
    init
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcAuthFailed))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedCdcAuthFailed,
        state.lastError == NativeCdcAuthFailed,
        state.nativeCdcCapability == CdcAuthFailed,
        state.runtimeQualificationReason
          == QualificationProbeFailed,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))

  run unsupportedStockRuntimeCleanlyBlocksTest =
    init
      .then(bindRuntimeIdentity(STOCK_RUNTIME))
      .then(recordNativeCdcCapability(CdcUnsupported))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.runtimeIdentity == STOCK_RUNTIME,
        state.runtimeIdentity.buildId == 324000,
        state.runtimeIdentity.platform == 64,
        not(state.runtimeIdentity.imageDigestPresent),
        state.runtimeIdentity.imageDigest == 0,
        state.programValidation
          == ValidationBlockedCdcUnsupported,
        state.runtimeQualificationReason
          == QualificationProbeFailed,
        state.lastError == NativeCdcUnsupported,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run strictPostgresPreflightFactsAreMandatoryTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedSessionIdentity,
        state.lastError == SessionIdentityMismatch,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordSessionIdentity(FactVerified))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedPostgresPhysicalIdentity,
        state.lastError
          == PostgresPhysicalIdentityMismatch,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedReplicaIdentity,
        state.lastError == ReplicaIdentityNotFull,
        safety,
      }))
      .then(recordTableReplicationPreflight(
        CUSTOMERS,
        FactVerified,
        FactVerified
      ))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactFailed
      ))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedPublication,
        state.lastError == PublicationNotDedicated,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactVerified
      ))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedTruncateGuard,
        state.lastError == TruncateGuardMissing,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedPreflightEvidence,
        state.lastError == PreflightEvidenceMissing,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        strictPostgresPreflightAdmissible(state),
        deploymentAdmitted(state),
        safety,
      }))

  run preparedSchemaDoesNotBypassUnconditionalDdlTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreMissing,
        DdlGranted
      ))
      .then(executeReviewedStateStoreSetup)
      .then(check(and {
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        not(state.deployed),
        safety,
      }))
      .then(recordVerifiedPostgresPreflight)
      // Even after schema setup, revoked database CREATE or schema authority
      // remains a hard preflight failure.
      .then(recordConnectorStateStore(
        StoreSchemaPrepared,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationBlockedDdl,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlDenied,
        state.lastError == StateStoreDdlDenied,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        safety,
      }))
      .then(recordConnectorStateStore(
        StoreSchemaPrepared,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        deploymentAdmitted(state),
        safety,
      }))

  run reviewedSetupAllowsConnectorOwnedProvisioningTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreMissing,
        DdlGranted
      ))
      .then(executeReviewedStateStoreSetup)
      .then(check(and {
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        state.programValidation == ValidationNotRun,
        not(state.deployed),
        safety,
      }))
      .then(recordVerifiedPostgresPreflight)
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        state.lastError == NoError,
        deploymentAdmitted(state),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        safety,
      }))
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.deploymentEnabled,
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.ledgerGeneration == 1,
        state.ledgerManifestIdentity == 1,
        state.ledgerRuntimeIdentity == QUALIFIED_RUNTIME,
        state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
        admittedDeployment(state),
        safety,
      }))
      .then(connectorProvisionStateStore)
      .then(check(and {
        state.status == Provisioning,
        state.connectorStateStore == StoreReady,
        state.programValidation == ValidationPassed,
        admittedDeployment(state),
        safety,
      }))
      .then(finishProvisioning)
      .then(check(and {
        state.status == Initializing,
        state.connectorStateStore == StoreReady,
        safety,
      }))

  run alphaGateRequiresExplicitAcceptanceTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.alphaReleaseGate == AlphaClosed,
        state.programValidation == ValidationBlockedAlpha,
        state.lastError == AlphaGateClosed,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.alphaReleaseGate == AlphaAccepted,
        state.programValidation == ValidationPassed,
        deploymentAdmitted(state),
        not(state.deployed),
        safety,
      }))

  run lifecycleBootstrapsIndependentEmptySnapshotsTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.deploymentEnabled,
        admittedDeployment(state),
        state.runtimeIdentity == QUALIFIED_RUNTIME,
        state.programValidation == ValidationPassed,
        not(state.initialized),
      }))
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(check(and {
        state.status == Bootstrapping,
        not(state.initialized),
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
      }))
      .then(beginTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.status == Synchronizing,
        state.snapshotInProgress.get(CUSTOMERS),
        state.snapshotBoundary.get(CUSTOMERS) == 0,
      }))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.snapshotCaptured.get(CUSTOMERS),
        not(state.snapshotCaptured.get(ORDERS)),
        not(state.initialized),
      }))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.initialized,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.connectorCursor.get(ORDERS) == 0,
        caughtUp,
        safety,
      }))

  run generationLedgerLocksApplyThenRecordsSuccessTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.pendingLedgerGeneration == 1,
        state.ledgerGeneration == 0,
        not(state.deployed),
        not(state.backendApplySucceeded),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(check(and {
        state.ledgerLockHeld,
        state.backendApplySucceeded,
        state.ledgerGeneration == 0,
        state.deployedGeneration == 1,
        state.status == Provisioning,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(commitGenerationLedger)
      .then(check(and {
        not(state.ledgerLockHeld),
        not(state.backendApplySucceeded),
        state.ledgerGeneration == 1,
        state.ledgerManifestIdentity == 1,
        state.deploymentEnabled,
        safety,
      }))
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(reuseAppliedGeneration)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.deployed,
        state.status == Running,
        state.deployedProgramIdentity == state.desiredProgramIdentity,
        state.lastError == NoError,
        safety,
      }))
      .then(stopRuntime)
      .then(finishStopping)
      .then(deleteProgram)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerManifestIdentity == 1,
        state.ledgerRuntimeIdentity == QUALIFIED_RUNTIME,
        not(state.deployed),
        state.status == NotFound,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.ledgerGeneration == 1,
        not(state.deployed),
        state.status == NotFound,
        state.lastError == ControllerDrift,
        safety,
      }))
      .then(configureDeploymentGeneration(1, 2))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 1,
        state.ledgerManifestIdentity == 1,
        not(state.deployed),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.ledgerGeneration == 1,
        state.pendingLedgerGeneration == 2,
        state.pendingLedgerManifestIdentity == 2,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(check(and {
        state.ledgerLockHeld,
        state.backendApplySucceeded,
        state.ledgerGeneration == 1,
        state.deployedGeneration == 2,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(failLedgerCommitAfterBackendSuccess)
      .then(check(and {
        not(state.ledgerLockHeld),
        state.ledgerGeneration == 1,
        state.deployedGeneration == 2,
        state.status == Failed,
        state.lastError == LedgerUpdateFailed,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(beginLedgerAdmission)
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)
      .then(check(and {
        state.status == Provisioning,
        state.ledgerGeneration == 2,
        state.ledgerManifestIdentity == 2,
        state.deployedGeneration == 2,
        state.deployedManifestIdentity == 2,
        state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
        safety,
      }))
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 2,
        state.ledgerManifestIdentity == 2,
        state.deployedGeneration == 2,
        not(state.deploymentEnabled),
        safety,
      }))

  run postgresOutputSinkIsExplicitlyUnsupportedTest =
    init
      .then(requestPostgresOutputSink)
      .then(check(and {
        state.status == NotFound,
        not(state.deployed),
        state.lastError == UnsupportedFeature,
        safety,
      }))
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.lastError == NoError,
        safety,
      }))

  run truncateIsForbiddenBeforeAndAfterMandatoryGuardInstallationTest =
    init
      .then(attemptSourceTruncate(CUSTOMERS))
      .then(check(and {
        state.lastError == TruncateForbidden,
        not(state.lastTruncateAttemptGuarded),
        not(state.sourceTruncateApplied),
        state.pg == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        safety,
      }))
      .then(installTruncateGuard(ORDERS))
      .then(attemptSourceTruncate(ORDERS))
      .then(check(and {
        state.truncateGuardInstalled.get(ORDERS),
        state.lastTruncateAttemptGuarded,
        state.lastError == TruncateForbidden,
        not(state.sourceTruncateApplied),
        state.pg == EMPTY_DATABASE,
        state.committedTxid == 0,
        safety,
      }))

  run databaseResetRequiresIndependentAckAndPreexistingSentinelTest =
    init
      // An acknowledgement alone cannot manufacture database evidence.
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseResetAckAccepted,
        not(state.e2eDatabaseSentinelPreexisting),
        not(state.e2eDatabaseSentinelMatches),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        state.pg == EMPTY_DATABASE,
        safety,
      }))
      .then(finishSerializedE2eRun)
      // A matching sentinel cannot substitute for the separate reset ack.
      .then(operatorProvisionE2eDatabaseSentinel(true))
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        not(state.e2eDatabaseResetAckAccepted),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run matchingSentinelAdmitsOneSerializedDatabaseResetTest =
    init
      .then(operatorProvisionE2eDatabaseSentinel(false))
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseSentinelPreexisting,
        not(state.e2eDatabaseSentinelMatches),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        safety,
      }))
      .then(finishSerializedE2eRun)
      // The operator, not the harness, provisions the matching sentinel.
      .then(operatorProvisionE2eDatabaseSentinel(true))
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(check(and {
        e2eDatabaseResetAdmissible(state),
        not(e2eRunCanBegin(state)),
        not(state.e2eDatabaseResetAdmitted),
        safety,
      }))
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseResetAdmitted,
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        state.e2eRunLeaseHeld,
        state.lastError == NoError,
        safety,
      }))
      .then(finishSerializedE2eRun)
      .then(check(and {
        e2eRunCanBegin(state),
        not(state.e2eDatabaseResetAdmitted),
        not(state.e2eDatabaseResetAckAccepted),
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        safety,
      }))

  run crossTableCommitCanBePartiallyVisibleTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(check(and {
        state.committedTxid == 1,
        state.pg.customerPresent.get(0),
        state.pg.orderPresent.get(0),
        state.sourceQueues.get(CUSTOMERS).length() == 1,
        state.sourceQueues.get(ORDERS).length() == 1,
        state.sourceQueues.get(CUSTOMERS).head().txid
          == state.sourceQueues.get(ORDERS).head().txid,
        not(connectorsCaughtUp),
        state.viewTotals == ZERO_TOTALS,
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.engine.orderPresent.get(0),
        not(state.engine.customerPresent.get(0)),
        state.connectorCursor.get(ORDERS) == 1,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.viewTotals == ZERO_TOTALS,
        state.engine != state.pg,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        caughtUp,
        state.engine == state.pg,
        state.viewTotals.get(0) == 10,
        state.viewTotals == evaluateView(state.pg),
        safety,
      }))

  run reverseConnectorOrderAlsoConvergesTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(5))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.engine.customerPresent.get(0),
        not(state.engine.orderPresent.get(0)),
        state.viewTotals == ZERO_TOTALS,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
        safety,
      }))

  run rollbackNeverEntersEitherConnectorTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: 10,
        })
      ))
      .then(rollbackTransaction(0))
      .then(check(and {
        not(state.pg.customerPresent.get(0)),
        not(state.pg.orderPresent.get(0)),
        state.committedTxid == 0,
        state.sourceQueues.get(CUSTOMERS).length() == 0,
        state.sourceQueues.get(ORDERS).length() == 0,
        caughtUp,
        safety,
      }))

  run postgresConstraintFailureRequiresRollbackTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 1,
          amount: 10,
        })
      ))
      .then(rejectInvalidCommit(0))
      .then(check(and {
        state.txOpen.get(0),
        state.txFailed.get(0),
        not(state.pg.orderPresent.get(0)),
        state.sourceQueues.get(ORDERS).length() == 0,
        state.lastError == ConstraintViolation,
        safety,
      }))
      .then(rollbackTransaction(0))
      .then(check(and {
        not(state.txOpen.get(0)),
        not(state.txFailed.get(0)),
        state.txStaged.get(0).length() == 0,
        safety,
      }))

  run perTableCursorsAdvanceIndependentlyTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(15))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.sourcePosition.get(CUSTOMERS) == 1,
        state.sourcePosition.get(ORDERS) == 1,
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 0,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 1,
        caughtUp,
        safety,
      }))

  run duplicateDeliveryIsDiscardedWithinTheRunTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(5))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
      }))
      .then(redeliverLastTableBatch(ORDERS))
      .then(check(and {
        state.sourceQueues.get(ORDERS).length() == 1,
        state.sourceQueues.get(ORDERS).head().position
          == state.connectorCursor.get(ORDERS),
        not(connectorsCaughtUp),
      }))
      .then(discardReplayedTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
        safety,
      }))

  run snapshotWalBoundaryRetainsConcurrentCommitTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(commitCustomerAndOrder(10))
      .then(check(and {
        state.snapshotBoundary.get(CUSTOMERS) == 0,
        state.sourcePosition.get(CUSTOMERS) == 1,
        state.sourceQueues.get(CUSTOMERS).length() == 1,
        state.sourceQueues.get(ORDERS).length() == 0,
      }))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(check(
        state.snapshotBoundary.get(ORDERS) == 1
      ))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.connectorCursor.get(ORDERS) == 1,
        state.engine.orderPresent.get(0),
        not(state.engine.customerPresent.get(0)),
        state.viewTotals == ZERO_TOTALS,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 10,
        safety,
      }))

  run walLossRequiresTargetedTableResnapshotTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(loseTableWal(ORDERS))
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.snapshotCaptured.get(CUSTOMERS),
        not(state.snapshotCaptured.get(ORDERS)),
        state.snapshotRequired.get(ORDERS),
        state.lastError == WalUnavailable,
        safety,
      }))
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: 15,
        })
      ))
      .then(commitTransaction(0))
      .then(check(and {
        state.sourcePosition.get(ORDERS) == 2,
        state.sourceQueues.get(ORDERS).length() == 0,
      }))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.initialized,
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 2,
        state.viewTotals.get(0) == 15,
        caughtUp,
        safety,
      }))

  run uncertainResumeCursorFailsClosedTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(invalidateConnectorCursor(CUSTOMERS))
      .then(check(and {
        state.status == Failed,
        state.snapshotRequired.get(CUSTOMERS),
        not(state.snapshotCaptured.get(CUSTOMERS)),
        state.lastError == CursorUncertain,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.status == Running,
        caughtUp,
        safety,
      }))

  run reliableSubscriberBackpressuresTheWorkerTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(
        0,
        Reliable,
        InternalService
      ))
      .then(check(
        state.subscriberQueues.get(0).length() == 1
      ))
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(
        state.subscriberQueues.get(0).length()
          == MAX_SUBSCRIBER_QUEUE
      ))
      .then(reportBackpressure)
      .then(check(and {
        backpressured,
        state.connectorCursor.get(ORDERS) == 0,
        state.sourceQueues.get(ORDERS).length() == 1,
        state.lastError == QueueFull,
        safety,
      }))
      .then(acknowledgeSubscriber(0))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.connectorCursor.get(ORDERS) == 1,
        state.subscriberQueues.get(0).length() == 2,
        caughtUp,
        state.viewTotals.get(0) == 10,
        safety,
      }))

  run pausedPipelineRejectsSubscriptionConstructionAndAdvanceTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, InternalService))
      .then(pauseRuntime)
      .then(check(and {
        state.status == Paused,
        state.subscriberActive.get(0),
        not(subscriptionAdmissible(state)),
        not(subscriptionAdvanceAdmissible(state)),
        safety,
      }))

  run lossySubscriberOverflowsWithoutBlockingTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, InternalService))
      .then(commitCustomerAndOrder(20))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(
        state.subscriberQueues.get(0).length()
          == MAX_SUBSCRIBER_QUEUE
      ))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 20,
        state.subscriberNeedsResync.get(0),
        state.subscriberQueues.get(0).length() == 1,
        state.subscriberQueues.get(0).head().kind
          == Overflow,
        safety,
      }))
      .then(acknowledgeSubscriber(0))
      .then(signalResyncRequired(0))
      .then(check(
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired
      ))
      .then(acknowledgeSubscriber(0))
      .then(completeSubscriberResync(0))
      .then(check(and {
        not(state.subscriberNeedsResync.get(0)),
        state.subscriberQueues.get(0).head().kind
          == Data,
        state.subscriberQueues.get(0).head().totals.get(0)
          == 20,
        safety,
      }))

  run httpSseAndWebSocketAreAlwaysBestEffortTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(subscribe(1, Lossy, HttpWebSocket))
      .then(check(and {
        state.subscriberActive.get(0),
        state.subscriberSurface.get(0) == HttpSse,
        state.subscriberMode.get(0) == Lossy,
        state.subscriberActive.get(1),
        state.subscriberSurface.get(1)
          == HttpWebSocket,
        state.subscriberMode.get(1) == Lossy,
        safety,
      }))
      .then(disconnectSubscriber(0))
      .then(disconnectSubscriber(1))
      .then(check(and {
        not(state.subscriberActive.get(0)),
        not(state.subscriberActive.get(1)),
        safety,
      }))

  run disconnectingUpstreamOwnerCancelsSenderTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(openUpstreamSender(0, 0))
      .then(check(and {
        state.upstreamSenderActive,
        state.upstreamSenderOwner == 0,
        state.subscriberActive.get(0),
        safety,
      }))
      .then(disconnectSubscriber(0))
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamSenderOwner == -1,
        not(state.upstreamTerminalEmitted),
        not(state.upstreamCompletedByLimit),
        not(state.subscriberActive.get(0)),
        state.subscriberQueues.get(0).length() == 0,
        safety,
      }))

  run oneGlobalUpstreamSenderRejectsCompetitorAndEofRequiresResyncTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(subscribe(1, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(rejectConcurrentUpstreamSender)
      .then(check(and {
        state.upstreamSenderActive,
        state.upstreamSenderOwner == 0,
        state.upstreamConcurrentSenderRejected,
        state.lastError == UpstreamSenderConflict,
        safety,
      }))
      .then(terminateUpstreamUnexpectedly(CleanEof))
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamTerminalEmitted,
        state.upstreamTerminalKind == ResyncRequired,
        state.upstreamTerminationCause == CleanEof,
        not(state.upstreamTerminalLossless),
        not(state.upstreamCompletedByLimit),
        state.subscriberNeedsResync.get(0),
        state.subscriberNeedsResync.get(1),
        state.subscriberEnding.get(0),
        state.subscriberEnding.get(1),
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired,
        state.subscriberQueues.get(1).head().kind
          == ResyncRequired,
        safety,
      }))

  run requestsTimeoutBecomesTerminalResyncInsteadOfStreamErrorTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(receiveUpstreamDataBatch)
      .then(terminateUpstreamUnexpectedly(RequestsTimeout))
      .then(check(and {
        state.upstreamTerminalEmitted,
        state.upstreamTerminationCause == RequestsTimeout,
        state.upstreamTerminalKind == ResyncRequired,
        not(state.upstreamTerminalLossless),
        state.subscriberNeedsResync.get(0),
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired,
        safety,
      }))

  run truncatedChunkBecomesTerminalResyncInsteadOfStreamErrorTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(terminateUpstreamUnexpectedly(TruncatedChunk))
      .then(check(and {
        state.upstreamTerminalEmitted,
        state.upstreamTerminationCause == TruncatedChunk,
        state.upstreamTerminalKind == ResyncRequired,
        not(state.upstreamTerminalLossless),
        state.subscriberNeedsResync.get(0),
        safety,
      }))

  run explicitMaxBatchesCompletionIsNormalWithoutResyncTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 1))
      .then(receiveUpstreamDataBatch)
      .then(completeUpstreamAtExplicitBatchLimit)
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamSenderMaxBatches == 1,
        state.upstreamSenderBatches == 1,
        state.upstreamCompletedByLimit,
        not(state.upstreamTerminalEmitted),
        not(state.subscriberNeedsResync.get(0)),
        safety,
      }))

  run heartbeatAndEndAreExplicitControlEventsTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(
        0,
        Reliable,
        InternalService
      ))
      .then(acknowledgeSubscriber(0))
      .then(emitHeartbeat(0))
      .then(check(
        state.subscriberQueues.get(0).head().kind
          == Heartbeat
      ))
      .then(acknowledgeSubscriber(0))
      .then(endSubscription(0))
      .then(check(and {
        state.subscriberEnding.get(0),
        state.subscriberQueues.get(0).head().kind == End,
      }))
      .then(acknowledgeSubscriber(0))
      .then(check(and {
        not(state.subscriberActive.get(0)),
        not(state.subscriberEnding.get(0)),
        state.subscriberQueues.get(0).length() == 0,
        safety,
      }))

  run deterministicKeysetPagesExposeOneEnginePrefixTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(20))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(queryKeysetPage(0, -1))
      .then(pauseRuntime)
      .then(queryKeysetPage(1, 0))
      .then(check(and {
        state.queryOK.get(0),
        state.queryOK.get(1),
        state.queryAfterKey.get(0) == -1,
        state.queryKeys.get(0) == List(0),
        state.queryLookaheadKeys.get(0) == List(1),
        state.queryAfterKey.get(1) == 0,
        state.queryKeys.get(1) == List(1),
        state.queryLookaheadKeys.get(1) == List(),
        state.queryCustomerCursor.get(1) == 1,
        state.queryOrderCursor.get(1) == 1,
        state.queryTotals.get(1).get(0) == 20,
        safety,
      }))
      .then(queryKeysetPage(0, 1))
      .then(check(and {
        state.queryAfterKey.get(0) == 1,
        state.queryKeys.get(0) == List(),
        keysetPageAndLookaheadOK(
          state.queryAfterKey.get(0),
          state.queryKeys.get(0),
          state.queryLookaheadKeys.get(0)
        ),
        safety,
      }))
      .then(markUnavailable)
      .then(rejectQuery(0))
      .then(check(and {
        not(state.queryOK.get(0)),
        state.lastError == BackendUnavailable,
        safety,
      }))
      .then(recoverRuntime)
      .then(check(and {
        state.status == Running,
        caughtUp,
        safety,
      }))

  run duplicateViewKeySplitAcrossPageLookaheadFailsClosedTest =
    init
      .then(bootstrapBothTables)
      .then(rejectDuplicateViewKeyAcrossBoundary(0))
      .then(check(and {
        not(state.queryOK.get(0)),
        state.queryAfterKey.get(0) == -1,
        state.queryKeys.get(0) == List(0),
        state.queryLookaheadKeys.get(0) == List(0),
        state.queryDuplicateViewKeyObserved.get(0),
        state.queryDuplicateViewKeyRejected.get(0),
        not(viewKeysUnique(
          state.queryKeys.get(0).concat(
            state.queryLookaheadKeys.get(0)
          )
        )),
        state.lastError == DuplicateViewKey,
        safety,
      }))

  run updatesMoveGroupsAndDeletesRetractTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 1 })
      ))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.viewTotals.get(0) == 0,
        state.viewTotals.get(1) == 10,
      }))
      .then(beginTransaction(0))
      .then(stageChange(0, RemoveOrder(0)))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.viewTotals == ZERO_TOTALS,
        caughtUp,
        safety,
      }))

  run schemaDriftFailsClosedUntilRecompiledTest =
    init
      .then(bootstrapBothTables)
      .then(changeSourceSchema(
        ContractRebuildResnapshot
      ))
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.sourceSchemaVersion == 1,
        state.compiledSchemaVersion == 0,
        state.desiredCompiledSchemaVersion == 0,
        state.sourceContractChangePending,
        state.sourceContractCompatibility
          == ContractRebuildResnapshot,
        state.destructiveResnapshotOutstanding,
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
        state.lastError == SchemaMismatch,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(deploymentAdmitted(state)),
        state.desiredCompiledSchemaVersion == 0,
        state.sourceSchemaVersion == 1,
        safety,
      }))
      .then(acknowledgeGenerationResnapshot)
      .then(recompileChangedSourceContract)
      .then(validateProgram)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.compiledSchemaVersion == 1,
        state.compiledSchemaVersion
          == state.sourceSchemaVersion,
        state.deployedGeneration == 2,
        state.ledgerGeneration == 2,
        not(state.sourceContractChangePending),
        not(state.destructiveResnapshotOutstanding),
        caughtUp,
        safety,
      }))

  run additiveContractChangeStillNeedsNewerGenerationTest =
    init
      .then(bootstrapBothTables)
      .then(changeSourceSchema(ContractRecompile))
      .then(check(and {
        state.status == Failed,
        state.sourceContractChangePending,
        state.sourceContractCompatibility
          == ContractRecompile,
        not(state.destructiveResnapshotOutstanding),
        state.desiredCompiledSchemaVersion == 0,
        state.sourceSchemaVersion == 1,
        not(state.snapshotRequired.get(CUSTOMERS)),
        not(state.snapshotRequired.get(ORDERS)),
        safety,
      }))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(recompileChangedSourceContract)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.desiredGeneration == 2,
        state.sourceContractGenerationFloor == 1,
        state.desiredCompiledSchemaVersion
          == state.sourceSchemaVersion,
        deploymentAdmitted(state),
        safety,
      }))

  run communityGracefulStopIsRejectedAndForcedStopIsTerminalTest =
    init
      .then(bootstrapBothTables)
      .then(rejectCommunityGracefulStop)
      .then(check(and {
        state.status == Running,
        state.lastError == UnsupportedFeature,
        state.deployed,
        state.initialized,
        safety,
      }))
      .then(forceStopCommunity)
      .then(check(and {
        state.status == Stopped,
        state.deployed,
        not(state.initialized),
        state.engine == EMPTY_DATABASE,
        state.viewTotals == ZERO_TOTALS,
        TABLES.forall(table =>
          state.snapshotRequired.get(table)
        ),
        state.lastError == NoError,
        safety,
      }))

  run stopDeleteDoesNotMutatePostgresTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(forceStopCommunity)
      .then(deleteProgram)
      .then(check(and {
        state.deleted,
        not(state.deployed),
        not(state.deploymentEnabled),
        not(state.initialized),
        state.status == NotFound,
        state.pg.customerPresent.get(0),
        state.committedTxid == 1,
        state.connectorCursor.get(CUSTOMERS) == -1,
        state.connectorCursor.get(ORDERS) == -1,
        safety,
      }))
}

// This module is a formal-test harness, not a production admission path. Its
// initializer explicitly selects the hypothetical future qualification
// registry, admits that exact fixture, deploys it, snapshots both connectors,
// and commits one cross-table PostgreSQL transaction. Randomized steps then
// explore lifecycle, independent connector delivery, query, and subscription
// behavior from a genuinely deployed state. PgViewKit.step does not import or
// invoke this initializer or step, so the alpha model remains fail closed.
module PgViewKitQualifiedSimulation {
  import PgViewKit.* from "pgviewkit"

  action recordQualifiedSimulationPreflight =
    recordSessionIdentity(FactVerified)
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordTableReplicationPreflight(
        CUSTOMERS,
        FactVerified,
        FactVerified
      ))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactVerified
      ))
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))

  action qualifiedSimulationInit = init
    .then(selectFutureQualifiedRuntimeFixture)
    .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
    .then(recordNativeCdcCapability(CdcVerified))
    .then(recordQualifiedSimulationPreflight)
    .then(recordConnectorStateStore(
      StoreReady,
      DdlGranted
    ))
    .then(bindPostgresPreflightEvidence)
    .then(acceptAlphaRelease)
    .then(validateProgram)
    .then(compileDeploy)
    .then(finishProvisioning)
    .then(finishInitialization)
    .then(beginTableSnapshot(CUSTOMERS))
    .then(finishTableSnapshot(CUSTOMERS))
    .then(beginTableSnapshot(ORDERS))
    .then(finishTableSnapshot(ORDERS))
    .then(beginTransaction(0))
    .then(stageChange(
      0,
      PutCustomer({ id: 0, country: 0 })
    ))
    .then(stageChange(
      0,
      PutOrder({
        id: 0,
        customerId: 0,
        amount: 10,
      })
    ))
    .then(commitTransaction(0))

  // These invariants make the second randomized lane non-vacuous: every
  // sampled state is downstream of exact qualification and deployment, and
  // starts with a real committed transaction awaiting two independent CDC
  // deliveries. The randomized transitions never delete that source data or
  // expose the fixture registry to the production step relation.
  val qualifiedFixtureAdmissionInvariant = and {
    state.runtimeQualificationRegistry
      == FutureQualifiedFixtureRegistry,
    state.runtimeIdentity == QUALIFIED_RUNTIME,
    state.observedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.validatedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.runtimeQualificationReason
      == QualificationQualified,
    expectedRuntimeQualification(state)
      == QualificationQualified,
    runtimeQualificationAdmits(state),
    state.programValidation == ValidationPassed,
    admittedDeployment(state),
  }

  val qualifiedDataPlaneSeedInvariant = and {
    state.initialized,
    state.committedTxid == 1,
    state.pg.customerPresent.get(0),
    state.pg.orderPresent.get(0),
    state.sourcePosition.get(CUSTOMERS) == 1,
    state.sourcePosition.get(ORDERS) == 1,
  }

  val qualifiedConnectorAdvanced =
    TABLES.exists(table =>
      state.connectorCursor.get(table) == 1
    )

  val qualifiedDataPlaneConverged = and {
    caughtUp,
    state.committedTxid == 1,
  }

  val qualifiedLifecycleMoved =
    state.status != Running

  val qualifiedQueryServed =
    CLIENTS.exists(client => state.queryOK.get(client))

  val qualifiedSubscriptionOpened =
    SUBSCRIBERS.exists(subscriber =>
      state.subscriberActive.get(subscriber)
        or state.subscriberCursor.get(subscriber) >= 0
    )

  action qualifiedSimulationStep = any {
    applySomeTableBatch,
    redeliverSomeTableBatch,
    discardSomeReplay,
    reportBackpressure,
    pauseRuntime,
    resumeRuntime,
    rejectCommunityGracefulStop,
    stopRuntime,
    finishStopping,
    acknowledgeStartResnapshot,
    startRuntime,
    startPaused,
    markUnavailable,
    markFailed,
    recoverRuntime,
    loseStatus,
    resolveUnknown,
    subscribeSomeClient,
    openUpstreamSender(0, 0),
    openUpstreamSender(0, 1),
    openUpstreamSender(1, 0),
    openUpstreamSender(1, 1),
    rejectConcurrentUpstreamSender,
    receiveUpstreamDataBatch,
    completeUpstreamAtExplicitBatchLimit,
    terminateUpstreamUnexpectedly(CleanEof),
    terminateUpstreamUnexpectedly(RequestsTimeout),
    terminateUpstreamUnexpectedly(TruncatedChunk),
    terminateUpstreamUnexpectedly(SenderEviction),
    acknowledgeSomeSubscriber,
    signalSomeResync,
    completeSomeResync,
    heartbeatSomeSubscriber,
    endSomeSubscription,
    disconnectSomeSubscriber,
    querySomeClient,
    rejectSomeQuery,
    rejectSomeDuplicateViewKeyAcrossBoundary,
  }
}
```

## 21. Tangling and validation

Install pinned tools:

```sh
npm install --global @informalsystems/quint@0.32.0
go install github.com/driusan/lmt@62fe18f2f6a6e11c158ff2b2209e1082a4fcd59c
```

Tangle from the repository root. The script runs `lmt` in `spec/generated`
(and has a deterministic AWK fallback), so the basename-only fence targets do
not overwrite the canonical checked-in mirrors:

```sh
./scripts/tangle-quint.sh
diff -u spec/pgviewkit.qnt spec/generated/pgviewkit.qnt
diff -u spec/pgviewkit_tests.qnt spec/generated/pgviewkit_tests.qnt
```

Validate:

```sh
quint parse spec/pgviewkit.qnt
quint parse spec/pgviewkit_tests.qnt
quint typecheck spec/pgviewkit.qnt
quint typecheck spec/pgviewkit_tests.qnt
quint test --main PgViewKitTests spec/pgviewkit_tests.qnt
quint run spec/pgviewkit.qnt \
  --main PgViewKit \
  --invariants TypeOK transactionInvariant connectorInvariant viewInvariant \
    runtimeAdmissionInvariant alphaFailClosedQualificationInvariant \
    generationLedgerInvariant vNextControlInvariant \
    backendExecutableInvariant subscriptionReadInvariant \
    planningInspectionInvariant sourceContractInvariant \
    observerSafetyInvariant controllerLifecycleInvariant \
    e2eDatabaseSafetyInvariant \
    asyncArchitectureInvariant asyncServiceLifecycleInvariant \
    fastApiAsyncInvariant \
    lifecycleInvariant subscriberInvariant upstreamSenderInvariant \
    queryInvariant \
    quiescentEquivalence \
  --max-steps=20 \
  --max-samples=10000 \
  --seed=0x5eed
quint run spec/pgviewkit_tests.qnt \
  --main PgViewKitQualifiedSimulation \
  --init qualifiedSimulationInit \
  --step qualifiedSimulationStep \
  --invariants TypeOK transactionInvariant connectorInvariant viewInvariant \
    runtimeAdmissionInvariant generationLedgerInvariant \
    planningInspectionInvariant sourceContractInvariant \
    observerSafetyInvariant e2eDatabaseSafetyInvariant \
    lifecycleInvariant controllerLifecycleInvariant \
    asyncArchitectureInvariant asyncServiceLifecycleInvariant \
    fastApiAsyncInvariant \
    vNextControlInvariant backendExecutableInvariant \
    subscriptionReadInvariant subscriberInvariant \
    upstreamSenderInvariant queryInvariant quiescentEquivalence \
    qualifiedFixtureAdmissionInvariant qualifiedDataPlaneSeedInvariant \
  --witnesses qualifiedConnectorAdvanced qualifiedDataPlaneConverged \
    qualifiedLifecycleMoved qualifiedQueryServed \
    qualifiedSubscriptionOpened \
  --max-steps=20 \
  --max-samples=10000 \
  --seed=0xc0ffee
```

The 2026-08-03 closure run passed every deterministic scenario, including the
durable-v3, completion-receipt, async-pool, and readiness refinements. The
production 10,000-sample, 20-step simulation includes
`asyncArchitectureInvariant`, `asyncServiceLifecycleInvariant`,
`fastApiAsyncInvariant`, `backendExecutableInvariant`,
`durableControlV3Invariant` through `vNextControlInvariant`,
`subscriptionReadInvariant`, and `upstreamSenderInvariant` found no violation
with the fixed reproduction seed `0x5eed`; it additionally requires the alpha
qualification registry to remain empty and managed native-CDC deployment to
remain closed. A separate test-only simulation uses seed `0xc0ffee` and a
custom initializer/step relation. Its initializer selects the hypothetical
future-qualified identity, completes admission/deployment/snapshot, and commits
one cross-table transaction before randomized lifecycle, connector, query, and
subscription exploration. Its fixture and data-plane seed invariants make
deployment and CDC work non-vacuous while leaving `PgViewKit.step` unchanged.

`quint verify` may additionally check bounded invariants with Apalache or TLC.
The real Chinook dataset is not placed in the model checker; it belongs in
differential integration tests.

The current Quint CLI documents `lint` and `indent` as unimplemented, so CI
does not use them.

## 22. Traceability

| Requirement | Model symbol or test |
| --- | --- |
| Validation has no data-plane mutation | `validateProgram`, `validationIsNonMutatingAndIdentityBoundTest` |
| Plan and inspection have zero mutation/DDL authority | `planNativePostgresPipeline`, `inspectDeployment`, `planningInspectionInvariant`, `planAndInspectionAreMutationFreeAndAdvisoryTest` |
| Generation > 1 plan/prepare and every lifecycle start require independent resnapshot acknowledgements | `generationResnapshotRequired`, `acknowledgeGenerationResnapshot`, `acknowledgeStartResnapshot`, `planningInspectionInvariant`, `planPrepareAndStartResnapshotAcknowledgementsAreIndependentTest` |
| Advisory inspection classifies source/preflight mismatch as blocked, ownership/backend disagreement as drift, and otherwise apply/no-op/stale/conflict with exact sorted ownership | `expectedInspectionDisposition`, `expectedInspectionReason`, `inspectionOwnershipExact`, `blockedInspectionRetainsStableReasonTest`, `postgresPhysicalIdentityDriftInspectsAsBlockedTest`, `planAndInspectionAreMutationFreeAndAdvisoryTest`, `exactDeploymentInspectsAsNoopTest`, `orphanOwnershipInspectsAsCdcDriftTest`, `missingOwnershipInspectsAsCdcDriftTest`, `wrongPhysicalOwnershipInspectsAsCdcDriftTest`, `mismatchedOwnershipIdentityInspectsAsCdcDriftTest`, `untrackedBackendInspectsAsDriftTest`, `lowerGenerationInspectsAsStaleTest`, `sameGenerationDifferentManifestInspectsAsConflictTest` |
| Stale inspection or pre-lock runtime/capability/source-identity evidence cannot bypass locked apply/reset/start/resume/decommission revalidation | `advanceInspectableState`, `postgresObservedIdentityMatchesManifest`, `controlLiveRevalidationAdmissible`, `controlResumeAdmissible`, `resumeControlBackend`, `beginLedgerAdmission`, `revalidateControlRuntimeUnderExclusiveLease`, `planningInspectionInvariant`, `exclusiveControlRequiresInFenceRuntimeRevalidationTest`, `postgresPhysicalIdentityDriftBlocksFencedMutationTest`, `postgresPhysicalIdentityDriftBlocksFencedResumeTest`, `staleInspectionCannotBypassApplyRevalidationTest` |
| Prepared readiness/data fences do not continuously observe live source/publication drift | `advanceInspectableState`, `preparedReadAdmissible`, `preparedDataReadAdmissible`, `preparedDataReadDoesNotContinuouslyDetectLiveSourceDriftTest` |
| Within-TTL structural catalog attestation is distinct from sticky continuity and cannot manufacture end-to-end freshness | `StructuralCatalogReadiness`, `SourceContinuity`, `EndToEndFreshness`, `recordDurableV3StructuralEvidence`, `detectDurableV3ContinuityLoss`, `durableControlV3Invariant`, `structuralReadyNeverInventsEndToEndFreshnessTest`, `continuityLossIsStickyUntilCompletedResnapshotTest` |
| Observer failure cannot alter operation outcome | `failObserverCallback`, `observerSafetyInvariant`, `observerFailureCannotChangeOperationOutcomeTest` |
| Lock/ledger lifecycle errors are detached; uncertain advisory state invalidates its session; known contention does not; cleanup cannot mask the primary body error | `raiseControllerBodyError`, `failControllerLifecycleCleanup`, `failControllerAdvisoryAcquireOrRelease`, `observeKnownControllerLockContention`, `controllerLifecycleInvariant`, `controllerCleanupFailureCannotMaskBodyErrorTest`, `uncertainAdvisoryProtocolInvalidatesSessionAndPreservesBodyTest`, `knownTryLockContentionDoesNotInvalidateSessionTest` |
| Immutable required runtime fields with conditional expected-digest matching | `bindRuntimeIdentity`, `runtimeIdentityOK`, `runtimeIdentityMatchesExpected`, `runtimeAdmissionInvariant`, `validationIsNonMutatingAndIdentityBoundTest`, `runtimeBuildAndPlatformAreIdentityDimensionsTest`, `omittedExpectedDigestAcceptsObservedDigestTest` |
| Runtime-version and platform-compiler environment overrides are outside the authenticated program and fail closed | `deploymentEnvironmentOverridesAbsent`, `observeRuntimeVersionEnvironmentOverride`, `observePlatformCompilerEnvironmentOverride`, `ValidationBlockedRuntimeOverride`, `runtimeAndPlatformCompilerEnvironmentOverridesAreRejectedTest` |
| Narrow `validate_program` endpoint-generation probe, separate from deployment qualification | `recordNativeCdcCapability`, `STOCK_RUNTIME`, `CDC_RUNTIME`, `ATOMIC_CDC_RUNTIME`, `QUALIFIED_RUNTIME`, `pinnedCapabilityObservationOK`, `runtimeBuildAndPlatformAreIdentityDimensionsTest`, `unsupportedStockRuntimeCleanlyBlocksTest` |
| Exact runtime qualification fails closed for `KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`, `UNKNOWN_RUNTIME`, `PROBE_FAILED`, and `IDENTITY_MISMATCH`; classifier-v1 and atomic-completion-v2 are separate known-broken identities, the alpha registry is empty, and a verified probe alone cannot admit deployment | `RuntimeQualificationReason`, `ALPHA_QUALIFIED_RUNTIME_IDENTITIES`, `KNOWN_BROKEN_RUNTIME_IDENTITIES`, `expectedRuntimeQualification`, `runtimeQualificationAdmits`, `runtimeAdmissionInvariant`, `verifiedProbeCannotBypassEmptyAlphaQualificationRegistryTest`, `knownBrokenRuntimeCannotBeQualifiedByVerifiedProbeTest`, `atomicCompletionRuntimeRemainsKnownBrokenTest`, `unattestedRuntimeIdentityFailsAsUnknownTest`, `suppliedExpectedDigestMustMatchObservationTest`, `unknownNativeCdcCapabilityFailsClosedTest` |
| Randomized formal exploration checks both production alpha fail-closed admission and a non-vacuous hypothetical qualified lifecycle/data plane without adding the fixture transition to production `step` | `alphaFailClosedQualificationInvariant`, `selectFutureQualifiedRuntimeFixture`, `PgViewKitQualifiedSimulation`, `qualifiedSimulationInit`, `qualifiedSimulationStep`, `qualifiedFixtureAdmissionInvariant`, `qualifiedDataPlaneSeedInvariant` |
| Structured exact-one PostgreSQL CDC source contract | `compiledDeploymentContractAdmissible`, `recordCompiledDeploymentContract`, `runtimeAdmissionInvariant`, `structuredExactSourceConnectorContractIsMandatoryTest` |
| Native CDC UNKNOWN fails closed | `expectedValidation`, `unknownNativeCdcCapabilityFailsClosedTest` |
| Capability AUTH_FAILED is distinct | `ValidationBlockedCdcAuthFailed`, `authenticatedCapabilityProbeFailureIsDistinctTest` |
| Stock runtime UNSUPPORTED blocks cleanly | `ValidationBlockedCdcUnsupported`, `unsupportedStockRuntimeCleanlyBlocksTest` |
| Strict session/physical-identity/replica/explicit-publication/exact-truncate-guard preflight, including zero schema-publication memberships | `PostgresObservedIdentity`, `postgresObservedIdentityMatchesManifest`, `truncateGuardInstalled`, `ValidationBlockedTruncateGuard`, `strictPostgresPreflightAdmissible`, `recordPostgresObservedIdentity`, `observePostgresPhysicalIdentityDrift`, `strictPostgresPreflightFactsAreMandatoryTest`, `postgresPhysicalIdentityDriftInspectsAsBlockedTest`, `postgresPhysicalIdentityDriftBlocksFencedMutationTest` |
| State-store readiness and unconditional DDL | `stateStoreAdmissible`, `preparedSchemaDoesNotBypassUnconditionalDdlTest` |
| Reviewed advisory-locked schema-only setup does not bypass database CREATE | `executeReviewedStateStoreSetup`, `preparedSchemaDoesNotBypassUnconditionalDdlTest` |
| Connector-owned startup migrations | `connectorProvisionStateStore`, `reviewedSetupAllowsConnectorOwnedProvisioningTest` |
| Generation ledger lock/apply/commit ordering | `beginLedgerAdmission`, `applyBackendUnderLedgerLock`, `commitGenerationLedger`, `generationLedgerInvariant`, `generationLedgerLocksApplyThenRecordsSuccessTest` |
| V3 keeps append-only revisions plus one UUID/epoch-fenced operation; reset poisons read authority, exact global source-lock order prevents swaps from deadlocking, and only terminal finalization returns serving/tombstone authority. Epochs fence stale ledger writes, not an already-dispatched SDK mutation; independently established former-worker termination is an environmental prerequisite, not package-verified proof. | `DurableControlV3`, `formerWorkerTerminationEstablished`, `v3CrossProcessTakeoverAdmissible`, `establishFormerDurableV3WorkerTermination`, `acquireExactDurableV3SourceLocks`, `beginDurableV3Operation`, `inspectDurableV3RecoveryAuthority`, `explicitlyTakeOverDurableV3Operation`, `recordDurableV3ResetVerified`, `durableControlV3Invariant`, `durableV3UnknownFormerWorkerCannotAuthorizeTakeoverTest`, `durableV3ResetPoisonsAndExcludesReadsUntilExactResumeTest`, `durableV3TakeoverFencesStaleRecoveryAuthorityTest`, `durableV3SourceLocksUseExactGlobalOrderAcrossSwapTest` |
| Terminal apply/decommission atomically writes an immutable operation receipt before deleting active intent; an exact already-serving apply records its no-op receipt in the admission transaction without a new revision/backend call; exact UUID/intent replay returns the original outcome and conflicting reuse fails closed | `completionPresent`, `v3CompletionReceiptMatches`, `finalizeDurableV3ServingRevision`, `finalizeDurableV3Tombstone`, `recordIdempotentDurableV3ServingReceipt`, `retryExactDurableV3Completion`, `rejectConflictingDurableV3CompletionReuse`, `durableV3CompletionReceiptMakesRetryIdempotentAndRejectsReuseTest`, `durableV3ServingNoopReceiptUsesAdmissionTransactionTest` |
| Idempotent reuse requires usable backend, exact keyed program identity, full locally derived and explicitly submitted normalized runtime root, and exact durable/live UUIDv7/core version from one atomic observation | `pinnedRuntimeConfigurationExact`, `deployedRuntimeConfigurationExact`, `deployedBackendIdentityMatchesLedger`, `backendUsableForIdempotentReuse`, `backendExecutableInvariant`, `pinnedRuntimeConfigRequiresExplicitFullRootAndExactEqualityTest`, `tagStableLiveExecutableDriftBlocksReuseAndInspectsAsDriftTest` |
| Delete/recreate and mutate/restore ABA fail every durable fence despite restored tags/content | `controlBackendIdentityMatchesDurable`, `deleteRecreateControlBackendWithSameContentAndTags`, `mutateRestoreControlBackendWithSameContentAndTags`, `controlUuidAndCoreVersionBlockDeleteRecreateAbaTest`, `controlCoreVersionBlocksMutateRestorePostDataAbaTest`, `controlUuidBlocksDeleteRecreateSubscriptionAbaTest`, `backendUuidBlocksDeleteRecreateAbaDespiteExactContentTest`, `backendCoreVersionBlocksMutateRestoreAbaDespiteExactContentTest` |
| Legacy ledger rows without UUID/version authority fail closed even for a newer generation | `durableLedgerBackendIdentityAdmissible`, `observeLegacyLedgerWithoutBackendIdentity`, `observeLegacyControlLedgerWithoutBackendIdentity`, `legacyLedgerWithoutUuidVersionCannotAuthorizeReuseTest`, `legacyControlLedgerWithoutUuidVersionFailsClosedTest` |
| Domain-separated keyed deployment identities fail closed on key mismatch; no raw compiler hash persists | `deploymentIdentitiesAdmissible`, `vNextControlInvariant`, `rotateDeploymentIdentityKeyWithoutMigration`, `keyedDeploymentIdentityFailsClosedOnRotationTest` |
| Shared global physical-ID ownership rejects foreign claims and moves atomically | `physicalOwner`, `targetOwnershipAvailable`, `ownershipAfterTargetCommit`, `globalPhysicalOwnershipConflictFailsBeforeApplyTest`, `identityChangingTransitionClaimsNewAndReleasesOldTest` |
| A derived inspection reader forwards the writer ledger's custom ownership table | `ledgerOwnershipTableId`, `inspectionReaderOwnershipTableId`, `configureCustomOwnershipTable`, `planningInspectionInvariant`, `customOwnershipTableIsForwardedToInspectionReaderTest` |
| Reset authority is process-local, HMAC-authenticated across every prior/target binding, and revalidates the retained prior compiled program/keyed identity against tampering | `resnapshotTokenAuthenticationValid`, `tokenPriorProgramRevalidated`, `tokenPriorCompiledProgramIdentity`, `resnapshotTokenWellFormed`, `resnapshotTokenMatchesTransition`, `finishVerifiedControlReset`, `tamperResnapshotTokenTargetBinding`, `tamperResnapshotTokenPriorCompiledProgram`, `staleResnapshotTokenCannotAuthorizeApplyTest`, `resnapshotTokenHmacRejectsBindingAndPriorProgramTamperingTest`, `partialSlotDropAndTransitionCrashRetryAreRecoverableTest` |
| V3 records exact intent before external reset; `RESET_VERIFIED` makes the head poisoned and every prepared read fails until explicit UUID/owner/state-epoch recovery finalizes | `DurableIntentRecorded`, `DurableResetVerified`, `recordDurableV3ResetVerified`, `attemptDurableV3PreparedRead`, `inspectDurableV3RecoveryAuthority`, `durableControlV3Invariant`, `durableV3ResetPoisonsAndExcludesReadsUntilExactResumeTest` |
| First-create and transition uncertainty may observe an exact stopped target but must causally reassert the complete body and bind the direct response before commit | `controlBackendIdentityMatchesCausalTarget`, `controlDesiredBodyCausallyReasserted`, `controlDeployResponseCausal`, `pendingTargetBackendObservedBeforeReassert`, `deployControlTargetBackend`, `firstCreateUncertainRetryCausallyReassertsBeforeCommitTest`, `partialSlotDropAndTransitionCrashRetryAreRecoverableTest` |
| Shared prepared reads exclude exclusive mutations, recheck generation per call, require `running`/`paused` before data callbacks, and reuse the lock session only for identical lock/ledger connectables | `sharedReadLeases`, `exclusiveMutationLease`, `sharedLockLedgerSameConnectable`, `lastPreparedReadUsedLockSession`, `preparedReadAdmissible`, `preparedDataReadAdmissible`, `configureDistinctLockAndLedgerConnectables`, `sharedReadsExcludeMutationAndFenceOldGenerationTest` |
| Blocking subscription HTTP reads hold no advisory lease; exact `RUNNING`/identity/content probes bracket the read and discard stale data after mutation or tag-stable drift | `preparedSubscriptionReadAdmissible`, `beginSubscriptionHttpRead`, `completeSubscriptionHttpRead`, `postProbeSubscriptionHttpRead`, `subscriptionReadInvariant`, `subscriptionNetworkReadReleasesLeaseAndDeliversAfterExactPostProbeTest`, `mutationMayProceedDuringBlockedReadAndStaleBatchIsDiscardedTest`, `tagStableExecutableDriftFailsPostDataProbeTest` |
| Prepared snapshot/query callback results are released only after exact executable-content and concrete `RUNNING`/`PAUSED` post-verification | `bufferPreparedDataCallbackResult`, `postVerifyPreparedDataCallback`, `preparedDataReadAdmissible`, `subscriptionReadInvariant`, `preparedDataPostProbeAcceptsPausedServingStateTest`, `preparedDataPostProbeDiscardsAfterOutOfBandStopTest` |
| Feldera SDK HTTP connection/read timeouts are finite and positive | `felderaHttpTimeoutsAdmissible`, `configureInvalidHttpReadTimeout`, `configureInvalidHttpConnectTimeout`, `finitePositiveSdkTransportTimeoutsAreMandatoryTest` |
| A lost start/start-paused response reconciles only the exact requested target after acknowledgement/token/identity checks and does not demand now-dirty connector state | `controlBackendAtRequestedStartState`, `loseControlStartResponseAfterApplied`, `retryExactTargetControlStart`, `vNextControlInvariant`, `identityChangingTransitionClaimsNewAndReleasesOldTest`, `uncertainPausedStartRetryReconcilesWithoutCleanStateTest` |
| Decommission requires separate destructive acknowledgement, releases IDs, permanently tombstones the name, and recognizes an exact committed tombstone after an uncertain client result | `controlDecommissionAdmissible`, `decommissionControlPipeline`, `loseCommittedDecommissionResult`, `retryCommittedDecommissionTombstone`, `decommissionRetryReleasesIdsAndTombstoneBlocksRecreateTest`, `uncertainCommittedDecommissionRetryRecognizesExactTombstoneTest` |
| Sync and async facade components are mode-pure and reject mixed connectables/locks/ledgers/resolvers before I/O | `ApiExecutionMode`, `selectAsyncApi`, `selectSyncApi`, `rejectAsyncApiFromSyncMode`, `rejectSyncApiFromAsyncMode`, `asyncArchitectureInvariant`, `syncAndAsyncPublicModesCannotMixTest`, `asyncModeRejectsSynchronousCounterpartsTest` |
| High-level async orchestration requires an explicit application-owned execution pool; a prepared facade releases only its lease; mutations are non-abandoning and timed-out observations keep a counted permit until their worker returns | `AsyncExecutionPoolOwnership`, `executionPoolLeases`, `supplyApplicationOwnedExecutionPool`, `closePreparedAsyncFacade`, `expireCooperativeAsyncObservationDeadline`, `asyncArchitectureInvariant`, `asyncFacadeRequiresApplicationOwnedExecutionPoolTest`, `preparedFacadeReleasesButDoesNotCloseSharedExecutionPoolTest`, `cooperativeObservationDeadlineRetainsWorkerPermitTest` |
| Async PostgreSQL is natively awaited, never placed in a worker, and a capacity-one same-connectable control path reuses the lock session for ledger/schema/preflight/state reads | `nativeAsyncDbAwaited`, `databaseWorkerThreads`, `controlCheckouts`, `lockSession`, `ledgerSession`, `schemaSession`, `preflightSession`, `stateReadSession`, `rejectSecondSameConnectableCheckout`, `asyncArchitectureInvariant`, `nativeAsyncControlUsesOneSessionAndCleansBorrowedConnectionTest` |
| Borrowed async resources are never closed, caller-owned active transactions fail before I/O, and every implicit transaction ends before return | `AsyncConnectableOwnership`, `callerTransactionRejected`, `connectableClosedByWrapper`, `implicitTransactionOpen`, `implicitTransactionCleaned`, `asyncArchitectureInvariant`, `borrowedActiveAsyncConnectionTransactionFailsBeforeIoTest`, `nativeAsyncControlUsesOneSessionAndCleansBorrowedConnectionTest` |
| Cancellation before acquire dispatches nothing; after acquire it surfaces only after bounded Feldera completion, post-verification, ledger finalize, implicit-transaction cleanup, and unlock | `AsyncOperationPhase`, `cancelAsyncMutationBeforeAcquire`, `requestAsyncCancellationAfterAcquire`, `cleanupAsyncMutation`, `asyncArchitectureInvariant`, `cancellationBeforeAsyncAcquireDispatchesNothingTest`, `cancellationAfterAcquireWaitsForWorkerLedgerAndUnlockTest` |
| An uncertain external async mutation is reconciled idempotently without a second dispatch | `externalMutationUncertain`, `felderaMutationDispatches`, `reconcileUncertainAsyncMutation`, `asyncArchitectureInvariant`, `uncertainAsyncMutationReconcilesWithoutSecondDispatchTest` |
| Service lifecycle is monotonic; only OPEN admits work, timeout stays DRAINING, stop signals are observed at permit/probe/post-next/yield boundaries, and consumer-owned suspended yields delay close | `AsyncServiceLifecycle`, `AsyncSubscriptionBoundary`, `beginAsyncServiceDrain`, `beginAsyncServiceClose`, `stopAsyncSubscriptionAtBoundary`, `asyncServiceLifecycleInvariant`, `serviceDrainTimeoutStaysDrainingAndRejectsNewWorkTest`, `consumerOwnedSuspendedYieldDelaysServiceCloseTest`, `serviceStopSignalIsObservedAtPermitBoundaryTest`, `serviceStopSignalIsObservedAfterBlockingNextTest` |
| FastAPI awaits async providers directly and lifespan close failure cannot mask a primary application-body error | `awaitFastApiAsyncProvider`, `beginFastApiLifespanShutdown`, `raiseFastApiServiceCloseError`, `fastApiAsyncInvariant`, `fastApiAwaitsAsyncProviderAndPreservesPrimaryLifespanErrorTest` |
| Source TRUNCATE is forbidden and every admitted source has an exact guard abstraction | `truncateGuardInstalled`, `strictPostgresPreflightAdmissible`, `sourceContractInvariant`, `attemptSourceTruncate`, `truncateIsForbiddenBeforeAndAfterMandatoryGuardInstallationTest` |
| Destructive E2E reset requires separate acknowledgement and pre-existing sentinel | `e2eDatabaseResetAdmissible`, `attemptE2eDatabaseReset`, `e2eDatabaseSafetyInvariant`, `databaseResetRequiresIndependentAckAndPreexistingSentinelTest` |
| Fixed E2E database objects require serialized runs | `e2eRunCanBegin`, `beginSerializedE2eRun`, `finishSerializedE2eRun`, `matchingSentinelAdmitsOneSerializedDatabaseResetTest` |
| Alpha deployment gate | `deploymentAdmitted`, `alphaGateRequiresExplicitAcceptanceTest` |
| Admitted-only convergence | `connectorsCaughtUp`, `quiescentEquivalence`, `eventuallyQuiescent` |
| PostgreSQL atomicity and split CDC visibility | `commitTransaction`, `crossTableCommitCanBePartiallyVisibleTest` |
| Per-table cursor independence | `connectorCursor`, `perTableCursorsAdvanceIndependentlyTest` |
| Rollback invisibility | `rollbackTransaction`, `rollbackNeverEntersEitherConnectorTest` |
| Constraint failure | `rejectInvalidCommit`, `postgresConstraintFailureRequiresRollbackTest` |
| Engine-prefix/reference equivalence | `evaluateView`, `viewInvariant`, `quiescentEquivalence` |
| Update and delete retractions | `applyChange`, `updatesMoveGroupsAndDeletesRetractTest` |
| Duplicate delivery | `discardReplayedTableBatch`, `duplicateDeliveryIsDiscardedWithinTheRunTest` |
| Snapshot/WAL handoff | `beginTableSnapshot`, `finishTableSnapshot`, `snapshotWalBoundaryRetainsConcurrentCommitTest` |
| WAL loss and targeted resnapshot | `loseTableWal`, `walLossRequiresTargetedTableResnapshotTest` |
| Uncertain resume state | `invalidateConnectorCursor`, `uncertainResumeCursorFailsClosedTest` |
| Community graceful stop rejected; forced stop terminal with lost DBSP continuity | `rejectCommunityGracefulStop`, `forceStopCommunity`, `communityGracefulStopIsRejectedAndForcedStopIsTerminalTest` |
| Internal reliable backpressure | `reliableSubscribersCanAccept`, `reliableSubscriberBackpressuresTheWorkerTest` |
| Explicit lossy overflow/resync | `publishDataQueues`, `lossySubscriberOverflowsWithoutBlockingTest` |
| HTTP SSE/WebSocket are best-effort | `subscriberInvariant`, `httpSseAndWebSocketAreAlwaysBestEffortTest` |
| One global upstream sender is cancelled when its owner disconnects or the runtime stops; clean EOF, requests timeout, truncated chunk, or eviction fans terminal non-lossless resynchronization to every active subscriber, while explicit `max_batches` completion is normal | `UpstreamTerminationCause`, `upstreamSenderActive`, `openUpstreamSender`, `disconnectSubscriber`, `finishStopping`, `forceStopCommunity`, `rejectConcurrentUpstreamSender`, `terminateUpstreamUnexpectedly`, `completeUpstreamAtExplicitBatchLimit`, `upstreamSenderInvariant`, `disconnectingUpstreamOwnerCancelsSenderTest`, `oneGlobalUpstreamSenderRejectsCompetitorAndEofRequiresResyncTest`, `requestsTimeoutBecomesTerminalResyncInsteadOfStreamErrorTest`, `truncatedChunkBecomesTerminalResyncInsteadOfStreamErrorTest`, `explicitMaxBatchesCompletionIsNormalWithoutResyncTest` |
| Subscription construction and each iterator advance require `running`, never `paused` | `subscriptionAdmissible`, `subscriptionAdvanceAdmissible`, `pausedPipelineRejectsSubscriptionConstructionAndAdvanceTest` |
| Stream control kinds | `StreamEnvelope`, `heartbeatAndEndAreExplicitControlEventsTest` |
| Deterministic keyset query/no offset; page-plus-lookahead `ViewKey` validation rejects a duplicate split across the boundary | `keysetPage`, `keysetLookahead`, `viewKeysUnique`, `rejectDuplicateViewKeyAcrossBoundary`, `queryInvariant`, `deterministicKeysetPagesExposeOneEnginePrefixTest`, `duplicateViewKeySplitAcrossPageLookaheadFailsClosedTest` |
| Every schema change requires newer-generation recompile | `changeSourceSchema`, `recompileChangedSourceContract`, `sourceContractInvariant`, `additiveContractChangeStillNeedsNewerGenerationTest` |
| Destructive source-contract changes require resnapshot | `ContractRebuildResnapshot`, `destructiveResnapshotOutstanding`, `sourceContractInvariant`, `schemaDriftFailsClosedUntilRecompiledTest` |
| Output sink rejected in v1 | `requestPostgresOutputSink`, `postgresOutputSinkIsExplicitlyUnsupportedTest` |
| Delete preserves PostgreSQL source | `deleteProgram`, `stopDeleteDoesNotMutatePostgresTest` |
