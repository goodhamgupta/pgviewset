# PgViewKit: a literate contract for incremental PostgreSQL views

Status: executable design specification<br>
Release maturity: alpha; paired test-conformance gate, production gate closed<br>
Normative package target: Python 3.11–3.13, SQLAlchemy 2.x, PostgreSQL, FastAPI, and a Feldera runtime backed by DBSP<br>
Executable model target: Quint 0.32.0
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

The first release is explicitly **alpha**. It is useful only when deployment is
gated on observed runtime facts rather than package-name or version guesses.
Native PostgreSQL CDC capability MUST be `VERIFIED`; `UNKNOWN`,
`AUTH_FAILED`, and `UNSUPPORTED` fail closed. `AUTH_FAILED` is distinct from
`UNKNOWN`: bad or insufficient backend credentials are conclusive
authentication evidence and MUST NOT be reported as an inconclusive capability
probe. A stock runtime whose pipeline-manager classifier cannot generate a
native PostgreSQL-CDC input endpoint is a clean validation failure, not a
degraded polling implementation.

`VERIFIED` has one narrow meaning: Feldera's non-mutating
`validate_program` endpoint generated the `postgres_cdc_input` endpoint for the
probe SQL. It does not prove full Rust compilation, pipeline creation/start,
PostgreSQL connectivity, snapshot completion, or recovery.

The alpha conformance architecture has two mandatory lanes. The exact official
Feldera `0.324.0` runtime MUST fail the native-CDC probe cleanly without
mutation. A distinctly identified, fully attested, test-only `linux/arm64`
overlay MAY apply exactly one semantic Feldera source patch: the one-line
missing-`PostgresCdcInput` classifier hunk extracted from unmerged upstream
[PR #6652](https://github.com/feldera/feldera/pull/6652), commit
[`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235)—and
MUST pass the complete positive Chinook differential suite. This diagnostic
overlay is not an upstream release or a production runtime. The PR-head commit
changes eight files; every other hunk, including its durability and shutdown
changes, MUST be excluded. Passing both lanes does not open the production gate.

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
    API --> Validate["non-mutating validation"]
    Identity["runtime identity<br/>version + revision + build ID + platform<br/>optional image digest"] --> Validate
    Capability["validate_program endpoint-generation probe<br/>VERIFIED / AUTH_FAILED / UNSUPPORTED / UNKNOWN"] --> Validate
    Preflight["strict PostgreSQL preflight<br/>session / replica / publication / DDL"] --> Validate
    StoreSetup["reviewed one-time state-store schema setup<br/>exact connector login"] --> PG
    StoreSetup --> Preflight
    Store["connector state store<br/>schema prepared / migration ready"] --> Validate
    Validate -->|"alpha gate admitted"| Control["Pipeline controller"]
    Ledger["durable generation ledger<br/>compare-and-swap"] --> Control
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
4. program validation records a result without deploying, starting, writing
   PostgreSQL, or executing DDL;
5. only an alpha-accepted, `VERIFIED` validation with hash-bound preflight
   evidence, matching session
   identity, `REPLICA IDENTITY FULL`, dedicated publications, and unconditional
   connector state-store DDL authority can enable deployment;
6. the controller takes the per-pipeline owner lock, re-reflects source schema
   and PostgreSQL database/schema/table identity, then invokes the package's own
   strict preflight through a trusted connection resolver. Only after both
   observations match does it compare the durable generation-ledger row, hold
   that transaction through backend apply, and record the new generation after
   backend success;
7. an application transaction commits in PostgreSQL without using `TRUNCATE`
   on a registered source;
8. each configured table connector independently observes the changes for its
   table;
9. changes from one cross-table transaction may reach the runtime on different
   connector schedules, although each table stream remains ordered;
10. DBSP integrates each received table delta and updates its materialized
   relations;
11. PgViewKit exposes deterministic keyset pages of one actual engine prefix and
   publishes bounded stream envelopes. The internal service may backpressure a
   reliable subscription; HTTP SSE and WebSocket adapters are always
   best-effort.

An API query may therefore lag the newest PostgreSQL commit and may temporarily
reflect only some tables changed by a cross-table transaction. Every response
MUST bind to one engine state and report per-table opaque connector positions
when freshness metadata is available. PgViewKit v1 has no PostgreSQL output
sink.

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
- explicit alpha release acceptance;
- a positive deployment generation and immutable manifest fingerprint;
- runtime resources and compilation options;
- subscription delivery mode, queue capacity, timeout, and batch limits;
- per-view stable key columns used for deterministic keyset pagination;
- schema compatibility and resynchronization policy;
- a PostgreSQL URI supplied directly or through application secret injection;
  connector configuration is never automatically serialized into public
  status or logs.

Configuration objects MUST be immutable after deployment or versioned by a
stable content fingerprint. The concrete generation ledger durably records
`(pipeline_name, generation, manifest_hash, applied_at)`; the hash covers the
complete immutable manifest, including runtime identity, the compiled
source-schema fingerprint, every native-CDC preflight evidence object, and
required literal `alpha_accepted=true`.
The concrete `SourceTable` fields are `postgres_source_schema` and
`postgres_source_table`. SQLAlchemy registration populates them only from an
explicit table schema; native-CDC compilation rejects missing fields or a
connector relation mismatch.
`PipelineSpec` has no deployment-replacement option; deployment policy belongs
to the controller. Applying a manifest MUST use synchronous create-or-replace
semantics (`replace=true`, `wait=true`), acquire the per-pipeline controller
lock, open a ledger transaction, and read the row `FOR UPDATE`. Other replace or
wait values fail before validation or locking. A lower generation is stale; the
same generation with another hash is a conflict; the same generation and hash
is an idempotent no-apply result. After taking the controller lock but before
opening the ledger transaction, a caller-supplied inspector re-observes the live
source-schema fingerprint. This ordering prevents schema reflection from
competing with the ledger for another connection while the ledger transaction
is open. A mismatch or inspection failure aborts before ledger admission or
backend mutation. The concrete session-level advisory lock retains one
PostgreSQL connection for the entire apply. A shared SQLAlchemy engine therefore
MUST offer at least two simultaneous connections for the lock plus
inspection/preflight or ledger work; an operator MAY instead use a dedicated
lock engine. A single-connection pool shared by all controller components is
unsupported because it would self-block. Only a matching fingerprint permits
ledger comparison. For a
higher generation, the ledger transaction and controller lock remain held while
the backend applies the manifest, and only a successful backend return permits
the ledger upsert and commit. Backend failure rolls the transaction back, so it
does not claim a successful generation. A ledger-write failure after remote
success is reported as an indeterminate control-plane failure and the same
manifest is retried idempotently. Deletion does not roll the ledger back and an
old generation cannot recreate a deleted pipeline.

The no-apply result additionally requires backend agreement. Pipeline creation
splits the exact 64-hex compiled `program_hash` into two versioned,
46-character Feldera tags: `pgviewkit.ph1.<first-32-hex>` and
`pgviewkit.ph2.<last-32-hex>`. Before returning `applied=false`, the controller
MUST observe an existing usable non-error pipeline, exactly one valid part of
each version, and an exact reconstructed hash. Missing, failed, unavailable,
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
| Native CDC `validate_program` endpoint-generation capability | `VERIFIED`, `AUTH_FAILED`, `UNSUPPORTED`, `UNKNOWN` | Only `VERIFIED` is admissible. It proves only endpoint generation for the probe, never full compile/start/connectivity. Authentication failure is conclusive and distinct from inconclusive `UNKNOWN`. |
| Runtime identity | required `version`, `revision`, `build_id`, and `platform`; optional `image_digest` | All required fields must be non-empty and match the deployment manifest. A supplied digest is part of the identity. Stock and patched executables MUST have different build IDs even when their upstream version/revision/platform match. |
| Validation session identity | `VERIFIED`, `FAILED`, `UNKNOWN` | The actual PostgreSQL role and database must exactly match the connector URI. |
| Per-table replica identity | `VERIFIED`, `FAILED`, `UNKNOWN` | Every source must use `REPLICA IDENTITY FULL`; a primary key alone is insufficient for this v1 contract. |
| Per-table publication | `VERIFIED`, `FAILED`, `UNKNOWN` | Exactly one dedicated, non-`FOR ALL TABLES` publication contains exactly that source and publishes insert, update, and delete. |
| Connector state store | `READY`, `SCHEMA_PREPARED`, `MISSING`, `UNKNOWN` | `SCHEMA_PREPARED` means only the shared `etl` schema exists; connector-owned migrations have not been credited as complete. Every non-`UNKNOWN` state still requires the unconditional DDL check below. |
| State-store DDL | `GRANTED`, `DENIED`, `UNKNOWN` | `GRANTED` is mandatory even when `etl` already exists: database `CREATE`, plus `USAGE, CREATE` and object ownership in an existing `etl` schema. Validation itself remains read-only. |
| Alpha gate | `ACCEPTED`, `CLOSED` | Deployment requires explicit acceptance. |

The runtime identity is
`(version, revision, build_id, platform, image_digest?)`. The first four fields
are required for every deployment. `build_id` identifies the executable build,
not merely the upstream source revision; `platform` is a normalized execution
target such as `linux/arm64`. A digest is optional because some control planes
cannot report one, but when present it is validated and included in the
immutable identity and ledger record. The pinned container conformance profiles
require it. Version/revision alone are insufficient because two executables
built from the same upstream source can differ in connector behavior. Changing
any supplied field creates a new identity and requires fresh validation and a
newer deployment generation.

#### 4.2.1 Test-only CDC overlay

At this specification date, Feldera `0.324.0`, revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`, defines and builds the
PostgreSQL CDC transport, but pipeline-manager omits it from the input-direction
classifier. Inspected upstream `main` and all inspected releases retain the
omission. PR #6652 head `19b8d33d…cd235` contains the one-line match-arm hunk,
but it is a broad eight-file commit and is not merged. The overlay extracts only
that classifier hunk; every durability, shutdown, and other hunk is excluded.
At provenance-lock time the PR is open, unmerged, and has red CI; it is hunk
provenance, not upstream approval.

The mandatory stock-negative lane resolves image-index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`
to `linux/arm64` manifest
`sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5`.
Its build ID is `feldera-official-0.324.0-arm64`. The mandatory positive lane
uses the same exact upstream version, revision, base manifest, source, and
toolchain, applies only the one-line classifier hunk from PR #6652, and uses build ID
`pgviewkit-test-postgres-cdc-classifier-v1`. Its final image digest MUST be
generated and pinned by the build. Both identities use platform `linux/arm64`;
the distinct build ID is what prevents the overlay from impersonating stock.
The normative test inputs are locked in
[`tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json`](../tests/infra/feldera-0.324.0-cdc-classifier/provenance.lock.json);
the disposable stack is
[`compose.verified-e2e.yaml`](../compose.verified-e2e.yaml).

The overlay build/run MUST emit and retain provenance containing the upstream
version/revision, base index and resolved platform-manifest digests, broad
PR-head commit plus exact extracted-hunk content hash, build recipe/context and
toolchain, build ID, platform, final OCI manifest digest, deterministic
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

The overlay experiment MUST stop without adding another Feldera patch when any
of the following is true:

- the source change is not exactly the one-line classifier hunk extracted from
  PR #6652 head `19b8d33d…cd235`;
- another semantic Feldera source patch or connector/recovery workaround is
  needed;
- base, platform, recipe, SBOM, final digest, or test provenance is missing;
- the compile-time PostgreSQL archive is missing, duplicated, or fails the
  pinned SHA-256 assertion;
- capability admission, Chinook equality, pause/write/resume convergence,
  terminal forced stop, or safe cleanup fails;
- the overlay is proposed for production use.

An official, supported release containing the fix retires the overlay and MUST
be tested as a new, unmodified runtime identity. Failure of the one-patch
experiment does not authorize a growing private fork; another ingestion path is
a new architecture decision.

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
and validated_runtime_identity == configured_runtime_identity
and validated_schema_version == source_schema_version
and validated_generation == configured_generation
and validated_manifest_fingerprint == configured_manifest_fingerprint
and native_cdc_capability == VERIFIED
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
generation/hash and releases the lock. The composite `compileDeploy` is this
ordered success path. A `MISSING` observation may pass the read-only privilege
checks but cannot initialize; the operator must execute the schema helper and
bind freshly observed evidence before connector startup. From
`SCHEMA_PREPARED`, `connectorProvisionStateStore` must reach `READY` during
backend provisioning before initialization can continue. A blocked validation
or rejected ledger comparison performs no remote mutation. Backend failure
aborts and leaves the ledger unchanged. A previously deployed generation whose
schema invalidates validation becomes failed and disabled until a new manifest
generation is validated and successfully applied and recorded.

### 4.3 Lifecycle actions

The normalized `LifecycleAction` values are:

| Action | Required effect |
| --- | --- |
| `deploy` | Require current passed validation; lock and compare the ledger; apply exactly that immutable generation/runtime identity while holding the lock; record it only after backend success. |
| `start` | Start a stopped generation and eventually serve it as running. |
| `start_paused` | Start and initialize without consuming new input after the startup boundary. |
| `resume` | Resume a paused or suspended generation. |
| `pause` | Stop consuming new input while retaining materialized state. |
| `stop` | Request exactly the caller-selected graceful or forced shutdown mode; never silently substitute force. Checkpoint retention is backend- and edition-specific. |
| `delete` | Remove the deployed program; storage clearing is an explicit option. |

The Feldera Community 0.324 runtime rejects graceful
`shutdown(force=false)` with HTTP 501 because that mode is enterprise-only.
PgViewKit translates HTTP 501 to `UnsupportedRuntimeCapabilityError`. The
verified Community lane therefore proves pause/write/resume convergence and
uses `shutdown(force=true)` only as a terminal lifecycle action. Forced stop
does not create a checkpoint: restarting it can resume connector offsets while
losing the prior DBSP materialized state, so Community stop/restart equivalence
is explicitly outside the positive claim. This is an edition-specific
capability boundary, not an invitation to silently change a caller's requested
stop mode. The overlay contains only the classifier hunk; excluded PR #6652
durability/shutdown hunks provide no runtime behavior or conformance evidence.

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

Status returns at least:

- normalized and raw backend state;
- configured, last-successfully-applied ledger, and observed remote
  generations; manifest fingerprints; in-flight ledger-lock/apply phase; and
  last stale/conflict/commit error when present;
- immutable runtime version, revision, build ID, and platform, plus image digest
  when available;
- native CDC capability and the evidence/probe timestamp that produced it;
- program-validation result and the identity/schema to which it is bound;
- alpha gate acceptance and deployment-enabled state;
- compiled source schema fingerprint;
- strict validation-session, `REPLICA IDENTITY FULL`, dedicated-publication,
  and state-store DDL results;
- opaque per-table source and connector positions when known;
- connector state-store readiness, DDL privilege, per-table snapshot,
  WAL-continuity, and connector health;
- queue depth and backpressure state;
- last structured error;
- timestamps for the last transition and successful progress;
- whether snapshot freshness is known.

Status is observational. Reading it MUST NOT start, resume, or repair a
pipeline.

### 4.6 Query

`query` executes read-only SQL against a named materialized relation and returns
one consistent snapshot. Collection endpoints accept a bounded `limit` and an
opaque keyset cursor, never an integer row offset. Every exposed view declares
a stable, unique, total order such as its primary key tuple. The cursor encodes
the last returned key plus cursor-format version, compiled program hash,
relation, and ordered key-column tuple; a mismatch is rejected rather than
silently reused. A new generation with the identical compiled program hash and
key tuple may accept the old cursor, which is safe because cursors never promise
cross-request snapshot isolation. The next page uses a lexicographic predicate
over the declared key and an identical `ORDER BY`, so repeated execution over
one engine snapshot is deterministic. Nullable ordering keys require an
explicit total null-order and tie-breaker.

Queries MUST reject:

- DDL and DML;
- multiple statements;
- unknown or unexposed relations;
- `OFFSET` or another positional-page request;
- a missing deterministic unique order for a paged relation;
- a malformed cursor or one bound to another compiled program, relation, or
  order definition;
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

## 5. SQLAlchemy contract

SQLAlchemy is used for metadata, safe identifiers, PostgreSQL type discovery,
and application ergonomics. PgViewKit does not participate in the ORM identity
map and does not make DBSP output objects persistent ORM entities.

A v1 view is supplied as reviewed Feldera SQL in a structured
`MaterializedView`. SQLAlchemy is used only to reflect/register PostgreSQL source
metadata and to map source types. PgViewKit does not accept SQLAlchemy Core
`Select` objects, ORM queries, or a package expression builder: PostgreSQL and
Feldera have different SQL dialects, and silently lowering one expression tree
would make semantic drift difficult to detect. Applications may generate a SQL
string outside PgViewKit, but that string is then treated as explicit Feldera
SQL and validated by Feldera's compiler.

User text is never concatenated into an identifier or SQL fragment by
PgViewKit. Schema-qualified and quoted source identifiers retain their
PostgreSQL meaning.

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
- supported windows and recursion only when accepted by the backend compiler.

Backend SQL is the source of truth. PgViewKit MUST reject non-string view
expressions rather than attempting to translate or change their meaning.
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
relation identity, ordered columns, types, nullability, defaults, keys, and
materialization behavior. Generic compilation may retain complete-DDL and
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
normalized schema, and table, as well as ordered columns, keys, defaults, and
materialization behavior. It excludes URI credentials. A live inspector MUST
reattach the declared `PostgresCDCConfig` to each freshly reflected registration
before recomputing the fingerprint; reflecting only an identically shaped table
without its source binding fails closed.
A compatible additive change may be accepted only by explicitly re-reflecting,
recompiling, and advancing the deployment generation. A removed column,
incompatible type change, changed key, or changed nullability fails the affected
pipeline closed.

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
server version, and WAL level. Passwords, hosts, query parameters, messages,
and hints are not evidence fields.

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
has the required connector feature. Inconclusive evidence is `UNKNOWN`, never
optimistically `VERIFIED`; an authentication rejection is `AUTH_FAILED`, never
collapsed into `UNKNOWN`.

### 6.1 Setup is generated, never silently executed

PgViewKit generates and displays the required setup SQL. It MUST NOT
automatically execute privileged statements such as:

- `CREATE PUBLICATION`;
- replication-slot management;
- replication-role grants;
- `ALTER TABLE ... REPLICA IDENTITY`.
- an optional table-level `BEFORE TRUNCATE` guard trigger.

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
it is not `FOR ALL TABLES`, contains exactly that table, and publishes
`insert`, `update`, and `delete`. Shared publications are rejected because they
broaden WAL work and data exposure and make connector ownership ambiguous.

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

### 6.2 Connector ownership and resume limits

Publication and replication-slot names are stable, collision checked, and
derived from explicit configuration. Resume positions belong to the connector
and runtime and are opaque to PgViewKit. The wrapper may report them and compare
positions from the same connector, but MUST NOT claim that it durably
checkpoints DBSP state, combine positions across tables, or provides
exactly-once recovery.

After a restart on a runtime that can establish checkpoint continuity,
duplicate delivery is allowed: the wrapper treats already integrated per-table
positions as harmless replay. When continuity is unknown, the affected table
fails closed and is resnapshotted. This is a lower-layer recovery rule, not a
claim that Community 0.324 forced stop preserves DBSP state. Long outages can
retain WAL; health and metrics expose slot lag, last progress, and queue
pressure so an operator can intervene before storage is exhausted.

### 6.3 Per-table snapshot/WAL boundary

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

### 6.4 DDL and constraints

CDC contains row changes, not a substitute for schema migration events.
Constraint failures and rollbacks remain invisible. DDL that invalidates a
compiled circuit changes the schema fingerprint and moves the pipeline to
`failed` until recompiled or explicitly resynchronized.

`TRUNCATE` is outside the v1 CDC source contract. Applications and operators
MUST NOT truncate a registered source table, including `TRUNCATE ... CASCADE`;
they must issue keyed `DELETE` statements if row-removal deltas are required.
This prohibition is hard even when no guard is installed. PgViewKit MAY
generate an optional table-level `BEFORE TRUNCATE` trigger that raises an
exception as defense in depth. The guard is operator-reviewed setup SQL, must
cover every registered source independently, and is not used as evidence that
the connector can process truncation. Preflight/status SHOULD report whether
the optional guard is present, but deployment admission depends on the
no-`TRUNCATE` contract rather than on trigger installation.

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
task. `max_batches` terminates cleanly after the bound. Heartbeats do not change
relation state. Reconnection never assumes a transport cursor is a connector
resume position; when continuity is uncertain it requires resynchronization.

The finite Quint model represents all five kinds as `StreamEnvelope` and labels
each subscriber as internal service, HTTP SSE, or HTTP WebSocket. Only an
internal reliable full queue blocks `applyNextTableBatch`; both HTTP surfaces
are invariantly lossy. A lossy full queue becomes an `Overflow` envelope and
sets `subscriberNeedsResync`. `Heartbeat`,
`ResyncRequired`, and `End` are explicit control transitions that do not mutate
the modeled relation.

## 10. FastAPI integration

FastAPI integration is part of the core alpha package and contains no global
singleton.

### 10.1 Lifespan

The concrete alpha `create_lifespan` helper receives an already-created,
read-only `PGViewService`, stores it in application state, and can require that
its pipeline is ready. It deliberately neither creates nor closes backend or
database resources and never validates, deploys, or starts a pipeline. A larger
application-owned lifespan may bind runtime identity and run non-mutating
validation, but deployment/start remain explicit operator policy choices and
require the alpha admission predicate. Validation failure does not become an
import-time deployment attempt.

When an application lifespan owns the corresponding resources, its shutdown
sequence MUST:

1. reject new subscriptions;
2. cancel and await producer tasks;
3. close backend HTTP/stream clients;
4. close only database resources owned by the application;
5. not drop publications, slots, or pipelines unless an
   explicit destructive operation requested that behavior.

Uvicorn/Gunicorn worker processes must not accidentally deploy duplicate
pipelines or consume the same logical control ownership without idempotency and
leader policy.

### 10.2 Dependencies and cancellation

An application can expose a dependency provider that returns the
lifespan-owned service. Blocking SQLAlchemy work runs off the event loop or
uses an async driver. Request cancellation stops the async consumer, but it cannot forcibly
interrupt an already-running call in the synchronous Feldera SDK. A cancelled
unary call may finish in its abandoned worker thread. Subscription calls retain
their dedicated limiter token until the SDK read returns, after which the
iterator is closed without racing that read. Operators therefore MUST configure
SDK and reverse-proxy read timeouts; a silent upstream transport has no stronger
in-process cancellation bound. Timeout errors remain differentiated from
backend unavailability.

### 10.3 Suggested HTTP mapping

Applications retain authorization policy. The concrete alpha router is
read-only and exposes, under the configurable `/pgviewkit` default prefix:

- `GET /health` and `GET /ready`;
- `GET /views` for the allowlist;
- `GET /views/{view_name}?limit=&cursor=` for one deterministic keyset page;
- `GET /views/{view_name}/events` for best-effort SSE;
- `WS /views/{view_name}/ws` for best-effort WebSocket delivery.

It intentionally has no lifecycle, arbitrary-query, ingest, or deployment
route. Applications that build such control routes call the typed backend or
deployment controller explicitly and retain their authorization policy; doing
so does not upgrade public streams to reliable delivery.

Invalid cursor/request data maps to 422; an unexposed view maps to 404;
conflict/invalid pipeline state maps to 409; a missing pipeline and backend
unavailability map to 503; timeout maps to 504; and backend authentication,
query, or generic backend failure maps to a redacted 502. Failed or unready
health observations return 503. Authentication and authorization happen before
pipeline details or SQL errors are disclosed.

### 10.4 Health

Process liveness is distinct from pipeline readiness. A live process may report
not ready because a required pipeline is provisioning, unavailable, failed,
schema-incompatible, beyond the configured lag threshold, not alpha-accepted,
native-CDC `UNKNOWN`/`AUTH_FAILED`/`UNSUPPORTED`, a strict PostgreSQL preflight
failure, a state-store DDL denial, or a stale generation-ledger expectation.

## 11. Errors

Errors are structured and preserve their cause. Required categories include:

- configuration and unsupported SQL/type errors;
- native CDC capability unknown, authentication failed, or unsupported;
- runtime identity missing required version/revision/build ID/platform or
  mismatching the deployment manifest;
- validation session identity, `REPLICA IDENTITY FULL`, dedicated publication,
  and state-store DDL failures;
- missing, incomplete, failed, reordered, or identity-mismatched native-CDC
  preflight evidence, and apply-time preflight revalidation failure;
- source `TRUNCATE` forbidden;
- alpha release gate closed and validation stale for runtime/schema identity;
- generation-ledger CAS conflict, generation regression, and manifest
  fingerprint reuse;
- lifecycle conflict, timeout, and edition-specific unsupported capability
  (including Community graceful stop);
- pipeline not found, unavailable, unknown, or failed;
- PostgreSQL connection, privilege, publication, slot, and schema errors;
- WAL unavailable, cursor continuity uncertain, and resynchronization required;
- unsupported direct-ingestion or output-sink configuration;
- subscription overflow, timeout, cancellation, and decode errors;
- query syntax, keyset cursor/order/bound, timeout, and decoding errors.

Setup/preflight reports, public exceptions, and serialized errors redact
passwords, tokens, complete DSNs, authorization headers, and arbitrary row
payloads. Redaction recursively scans mapping keys and ordinary diagnostic
strings for PostgreSQL URI DSNs, libpq keyword credentials such as
`password=...`, authorization headers, and standalone bearer tokens. A
translated public backend exception MUST retain neither the raw SDK exception
as `__cause__` nor as `__context__`; only detached redacted details remain.
Retryability is explicit. Callers do not infer retryability from message text.

## 12. Concurrency and ownership

Manager catalog mutations are serialized per pipeline name, but locking alone
is not the correctness boundary. A durable generation ledger is authoritative.
Under the per-pipeline controller lock, each deployment transaction selects the
ledger row `FOR UPDATE` and compares generation/hash. The row lock and
transaction remain open across backend create-or-replace. A lower generation
or equal generation with another hash is rejected before backend mutation; an
exact equal generation/hash is an idempotent no-apply result. A higher
generation invokes the backend while still holding both locks, then upserts and
commits the ledger only after backend success. An exception rolls back the
transaction. The ledger survives controller restarts and pipeline deletion, so
an old controller cannot overwrite or resurrect a superseded generation.

An exact ledger match is only a candidate for no-apply. The controller then
observes the backend pipeline, rejects unusable/error states, requires exactly
one valid `pgviewkit.ph1` and `pgviewkit.ph2` 32-hex part, reconstructs the full
program hash, and compares it with the candidate compiled program. Any absent,
duplicate, malformed, or mismatched part is explicit controller drift; the
retry does not mutate the backend.

SQLAlchemy sessions remain request/task scoped. PgViewKit never shares a
mutable ORM `Session` across async tasks.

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
- Identifier validation and SQLAlchemy compilation prevent injection.
- Generated privileged setup SQL is reviewable and not auto-executed.
- FastAPI streaming endpoints enforce connection, duration, and buffer quotas.

## 14. Observability

Structured logs include pipeline, generation, action, normalized state,
table/connector identity, opaque position when available, duration, and stable
error code. They exclude secrets and row values by default.

Metrics should include:

- validation outcomes by capability/store/alpha reason without connector
  credentials;
- immutable runtime identity/version/revision/build-ID/platform/image-digest
  labels with bounded cardinality or a stable identity fingerprint;
- generation-ledger applied generation/hash, stale/conflicting/idempotent
  admission counts, lock/apply duration, and observed deployed
  generation/fingerprint;
- native-CDC capability probe age and state-store readiness;
- strict session/replica/publication/DDL preflight outcomes and optional
  truncate-guard presence;
- lifecycle transition counts and durations;
- compile/deploy/start failures;
- per-table source/cursor progress and last-progress age;
- PostgreSQL slot/WAL lag and snapshot phase;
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
| Replica identity not FULL | Strict preflight fails even when a primary key exists. | Review and run `ALTER TABLE ... REPLICA IDENTITY FULL`, then revalidate. |
| Publication shared, all-tables, incomplete, or wrong membership | Strict preflight fails. | Give each source one dedicated publication containing exactly that table with insert/update/delete enabled. |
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
| Generation is stale or reuses a generation with another hash | Comparison fails while the ledger row is locked; no backend apply occurs. | Reconcile the ledger and submit a strictly newer immutable manifest. |
| Exact ledger retry finds a missing, unusable, untagged, or program-hash-mismatched backend | Raise redacted `ControllerDriftError`; do not return `applied=false` and do not mutate the backend. | Reconcile backend and ledger explicitly, then submit an authorized newer generation if replacement is intended. |
| Backend apply fails under ledger lock | The ledger transaction rolls back and does not record the candidate generation. | Correct the backend failure and retry the same manifest. |
| Ledger commit fails after backend success | Remote state may already contain the candidate while the ledger retains its prior successful generation; return an explicit indeterminate control-plane error. | Retry the exact same manifest so backend idempotency and the locked comparison can complete the ledger record. |
| Source `TRUNCATE` attempted | Operation violates the source contract; an installed optional guard rejects it in PostgreSQL, but absence of a guard does not make it supported. | Use keyed `DELETE`, or remove the source from PgViewKit before an operator-managed rebuild/resnapshot. |
| PostgreSQL temporarily unavailable | No fabricated changes; report affected connector unhealthy. | Resume only if connector continuity is established; otherwise resnapshot that table. |
| Runtime unavailable | Normalize as `unavailable`; snapshot/query fails typed; live streams terminate or require resync. | Re-read backend state; replay duplicates may occur; resnapshot on uncertainty. |
| Community graceful stop returns HTTP 501 | Raise `UnsupportedRuntimeCapabilityError`; do not retry with forced stop and do not change the requested semantics. | Pause if retained state is required, or explicitly authorize a terminal forced stop. |
| Community pipeline is force-stopped | Report `stopped`, but make no checkpoint or stop/restart continuity claim. | Delete/rebuild, or use a future unmodified checkpoint-capable runtime; resnapshot whenever continuity is uncertain. |
| Unknown backend state | Normalize as `unknown`, never `running`. | Refresh status or require operator action. |
| Duplicate table batch | Discard at or behind that table's trustworthy cursor. | Continue with the next unseen position. |
| WAL no longer retained | Fail affected table closed; emit `resync_required`; do not infer missing rows. | Establish a new table snapshot/WAL boundary. |
| Cursor continuity uncertain | Stop claiming freshness for the affected table. | Targeted table resnapshot. |
| Schema mismatch | Move to `failed`; reject query/stream as configured. | Re-reflect, validate, recompile, then resnapshot. |
| Reliable subscriber queue full | Backpressure without silent data loss. | Consumer catches up, disconnects, or times out into resync. |
| Lossy subscriber queue full | Continue engine progress but emit `overflow` and require resync. | Consumer accepts a fresh snapshot. |
| HTTP SSE/WebSocket disconnect or overflow | Treat delivery as best-effort; never claim reliable acknowledgement or connector-cursor resume. | Reconnect and obtain a fresh snapshot/keyset page before consuming new deltas. |
| Keyset cursor stale or malformed | Reject it; never reinterpret it as an offset. | Restart pagination from the first page for the current compiled-program hash and key order. |
| Process crash | Do not infer completion from an in-flight request. | Re-read backend state; replay or resnapshot according to established continuity. |
| FastAPI request cancelled | Cancel owned work and release streams. | Client retries only idempotent operations. |
| WAL retention threatens disk | Surface lag and alert before exhaustion. | Restore consumer progress or deliberate slot intervention. |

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
   revalidated before ledger admission; enabled deployment implies CDC
   `VERIFIED` for the distinctly identified overlay rather than the official
   stock build, exact session
   identity, every table's replica/publication contract, unconditional
   `DDL_GRANTED`, and alpha acceptance. `UNKNOWN`, `AUTH_FAILED`,
   `UNSUPPORTED`, and any failed strict preflight cannot enable deployment.
6. `generationLedgerInvariant`: ledger generation/hash advance only after
   backend success while the ledger lock is held; no in-flight backend apply
   advances the ledger; an enabled deployment equals the current durable
   record and exact deployed program hash; stale/conflicting admission is state
   preserving except for its typed error; an idempotent result requires an
   existing usable exact-hash backend and otherwise records controller drift.
7. `sourceContractInvariant`: no modeled transition applies source
   `TRUNCATE`; optional guards are defense in depth and not admission evidence.
8. `e2eDatabaseSafetyInvariant`: destructive database reset admission requires
   the exact independent acknowledgement, a matching operator-provisioned
   pre-existing sentinel, and one held serialization lease; failed attempts
   cannot create sentinel evidence or admit reset.
9. `lifecycleInvariant`: serving states require an admitted, deployed,
   initialized,
   schema-compatible generation; deleted programs are not found.
10. `subscriberInvariant`: buffers are bounded, ordered, ahead of the
   subscriber cursor, empty when inactive, and HTTP SSE/WebSocket subscribers
   are always lossy while reliable mode remains available internally.
11. `queryInvariant`: a successful query bound to the current cursor vector
    equals the current materialized view and returns an exact strictly ordered
    keyset page after its cursor; no offset exists in the model.
12. `quiescentEquivalence`: only for an admitted deployment, when every table
   connector is caught up, must engine relations and the view equal PostgreSQL
   and its reference query.
13. `safety`: conjunction of all invariants above.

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

The fixture is broad enough to support this reference-query catalogue:

1. track filter/projection by price and media type;
2. artist-album-track inner join;
3. customer-invoice-line revenue grouped by country;
4. invoice-line-track-genre sales grouped by genre;
5. playlist-playlist-track-track many-to-many join;
6. `DISTINCT`, count, sum, min, max, and average;
7. a left join with a newly inserted customer that has no invoice;
8. exact numeric, timestamp, null, empty string, and Unicode round trips.

This catalogue describes fixture capability and planned/available test inputs;
it is not a claim that every item currently runs through a live Feldera
runtime.

The positive live Feldera E2E conformance test is reserved for the exact,
attested one-patch overlay. It has exactly three CDC sources—`customer`,
`invoice`, and `invoice_line`—and two maintained views. It checks:

1. initial snapshot convergence;
2. a cross-table insert and convergence;
3. update convergence;
4. delete convergence;
5. rollback invisibility;
6. writes remain absent from the maintained output while paused;
7. pause/resume convergence after those writes;
8. a terminal forced stop.

For each live phase, the test repeatedly queries both maintained views and
fresh PostgreSQL references. It declares convergence only after full normalized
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
disposable. It does not exercise generation-ledger contention,
capability `AUTH_FAILED`, source `TRUNCATE` rejection/guard installation,
keyset pagination, HTTP SSE/WebSocket reliability boundaries, or a
digest-absent runtime.

Schema drift, generation CAS, capability failures, strict preflight rejection,
no-`TRUNCATE`, deterministic pagination, reliable/lossy overflow, duplicate
delivery, constraint failure, concurrent ordering, snapshot/WAL interleavings,
WAL loss, uncertain resume state, targeted resynchronization, and HTTP
best-effort semantics belong to executable Quint scenarios and appropriate
unit or PostgreSQL-integration layers. They are not all asserted as positive
live Feldera E2E coverage. Community 0.324 graceful stop returns HTTP 501 and
forced stop makes no checkpoint, so the live lane deliberately has no
stop/restart phase. Positive checkpointed stop/restart is deferred to an
unmodified enterprise or otherwise supportable runtime.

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
protected workflow is a self-contained `ubuntu-24.04-arm` Podman job with a
non-cancelling concurrency group; it does not consume remote connection,
sentinel, or acknowledgement secrets. After pytest succeeds, the overlay runner
generates and immediately verifies complete JUnit XML, a deterministic
CycloneDX 1.6 SBOM, and an in-toto attestation whose subject is the Podman OCI
manifest digest and whose predicate binds and revalidates the JUnit and SBOM
hashes; CI uploads those verified outputs. The supported local reproduction path
is Podman-only:

```sh
make test-e2e-overlay-build
make test-e2e-overlay
```

The wrapper validates the built image, supplies the Compose token and both
acknowledgements, uses `podman compose`, and tears down volumes by default.
Docker CLI/Compose commands are not the normative local workflow.

Alpha conformance requires the official negative and overlay positive lanes
together. Passing them proves that PgViewKit rejects the exact unmodified image
without mutation and that the exact diagnostic build can compile, deploy,
snapshot, process the declared mutations, preserve state across
pause/write/resume, converge to the two PostgreSQL oracles, perform a terminal
forced stop, and clean up its owned resources. It does not prove checkpointed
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
  normalization, non-mutating
  validation, strict session/replica/publication/state-store DDL preflight,
  generation-ledger CAS, no-`TRUNCATE`, keyset cursor binding, alpha gating,
  naming, SQL/type validation, per-table replay handling, redaction, and state
  normalization;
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
- validation side-effect tests proving PostgreSQL, engine, connector queues,
  lifecycle state, and privileges are unchanged;
- the mandatory attested-overlay live PostgreSQL/Feldera E2E described above:
  three sources, two views, initial plus cross-table
  insert/update/delete/rollback, pause/write/resume convergence, and terminal
  forced stop;
- lower-layer snapshot/WAL-boundary, duplicate-delivery, schema-drift,
  constraint, concurrent-ordering, overflow, WAL-loss, and
  targeted-resnapshot tests;
- async subscription tests for internal reliable ordering/backpressure,
  cancellation, bounds, timeout, heartbeat, overflow, resync, and end;
- FastAPI lifespan, dependency, keyset-only HTTP mapping, explicitly
  best-effort SSE/WebSocket, and multi-worker ownership tests;
- lower-layer restart/resume-uncertainty and schema-drift tests, without a
  Community checkpointed-restart claim.

No integration test reports success merely because a request returned 2xx.
Tests with cursor observability must establish the required cursor vector. The
current live Feldera test instead checks runtime admission/state and requires
stable normalized equality between both maintained outputs and their
PostgreSQL references across consecutive polls.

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
  manifest fingerprint;
- strict session identity, per-table `REPLICA IDENTITY FULL`, dedicated
  publication, and unconditional state-store DDL facts;
- advisory-locked schema-only setup from `MISSING` to `SCHEMA_PREPARED`, followed
  by connector-owned migrations to `READY`; neither phase bypasses a denied
  unconditional database-`CREATE` check;
- a persistent generation ledger with locked comparison, in-lock backend
  apply, post-success commit, idempotent replay, conflict, abort, and
  indeterminate commit-failure transitions, plus exact deployed program-hash
  observation and explicit controller drift;
- a hard no-`TRUNCATE` source invariant plus optional guard metadata;
- explicit alpha acceptance before deployment enablement;
- atomic PostgreSQL transactions split into independent table deliveries;
- per-table source positions, connector cursors, and queues;
- rollback and constraint failure;
- dimension updates that move aggregates between groups;
- delete retractions;
- duplicate source replay without an exactly-once claim;
- per-table snapshot/WAL handoff with concurrent commits;
- WAL loss and uncertain-cursor targeted resnapshot;
- schema drift;
- lifecycle failure and lower-layer recovery, plus the concrete Community rule
  that graceful stop is unsupported and forced stop is terminal with no retained
  DBSP checkpoint;
- deterministic keyset query consistency over one engine prefix with no
  positional offset;
- internal reliable backpressure, explicit lossy overflow, and invariantly
  best-effort HTTP SSE/WebSocket surfaces;
- all data/overflow/resync/heartbeat/end stream kinds;
- explicit rejection of a v1 PostgreSQL output sink.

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
  pure val MANIFEST_FINGERPRINTS = Set(0, 1, 2, 3)
  // Program hashes are interned separately from manifest fingerprints even
  // though deterministic scenarios reuse the same small integers.
  pure val PROGRAM_HASHES = Set(0, 1, 2, 3)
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

  // Feldera's public egress does not identify the last snapshot record. V1
  // therefore refuses to invent a true/false snapshot boundary marker.
  type SnapshotMarker =
    | SnapshotUnknown

  type ErrorCode =
    | NoError
    | UnsupportedFeature
    | NativeCdcUnknown
    | NativeCdcAuthFailed
    | NativeCdcUnsupported
    | SessionIdentityMismatch
    | ReplicaIdentityNotFull
    | PublicationNotDedicated
    | PreflightEvidenceMissing
    | PreflightRevalidationFailed
    | StateStoreUnknown
    | StateStoreMissing
    | StateStoreDdlDenied
    | GenerationConflict
    | DeploymentContractRejected
    | ControllerDrift
    | LedgerUpdateFailed
    | TruncateForbidden
    | DestructiveDatabaseRefused
    | AlphaGateClosed
    | ConstraintViolation
    | SchemaMismatch
    | QueueFull
    | BackendUnavailable
    | WalUnavailable
    | CursorUncertain

  type NativeCdcCapability =
    | CdcVerified
    | CdcAuthFailed
    | CdcUnsupported
    | CdcUnknown

  type PreflightFact =
    | FactVerified
    | FactFailed
    | FactUnknown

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

  // Validation is an observational, non-deploying phase. Blocked variants are
  // explicit so callers never mistake UNKNOWN for a transient success.
  type ProgramValidation =
    | ValidationNotRun
    | ValidationPassed
    | ValidationBlockedCdcUnknown
    | ValidationBlockedCdcAuthFailed
    | ValidationBlockedCdcUnsupported
    | ValidationBlockedDeploymentContract
    | ValidationBlockedSessionIdentity
    | ValidationBlockedReplicaIdentity
    | ValidationBlockedPublication
    | ValidationBlockedPreflightEvidence
    | ValidationBlockedStoreUnknown
    | ValidationBlockedStoreMissing
    | ValidationBlockedDdl
    | ValidationBlockedAlpha

  // Strings are interned as finite integers in the executable abstraction.
  // Version, revision, build ID, and platform are mandatory. A digest is
  // optional, but when present it participates in the immutable identity.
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
  // linux/arm64. Build IDs 324000 and 665201 distinguish the official stock
  // executable from the PR-6652 test overlay. Only the overlay's digest is
  // present here so the finite model also retains the API's digest-absent case.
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

  pure val RUNTIME_IDENTITIES =
    Set(STOCK_RUNTIME, CDC_RUNTIME)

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

  type System = {
    status: RuntimeStatus,
    deployed: bool,
    deploymentEnabled: bool,
    initialized: bool,
    deleted: bool,
    sourceSchemaVersion: int,
    compiledSchemaVersion: int,
    structuredRelationProvenance: bool,
    exactSourceConnectorContract: bool,

    runtimeIdentityBound: bool,
    runtimeIdentity: RuntimeIdentity,
    nativeCdcCapability: NativeCdcCapability,
    connectorStateStore: ConnectorStateStore,
    connectorDdlPrivilege: DdlPrivilege,
    preflightEvidenceBound: bool,
    preflightRevalidated: bool,
    alphaReleaseGate: AlphaReleaseGate,
    programValidation: ProgramValidation,
    validatedRuntimeIdentity: RuntimeIdentity,
    validatedSchemaVersion: int,
    desiredGeneration: int,
    desiredManifestFingerprint: int,
    desiredProgramHash: int,
    validatedGeneration: int,
    validatedManifestFingerprint: int,
    ledgerGeneration: int,
    ledgerManifestFingerprint: int,
    ledgerRuntimeIdentity: RuntimeIdentity,
    ledgerLockHeld: bool,
    pendingLedgerGeneration: int,
    pendingLedgerManifestFingerprint: int,
    pendingProgramHash: int,
    backendApplySucceeded: bool,
    deployedGeneration: int,
    deployedManifestFingerprint: int,
    deployedProgramHash: int,
    deployedRuntimeIdentity: RuntimeIdentity,

    sessionIdentity: PreflightFact,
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

    queryOK: int -> bool,
    queryCustomerCursor: int -> int,
    queryOrderCursor: int -> int,
    queryTotals: int -> (int -> int),
    queryAfterKey: int -> int,
    queryKeys: int -> List[int],
    lastError: ErrorCode,
  }

  pure val EMPTY_SOURCE_QUEUES =
    TABLES.mapBy(_ => List())

  pure val EMPTY_SUBSCRIBER_QUEUES =
    SUBSCRIBERS.mapBy(_ => List())

  pure val NO_ACTIVE_SUBSCRIBERS =
    SUBSCRIBERS.mapBy(_ => false)

  pure val INITIAL_SYSTEM: System = {
    status: NotFound,
    deployed: false,
    deploymentEnabled: false,
    initialized: false,
    deleted: false,
    sourceSchemaVersion: 0,
    compiledSchemaVersion: 0,
    structuredRelationProvenance: true,
    exactSourceConnectorContract: true,

    runtimeIdentityBound: false,
    runtimeIdentity: STOCK_RUNTIME,
    nativeCdcCapability: CdcUnknown,
    connectorStateStore: StoreUnknown,
    connectorDdlPrivilege: DdlUnknown,
    preflightEvidenceBound: false,
    preflightRevalidated: false,
    alphaReleaseGate: AlphaClosed,
    programValidation: ValidationNotRun,
    validatedRuntimeIdentity: STOCK_RUNTIME,
    validatedSchemaVersion: -1,
    desiredGeneration: 1,
    desiredManifestFingerprint: 1,
    desiredProgramHash: 1,
    validatedGeneration: 0,
    validatedManifestFingerprint: 0,
    ledgerGeneration: 0,
    ledgerManifestFingerprint: 0,
    ledgerRuntimeIdentity: STOCK_RUNTIME,
    ledgerLockHeld: false,
    pendingLedgerGeneration: 0,
    pendingLedgerManifestFingerprint: 0,
    pendingProgramHash: 0,
    backendApplySucceeded: false,
    deployedGeneration: 0,
    deployedManifestFingerprint: 0,
    deployedProgramHash: 0,
    deployedRuntimeIdentity: STOCK_RUNTIME,

    sessionIdentity: FactUnknown,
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

    queryOK: CLIENTS.mapBy(_ => false),
    queryCustomerCursor: CLIENTS.mapBy(_ => -1),
    queryOrderCursor: CLIENTS.mapBy(_ => -1),
    queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
    queryAfterKey: CLIENTS.mapBy(_ => -1),
    queryKeys: CLIENTS.mapBy(_ => List()),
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

  // The pinned official executable is the mandatory negative target. Only the
  // distinctly identified one-patch overlay may produce a verified positive
  // observation in this finite alpha-conformance model.
  pure def pinnedCapabilityObservationOK(identity, capability) =
    (capability == CdcVerified)
      .implies(identity == CDC_RUNTIME)

  pure def stateStoreAdmissible(s) = and {
    or {
      s.connectorStateStore == StoreReady,
      s.connectorStateStore == StoreSchemaPrepared,
      s.connectorStateStore == StoreMissing,
    },
    s.connectorDdlPrivilege == DdlGranted,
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

  // dedicatedPublication is the finite aggregate of the concrete facts:
  // source exists and is an ordinary table, schema USAGE/table SELECT/RLS are
  // safe, the publication exists, contains exactly this table, has no row
  // filter or column list, is not FOR ALL TABLES, and publishes
  // insert/update/delete. Unknown or failed component facts map to non-verified.
  pure def strictPostgresPreflightAdmissible(s) = and {
    s.sessionIdentity == FactVerified,
    TABLES.forall(table => and {
      s.replicaIdentityFull.get(table) == FactVerified,
      s.dedicatedPublication.get(table) == FactVerified,
    }),
  }

  // This boolean pair is the finite abstraction of immutable compiler
  // provenance plus exact connector admission: no raw source/view DDL or
  // prelude/epilogue SQL, exactly one uniquely named postgres_cdc_input
  // connector per source, unique bindings, and no view/output connector.
  pure def compiledDeploymentContractAdmissible(s) = and {
    s.structuredRelationProvenance,
    s.exactSourceConnectorContract,
  }

  pure def nativeCdcPrerequisites(s) = and {
    s.runtimeIdentityBound,
    pinnedCapabilityObservationOK(
      s.runtimeIdentity,
      s.nativeCdcCapability
    ),
    s.nativeCdcCapability == CdcVerified,
    strictPostgresPreflightAdmissible(s),
    stateStoreAdmissible(s),
  }

  pure def validationCanPass(s) = and {
    compiledDeploymentContractAdmissible(s),
    nativeCdcPrerequisites(s),
    s.preflightEvidenceBound,
    s.alphaReleaseGate == AlphaAccepted,
  }

  pure def expectedValidation(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      ValidationBlockedDeploymentContract
    else if (
      not(s.runtimeIdentityBound)
        or s.nativeCdcCapability == CdcUnknown
    )
      ValidationBlockedCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      ValidationBlockedCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      ValidationBlockedCdcUnsupported
    else if (s.sessionIdentity != FactVerified)
      ValidationBlockedSessionIdentity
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
    else if (
      not(s.runtimeIdentityBound)
        or s.nativeCdcCapability == CdcUnknown
    )
      NativeCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      NativeCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      NativeCdcUnsupported
    else if (s.sessionIdentity != FactVerified)
      SessionIdentityMismatch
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
    validationCanPass(s),
    s.validatedRuntimeIdentity == s.runtimeIdentity,
    s.validatedSchemaVersion == s.sourceSchemaVersion,
    s.validatedGeneration == s.desiredGeneration,
    s.validatedManifestFingerprint
      == s.desiredManifestFingerprint,
  }

  pure def admittedDeployment(s) = and {
    s.deployed,
    s.deploymentEnabled,
    s.preflightRevalidated,
    deploymentAdmitted(s),
  }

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
    s.deployedManifestFingerprint
      == s.ledgerManifestFingerprint,
    s.deployedRuntimeIdentity == s.ledgerRuntimeIdentity,
    s.deployedProgramHash == s.desiredProgramHash,
  }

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

  val TypeOK = and {
    state.sourceSchemaVersion.in(Set(0, 1)),
    state.compiledSchemaVersion.in(Set(0, 1)),
    state.validatedSchemaVersion.in(Set(-1, 0, 1)),
    state.committedTxid.in(POSITIONS),
    state.outputSequence.in(SEQUENCES),
    state.desiredGeneration.in(GENERATIONS),
    state.desiredGeneration > 0,
    state.desiredManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.desiredManifestFingerprint > 0,
    state.desiredProgramHash.in(PROGRAM_HASHES),
    state.desiredProgramHash > 0,
    state.validatedGeneration.in(GENERATIONS),
    state.validatedManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.ledgerGeneration.in(GENERATIONS),
    state.ledgerManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.deployedGeneration.in(GENERATIONS),
    state.deployedManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.deployedProgramHash.in(PROGRAM_HASHES),
    state.pendingLedgerGeneration.in(GENERATIONS),
    state.pendingLedgerManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.pendingProgramHash.in(PROGRAM_HASHES),
    runtimeIdentityOK(state.runtimeIdentity),
    runtimeIdentityOK(state.validatedRuntimeIdentity),
    runtimeIdentityOK(state.ledgerRuntimeIdentity),
    runtimeIdentityOK(state.deployedRuntimeIdentity),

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
        state.validatedRuntimeIdentity == state.runtimeIdentity,
        state.validatedSchemaVersion == state.sourceSchemaVersion,
        state.validatedGeneration == state.desiredGeneration,
        state.validatedManifestFingerprint
          == state.desiredManifestFingerprint,
      }),
    (state.programValidation == ValidationPassed)
      .implies(validationCanPass(state)),
    state.deploymentEnabled.implies(and {
      state.deployed,
      deploymentAdmitted(state),
      compiledDeploymentContractAdmissible(state),
      nativeCdcPrerequisites(state),
      state.preflightEvidenceBound,
      state.preflightRevalidated,
    }),
    (state.nativeCdcCapability == CdcUnknown)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcAuthFailed)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcUnsupported)
      .implies(not(state.deploymentEnabled)),
    pinnedCapabilityObservationOK(
      state.runtimeIdentity,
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
  }

  val generationLedgerInvariant = and {
    (state.ledgerGeneration == 0).implies(
      state.ledgerManifestFingerprint == 0
    ),
    (state.ledgerGeneration > 0).implies(
      state.ledgerManifestFingerprint > 0
    ),
    not(state.ledgerLockHeld).implies(and {
      not(state.backendApplySucceeded),
      state.pendingLedgerGeneration == 0,
      state.pendingLedgerManifestFingerprint == 0,
      state.pendingProgramHash == 0,
    }),
    state.ledgerLockHeld.implies(and {
      state.preflightRevalidated,
      state.pendingLedgerGeneration
        > state.ledgerGeneration,
      state.pendingLedgerManifestFingerprint > 0,
      state.pendingProgramHash > 0,
      not(state.deploymentEnabled),
    }),
    state.backendApplySucceeded.implies(and {
      state.ledgerLockHeld,
      state.deployed,
      state.status == Provisioning,
      state.deployedGeneration
        == state.pendingLedgerGeneration,
      state.deployedManifestFingerprint
        == state.pendingLedgerManifestFingerprint,
      state.deployedProgramHash
        == state.pendingProgramHash,
    }),
    state.deploymentEnabled.implies(and {
      not(state.ledgerLockHeld),
      state.deployed,
      state.ledgerGeneration > 0,
      state.deployedGeneration == state.ledgerGeneration,
      state.deployedManifestFingerprint
        == state.ledgerManifestFingerprint,
      state.deployedRuntimeIdentity
        == state.ledgerRuntimeIdentity,
      state.deployedProgramHash
        == state.desiredProgramHash,
    }),
    and {
      state.deploymentEnabled,
      state.programValidation == ValidationPassed,
    }.implies(and {
      state.deployedGeneration == state.desiredGeneration,
      state.deployedManifestFingerprint
        == state.desiredManifestFingerprint,
      state.deployedProgramHash == state.desiredProgramHash,
      state.deployedRuntimeIdentity == state.runtimeIdentity,
    }),
  }

  val sourceContractInvariant =
    not(state.sourceTruncateApplied)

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

  val subscriberInvariant =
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
    })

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
          keysetPageOK(
            state.queryAfterKey.get(client),
            state.queryKeys.get(client)
          ),
        }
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
    transactionInvariant,
    connectorInvariant,
    viewInvariant,
    runtimeAdmissionInvariant,
    generationLedgerInvariant,
    sourceContractInvariant,
    e2eDatabaseSafetyInvariant,
    lifecycleInvariant,
    subscriberInvariant,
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

  // Runtime identity is selected once for this manager/catalog entry. Version,
  // revision, build ID, and platform are mandatory; an optional digest, when
  // present, is part of the identity. Every deployed ledger record copies the
  // whole tuple.
  action bindRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state' = {
      runtimeIdentityBound: true,
      runtimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      sessionIdentity: FactUnknown,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
      ...state
    },
  }

  action configureDeploymentGeneration(
    generation,
    manifestFingerprint
  ) = all {
    generation.in(GENERATIONS),
    generation > 0,
    manifestFingerprint.in(MANIFEST_FINGERPRINTS),
    manifestFingerprint > 0,
    state.status.in(Set(NotFound, Failed)),
    not(state.ledgerLockHeld),
    state' = {
      desiredGeneration: generation,
      desiredManifestFingerprint: manifestFingerprint,
      desiredProgramHash: manifestFingerprint,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      state.runtimeIdentity,
      capability
    ),
    state' = {
      nativeCdcCapability: capability,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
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
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
      ...state
    },
  }

  // This action represents constructing one complete, successful,
  // credential-free preflight evidence set in compiled connector order. The
  // desired manifest fingerprint cryptographically covers that evidence.
  action bindPostgresPreflightEvidence = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    state' = {
      preflightEvidenceBound: true,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      lastError: NoError,
      ...state
    },
  }

  // TRUNCATE has no successful transition. The optional guard records whether
  // PostgreSQL would reject this attempt defensively; the source contract
  // rejects it even when no guard is installed.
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
      validatedRuntimeIdentity: state.runtimeIdentity,
      validatedSchemaVersion: state.sourceSchemaVersion,
      validatedGeneration: state.desiredGeneration,
      validatedManifestFingerprint:
        state.desiredManifestFingerprint,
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
    state.desiredGeneration > state.ledgerGeneration,
    state' = {
      ledgerLockHeld: true,
      preflightRevalidated: true,
      pendingLedgerGeneration: state.desiredGeneration,
      pendingLedgerManifestFingerprint:
        state.desiredManifestFingerprint,
      pendingProgramHash: state.desiredProgramHash,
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
    state.pendingLedgerManifestFingerprint
      == state.desiredManifestFingerprint,
    state.pendingProgramHash == state.desiredProgramHash,
    state' = {
      status: Provisioning,
      deployed: true,
      deploymentEnabled: false,
      initialized: false,
      deleted: false,
      compiledSchemaVersion: state.sourceSchemaVersion,
      deployedGeneration: state.pendingLedgerGeneration,
      deployedManifestFingerprint:
        state.pendingLedgerManifestFingerprint,
      deployedProgramHash: state.pendingProgramHash,
      deployedRuntimeIdentity: state.runtimeIdentity,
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
      ledgerManifestFingerprint:
        state.pendingLedgerManifestFingerprint,
      ledgerRuntimeIdentity: state.deployedRuntimeIdentity,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
      backendApplySucceeded: false,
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
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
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
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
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
        state.desiredManifestFingerprint
          != state.ledgerManifestFingerprint,
      },
    },
    state' = {
      preflightRevalidated: true,
      lastError: GenerationConflict,
      ...state
    },
  }

  // An exact generation/manifest retry still reruns strict preflight, then
  // returns a no-apply result only when backend status is usable and the
  // reconstructed two-part Feldera tag equals the full desired program hash.
  action reuseAppliedGeneration = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestFingerprint
      == state.ledgerManifestFingerprint,
    backendUsableForIdempotentReuse(state),
    state' = {
      preflightRevalidated: true,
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
    state.desiredManifestFingerprint
      == state.ledgerManifestFingerprint,
    not(backendUsableForIdempotentReuse(state)),
    state' = {
      preflightRevalidated: true,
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
      hasLastApplied:
        state.hasLastApplied.set(table, false),
      lastError: NoError,
      ...state
    },
  }

  action startRuntime = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action startPaused = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Paused,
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
    state.deployedRuntimeIdentity == CDC_RUNTIME,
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
    state.deployedRuntimeIdentity == CDC_RUNTIME,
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
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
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

  action changeSourceSchema = all {
    state.sourceSchemaVersion == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      sourceSchemaVersion: 1,
      preflightRevalidated: false,
      deploymentEnabled:
        if (state.deployed)
          false
        else
          state.deploymentEnabled,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
        if (state.deployed)
          EMPTY_SOURCE_QUEUES
        else
          state.sourceQueues,
      connectorWalAvailable:
        if (state.deployed)
          TABLES.mapBy(_ => false)
        else
          state.connectorWalAvailable,
      snapshotRequired:
        if (state.deployed)
          TABLES.mapBy(_ => true)
        else
          state.snapshotRequired,
      snapshotInProgress:
        if (state.deployed)
          TABLES.mapBy(_ => false)
        else
          state.snapshotInProgress,
      snapshotCaptured:
        if (state.deployed)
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

  action subscribe(subscriber, mode, surface) = all {
    subscriber.in(SUBSCRIBERS),
    state.status == Running,
    state.initialized,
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
      lastError: BackendUnavailable,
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

  action step = any {
    bindRuntimeIdentity(STOCK_RUNTIME),
    bindRuntimeIdentity(CDC_RUNTIME),
    configureDeploymentGeneration(1, 1),
    configureDeploymentGeneration(2, 2),
    configureDeploymentGeneration(3, 3),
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
    changeSourceSchema,
    reportBackpressure,
    subscribeSomeClient,
    acknowledgeSomeSubscriber,
    signalSomeResync,
    completeSomeResync,
    heartbeatSomeSubscriber,
    endSomeSubscription,
    disconnectSomeSubscriber,
    querySomeClient,
    rejectSomeQuery,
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

  action admitVerifiedNativeCdc =
    bindRuntimeIdentity(CDC_RUNTIME)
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

  run validationIsNonMutatingAndIdentityBoundTest =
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
        state.programValidation == ValidationPassed,
        state.validatedRuntimeIdentity == CDC_RUNTIME,
        state.validatedRuntimeIdentity
          == state.runtimeIdentity,
        state.validatedSchemaVersion
          == state.sourceSchemaVersion,
        state.validatedGeneration == 1,
        state.validatedManifestFingerprint == 1,
        state.runtimeIdentity.version == 324,
        state.runtimeIdentity.revision == 79,
        state.runtimeIdentity.buildId == 665201,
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

  run runtimeBuildAndPlatformAreIdentityDimensionsTest =
    init
      .then(check(and {
        STOCK_RUNTIME.version == CDC_RUNTIME.version,
        STOCK_RUNTIME.revision == CDC_RUNTIME.revision,
        STOCK_RUNTIME.platform == CDC_RUNTIME.platform,
        STOCK_RUNTIME.buildId != CDC_RUNTIME.buildId,
        STOCK_RUNTIME != CDC_RUNTIME,
        runtimeIdentityOK(STOCK_RUNTIME),
        runtimeIdentityOK(CDC_RUNTIME),
        not(pinnedCapabilityObservationOK(
          STOCK_RUNTIME,
          CdcVerified
        )),
        pinnedCapabilityObservationOK(
          CDC_RUNTIME,
          CdcVerified
        ),
        safety,
      }))

  run structuredExactSourceConnectorContractIsMandatoryTest =
    init
      .then(recordCompiledDeploymentContract(false, true))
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
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
        state.lastError == NativeCdcUnsupported,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run strictPostgresPreflightFactsAreMandatoryTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
        state.ledgerManifestFingerprint == 1,
        state.ledgerRuntimeIdentity == CDC_RUNTIME,
        state.deployedRuntimeIdentity == CDC_RUNTIME,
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
      .then(bindRuntimeIdentity(CDC_RUNTIME))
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
        state.runtimeIdentity == CDC_RUNTIME,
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
        state.ledgerManifestFingerprint == 1,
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
        state.deployedProgramHash == state.desiredProgramHash,
        state.lastError == NoError,
        safety,
      }))
      .then(stopRuntime)
      .then(finishStopping)
      .then(deleteProgram)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerManifestFingerprint == 1,
        state.ledgerRuntimeIdentity == CDC_RUNTIME,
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
        state.ledgerManifestFingerprint == 1,
        not(state.deployed),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(validateProgram)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.ledgerGeneration == 1,
        state.pendingLedgerGeneration == 2,
        state.pendingLedgerManifestFingerprint == 2,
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
        state.ledgerManifestFingerprint == 2,
        state.deployedGeneration == 2,
        state.deployedManifestFingerprint == 2,
        state.deployedRuntimeIdentity == CDC_RUNTIME,
        safety,
      }))
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 2,
        state.ledgerManifestFingerprint == 2,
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

  run truncateIsForbiddenWithOrWithoutOptionalGuardTest =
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
        state.queryAfterKey.get(1) == 0,
        state.queryKeys.get(1) == List(1),
        state.queryCustomerCursor.get(1) == 1,
        state.queryOrderCursor.get(1) == 1,
        state.queryTotals.get(1).get(0) == 20,
        safety,
      }))
      .then(queryKeysetPage(0, 1))
      .then(check(and {
        state.queryAfterKey.get(0) == 1,
        state.queryKeys.get(0) == List(),
        keysetPageOK(
          state.queryAfterKey.get(0),
          state.queryKeys.get(0)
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
      .then(changeSourceSchema)
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.sourceSchemaVersion == 1,
        state.compiledSchemaVersion == 0,
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
        state.lastError == SchemaMismatch,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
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
        caughtUp,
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
    runtimeAdmissionInvariant generationLedgerInvariant \
    sourceContractInvariant e2eDatabaseSafetyInvariant \
    lifecycleInvariant subscriberInvariant \
    queryInvariant \
    quiescentEquivalence \
  --max-steps=20 \
  --max-samples=10000 \
  --seed=0x5eed
```

`quint verify` may additionally check bounded invariants with Apalache or TLC.
The real Chinook dataset is not placed in the model checker; it belongs in
differential integration tests.

The current Quint CLI documents `lint` and `indent` as unimplemented, so CI
does not use them.

## 22. Traceability

| Requirement | Model symbol or test |
| --- | --- |
| Validation has no data-plane mutation | `validateProgram`, `validationIsNonMutatingAndIdentityBoundTest` |
| Immutable version/revision/build-ID/platform/digest identity binding | `bindRuntimeIdentity`, `runtimeIdentityOK`, `runtimeAdmissionInvariant`, `validationIsNonMutatingAndIdentityBoundTest`, `runtimeBuildAndPlatformAreIdentityDimensionsTest` |
| Narrow `validate_program` endpoint-generation capability fence | `recordNativeCdcCapability`, `STOCK_RUNTIME`, `CDC_RUNTIME`, `pinnedCapabilityObservationOK`, `runtimeBuildAndPlatformAreIdentityDimensionsTest`, `unsupportedStockRuntimeCleanlyBlocksTest` |
| Structured exact-one PostgreSQL CDC source contract | `compiledDeploymentContractAdmissible`, `recordCompiledDeploymentContract`, `runtimeAdmissionInvariant`, `structuredExactSourceConnectorContractIsMandatoryTest` |
| Native CDC UNKNOWN fails closed | `expectedValidation`, `unknownNativeCdcCapabilityFailsClosedTest` |
| Capability AUTH_FAILED is distinct | `ValidationBlockedCdcAuthFailed`, `authenticatedCapabilityProbeFailureIsDistinctTest` |
| Stock runtime UNSUPPORTED blocks cleanly | `ValidationBlockedCdcUnsupported`, `unsupportedStockRuntimeCleanlyBlocksTest` |
| Strict session/replica/publication preflight | `strictPostgresPreflightAdmissible`, `strictPostgresPreflightFactsAreMandatoryTest` |
| State-store readiness and unconditional DDL | `stateStoreAdmissible`, `preparedSchemaDoesNotBypassUnconditionalDdlTest` |
| Reviewed advisory-locked schema-only setup does not bypass database CREATE | `executeReviewedStateStoreSetup`, `preparedSchemaDoesNotBypassUnconditionalDdlTest` |
| Connector-owned startup migrations | `connectorProvisionStateStore`, `reviewedSetupAllowsConnectorOwnedProvisioningTest` |
| Generation ledger lock/apply/commit ordering | `beginLedgerAdmission`, `applyBackendUnderLedgerLock`, `commitGenerationLedger`, `generationLedgerInvariant`, `generationLedgerLocksApplyThenRecordsSuccessTest` |
| Idempotent reuse requires usable backend and exact reconstructed two-part program hash | `backendUsableForIdempotentReuse`, `reuseAppliedGeneration`, `rejectIdempotentBackendDrift`, `generationLedgerInvariant`, `generationLedgerLocksApplyThenRecordsSuccessTest` |
| Source TRUNCATE is forbidden | `sourceContractInvariant`, `attemptSourceTruncate`, `truncateIsForbiddenWithOrWithoutOptionalGuardTest` |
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
| Stream control kinds | `StreamEnvelope`, `heartbeatAndEndAreExplicitControlEventsTest` |
| Deterministic keyset query/no offset | `keysetPage`, `queryInvariant`, `deterministicKeysetPagesExposeOneEnginePrefixTest` |
| Schema fail-closed | `changeSourceSchema`, `schemaDriftFailsClosedUntilRecompiledTest` |
| Output sink rejected in v1 | `requestPostgresOutputSink`, `postgresOutputSinkIsExplicitlyUnsupportedTest` |
| Delete preserves PostgreSQL source | `deleteProgram`, `stopDeleteDoesNotMutatePostgresTest` |
