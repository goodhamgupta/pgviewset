# ADR 0001: Feldera contract and conformance layer

- Status: conditionally accepted; paired alpha conformance gate, production gate closed
- Date: 2026-07-25
- Review: four GPT-5.6 Pro architecture/release-gate reviews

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
   stable schema/program hashes.
2. **Immutable manifest** — identify the desired pipeline generation, source
   contract, explicit view SQL, connector configuration, exact runtime
   version/revision/build ID/platform/optional digest, and SDK identity.
   Executable connector configuration contains injected credentials and is
   secret material.
3. **Single-owner controller** — validate compatibility/capabilities and apply a
   manifest while holding a cross-process advisory lock and a source-database
   ledger row lock. The ledger rejects stale generations and same-generation
   hash conflicts; exact retries are no-ops only when an existing usable
   backend pipeline carries exactly one valid
   `pgviewkit.ph1.<first-32-hex>` and one valid
   `pgviewkit.ph2.<last-32-hex>` tag whose reconstructed value is the exact
   program hash. Missing, failed, untagged, malformed, duplicate, or mismatched
   backend state is explicit redacted
   controller drift, never silent replacement. Successful higher generations
   commit through compare-and-set. Deployment never belongs to ordinary
   FastAPI worker lifespan.
4. **Strict Feldera adapter** — expose only lifecycle, status, snapshot, and
   subscription operations required by the contract. Unsupported SDK versions
   fail clearly.
5. **Stateless FastAPI adapter** — move synchronous SDK calls to separate bounded
   unary/subscription worker pools and expose health/readiness, deterministic
   keyset snapshots, and best-effort public change streams.
6. **Conformance suite** — reject the exact unsupported official runtime without
   mutation and require the complete PostgreSQL-oracle Chinook workload to pass
   on a distinctly identified, fully attested, one-patch test overlay. Both
   lanes are mandatory alpha gates; neither constitutes production admission.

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

- the release is `0.1.0a1`, not production-ready;
- the stock image is retained as a passing negative conformance target;
- PgViewKit probes only `validate_program` connector endpoint generation and
  admits only `VERIFIED`; this observation does not attest full Rust
  compilation, pipeline creation/start, or PostgreSQL connectivity;
- `UNSUPPORTED` and `UNKNOWN` fail closed with
  `PGVK_RUNTIME_CAPABILITY_MISSING`, while authentication rejection remains
  distinct as `PGVK_RUNTIME_AUTH_FAILED`;
- a fail-closed, lockfile-constrained test-only `linux/arm64` overlay applies
  exactly that one semantic source patch to the exact resolved stock platform
  manifest;
- the stock-negative and overlay-positive Chinook tests are both required for
  alpha conformance;
- the overlay is never selected by default, bundled with the Python
  distribution, supported as an upstream release, or recommended for
  production;
- the positive profile fails before mutation unless provenance, complete
  identity, and capability admission all succeed.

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
are required. The stock build ID is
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
`podman compose`; Docker is not the documented local conformance workflow.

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

## V1 scope

Required:

- strict schema reflection/type mapping and diagnostics;
- deterministic manifest compilation and hashing;
- read-only CDC prerequisite checks and separately generated provisioning SQL;
- non-mutating runtime connector-generation admission and runtime identity;
- explicit user-authored Feldera SQL;
- single-controller ownership and lock-serialized deployment;
- lifecycle/status/snapshot/subscription APIs;
- redacted operational reports/errors and explicit secret handling for executable
  connector SQL;
- unit, contract, PostgreSQL integration, Quint, and real stock-Feldera negative
  conformance tests;
- an attested one-patch-overlay Chinook differential test for initial snapshot,
  cross-table insert, update, delete, rollback, and stop/start convergence;
- formal/unit coverage for schema drift, subscriber overflow, WAL loss, duplicate
  delivery, constraint failure, and split cross-table visibility.

Deferred:

- SQLAlchemy query-expression translation;
- PostgreSQL output sinks;
- direct/native DBSP backend;
- multi-backend abstractions;
- automatic database mutation during imports or FastAPI startup;
- synchronous commit-to-view barriers;
- claims of exactly-once processing.
- offset pagination or reliable public HTTP subscriptions;
- `TRUNCATE` on a CDC source after initial snapshot.

## Release gates

Alpha conformance requires both a clean, non-mutating `UNSUPPORTED` result from
the exact official image and a complete `VERIFIED`/Chinook pass from the exact
one-patch overlay after the separately acknowledged, sentinel-proven database
reset is admitted for a serialized run. A positive pass proves PgViewKit's
declared path and workload
against that diagnostic executable only. It does not prove upstream support,
production security/operations, other architectures, arbitrary SQL/data,
cursor-vector quiescence, cross-table atomicity, exactly-once recovery,
long-running behavior, or scale.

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

## Consequences

The package has differentiated value only when its contract compiler, preflight
diagnostics, ownership rules, formal model, and conformance tests are stronger than
using the Feldera SDK directly. It deliberately exposes upstream limitations
instead of masking them. Fixed, in-process circuits remain a valid separate
product, but adding that backend here would create misleading portability without
sharing the same consistency or lifecycle semantics.
