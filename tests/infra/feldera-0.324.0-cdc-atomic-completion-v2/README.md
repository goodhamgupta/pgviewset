# Feldera PostgreSQL CDC atomic-completion diagnostic overlay v2

This directory builds the **test-only** Linux/ARM64 Feldera image used by
PgViewKit's verified PostgreSQL CDC gate. It is a local diagnostic artifact. It
is not an official Feldera image, a supported upstream fix, a production
workaround, or a runtime dependency of the Python package.

The immutable base is Feldera `0.324.0` at index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`
and upstream source revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`. The overlay applies exactly two
frozen patches, in this order:

1. `postgres-cdc-classifier.patch` adds the one-line PostgreSQL CDC input
   classifier arm from unmerged upstream
   [PR #6652](https://github.com/feldera/feldera/pull/6652). Commit
   [`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235)
   is provenance for that hunk only. The commit changes eight files; this image
   does not apply the other seven.
2. `postgres-cdc-atomic-completion.patch` is a PgViewKit-local, unsubmitted
   diagnostic patch for
   `crates/adapters/src/integrated/postgres/cdc_input.rs`. It is not derived
   from PR #6652 and has no upstream PR, commit, review, support, or production
   approval.

The ordered patch-set identity is
`sha256:ba061532909b5e5dc26ad2a0e7b355b782a2dd7a7dd88f08f458e4c908c430fb`.
It is the SHA-256 of the compact, UTF-8 canonical JSON array below, with sorted
object keys and array order preserved:

```json
[{"name":"postgres-cdc-classifier.patch","sha256":"966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd"},{"name":"postgres-cdc-atomic-completion.patch","sha256":"1aef5d605c317244df3a0a49cdbebae5b00b0bca78325fb9db5f3be5f4a5a651"}]
```

## What the completion experiment changes

The stock connector can lose completion ownership while an ETL write moves
between buffered wakeup, queue flush, and completion-watcher publication.
Tutorial 08 makes that liveness failure visible without a lagging external
output connector.

The diagnostic patch associates one non-clonable completion token with the
terminal `InputQueue` entry for each write. Queue publication happens before
the buffered wakeup. The controller transfers flushed tokens to a completion
watcher keyed to the completion counter exposed by Feldera 0.324.0. Explicit
tail stepping covers multi-chunk batches, an exact batch-size boundary, and
zero-row writes without orphaning the sender during that ownership transfer.

Shutdown has an explicit connector-local boundary. The ETL pipeline is signaled
first, paused destinations observe the shutdown watch, and a registry closes
and cancels unresolved producer-, queue-, or watcher-owned tokens. New writes
are rejected once that registry is closed. The included bounded paused-waiter
test prevents shutdown from silently parking a destination.

Feldera 0.324.0 exposes total completed steps, while initiated steps can be
ahead when an output connector lags. The experiment therefore does **not**
prove that an acknowledgement is bound to the correct input step in pipelines
with concurrent output lag, nor does it establish general output-lag
durability. It also does not establish cross-table transaction atomicity,
exactly-once delivery, checkpoint/crash recovery, general PostgreSQL CDC
correctness, upstream acceptance, or production fitness. V2 remains a
known-incomplete diagnostic overlay.

## Frozen build protocol

`verify-and-build.sh` refuses to build unless all of these observations match:

- Linux/ARM64, Rust `1.93.1`, Cargo `1.93.1`, the pinned base revision, and the
  pinned `Cargo.lock` hash;
- both patch hashes, their one-file scopes, and exact numstats (`1/0` and
  `551/84` respectively);
- the pre- and post-patch SHA-256 of both complete Rust source files;
- the classifier semantic arm and the completion registry, terminal-entry,
  shutdown, and regression-test markers;
- the fixed classifier-then-completion application order and reverse checks;
- the ordered canonical-JSON patch-set hash.

Before the release binary is compiled, the builder runs the frozen Rust suite:

```sh
CARGO_BUILD_JOBS=1 \
CMAKE_BUILD_PARALLEL_LEVEL=1 \
CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_INCREMENTAL=0 \
cargo test --locked --offline \
  --package dbsp_adapters \
  --lib \
  --no-default-features \
  --features with-postgres-cdc \
  cdc_input::tests \
  -- \
  --test-threads=1
```

It then cleans the isolated test target and performs the release build. Cargo
and nested CMake builds both remain single-job, which bounds memory use while
`aws-lc-fips` compiles. This keeps the diagnostic regressions inside the
artifact recipe without retaining their large debug graph in the final builder
state.

The exact base does not contain a complete Cargo registry cache. The recipe
therefore uses two documented network phases:

1. `cargo fetch --locked --target aarch64-unknown-linux-gnu` populates the
   cache under the unchanged lockfile.
2. During the otherwise `--locked --offline` release build,
   `postgresql_embedded 0.20.0` downloads the separately pinned PostgreSQL
   `15.13.0` ARM64 archive. The recipe requires exactly one staged archive with
   SHA-256
   `d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`.

`--offline` constrains Cargo dependency resolution; it does not sandbox build
scripts. The build is lockfile-constrained, not networkless, fully hermetic, or
proven byte-for-byte reproducible.

The final stage starts from the same immutable base and copies only the rebuilt
pipeline-manager binary, both patched Rust sources, the allowlisted build
inputs, and schema-2 build observations. The image labels keep the two patch
hashes separate, record a patch count of two and the ordered patch-set hash, and
explicitly mark the completion patch local/unsubmitted and the image
production-ineligible. The ambiguous v1 label
`io.pgviewkit.feldera.patch-sha256` is forbidden.

## Build

The sentinel is mandatory, and Podman is the only supported container engine:

```sh
podman build \
  --platform linux/arm64 \
  --build-arg PGVIEWKIT_ENABLE_TEST_OVERLAY=1 \
  --tag localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2 \
  tests/infra/feldera-0.324.0-cdc-atomic-completion-v2
```

The CI publication target is
`ghcr.io/goodhamgupta/pgviewkit-feldera-test:0.324.0-cdc-atomic-completion-test-v2-arm64`.
Publication does not change the test-only or unsigned status of the artifact.

After a build, record the immutable manifest digest, config digest, complete
label map, platform, runtime binary hash, embedded build-input hashes, both
patched-source hashes, and embedded build observations. The Feldera server API
continues to report the pinned upstream version and revision; build ID
`pgviewkit-test-postgres-cdc-atomic-completion-v2` and the OCI digest identify
this derived diagnostic artifact.

## SBOM and attestation

`attest-overlay.py` uses only Podman plus Python's standard library. It emits a
deterministic CycloneDX 1.6 inventory and an unsigned in-toto observation with
predicate type `https://pgviewkit.dev/attestation/feldera-test-overlay/v3` and
predicate schema 3. The statement records the ordered two-patch set, both
applied changes, both source observations, exact embedded build observations,
Cargo and dpkg inventories, the PostgreSQL archive, and the verified-positive
JUnit result.

Generate the SBOM:

```sh
uv run --locked python \
  tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/attest-overlay.py sbom \
  --engine podman \
  --image localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2 \
  --output /path/to/pgviewkit-feldera-overlay.cdx.json
```

Generate the manifest-bound statement. A `passed` result requires a complete,
internally consistent JUnit report with at least one executed test and no
failure or error:

```sh
uv run --locked python \
  tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/attest-overlay.py generate \
  --engine podman \
  --image localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2 \
  --test-result passed \
  --test-command "make test-e2e-verified" \
  --test-report /path/to/verified-positive-e2e.xml \
  --sbom /path/to/pgviewkit-feldera-overlay.cdx.json \
  --output /path/to/pgviewkit-feldera-attestation.json
```

Re-observe every bound input and verify both evidence documents:

```sh
uv run --locked python \
  tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/attest-overlay.py verify \
  --engine podman \
  --attestation /path/to/pgviewkit-feldera-attestation.json \
  --test-report /path/to/verified-positive-e2e.xml \
  --sbom /path/to/pgviewkit-feldera-overlay.cdx.json \
  --require-passed
```

The observation is not a signature and establishes neither publisher identity
nor vulnerability status.

## Verified-positive gate

The verified-positive matrix has seven state-isolated shards: `chinook`,
`dbsp-safe`, `dbsp-t08`, `dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and `dbsp-t12`.
Each shard produces one JUnit report, one deterministic SBOM, and one
manifest-bound attestation: 21 evidence files in total. Tutorial 08 has its own
shard so its liveness boundary is observable without sharing pipeline state
with the other tutorial cases.

The harness requires the expected upstream version, upstream revision, local
image digest, v2 build ID, and `linux/arm64` platform. Database and pipeline
cleanup remain guarded by the existing explicit destructive acknowledgements
and independently provisioned database sentinel. Use disposable
infrastructure.

## Patch stop rule and v1 history

The v2 patch budget is exactly the two frozen patches named above. Any third
Feldera behavioral patch, hash drift, source drift, loss of a shutdown
regression, unbounded stop, or proposal to treat this artifact as production
eligible stops the experiment and leaves the positive gate failed.

The sibling `feldera-0.324.0-cdc-classifier` directory is immutable v1
historical evidence. Do not rewrite or relabel v1 to describe v2; consumers
select v2 explicitly by context, build ID, image tag, predicate, and schema.
