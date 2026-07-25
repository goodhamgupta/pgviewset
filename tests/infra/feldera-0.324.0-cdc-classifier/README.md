# Feldera PostgreSQL CDC classifier test overlay

This directory builds a **test-only** Linux/ARM64 image for PgViewKit's positive
PostgreSQL CDC conformance gate. It is not an official Feldera image, a
production workaround, or a Python-package runtime dependency.

The immutable base is Feldera `0.324.0` at index digest
`sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48`
and upstream revision
`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`. The only permitted semantic
change is the one-line input-classifier correction from unmerged upstream
[PR #6652](https://github.com/feldera/feldera/pull/6652), commit
[`19b8d33d8b9fc15049a4b78405e2877dc06cd235`](https://github.com/feldera/feldera/commit/19b8d33d8b9fc15049a4b78405e2877dc06cd235).
That commit changes eight files. It is recorded only as the provenance of the
matching classifier hunk: the overlay does **not** apply the full commit or its
other seven files. The actual applied artifact is
`postgres-cdc-classifier.patch`, whose exact hash and one-file/one-line shape
are independently enforced. In particular, this overlay makes no claim about
the provenance commit's durability, shutdown, restart, test, documentation, or
configuration changes.

The exact runtime base does not contain a complete Cargo cache or the upstream
`.cargo/config.toml`. The recipe therefore:

1. verifies the base platform, Rust/Cargo versions, and `Cargo.lock` hash;
2. populates the cache with `cargo fetch --locked`, whose registry checksums and
   Git revisions are fixed by that unchanged lockfile;
3. verifies and applies the one-file, one-line patch;
4. restores the pinned upstream build input `POSTGRESQL_VERSION==15.13.0`;
5. invokes Cargo with `--locked --offline --release --features fips`; this keeps
   Cargo dependency resolution offline, but does **not** sandbox build scripts;
6. allows `postgresql_embedded 0.20.0` to download exactly one bundled archive
   from
   `https://github.com/theseus-rs/postgresql-binaries/releases/download/15.13.0/postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz`,
   then requires exactly one staged `postgresql.tar.gz` with SHA-256
   `d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad`;
7. copies only the rebuilt binary, patched source file, exact build inputs, and
   machine-readable build observations into a fresh final stage based on the
   same immutable image digest.

This is lockfile-constrained and recipe-reproducible, but not fully hermetic
because both cache population and the bundled PostgreSQL build step use the
network. `--offline` describes Cargo's dependency resolver only. Do not claim
the compile process is networkless or the output byte-identical unless a later
preseeded build and two independent clean builds prove those properties.

## Build

The sentinel is intentionally mandatory:

```sh
podman build \
  --platform linux/arm64 \
  --build-arg PGVIEWKIT_ENABLE_TEST_OVERLAY=1 \
  --tag localhost/pgviewkit-feldera:0.324.0-cdc-classifier-test-v1 \
  tests/infra/feldera-0.324.0-cdc-classifier
```

After building, inspect the local artifact and record its immutable digest,
labels, platform, and binary hash. The server API reports the upstream version
and revision; the build ID and image digest are artifact metadata, not remote
attestation.

## Observed attestation and dependency inventory

`attest-overlay.py` creates a machine-readable in-toto observation whose subject
is the OCI **manifest** digest reported by Podman. The image config digest is
recorded as auxiliary evidence, along with the complete label map, runtime
binary hash, embedded and host build-input hashes, `Cargo.lock` hash and package
inventory, embedded build observations, and the positive-gate result. Docker is
not accepted as an alternate evidence source.

First generate a deterministic CycloneDX 1.6 SBOM. It inventories the image
manifest/config, `/etc/os-release`, every installed `dpkg` package, the runtime
application and binary hash, every package in the embedded Cargo lock, and the
pinned PostgreSQL archive. It has no clock-dependent fields, so the same image
produces byte-identical output. Generation uses only Python's standard library
and read-only commands already present in the image; it does not download or
trust a third-party scanner:

```sh
uv run --locked python tests/infra/feldera-0.324.0-cdc-classifier/attest-overlay.py sbom \
  --engine podman \
  --image localhost/pgviewkit-feldera:0.324.0-cdc-classifier-test-v1 \
  --output /path/to/pgviewkit-feldera-overlay.cdx.json
```

The test result and command are mandatory. A `passed` claim additionally
requires a well-formed, internally count-consistent JUnit report with at least
one executed test, no errors, and no failures. All-skipped or partial/count-
inconsistent reports are rejected:

```sh
uv run --locked python tests/infra/feldera-0.324.0-cdc-classifier/attest-overlay.py generate \
  --engine podman \
  --image localhost/pgviewkit-feldera:0.324.0-cdc-classifier-test-v1 \
  --test-result passed \
  --test-command "make test-e2e-verified" \
  --test-report /path/to/verified-positive-e2e.xml \
  --sbom /path/to/pgviewkit-feldera-overlay.cdx.json \
  --output /path/to/pgviewkit-feldera-attestation.json
```

Re-observe the image and build inputs, regenerate the expected inventory, and
rehash and structurally validate both supplied evidence files:

```sh
uv run --locked python tests/infra/feldera-0.324.0-cdc-classifier/attest-overlay.py verify \
  --engine podman \
  --attestation /path/to/pgviewkit-feldera-attestation.json \
  --test-report /path/to/verified-positive-e2e.xml \
  --sbom /path/to/pgviewkit-feldera-overlay.cdx.json \
  --require-passed
```

The attestation is evidence, not a signature. Verification proves that the
specified local image, context, complete JUnit report, and deterministic SBOM
still match the observation; it does not establish publisher identity,
vulnerability status, or production suitability. Images built before the
archive-disclosure labels and embedded build observations were added must be
rebuilt before this verifier will accept them.

## Positive gate

Start the disposable stack, capture the derived image digest from the local
container engine, and run the E2E profile with all five identity dimensions:

```sh
PGVIEWKIT_E2E_PROFILE=verified-positive \
PGVIEWKIT_E2E_FELDERA_URL=http://127.0.0.1:58080 \
PGVIEWKIT_E2E_DATABASE_URL=postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook \
PGVIEWKIT_E2E_SOURCE_URI=postgresql://pgviewkit:pgviewkit@postgres:5432/chinook \
PGVIEWKIT_E2E_EXPECTED_VERSION=0.324.0 \
PGVIEWKIT_E2E_EXPECTED_REVISION=79b56b76bc4f23b7d518ce5d48c6f5b21b269214 \
PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST=sha256:DERIVED_IMAGE_DIGEST \
PGVIEWKIT_E2E_EXPECTED_BUILD_ID=pgviewkit-test-postgres-cdc-classifier-v1 \
PGVIEWKIT_E2E_EXPECTED_PLATFORM=linux/arm64 \
PGVIEWKIT_E2E_PIPELINE_NAME=pgviewkit_chinook_cdc_e2e_UNIQUE_RUN \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME=DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE \
PGVIEWKIT_E2E_DATABASE_SENTINEL=independently-provisioned-opaque-token \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE=RESET_EXPLICIT_SENTINEL_DATABASE \
  make test-e2e-verified
```

The database is reset only after both destructive acknowledgements match and a
pre-existing `pgviewkit_e2e_guard.database_sentinel` row matches the supplied
token. The connector-owned `etl` schema is dropped, and only the explicitly
named, previously absent Feldera test pipeline and its storage are deleted. The
harness never creates or repairs sentinel evidence. Use disposable
infrastructure.

`scripts/run_verified_overlay_e2e.sh` writes JUnit XML with
`junit_family=legacy`, which retains the convergence properties emitted by the
suite without pytest's xUnit2 compatibility warning. It deletes any stale
evidence before running, validates the new report, generates the deterministic
SBOM and manifest-bound attestation, and immediately re-observes the image to
verify the complete chain before returning success. Output paths may be set with
`PGVIEWKIT_E2E_JUNIT_XML`, `PGVIEWKIT_E2E_SBOM_JSON`, and
`PGVIEWKIT_E2E_ATTESTATION_JSON`, but must resolve to distinct files below the
workspace `evidence/` directory; symlink escapes and wrong suffixes are refused.
The GitHub verified-positive workflow runs this same transaction natively on
Linux/ARM64 with Podman and uploads the three verified files as one evidence
artifact.

## Patch stop rule

The runtime patch budget is exactly one semantic change: the
`PostgresCdcInput` classifier arm. If another failure reproduces in a minimal
Feldera CDC program without PgViewKit, preserve that reproducer and leave the
positive gate failed. Do not add a second Feldera behavioral patch. Fixes to
PgViewKit's own generated SQL, preflight, controller, ledger, polling, or
cleanup remain in scope.
