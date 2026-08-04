# Release policy

## Production gate

A `1.0.0` release requires an unmodified Feldera image that passes the native
PostgreSQL CDC capability, recovery, identity, provenance, and differential data
tests. Neither the test-only classifier-v1 overlay nor the atomic-completion-v2
overlay can satisfy this gate.

The release workflow must fail when any required runtime fact is absent. A
maintainer cannot bypass a failed production gate by changing a repository
variable or acknowledging alpha risk.

## Required evidence

Each stable release records:

- source commit and signed release tag;
- package version and supported compatibility matrix;
- wheel and sdist SHA-256 hashes;
- Feldera SDK version, server version, revision, image index digest, platform
  digest, and provenance identity;
- unit, integration, Quint, package, stock-positive CDC, restart, drift,
  subscription, and fault-test results;
- Python package SBOM and build attestation;
- upgrade and rollback rehearsal results.

The release job builds one artifact set. TestPyPI and PyPI receive those exact
files. The job does not rebuild between registries.

## Current alpha qualification

The `0.4.0a1` TestPyPI release is an alpha contract/control/validation package
with no qualified native PostgreSQL CDC runtime. It may be published only after
the Python, integration, formal-model, distribution-reproducibility, exact-wheel
smoke, and fail-closed admission suites pass. The built wheel—not a source-tree
import—must demonstrate that stock and overlay identities are rejected and that
a successful probe from an unqualified runtime cannot admit deployment.

The legacy `verified-positive` workflow is a non-release diagnostic. Its
current v2 matrix runs the exact `chinook`, `dbsp-safe`, `dbsp-t08`,
`dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and `dbsp-t12` testcase allocations in
seven fresh Podman stacks and attempts to assemble exactly 21 authenticated
evidence files. Every shard result and source-controlled JUnit testcase
identity remains mandatory for a diagnostic pass; parallel or isolated
execution does not waive tutorial 08, tutorial 09, or tutorial 11. Historical
classifier-v1 runs retain their six-shard, 18-file identity and are not v2
evidence.

The `dbsp-t08` allocation is a bounded liveness regression for the atomic CDC
completion repair. It fences every one of eight committed source prefixes
against exact tutorial 02 and tutorial 08 oracles. Passing it demonstrates that
the observed sender-registration race did not recur in that workload; it does
not prove a general acknowledgement frontier, output-connector catch-up,
checkpoint recovery, or durability. V2 remains known broken and
production-ineligible regardless of diagnostic success.

The recorded blocker from the earlier combined run is tutorial 09's missing
Feldera CDC/view acknowledgement after its fifth committed 500-row batch: the
count remained 2,000 rather than 2,500 for 278.566 seconds over 748
observations. Tutorial 11 also failed to converge in that run. The subsequent
isolated run described below tested whether earlier workload state contributed
and passed, but it did not establish a root cause for the earlier failures.
Historical TestPyPI releases remain immutable historical artifacts. Diagnostic
success is neither necessary nor sufficient for alpha package publication.
Production native-CDC admission
remains closed until an official, unmodified Feldera release contains the
classifier correction and passes the full liveness, recovery, identity, and
differential suite. Recursive-program execution is qualified separately. These
requirements ask candidates to pass the observed cases; they do not assign the
current failures to a specific subsystem.

The subsequent six-shard run at commit `84127d0` passed every shard and exact
evidence assembly in 17 minutes 12 seconds. Tutorials 09 and 11 both passed in
their fresh stacks. That narrows the diagnosis but does not establish whether
the earlier failure came from retained state, resource contention, connector
progress, or another combined-workload interaction.

## Publication

The stable production workflow, `.github/workflows/release.yml`, publishes to
TestPyPI and PyPI through Trusted Publishing. Its publish jobs use protected
registry environments, `id-token: write`, no long-lived registry token, and no
source checkout. `uv publish` uploads attestations with the artifact set.

The alpha backfill workflow, `.github/workflows/publish-testpypi.yml`, is a
separate TestPyPI-only exception. It publishes the immutable historical alpha
artifacts plus `0.4.0a1` with the repository's `TEST_PYPI_TOKEN`, explicitly
selects `--trusted-publishing never`, and disables attestations. That exception
does not apply to stable PyPI publication.

The workflow validates that the tag equals `v<project.version>`. Stable PyPI
publication rejects alpha, beta, release-candidate, development, and local
versions.

## Stable release sequence

1. Update the changelog, compatibility table, and migration instructions.
2. Run the release qualification workflow on the intended commit.
3. Create and sign the version tag.
4. Publish a GitHub Release for that tag.
5. Let the protected workflow build and verify artifacts.
6. Upload the same artifacts to TestPyPI and PyPI through Trusted Publishing.
7. Install the registry artifacts in clean `uv` environments for each supported
   Python version.

Maintainers yank a release when installation, security, or correctness defects
make continued use unsafe. They publish a replacement version instead of
overwriting an artifact.
