# Release policy

## Production gate

A `1.0.0` release requires an unmodified Feldera image that passes the native
PostgreSQL CDC capability, recovery, identity, provenance, and differential data
tests. The test-only classifier overlay cannot satisfy this gate.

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

## Publication

GitHub Actions publishes through PyPI Trusted Publishing. The publish job uses a
protected `pypi` environment, `id-token: write`, no long-lived registry token,
and no source checkout. `uv publish` uploads attestations with the artifact set.

The workflow validates that the tag equals `v<project.version>`. Stable PyPI
publication rejects alpha, beta, release-candidate, development, and local
versions.

## Release sequence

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
