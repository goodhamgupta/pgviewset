# Changelog

PgViewKit follows [Semantic Versioning](https://semver.org/). This file records
user-visible API, behavior, compatibility, and operational changes.

## Unreleased

### Added

- Stable-release qualification work for crash-safe lifecycle control, bounded
  subscriptions, async cancellation, runtime drift detection, and release
  provenance.
- Support and release policies with explicit production gates.

### Changed

- Release tooling derives artifact names from `pyproject.toml` instead of a
  hard-coded package version.

## 0.3.0a1 - 2026-07-25

- Added async planning, preparation, inspection, deployment, lifecycle, query,
  snapshot, SSE, and WebSocket APIs.
- Added a verified test-only positive PostgreSQL CDC lane.
- Kept the production gate closed because no eligible stock Feldera runtime
  passed the native PostgreSQL CDC contract.

## 0.2.0a1 - 2026-07-19

- Added controller reconciliation, generation fencing, source ownership checks,
  and the initial FastAPI service surface.

## 0.1.0a1 - 2026-07-12

- Added PostgreSQL reflection, Feldera SQL compilation, native CDC planning, and
  the first deterministic Chinook differential tests.
