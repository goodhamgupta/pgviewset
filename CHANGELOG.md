# Changelog

PgViewKit follows [Semantic Versioning](https://semver.org/). This file records
user-visible API, behavior, compatibility, and operational changes.

## Unreleased

### Fixed

- Repaired the Feldera `0.324.0` PostgreSQL CDC diagnostic runtime's completion-
  ownership race: a CDC sender completion token is now attached atomically to
  the terminal FIFO queue entry before the queue can wake the controller, and
  shutdown explicitly cancels every remaining owner.
- Added a dedicated tutorial 08 committed-prefix liveness regression covering
  all eight OWID input batches and exact tutorial 02/tutorial 08 results after
  every commit. Feldera HTTP retry sleeps are bounded by the caller's operation
  deadline so a failed fence cannot silently outlive its phase budget.

### Changed

- Replaced the current classifier-only diagnostic candidate with a separately
  identified v2 atomic-completion overlay. The protected diagnostic now has
  seven fresh-stack shards and requires exactly 21 authenticated evidence
  files. The v2 runtime remains known broken, diagnostic-only, and
  production-ineligible; the alpha qualification registry remains empty.
- Retained the classifier-only v1 image and its six-shard, 18-file runs as
  immutable historical evidence rather than relabeling them as the repair.

## 0.4.0a1 - 2026-08-03

### Added

- Stable-release qualification work for crash-safe lifecycle control, bounded
  subscriptions, async cancellation, runtime drift detection, and release
  provenance.
- Support and release policies with explicit production gates.
- Source-controlled runtime qualification with stable `KNOWN_BROKEN`,
  `UNQUALIFIED_RUNTIME`, `UNKNOWN_RUNTIME`, `PROBE_FAILED`, and
  `IDENTITY_MISMATCH` reasons.
- Fully async planning, preparation, inspection, deployment, lifecycle, and
  PostgreSQL control paths over application-owned execution pools.
- An exact-built-wheel alpha smoke contract and a six-shard, fresh-stack
  Feldera overlay diagnostic using a prebuilt immutable GHCR image.

### Changed

- Release tooling derives artifact names from `pyproject.toml` instead of a
  hard-coded package version.
- Probe-level native CDC `VERIFIED` no longer admits deployment by itself.
  The alpha runtime registry is empty; stock Feldera `0.324.0` and the
  classifier-only overlay remain deployment-ineligible.
- The overlay workflow is explicitly diagnostic and independent from TestPyPI
  alpha package publication.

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
