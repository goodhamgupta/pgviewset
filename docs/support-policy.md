# Support policy

## Current status

PgViewKit `0.3.0a1` is an alpha release. It provides a testable package and API
contract but carries no production support claim.

| Component | Current tested contract | Stable-release requirement |
| --- | --- | --- |
| Python | 3.11, 3.12, 3.13 | Wheel and sdist smoke tests on each version |
| PostgreSQL | 17 in live CI | Test each declared major and reject others |
| SQLAlchemy | 2.0.40 through 2.x | Sync and async reflection conformance |
| FastAPI | 0.116 through 0.x | Async unary APIs and bounded streaming |
| Feldera SDK | exactly 0.324.0 | Exact SDK/server pair qualified together |
| Feldera server | 0.324.0 stock-negative plus a test overlay | Eligible unmodified image by immutable digest |
| Linux | ARM64 positive test lane | AMD64 and ARM64 stock-positive gates |

The stable compatibility table will name exact Feldera SDK/server tuples. A
successful compiler call does not qualify connector startup, recovery, or data
correctness.

## Stable API scope

The planned stable surface covers:

- PostgreSQL schema reflection and native CDC source contracts;
- declarative program planning and inspection;
- deployment, lifecycle, reset, reconciliation, and decommission operations;
- status, readiness, snapshots, and deterministic keyset pagination;
- FastAPI integration with injected authorization;
- SSE and WebSocket delivery through one bounded subscription hub when the
  streaming qualification gate passes.

SQLAlchemy supplies PostgreSQL schema and type information. PgViewKit does not
implement a Feldera SQLAlchemy dialect or a general SQL expression compiler.
Feldera remains the authoritative compiler for program and ad-hoc SQL.

## Versioned SQL tiers

PgViewKit assigns SQL to one of three tiers:

1. **Generated and modeled.** PgViewKit generates the statement and tests its
   semantics against the pinned runtime.
2. **Compile-tested raw SQL.** Feldera accepts the statement for a named runtime
   profile. PgViewKit makes no promise for another profile.
3. **Unqualified pass-through.** The caller supplies SQL outside the managed
   support contract. The managed controller rejects this tier unless an API
   marks it experimental.

Recursive SQL remains experimental and outside the managed controller for the
first stable release. Output sinks, partitioned source tables, cross-table
atomic visibility, read-your-writes, and exactly-once processing remain outside
the `1.0` contract.

## Data and recovery guarantees

The stable package will guarantee quiescent result equivalence after a qualified
snapshot and change stream converge. It will reject reads when deployment,
connector continuity, source identity, or recovery state is uncertain.

The package will not infer a global transaction cursor from per-table source
connectors. It will expose unknown freshness as `UNKNOWN`, never as zero lag.

## Deprecation

Stable public APIs receive at least one minor-release deprecation period before
removal. Security fixes may remove unsafe behavior without that period. Manifest,
cursor, and control-schema formats carry explicit versions and reject unknown
future versions.
