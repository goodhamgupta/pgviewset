# Support policy

## Current status

PgViewKit `0.4.0a1` is an alpha release. It provides a testable package and API
contract but carries no production support claim.

| Component | Locked alpha test point or declared range | Stable-release requirement |
| --- | --- | --- |
| Python | 3.11, 3.12, 3.13 | Wheel and sdist smoke tests on each version |
| PostgreSQL | 17 in live CI | Test each declared major and reject others |
| SQLAlchemy | declared `>=2.0.40,<3`; lock tested at 2.0.51 | Minimum/latest sync and async reflection conformance |
| FastAPI | declared `>=0.116,<1`; lock tested at 0.140.0 | Minimum/latest async unary APIs and bounded streaming |
| Durable control | Schema v3 operation ledger and immutable terminal receipts | Safe unattended cross-process takeover after durably observed worker completion or equivalent reconciliation |
| Feldera SDK | exactly 0.324.0 | Exact SDK/server pair qualified together |
| Feldera server | 0.324.0 stock-negative plus a test overlay | Eligible unmodified image by immutable digest |
| Linux | ARM64 positive test lane | AMD64 and ARM64 stock-positive gates |

The stable compatibility table will name exact Feldera SDK/server tuples. A
successful compiler call does not qualify connector startup, recovery, or data
correctness.

## Current qualification block

The verified-positive lane is six exact, fresh-stack Podman shards:
`chinook`, `dbsp-safe`, `dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and `dbsp-t12`.
All six are mandatory. The assembler accepts exactly three authenticated files
per shard (JUnit, CycloneDX, and in-toto), requires their exact
source-controlled testcase identities and commands, and rejects any missing,
extra, duplicate, skipped, failed, or image-mismatched evidence. Parallelism
reduces elapsed time and fresh stacks separate prior state; neither property
changes the acceptance criteria.

The previous combined run measured a tutorial 09 liveness failure after the
fifth committed 500-row batch: `t02_record_count` stayed at 2,000 rather than
2,500 for 278.566 seconds across 748 observations. The expected Feldera
CDC/view acknowledgement did not arrive. Tutorial 11 also failed to converge.
This evidence is sufficient to keep both tests failed, but not to assign a root
cause among the native connector, runtime scheduling, or retained prior-test
state. The fresh `dbsp-t09` and `dbsp-t11` shards are diagnostic isolation, not
a waiver.

Publication of the next package artifact set remains blocked until the complete
18-file gate passes. Independently, production native PostgreSQL CDC remains
closed until an official, unmodified Feldera runtime contains a supportable
classifier fix and passes the same liveness, recursion, recovery, identity, and
differential tests. Passing the private diagnostic overlay cannot satisfy that
production requirement.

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
Feldera remains the authoritative compiler. PgViewKit uses `ProgramSql` for
program DDL/view SQL and the distinct `AdHocSql` type for bounded read-only
runtime queries; neither wrapper is a SQLAlchemy dialect.

The public schema surface contains declaration types such as `OutputSchema`,
`ViewKey`, `FelderaField`, and `FelderaType`. Parsing and reconciling Feldera's
raw `program_info` wire payload is backend-internal and is not a stable API.

## Versioned SQL tiers

PgViewKit assigns SQL to one of three tiers:

1. **Generated and modeled.** PgViewKit generates the statement and tests its
   semantics against the pinned runtime.
2. **Compile-tested raw SQL.** Feldera accepts the statement for a named runtime
   profile. PgViewKit makes no promise for another profile.
3. **Unqualified pass-through.** A low-level caller supplies opaque `ProgramSql`
   outside the managed support contract. The backend may compile it, but no
   managed compatibility or semantic guarantee attaches to it.

The high-level native facade does not expose recursive SQL. Low-level raw
recursive `ProgramSql` remains experimental and outside managed support for the
first stable release; PgViewKit does not claim to classify or reject every
recursive form. Output sinks, partitioned source tables, cross-table atomic
visibility, read-your-writes, and exactly-once processing remain outside the
`1.0` contract.

The stable high-level async orchestration surface is asyncio-only. SQLAlchemy
`AsyncEngine` support does not imply Trio compatibility. Any AnyIO/Trio tests
cover only isolated service primitives and do not expand that public contract.

## Data and recovery guarantees

The stable package will guarantee quiescent result equivalence after a qualified
snapshot and change stream converge. It will reject reads when deployment,
connector continuity, source identity, or recovery state is uncertain.

The package will not infer a global transaction cursor from per-table source
connectors. It will expose unknown freshness as `UNKNOWN`, never as zero lag.

Control-schema v3 persists immutable operation intent, monotonic checkpoints,
owner/state epochs, and append-only terminal receipts. A transition receipt is
written in the same transaction as its terminal ledger change. A caller-keyed
already-serving apply no-op writes its receipt inside the admission transaction
that performed exact revalidation, without a nested transaction, new revision,
ownership change, or backend call. An exact caller UUID and intent can retrieve
the original result after response loss; reuse for different intent fails
closed.

Those epochs fence stale PostgreSQL checkpoint writes, but they cannot cancel
or prove completion of an older synchronous Feldera SDK request. `0.4.0a1`
therefore makes no unattended cross-process takeover guarantee. An operator may
resume only after independently establishing that the former worker has ended.
A stable release requires durably observed worker completion, or a dispatch
lease/deadline protocol with post-expiry backend reconciliation that prevents
two live SDK mutations. An arbitrary elapsed-time grace period is insufficient.

Feldera accepts `CREATE INDEX` declarations for view keys but does not enforce
their uniqueness. Compiler metadata can authenticate the output columns,
types, nullability, and materialization flag; it cannot prove that all runtime
rows have unique key values. PgViewKit therefore does not describe a declared
`ViewKey` as compiler-enforced. Managed pagination validates every returned row
and its one-row page look-ahead, and fails closed if a declared key is missing,
unencodable, duplicated, or returned outside the requested window. The
look-ahead makes a duplicate spanning a cursor boundary observable before that
cursor is issued. This is a traversal-time safety check, not a claim that the
relation satisfies a database-enforced global uniqueness constraint, and it
does not add cross-request snapshot isolation while rows are changing.

## Deprecation

Stable public APIs receive at least one minor-release deprecation period before
removal. Security fixes may remove unsafe behavior without that period. Manifest,
cursor, and control-schema formats carry explicit versions and reject unknown
future versions.
