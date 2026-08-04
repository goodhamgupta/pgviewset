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
| Feldera server | 0.324.0 stock-negative plus known-broken classifier-v1 and atomic-completion-v2 diagnostic overlays; no qualified runtime | Eligible unmodified image by immutable digest |
| Linux | ARM64 diagnostic overlay lane | AMD64 and ARM64 qualified-official-runtime gates |

The stable compatibility table will name exact Feldera SDK/server tuples. A
successful compiler call does not qualify connector startup, recovery, or data
correctness.

## Current runtime qualification block

The legacy `verified-positive` profile name denotes a diagnostic overlay lane,
not a release or support verdict. Its current v2 matrix runs seven exact,
fresh-stack Podman shards: `chinook`, `dbsp-safe`, `dbsp-t08`, `dbsp-t09`,
`dbsp-t10`, `dbsp-t11`, and `dbsp-t12`. All seven are mandatory. The assembler
accepts exactly three authenticated files per shard (JUnit, CycloneDX, and
in-toto), for 21 files in total, and requires their exact
source-controlled testcase identities and commands. It rejects any missing,
extra, duplicate, skipped, failed, or image-mismatched evidence. Parallelism
reduces elapsed time and fresh stacks separate prior state; neither property
changes the acceptance criteria.

The dedicated `dbsp-t08` shard commits the 3,961-row OWID input as seven
500-row transactions and one 461-row transaction. After every prefix it
requires exact tutorial 02 and tutorial 08 oracles; the tutorial 08 result
cardinalities are `17, 35, 51, 69, 78, 78, 90, 105`. Its 16 convergence fences
share one 300-second phase deadline. This makes a missing acknowledgement a
bounded, prefix-local failure rather than allowing retries to extend the shard
indefinitely.

V2 addresses a concrete Feldera `0.324.0` PostgreSQL CDC sender-publication
race. A queue entry could wake the controller before the sender became visible
in the global pending-sender collection; a queue flush could then overtake
sender registration and orphan the ETL completion acknowledgement. The patch
stages fallible work first, attaches the one-owner completion token to the
terminal FIFO queue entry before publication, hands ownership to the watcher
before returning the controller response, and cancels producer-, queue-, and
watcher-owned completions during shutdown. Closed watcher delivery is fatal,
not success. Focused Rust regressions cover normal, zero-row, tail, failure,
and shutdown ownership paths.

That repair is deliberately not a production qualification. Feldera's
`total_completed_steps` observation is not an exact initiated-step
acknowledgement frontier while output connectors can lag, and v2 supplies no
general checkpoint, recovery, or durability proof. The exact v2 identity is
therefore registered as known broken and production-ineligible even if all
seven diagnostic shards pass. The alpha qualified-runtime set remains empty.

The previous combined run measured a tutorial 09 liveness failure after the
fifth committed 500-row batch: `t02_record_count` stayed at 2,000 rather than
2,500 for 278.566 seconds across 748 observations. The expected Feldera
CDC/view acknowledgement did not arrive. Tutorial 11 also failed to converge.
This evidence is sufficient to keep both tests failed, but not to assign a root
cause among the native connector, runtime scheduling, or retained prior-test
state. The fresh `dbsp-t09` and `dbsp-t11` shards are diagnostic isolation, not
a waiver.

The first six-shard run at commit `84127d0` completed all shards and exact
18-file assembly successfully in 17 minutes 12 seconds. The isolated tutorial
09 and tutorial 11 cases passed, showing that their earlier failures were not
deterministic. That single pass did not prove a root cause or erase the recorded
combined-workload liveness failure. No retry was counted as replacement
evidence.

A subsequent six-shard run at commit `3e3daac` reused the same immutable image
on six fresh stacks and finished in 18 minutes 22 seconds. Chinook, the safe
subset, and tutorials 10, 11, and 12 passed. Tutorial 09 independently failed
after 2,500 committed inputs: `t02_record_count` remained at 2,000 for 267.64
seconds across 734 observations. Its test took 616.23 seconds and its complete
shard job took 12 minutes 50 seconds. The assembler rejected the incomplete
five-of-six result, as required. This fresh-stack recurrence means retained
prior-test state is not a sufficient explanation for the liveness defect; the
overlay remains known broken and no retry substitutes for the failed evidence.

The maintained stock-profile E2E case
`test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows`
requires tutorial 11's exact 10-row and 25-row oracles under direct input,
independently of CDC. This validates the fixture, not managed recursive-query
support; the general semantic and resource-policy blockers remain.

The dated v1 18-file sets and the current v2 21-file set are diagnostic evidence
only. Neither gates the alpha Python package nor qualifies a runtime. TestPyPI
publication may proceed after the package, formal model, exact wheel, and
fail-closed admission tests pass. Managed native PostgreSQL CDC remains
unavailable until an official, unmodified Feldera runtime contains a supportable
classifier fix and passes the
required liveness, recovery, identity, and differential tests. Recursion is a
separate capability: tutorial 11 can block a recursion claim without blocking
the non-recursive Python package. Passing the private overlay cannot satisfy a
runtime qualification requirement.

Runtime admission combines three independent facts: the live endpoint-generation
probe, the exact immutable runtime identity, and a source-controlled
qualification registry. The alpha registry is empty. Stock index/platform
digests, the historical classifier-v1 overlay digest, and the
atomic-completion-v2 overlay digest are registered as known broken.
`KNOWN_BROKEN`, `UNQUALIFIED_RUNTIME`, `UNKNOWN_RUNTIME`, `PROBE_FAILED`, and
`IDENTITY_MISMATCH` all reject before mutation; there is no public force bypass.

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
