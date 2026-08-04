# ADR 0002: Atomic PostgreSQL CDC completion ownership in the v2 diagnostic overlay

- Status: Accepted for diagnostic testing only
- Date: 2026-08-04
- Scope: Feldera `0.324.0` test overlay and tutorial 08 liveness evidence
- Supersedes: no part of [ADR 0001](0001-feldera-contract-layer.md)

## Context

PgViewKit's production admission gate is closed: the alpha qualification
registry contains no native PostgreSQL CDC runtime. Stock Feldera `0.324.0`
cannot generate the PostgreSQL CDC input endpoint. The historical
classifier-v1 overlay applied the isolated classifier correction so the
repository could exercise the native connector, but it remained known broken
after committed-prefix liveness failures. Its six-shard, 18-file executions
are immutable historical evidence.

The tutorial 08 investigation reduced the symptom to a small
tutorial 02→04→08 circuit. PostgreSQL successfully committed a source batch,
yet Feldera stopped advancing the DBSP-visible prefix. Direct-input execution
of the SQL remained live, which isolated the failure from the tutorial SQL and
oracle.

Source analysis identified a publication-order race in Feldera `0.324.0`'s
PostgreSQL CDC adapter:

1. the producer constructed data for one CDC step;
2. publishing a FIFO queue entry could wake the controller;
3. the corresponding sender was registered in the global pending-sender
   collection separately;
4. a controller queue flush could occur between steps 2 and 3;
5. completion ownership was therefore absent from both the flushed terminal
   entry and the collection visible to the controller;
6. the ETL sender could wait forever for an acknowledgement that had no future
   owner.

The defect is a completion-ownership race, not evidence for changing the
transport architecture. PgViewKit remains native PostgreSQL CDC only.

## Decision

Create a separately identified
`pgviewkit-test-postgres-cdc-atomic-completion-v2` diagnostic overlay. It uses
the same pinned Feldera version, source revision, base image, target platform,
and toolchain as classifier-v1, and applies exactly two ordered, frozen patch
inputs:

1. the historical classifier-v1 correction;
2. the PostgreSQL CDC atomic-completion repair.

V2 is not a modification or replacement of classifier-v1 evidence. It has a
distinct build ID, provenance predicate, source lock, image identity, and
runtime identity. The one-shot native-ARM64 builder produces and publishes the
image; diagnostic shard jobs only pull its separately admitted immutable
reference.

### Completion ownership protocol

For each CDC step, the patch enforces these ownership rules:

- exactly one non-cloneable completion token exists;
- every fallible conversion, reservation, and queue-entry construction occurs
  before shared publication;
- the token is attached to the terminal FIFO queue entry before that entry can
  wake the controller;
- ordinary data, zero-row steps, and terminal tails all provide a controller
  nudge capable of driving the terminal entry;
- the controller transfers the token to the completion watcher before
  returning its response to the producer;
- a closed watcher channel is a fatal completion failure, never implicit
  success;
- producer shutdown cancels producer-owned tokens, queue shutdown cancels
  queue-owned tokens, and watcher shutdown cancels watcher-owned tokens;
- local shutdown observation also releases paused and table-error waits that
  existed before global sender registration.

The ownership state machine is:

```text
producer-owned
  -> terminal-queue-entry-owned
  -> watcher-owned
  -> completed

producer-owned | terminal-queue-entry-owned | watcher-owned
  -> cancelled-on-failure-or-shutdown
```

There is no transition that publishes a terminal entry while leaving its token
only in producer-local state, and no success transition from a disconnected
watcher.

### Bounded application observation

The dedicated `dbsp-t08` shard runs the exact pytest node
`tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_08_remains_live_across_committed_prefixes`
on a fresh PostgreSQL/Feldera stack. It:

- loads the 3,961-row deterministic OWID fixture as seven 500-row commits and
  one 461-row commit;
- checks exact tutorial 02 and tutorial 08 rows after every commit;
- requires tutorial 08 cardinalities
  `17, 35, 51, 69, 78, 78, 90, 105`;
- places all 16 convergence fences under one 300-second phase deadline;
- relies on Feldera HTTP retry waits that cannot exceed the caller's remaining
  operation deadline.

The current protected diagnostic matrix has seven fresh-stack shards:
`chinook`, `dbsp-safe`, `dbsp-t08`, `dbsp-t09`, `dbsp-t10`, `dbsp-t11`, and
`dbsp-t12`. Every shard produces one exact JUnit report, one deterministic
CycloneDX 1.6 SBOM, and one manifest-bound in-toto statement. The assembler
requires exactly 21 non-empty files and rejects missing, extra, failed,
skipped, malformed, or identity-inconsistent evidence.

### Qualification boundary

V2 is registered as known broken and `production_eligible=false`. It is absent
from the alpha qualified-runtime set and from every production admission path.
A successful connector-generation probe or seven-shard diagnostic run cannot
change that result.

The repair prevents the observed sender-publication inversion, but it does not
make Feldera's `total_completed_steps` value an exact initiated-step
acknowledgement frontier while output connectors can lag. It supplies no
general proof of:

- output-connector catch-up or sink durability;
- a source-LSN or transaction commit barrier;
- cross-table or cross-connector atomic visibility;
- read-your-writes or a bounded-lag service level;
- exactly-once replay or checkpoint recovery;
- crash-safe continuation or unattended takeover;
- behavior on another platform, dataset, SQL program, or Feldera release.

An unmodified, supportable upstream runtime must independently satisfy the full
capability, liveness, differential, restart, recovery, identity, provenance,
fault, and operations gates before PgViewKit can qualify native CDC.

## Verification

The overlay build must run the focused Rust CDC-adapter regression suite before
the release binary is constructed. The regression set covers normal terminal
completion, tail/zero-row progress, publication/send failure, watcher failure,
paused/table-error waits, and cancellation during shutdown.

Repository conformance additionally requires:

- Python tests that classify the complete v2 identity as `KNOWN_BROKEN` and
  prove controller inspection/apply paths perform no mutation;
- a source-controlled immutable-image admission record checked before any
  Podman pull;
- the dedicated tutorial 08 committed-prefix shard;
- all other exact diagnostic shards and the 21-file assembler;
- the literate Quint identity model, with classifier-v1 as `CDC_RUNTIME`, v2 as
  `ATOMIC_CDC_RUNTIME`, both in `KNOWN_BROKEN_RUNTIME_IDENTITIES`, and
  `ALPHA_QUALIFIED_RUNTIME_IDENTITIES` empty.

## Stop rules

Stop the v2 experiment and keep the positive gate failed if:

- either ordered patch differs from its locked content;
- a third Feldera behavioral patch is proposed;
- a focused Rust ownership/shutdown regression fails;
- an HTTP or shutdown path can wait beyond its declared deadline;
- any protected shard or exact evidence check fails;
- provenance, build identity, platform, or immutable image observation is
  incomplete;
- anyone proposes v2 as a default, supported, qualified, or production runtime.

## Consequences

The repair makes the observed tutorial 08 liveness boundary deterministic and
bounded without widening PgViewKit's public support claim. Building the image
once and reusing its immutable reference removes repeated Rust rebuilds from
the seven shard jobs. A full diagnostic pass remains useful engineering
evidence for this exact artifact, but does not open the alpha deployment gate.

Classifier-v1 and all dated six-shard, 18-file facts remain historical. V2
creates a new seven-shard, 21-file evidence domain rather than rewriting that
history.
