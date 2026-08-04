# Chinook integration-test dataset

The integration workload uses a deterministic subset of
[Chinook v1.4.5](https://github.com/lerocha/chinook-database/releases/tag/v1.4.5),
an MIT-licensed sample database designed for testing SQL and ORM tools.

The upstream JSON asset is 1,897,482 bytes and contains 15,607 rows across
eleven related tables. `scripts/build_chinook_fixture.py` verifies its pinned
SHA-256 and selects invoices `1, 12, 13, 14, 88, 98`, then computes the complete
foreign-key closure through customers, employees, lines, tracks, albums, artists,
genres, and media types. It also includes the matching playlist many-to-many
edges. The committed fixture is 198 rows:

| Table | Rows |
|---|---:|
| Genre | 10 |
| MediaType | 3 |
| Artist | 14 |
| Album | 17 |
| Track | 30 |
| Employee | 5 |
| Customer | 5 |
| Invoice | 6 |
| InvoiceLine | 30 |
| Playlist | 6 |
| PlaylistTrack | 72 |

This is small enough for fast clean-room tests while retaining:

- primary, foreign, and composite keys;
- one-to-many and many-to-many joins;
- exact decimal prices and totals;
- timestamps, nullable fields, and empty strings;
- Unicode names and addresses;
- customers in multiple countries and repeated invoices;
- ten genres and three media types.

Money is encoded as decimal strings in the JSON fixture and loaded as `Decimal`.
Tests never depend on a network connection. `tests/data/SOURCE.json` records the
upstream URL, source hash, row counts, selected IDs, and output hash; the complete
upstream license is stored in `tests/data/LICENSE.chinook`.
The live workload feeds these tables through Feldera's native
`postgres_cdc_input` connector. It never stages the fixture in Kafka, never
starts Debezium, and has no alternate polling/dual-transport success path.

## Full 0.4 differential catalogue

Version `0.4.0a1` treats the complete 11-table, 198-row fixture as one
application-level conformance dataset. Every table is reflected, registered as
one native PostgreSQL CDC source, included in the source-contract fingerprint,
and loaded before the initial snapshot:

| View | Source relations | Required semantics and oracle |
|---|---|---|
| `customer_sales` | `Customer`, `Invoice`, `InvoiceLine` | left joins, per-customer line and unit counts plus exact-decimal revenue, including a newly inserted customer with no invoice |
| `invoice_totals` | `Invoice`, `InvoiceLine` | declared invoice total versus recomputed line total and line count; exact-decimal equality oracle |
| `track_catalog` | `Track`, `Album`, `Artist`, `Genre`, `MediaType` | five-table catalog filter/projection, decimal unit price, nullable composer/bytes, Unicode, and ordered row oracle |
| `country_revenue` | `Invoice`, `InvoiceLine` | billing-country grouping with invoice count, line count, and exact-decimal revenue |
| `genre_sales` | `Genre`, `Track`, `InvoiceLine` | grouped distinct-track and line/unit counts, exact-decimal revenue sum, and track-unit-price min/max/average |
| `playlist_tracks` | `Playlist`, `PlaylistTrack`, `Track` | composite-key many-to-many join, duplicate-producing membership paths, ordered row oracle |
| `customer_support` | `Customer`, `Employee`, `Invoice` | support-representative join with manager/hire-date fields, invoice count, declared revenue, nulls, empty strings, and Unicode |
| `sales_statistics` | `InvoiceLine` | global line/invoice/distinct-track/unit counts plus exact-decimal unit-price min/max/average |
| `employee_directory` | `Employee` | employee identity, title, nullable manager, birth/hire timestamps, state, country, email, and Unicode values |
| `source_cardinality` | all 11 relations | `UNION ALL` one deterministic count per source, proving the complete baseline row cardinality but not column coverage |

Generation one contains exactly these ten views. Generation two adds a real
eleventh view:

| View | Source relations | Required semantics and oracle |
|---|---|---|
| `album_track_summary` | `Album`, `Track` | left join with exactly one row per album: `album_id`, `album_title`, `track_count`, and `total_milliseconds`; albums without tracks remain with zero aggregates |

Together the generation-one queries cover all eleven fixture relations and
generation two exercises a genuine program/manifest change. They exercise primary,
foreign, and composite keys; one-to-many and many-to-many joins; inner and left
joins; filters/projections; `DISTINCT`; count/sum/min/max; exact decimals;
timestamps; nullable and empty-string fields; and Unicode. Cross-runtime
averages use a wider decimal accumulator followed by explicit `ROUND(..., 4)`
and a fixed four-place result; relying on an implicit backend decimal scale is
not portable enough for the oracle.

The E2E acceptance contract is:

1. use a SQLAlchemy `AsyncEngine`, `plan_async()`, and one native-async source
   resolver to reflect all eleven live tables and verify their secret-free
   compiled source contracts before deployment;
2. use `prepare_async()` with `AsyncPostgresAdvisoryLock`,
   `AsyncPostgresDeploymentLedger`, and
   `AsyncPostgresDeploymentLedgerReader`; require an exact dedicated
   publication and successful same-session strict preflight for every source
   connector;
3. snapshot all 198 rows and require every materialized view to equal its fresh
   PostgreSQL oracle for several consecutive polls;
4. perform committed insert/update/delete mutations spanning catalog,
   customer/invoice, employee-support, and playlist membership paths; after
   inserting track `99000`, set its composer to the deterministic 32 KiB
   unchanged-TOAST probe, await oracle equality, update another column
   (`genre_id`), and require the composer to remain byte-for-byte identical;
5. prove rollback invisibility;
6. pause, write, resume, and require all ten generation-one views to converge
   again;
7. exercise the async inspection provider, FastAPI view discovery and
   deterministic keyset snapshot pages through an in-process async ASGI client,
   then exercise the initial best-effort resynchronization envelope directly
   through `PGViewService.subscribe()` and explicitly close the yielded async
   iterator;
8. force-stop generation one, prove that
   `start(resnapshot_acknowledged=True)` alone is refused while ETL state
   remains, and keep the backend stopped;
9. prepare generation two with the eleventh view, call
   `generation_two.reset_for_resnapshot(prior=generation_one,
   destructive_acknowledged=True)`, and verify all prior slots/rows and all
   target identities are clean;
10. pass the returned prior/target-bound token to both generation-two `apply()`
    and `start(resnapshot_acknowledged=True, resnapshot_token=token)`, then
    require all eleven view snapshots to converge and require
    `album_track_summary` to contain one row per album;
11. prove the still-running generation-one FastAPI service is rejected with HTTP
    503 by the shared read/exclusive mutation generation fence, while the
    generation-two service lists and serves `album_track_summary`;
12. force-stop generation two, explicitly decommission it, verify ledger
    generation two is tombstoned, verify physical ownership is empty, and prove
    the same pipeline name cannot be recreated.

Every prepared control operation in that lane is awaited: inspection, apply and
idempotent retry, status/start/pause/resume/shutdown, generation-two prepare,
reset, second apply/start, and decommission. Dataset provisioning, source
mutations, and the independent PostgreSQL batch oracle retain the existing
synchronous SQLAlchemy helpers; this makes the comparison independent of the
new control-plane implementation rather than pretending the entire test process
has only one I/O mode. The application path under test—reflection, preflight,
advisory lock, durable ledger, inspection, lifecycle fencing, connector reset,
and FastAPI deployment checks—uses the native async implementation and never
routes its `AsyncEngine` through `sync_engine` database calls or worker threads.

The committed fixture and its published row counts are unchanged. Only the
disposable live E2E copy widens `track.composer` from `VARCHAR(220)` to `TEXT`
and sets `STORAGE EXTERNAL`. The probe concatenates 512 deterministic SHA-256
hex digests, producing exactly 32,768 ASCII bytes. The test first proves that
value converges, then changes `track.genre_id` without touching `composer` and
requires both complete PostgreSQL-oracle equality and exact composer
preservation. This is narrow evidence that the pinned connector reconstructs an
unchanged external value from PostgreSQL's old-row image while every source
still satisfies the mandatory `REPLICA IDENTITY FULL` preflight. It is not
evidence for default/key-only replica identity; if that setting drifts, support
is withdrawn and admission must fail closed.

Intermediate cross-table prefixes may differ from PostgreSQL; the test records
them diagnostically and claims success only at stable equality points. It does
not invent a cursor-vector barrier, connector lag, or snapshot-progress fact.
Both prepared generations use the same PostgreSQL advisory lock and global
`deployment_ledger`/`cdc_source_ownership` tables, the same application-owned
deployment-identity key, and the same independent cursor-signing key. Each key
contains at least 32 bytes. The pipeline name is run-specific, but
decommissioning it leaves a permanent name tombstone; database teardown removes
the disposable control schema only after the tombstone assertions complete.

## Differential workload

After runtime capability admission, the positive E2E suite compares Feldera's
incremental view at each quiescent point with a fresh PostgreSQL query over the
same committed state. On the pinned stock Feldera `0.324.0` image this test skips
before mutation because native PostgreSQL CDC is `UNSUPPORTED`; a separate
negative conformance test verifies that rejection is non-mutating.

The admitted positive suite is intentionally destructive and must target a
disposable database plus an explicitly named Feldera test pipeline. It resets
the Chinook tables and publications and drops the connector-managed `etl` state
schema before loading the fixture, preventing a subsequent run from resuming
against stale PostgreSQL table OIDs. It requires a unique run-specific pipeline
name, refuses to replace a pipeline that already has that name, and deletes only
the name owned by the current test run during cleanup. After the reset and
before any of its eleven connectors starts, the suite executes the reviewed
`generate_postgres_state_store_setup()` plan once as the exact connector login,
then creates the async deployment-ledger tables from their separately reviewed
setup statements. The state-store plan is advisory-locked and idempotent,
creates only an empty `etl` schema, and checks `USAGE, CREATE`; Feldera still
runs all state-store migrations and still requires database `CREATE`.

The stock and positive paths are deliberately separate. `make test-e2e-stock`
checks the exact pinned `0.324.0` negative target. `make test-e2e-verified`
requires all of the following:

- `PGVIEWKIT_E2E_PROFILE=verified-positive`;
- explicit `PGVIEWKIT_E2E_FELDERA_URL`, destructive
  `PGVIEWKIT_E2E_DATABASE_URL`, and `PGVIEWKIT_E2E_SOURCE_URI`;
- the complete expected runtime identity:
  `PGVIEWKIT_E2E_EXPECTED_VERSION`, `PGVIEWKIT_E2E_EXPECTED_REVISION`,
  `PGVIEWKIT_E2E_EXPECTED_BUILD_ID`, `PGVIEWKIT_E2E_EXPECTED_PLATFORM`, and
  `PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST`;
- a unique `PGVIEWKIT_E2E_PIPELINE_NAME` beginning
  `pgviewkit_chinook_cdc_e2e_`;
- the exact runtime acknowledgement
  `PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME=DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE`;
- an independently provisioned opaque `PGVIEWKIT_E2E_DATABASE_SENTINEL` that
  matches the pre-existing guard row, plus the separate exact database
  acknowledgement
  `PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE=RESET_EXPLICIT_SENTINEL_DATABASE`.

The source URI is resolved by the Feldera runtime and must be reachable from its
container/network; a host-only `127.0.0.1` PostgreSQL address is normally wrong
there. The expected digest is operator-supplied identity metadata rather than a
server-attested measurement. Neither destructive acknowledgement grants the
other authority.

The protected workflow does not obtain these destructive values or connections
from remote secrets. A separate main-only native-ARM64 workflow builds and
publishes the test-only image once to
`ghcr.io/goodhamgupta/pgviewkit-feldera-test`, recording its immutable manifest
digest. The gate accepts only that repository with `@sha256:`, pulls it with
Podman, and may run seven self-contained Compose shards in parallel. Every shard
starts a fresh PostgreSQL/Feldera stack with fresh volumes, uses its locally
provisioned sentinel and fixed exact acknowledgements only for the destructive
step, and tears that stack down after the test. The shard-to-test mapping is
source-controlled and exact:

| Shard | Required pytest node IDs |
| --- | --- |
| `chinook` | `tests/e2e/test_chinook_cdc.py::test_chinook_postgres_cdc_reaches_quiescent_batch_equality` |
| `dbsp-safe` | `tests/e2e/test_dbsp_tutorial.py::test_live_feldera_snapshot_rejects_duplicate_declared_view_keys`; `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_01_through_08_match_independent_oracles` |
| `dbsp-t08` | `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_08_remains_live_across_committed_prefixes` |
| `dbsp-t09` | `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_09_preserves_transaction_fenced_signed_diffs` |
| `dbsp-t10` | `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t10]` |
| `dbsp-t11` | `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorials_10_and_11_recursive_path_deltas[t11]` |
| `dbsp-t12` | `tests/e2e/test_dbsp_tutorial.py::test_dbsp_tutorial_12_mutually_recursive_output_deltas` |

After pytest succeeds, each runner generates and verifies
`verified-positive-<shard>.xml`,
`pgviewkit-feldera-overlay-<shard>.cdx.json`, and
`pgviewkit-feldera-overlay-<shard>.attestation.json`. Aggregation accepts only
that exact 21-file inventory. It rejects non-regular, symlinked, empty, missing,
or extra entries; any missing, unexpected, duplicate, failed, errored, or
skipped JUnit identity; a command that names another shard; or a mismatch in
the digest, platform, labels, SBOM, attestation subject, runtime binary, config,
or image observation. The assembler also requires every matrix job to succeed
before CI uploads the complete evidence set.

The tutorial 08 liveness case intentionally overlaps the broad tutorials 01–08
oracle case but runs in its own stack. It commits the 3,961 vaccination rows in
eight deterministic batches (`500` seven times, then `461`) and checks exact
tutorial 02 and tutorial 08 rows after every commit. Expected tutorial 08
cardinalities are `17, 35, 51, 69, 78, 78, 90, 105`; all 16 convergence checks
share one 300-second phase deadline. This isolates the minimal tutorial
02→04→08 circuit and turns an orphaned CDC acknowledgement into a reproducible,
bounded failure.

Fresh-stack sharding shortens the critical path and makes cross-test state
leakage diagnosable; it does not relax the workload. Tutorial 09 and tutorial
11 remain required. In the first hosted run before isolation, tutorial 09's
fifth committed 500-row batch left `t02_record_count` fixed at 2,000 instead of
2,500 for 278.566 seconds across 748 observations. This records a missing
Feldera CDC/view acknowledgement, but does not by itself prove whether the
native connector, runtime scheduling, or state retained from an earlier test
was responsible. Tutorial 11 also did not converge. Both isolated shard jobs
must pass with their exact evidence before the diagnostic set can succeed.
Neither result gates the alpha Python artifact: tutorial 09 blocks native-CDC
runtime qualification, while tutorial 11 blocks the separate recursive-program
capability claim.

The first isolated six-shard run at commit `84127d0` passed all shards and the
exact 18-file assembly in 17 minutes 12 seconds. Tutorial 09 and tutorial 11
therefore do converge on fresh independent stacks. The prior combined failure
remains evidence of an unresolved workload-interaction problem, not evidence
that either isolated SQL/oracle is deterministically wrong.

The maintained stock-profile E2E case
`test_stock_runtime_tutorial11_direct_input_reaches_exact_10_and_25_rows`
feeds stock Feldera `0.324.0` directly and requires the exact 10-row oracle after
the first four tutorial 11 edges and the exact 25-row oracle after the fifth
edge, with no row or value differences. This validates that fixture's SQL and
least-fixed-point result independently of PostgreSQL CDC; it does not qualify
general managed recursion.

The retained 2026-07-25 local runner completed in `216.38` seconds with one
passing positive test, one expected profile skip, 685 deselections, and one
third-party Starlette warning. JUnit records `tests=2`, `passed=1`,
`skipped=1`, `failures=0`, `errors=0`, suite time `216.375` seconds, and
SHA-256
`244a9c03b372f1aae66624c8f3daac5f229599292c7acb19db70340c82ce0ac7`.
`verify --require-passed` accepted the evidence for OCI manifest
`sha256:129d28cd13159bdbd627177e9a6ff5a7cb0760dd8c4f321466577fd6c84bd6d3`;
the CycloneDX SHA-256 is
`873687bd84822aa4be783ce5571ecc175ec3b1d1c9e8518c5423d2dfd602fd12`
and the attestation SHA-256 is
`5b709c7fe26eb33f7900fb572060aef9f11a342282976f4db189f4601a37f071`.
The auxiliary config digest is
`sha256:2602eac16a8defdcf6c2f8c3a36fd2a6c2a58db3288dcbebafb984be1c4ed343`;
the pipeline-manager binary SHA-256 is
`967c24de72c6c5c5c3fd063b8a37294b45022e6a8f074532198f37f5caf95d3b`.
This is historical pre-0.4 local test-only evidence. It does not satisfy the
historical classifier-v1 0.4 six-shard, 18-file GHCR diagnostic evidence set,
the current v2 seven-shard, 21-file set, or production admission.

The admitted positive workload expands the former
three-source/two-view smoke case to the complete source and query catalogue
above. Generation one exercises ten views; generation two adds the real
`album_track_summary` view. Its live mutation sequence covers initial equality,
committed cross-table insert, updates that move group membership and aggregates,
the deterministic 32 KiB unchanged-TOAST preservation check described above,
delete/retraction, playlist-edge changes, rollback invisibility, writes while
paused, pause/resume convergence, FastAPI deployment/list/snapshot reads, one
direct best-effort service subscription, forced-stop restart refusal, a full
connector reset, token-bound transition, old-generation read fencing, and
explicit decommission. The
mutation adds dimension, fact, and playlist-edge rows and performs group-moving
updates, so the catalogue exercises incremental joins and aggregate
retractions rather than baseline snapshots alone.

A separate live PostgreSQL integration test isolates async resource behavior
without Feldera or the large oracle loop. It executes plan, preparation,
inspection, cancellation-after-dispatch with exact retry, every lifecycle
method, and idempotent decommission using a pool configured with
`pool_size=1, max_overflow=0`. It runs once with the exact shared `AsyncEngine`
and once with a borrowed `AsyncConnection`, proves the maximum active checkout
is one, proves the borrowed connection returns open and idle, and verifies that
independent PostgreSQL sessions still contend on the advisory lock. Unit tests
then cover mixed-mode rejection, nonidentical aliases of one pool, worker
capacity, direct and repeated cancellation, connection invalidation, and the
`OPEN -> DRAINING -> CLOSED` service/iterator ownership contract.

The same PostgreSQL lane exercises control-schema v3: exact v2-to-v3 migration,
physical catalog/checksum attestation, immutable revision/receipt triggers,
typed apply/already-serving-no-op/decommission receipts, exact UUID replay, and
conflicting UUID reuse. The no-op receipt is written inside the existing
admission transaction with a capacity-one pool. Neither this lane nor the
Feldera Chinook E2E simulates a still-live old process with an already-dispatched
SDK mutation, so it does not qualify unattended cross-process takeover.

That direct subscription requests `max_batches=1` but closes after its initial
best-effort `resync_required` marker, so it does not exercise normal
limit-completion or unexpected upstream EOF. Unit and Quint scenarios cover the
one-upstream-sender operator rule, pre/post probes around an unfenced blocking
read, stale-batch discard after concurrent mutation, finite SDK transport
timeouts, requests-timeout/truncated-chunk normalization, explicit-limit
completion, prepared-result post-verification in `RUNNING`/`PAUSED`,
HMAC-authenticated reset-token tamper rejection, and terminal
loss-of-continuity resynchronization.

The live E2E does not open the FastAPI SSE or WebSocket routes; those adapters'
resynchronization-first, best-effort behavior is covered by unit tests. It also
does not attempt a PostgreSQL constraint violation. Constraint rejection is an
executable Quint scenario, not empirical evidence from the live lane.

Feldera Community 0.324 rejects graceful checkpointing stop with HTTP 501, and
forced stop creates no checkpoint. The suite deliberately attempts a
boolean-only restart and requires refusal because connector ETL state remains;
it then performs a full destructive reset and starts only the new generation
with the matching opaque token. This is a resnapshot, not checkpoint recovery.
The broader Quint/unit/integration suite covers duplicate delivery, independent
cursor ordering, snapshot/WAL handoff, WAL loss, uncertain resume, schema
drift, stale inspection evidence, apply-time revalidation, physical ownership
conflicts, partial reset retry, source-contract compatibility, and subscriber
backpressure/overflow. Positive checkpointed stop/restart remains a future gate
for an unmodified enterprise or otherwise supportable runtime.

## Regeneration

```console
curl -L \
  https://github.com/lerocha/chinook-database/releases/download/v1.4.5/ChinookData.json \
  -o /tmp/ChinookData.json
uv run --locked python scripts/build_chinook_fixture.py /tmp/ChinookData.json
```

The command fails before writing output if the upstream hash differs from the
recorded v1.4.5 hash.
