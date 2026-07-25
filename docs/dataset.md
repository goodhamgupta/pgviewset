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
before any of its three connectors starts, the suite executes the reviewed
`generate_postgres_state_store_setup()` plan once as the exact connector login.
That advisory-locked, idempotent plan creates only an empty `etl` schema and
checks `USAGE, CREATE`; Feldera still runs all state-store migrations and still
requires database `CREATE`.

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
from remote secrets. It runs a self-contained `ubuntu-24.04-arm` Podman/Compose
stack, uses its locally provisioned sentinel and fixed exact acknowledgements
only for the destructive step, and serializes the fixed database objects. After
pytest succeeds, the overlay runner generates and immediately verifies complete
JUnit XML, a deterministic CycloneDX 1.6 SBOM, and an in-toto attestation whose
subject is the Podman OCI manifest digest and whose predicate binds and
revalidates the JUnit and SBOM hashes; CI uploads those verified outputs.

The current admitted positive E2E program uses three CDC sources
(`customer`, `invoice`, and `invoice_line`) and two materialized views:

1. customer → invoice → invoice-line left joins with per-customer counts, units,
   and exact-decimal revenue;
2. invoice → invoice-line joins with declared-versus-computed totals and counts.

Its live mutation sequence covers initial snapshot equality, an atomic
invoice-plus-lines insert, cross-table update, delete/retraction, rollback
invisibility, writes while paused, pause/resume convergence, and a terminal
forced stop. Feldera Community 0.324 rejects graceful checkpointing stop with
HTTP 501, and forced stop creates no checkpoint; the suite therefore never
restarts that stopped pipeline or claims retained DBSP state. The broader
Quint/unit/integration suite covers constraint failure, duplicate delivery,
independent cursor ordering, snapshot/WAL handoff, WAL loss, uncertain resume,
schema drift, and subscriber backpressure/overflow. Positive checkpointed
stop/restart remains a future gate for an unmodified enterprise or otherwise
supportable runtime. These lower-layer cases are not mislabeled as successful
live Community scenarios while the stock runtime is blocked.

The remaining fixture relations retain artist/album/track, genre/media type, and
playlist many-to-many structure for schema/loader coverage and future admitted
conformance expansion.

## Regeneration

```console
curl -L \
  https://github.com/lerocha/chinook-database/releases/download/v1.4.5/ChinookData.json \
  -o /tmp/ChinookData.json
python scripts/build_chinook_fixture.py /tmp/ChinookData.json
```

The command fails before writing output if the upstream hash differs from the
recorded v1.4.5 hash.
