# DBSP tutorial in PgViewKit

This directory ports the 12 programs registered by DBSP 0.324.0 in its
[developer tutorial](https://docs.rs/dbsp/0.324.0/dbsp/tutorial/index.html).
The source pin is Feldera commit
[`79b56b76bc4f23b7d518ce5d48c6f5b21b269214`](https://github.com/feldera/feldera/tree/79b56b76bc4f23b7d518ce5d48c6f5b21b269214/crates/dbsp/examples/tutorial).

PgViewKit works at a different layer from the Rust tutorial. The Rust programs
construct DBSP circuits and push weighted Z-set batches through handles.
PgViewKit reflects keyed PostgreSQL tables, reads their changes through Feldera's
native PostgreSQL CDC connector, and defines the computation in Feldera SQL.
The ports preserve relational results and signed changes at a stable
post-transaction boundary. The PgViewKit API does not expose Rust closures,
circuit handles, or numeric Z-set weight magnitudes.

## Coverage

| Program | Rust tutorial operation | PgViewKit implementation | Fidelity |
| --- | --- | --- | --- |
| 1 | Deserialize and print every CSV row | Validate the committed fixture, load it into PostgreSQL, and snapshot all 3,961 keyed source rows | Same three consumed fields and source order |
| 2 | Append 3,961 rows to a Z-set and inspect its weight | Count the CDC-backed source in a singleton materialized view | Same count; no `Stream::inspect` callback |
| 3 | Filter four UK nations | SQL `WHERE` view keyed by location and date | Same 3,083 rows |
| 4 | Index by location/year/month and sum daily values | SQL projection plus grouped `SUM(COALESCE(..., 0))` | Same 105 monthly rows |
| 5 | Three-month partitioned rolling average | Month-ordinal range window using integer `SUM / COUNT` | Same truncated integer averages |
| 6 | Join monthly totals to rolling averages | SQL join on location/year/month | Same flattened tuple values |
| 7 | Top three months per location | `ROW_NUMBER` Top-K with Rust-compatible tie order | Same 12 rows |
| 8 | Running total joined to population | A second CDC source plus running window and join | Same totals and population values; the runner computes the displayed rate |
| 9 | Feed batches of at most 500 and read Top-K deltas | Eight PostgreSQL transactions, convergence fences, snapshots, and consolidated signed differences | Same stable changes; connector chunks do not define DBSP steps |
| 10 | Recursive transitive closure and one edge deletion | Fixed low-level recursive Feldera SQL program | Same ten inserts and six retractions |
| 11 | Positive-weight cycle-safe shortest paths with `Min` | Fixed low-level recursive Feldera SQL program | Same first closure and 15 cycle-path inserts |
| 12 | Mutually recursive points-to and call-graph analysis | Fixed low-level two-view recursive Feldera SQL program over seven CDC inputs | Same three sets of asserted output changes |

The suite also records upstream inconsistencies:

- The prose describes ISO dates, while the shipped Rust fixture stores Unix
  epoch-day integers.
- Tutorial 10 calls a five-node graph a four-node graph.
- Tutorial 12 adds `ActualArg(s2, ac)` with weight `+1` in step 3, while its
  complete step-3 facts omit that row. The row cannot affect output after the
  same step retracts call site `s2`.

## Supported and experimental paths

Tutorials 1 through 9 use `NativePostgresPipeline` and its async facade:
`plan_async`, `prepare_async`, `inspect`, `apply`, `start`, `pause`, `resume`,
`shutdown`, and `decommission`. SQLAlchemy database work stays on
`AsyncEngine` or `AsyncConnection`. PgViewKit runs the synchronous Feldera SDK
inside a bounded worker pool. The live suite calls the exported
`build_pipeline`, `build_source_bindings`, `create_source_tables_async`,
`load_fixture_async`, and `insert_input_batch_async` helpers. A caller can pass
`source_schema` to remap both declared SQLAlchemy tables and CDC relations for
an isolated run.

Tutorials 10 through 12 live under `experimental/`. Feldera requires
`DECLARE RECURSIVE VIEW` statements before recursive view definitions.
PgViewKit's v1 deployment manifest rejects prelude SQL, so the high-level
controller cannot admit these programs. The experimental runner compiles a
fixed `PipelineSpec` and calls `FelderaBackend` through bounded AnyIO worker
threads. It prints this boundary before it mutates a runtime:

```text
mode=experimental-low-level controller_admission=none safety_contract=not-applied
```

The recursive runners use separate pipeline names and PostgreSQL relations.
They enforce finite deadlines and fixed inputs. Tutorial 10 never executes its
documented non-terminating cycle.

Controller admission does not check the experimental input bounds. Tutorial 10
requires an acyclic edge relation because a cycle creates a new
`(cumulative_weight, hop_count)` on every iteration. Tutorial 11 requires
strictly positive edge weights because a negative cycle can keep improving the
minimum path forever. PgViewKit cannot install or verify either constraint in a
caller-owned PostgreSQL table. Operators must enforce the constraints for every
external writer before deployment.

## Dataset

Examples 1 through 9 use
[`data/vaccinations.csv`](data/vaccinations.csv), a 3,961-row extract from the
[pinned Our World in Data file](https://github.com/owid/covid-19-data/blob/88ab53d1081ef7651b16212658ea43bd175d572a/public/data/vaccinations/vaccinations.csv).
The extract keeps the five locations used by the official tutorial, removes
`England,2023-04-03`, projects the three consumed columns, and retains source
order.

`data/SOURCE.json` records both SHA-256 hashes and the full transformation.
`data/NOTICE.md` contains the CC BY 4.0, UK Open Government Licence, CDC, and
requested academic attributions. Rebuild the fixture only from the pinned
12,493,450-byte source:

```bash
uv run python scripts/build_dbsp_vaccinations_fixture.py \
  /path/to/owid-vaccinations-88ab53d.csv \
  examples/dbsp_tutorial/data/vaccinations.csv
```

The builder rejects any source or result whose schema, count, byte length, or
hash differs from the recorded values.

## Scenario boundaries

The safe program exposes the progressive views for tutorials 1 through 8.
Tests deploy that program twice:

1. The snapshot scenario loads the population and all vaccination rows before
   startup, then compares each Feldera view with an independent Python oracle.
2. The incremental scenario starts from an empty vaccination table and commits
   seven 500-row batches plus one 461-row batch. It reuses tutorial 7's Top-K
   view for tutorial 9.

The vaccination table uses `(location, report_date)` as its logical primary
key and gives each fixture row a unique `source_ordinal`. Updates and deletes
target the logical key. The loader uses the ordinal only to reproduce the
tutorial's batch order.

PostgreSQL CDC and Feldera may split or combine transport batches. The test
subscribes before inserts, waits for stable source/view convergence after each
transaction, and consolidates all insert/delete events by full row. It compares
that signed counter with the difference between the previous and current
snapshots. No assertion depends on HTTP chunk boundaries or a sleep interval.

## Run

Install and check with the repository's pinned uv environment:

```bash
uv sync --locked --all-extras --dev
uv run pytest tests/examples/dbsp_tutorial -q
uv run ruff check examples/dbsp_tutorial tests/examples/dbsp_tutorial
```

The positive CDC suite needs the repository's test-only Feldera overlay. The
stock 0.324.0 image rejects `postgres_cdc_input` during endpoint generation.
Run the Podman suite through:

```bash
make test-e2e-overlay-build
PGVIEWKIT_ENABLE_TEST_OVERLAY=1 scripts/run_dbsp_tutorial_e2e.sh
```

The script uses Podman and the root `uv.lock`, assigns unique test resources,
and removes pipelines, publications, replication state, and schemas. Its exit
trap also removes containers and volumes unless
`PGVIEWKIT_KEEP_E2E_STACK=1` is set.

## Known API gaps

PgViewKit v0.3.0a1 cannot reproduce these Rust API mechanics:

- Direct CSV input handles, weighted append with magnitudes other than one, and
  `Stream::inspect` callbacks.
- Rust `map`, `map_index`, arbitrary fold closures, nested tuples, circuit
  worker selection, `delta0`, and direct output handles.
- One output batch per input transaction. The public subscription API exposes
  insert/delete/update events and may choose different chunk boundaries.
- Recursive programs under the admitted async deployment controller.

The ports use PostgreSQL CDC, Feldera SQL, snapshots, and subscriptions for the
corresponding observable behavior. Adding recursive admission would require a
new public contract for recursive strongly connected components, termination
and resource budgets, canonical recursive declarations, and timeout cleanup.
