# Contributing

PgViewKit uses `uv` for Python environments, dependency changes, tooling, and
one-off Python scripts. Tests use Podman for PostgreSQL and Feldera containers.

## Setup

```shell
uv sync --locked --all-extras --dev
```

Do not install project dependencies or tools with `pip`. Add or update a Python
dependency with `uv`, then commit both `pyproject.toml` and `uv.lock`.

## Checks

```shell
make lint
make typecheck
make audit
make test
make spec-check
```

Run PostgreSQL integration tests with:

```shell
bash scripts/ci_podman_service.sh start
podman compose -f compose.e2e.yaml up -d --wait postgres
make test-integration
podman compose -f compose.e2e.yaml down --volumes
bash scripts/ci_podman_service.sh stop
```

Run the stock runtime gate with `make test-e2e-stock`. The current
atomic-completion v2 overlay and historical classifier-only v1 overlay are test
fixtures. Do not use either one to qualify a production release. V2 must stay
registered as known broken and production-ineligible even when every diagnostic
shard passes.

Build the current overlay once with `make test-e2e-overlay-build`, then run it
with `make test-e2e-overlay`. Hosted positive jobs must pull the admitted
immutable GHCR reference; they must not rebuild it. The exact protected matrix
has seven fresh-stack shards (`chinook`, `dbsp-safe`, `dbsp-t08`, `dbsp-t09`,
`dbsp-t10`, `dbsp-t11`, and `dbsp-t12`) and 21 required evidence files. The
dedicated `dbsp-t08` shard is the committed-prefix liveness regression. Do not
merge it back into `dbsp-safe` or replace a failed shard with a retry.

## Changes

- Add tests for public behavior and failure branches.
- Update the literate Quint specification when a lifecycle or safety invariant
  changes.
- Preserve the distinction between the historical classifier-only runtime
  identity and the v2 atomic-completion runtime identity. Neither belongs in
  the alpha qualified-runtime set.
- Preserve unrelated worktree changes.
- Use semantic commit subjects such as `feat(controller): ...`, `fix(service):
  ...`, and `docs(release): ...`.
- Record user-visible changes under `Unreleased` in `CHANGELOG.md`.

Pull requests must state the runtime tuple tested, commands run, and any contract
that remains unverified.
