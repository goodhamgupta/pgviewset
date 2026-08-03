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

Run the stock runtime gate with `make test-e2e-stock`. The classifier overlay is
a test fixture. Do not use it to qualify a production release.

## Changes

- Add tests for public behavior and failure branches.
- Update the literate Quint specification when a lifecycle or safety invariant
  changes.
- Preserve unrelated worktree changes.
- Use semantic commit subjects such as `feat(controller): ...`, `fix(service):
  ...`, and `docs(release): ...`.
- Record user-visible changes under `Unreleased` in `CHANGELOG.md`.

Pull requests must state the runtime tuple tested, commands run, and any contract
that remains unverified.
