RELEASE_SOURCE_DATE_EPOCH := 1784937600

.PHONY: format lint typecheck audit test test-anyio test-integration test-e2e test-e2e-stock test-e2e-verified test-e2e-overlay-build test-e2e-overlay spec spec-simulate spec-simulate-alpha spec-simulate-qualified spec-check release-build check

format:
	uv run ruff format .
	uv run ruff check --fix .

lint:
	uv run ruff format --check .
	uv run ruff check .

typecheck:
	uv run mypy

audit:
	@requirements_file="$$(mktemp)"; \
	trap 'rm -f -- "$$requirements_file"' 0 1 2 3 15; \
	uv export --quiet --locked --all-extras --all-groups --no-emit-project \
		--format requirements.txt --output-file "$$requirements_file"; \
	uv run --locked pip-audit \
		--requirement "$$requirements_file" \
		--require-hashes \
		--disable-pip \
		--strict \
		--progress-spinner off

test:
	uv run pytest -m "not integration and not e2e"

test-anyio:
	uv run pytest -o asyncio_mode=strict tests/test_service_fastapi.py

test-integration:
	PGVIEWKIT_TEST_DATABASE_URL=postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook \
		uv run pytest -m integration

test-e2e: test-e2e-stock

test-e2e-stock:
	PGVIEWKIT_E2E_PROFILE=stock-negative \
	PGVIEWKIT_E2E_FELDERA_URL=http://127.0.0.1:58080 \
	PGVIEWKIT_E2E_DATABASE_URL=postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook \
	PGVIEWKIT_E2E_SOURCE_URI=postgresql://pgviewkit:pgviewkit@postgres:5432/chinook \
		uv run pytest -m e2e

test-e2e-verified:
	PGVIEWKIT_E2E_PROFILE=verified-positive uv run pytest -m e2e

test-e2e-overlay-build:
	podman build \
		--platform linux/arm64 \
		--build-arg PGVIEWKIT_ENABLE_TEST_OVERLAY=1 \
		--tag localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2 \
		tests/infra/feldera-0.324.0-cdc-atomic-completion-v2

test-e2e-overlay:
	PGVIEWKIT_ENABLE_TEST_OVERLAY=1 ./scripts/run_verified_overlay_e2e.sh

spec:
	./scripts/tangle-quint.sh

spec-check: spec
	diff -u spec/pgviewkit.qnt spec/generated/pgviewkit.qnt
	diff -u spec/pgviewkit_tests.qnt spec/generated/pgviewkit_tests.qnt
	quint parse spec/generated/pgviewkit.qnt
	quint parse spec/generated/pgviewkit_tests.qnt
	quint typecheck spec/generated/pgviewkit.qnt
	quint typecheck spec/generated/pgviewkit_tests.qnt
	quint test --verbosity=1 --main PgViewKitTests spec/generated/pgviewkit_tests.qnt
	$(MAKE) spec-simulate

spec-simulate: spec-simulate-alpha spec-simulate-qualified

spec-simulate-alpha: spec
	quint run spec/generated/pgviewkit.qnt \
		--main PgViewKit \
		--verbosity=1 \
		--invariants TypeOK transactionInvariant connectorInvariant viewInvariant \
		runtimeAdmissionInvariant alphaFailClosedQualificationInvariant \
		generationLedgerInvariant \
		planningInspectionInvariant sourceContractInvariant \
		observerSafetyInvariant e2eDatabaseSafetyInvariant \
		lifecycleInvariant controllerLifecycleInvariant \
		asyncArchitectureInvariant asyncServiceLifecycleInvariant \
		fastApiAsyncInvariant \
		vNextControlInvariant backendExecutableInvariant \
		subscriptionReadInvariant subscriberInvariant \
		upstreamSenderInvariant queryInvariant quiescentEquivalence \
		--max-steps=20 \
		--max-samples=10000 \
		--seed=0x5eed

spec-simulate-qualified: spec
	quint run spec/generated/pgviewkit_tests.qnt \
		--main PgViewKitQualifiedSimulation \
		--init qualifiedSimulationInit \
		--step qualifiedSimulationStep \
		--verbosity=1 \
		--invariants TypeOK transactionInvariant connectorInvariant viewInvariant \
		runtimeAdmissionInvariant generationLedgerInvariant \
		planningInspectionInvariant sourceContractInvariant \
		observerSafetyInvariant e2eDatabaseSafetyInvariant \
		lifecycleInvariant controllerLifecycleInvariant \
		asyncArchitectureInvariant asyncServiceLifecycleInvariant \
		fastApiAsyncInvariant \
		vNextControlInvariant backendExecutableInvariant \
		subscriptionReadInvariant subscriberInvariant \
		upstreamSenderInvariant queryInvariant quiescentEquivalence \
		qualifiedFixtureAdmissionInvariant \
		qualifiedDataPlaneSeedInvariant \
		--witnesses qualifiedConnectorAdvanced qualifiedDataPlaneConverged \
		qualifiedLifecycleMoved qualifiedQueryServed \
		qualifiedSubscriptionOpened \
		--max-steps=20 \
		--max-samples=10000 \
		--seed=0xc0ffee

release-build:
	SOURCE_DATE_EPOCH=$(RELEASE_SOURCE_DATE_EPOCH) uv run --locked python -m scripts.repro_build

check: lint typecheck audit test test-anyio spec-check
