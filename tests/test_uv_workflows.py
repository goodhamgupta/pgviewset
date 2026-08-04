from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON_TOKEN = re.compile(r"(?<![\w-])python(?:3(?:\.\d+)*)?(?![\w-])")
PIP_TOKEN = re.compile(r"(?<![\w-])pip(?:3)?(?![\w-])")
DIRECT_VENV_PYTHON = re.compile(r"(?:^|[\s\"'])(?:\.[^/\s\"']*/)?bin/python(?:3(?:\.\d+)*)?")
UV_TOKEN = re.compile(r"(?:^|[\s;|&])uv(?:[\s]|$)")
COMMAND_BOUNDARY = re.compile(r"(?:&&|\|\||[;|&])")
WORKFLOW_RUN = re.compile(r"^\s*(?:-\s+)?run:\s*(.*)$")


def _command_surfaces() -> list[Path]:
    surfaces = [ROOT / "Makefile"]
    surfaces.extend(sorted((ROOT / ".github" / "workflows").glob("*.yml")))
    surfaces.extend(sorted((ROOT / ".github" / "workflows").glob("*.yaml")))
    surfaces.extend(sorted((ROOT / "scripts").rglob("*.sh")))
    surfaces.extend(sorted((ROOT / "tests" / "infra").rglob("*.sh")))
    surfaces.extend(sorted(ROOT.glob("compose*.yml")))
    surfaces.extend(sorted(ROOT.glob("compose*.yaml")))
    return surfaces


def _python_script_surfaces() -> list[Path]:
    surfaces = list((ROOT / "scripts").rglob("*.py"))
    surfaces.extend((ROOT / "tests" / "infra").rglob("*.py"))
    return sorted(surfaces)


def _command_lines(path: Path) -> Iterator[tuple[int, str]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    if path.parent != ROOT / ".github" / "workflows":
        yield from enumerate(lines, start=1)
        return

    block_indent: int | None = None
    for line_number, line in enumerate(lines, start=1):
        indentation = len(line) - len(line.lstrip())
        if block_indent is not None:
            if not line.strip() or indentation > block_indent:
                yield line_number, line
                continue
            block_indent = None

        match = WORKFLOW_RUN.match(line)
        if match is None:
            continue
        command = match.group(1)
        if command in {"|", "|-", ">", ">-"}:
            block_indent = indentation
        else:
            yield line_number, command


def _uv_precedes(line: str, start: int) -> bool:
    command_segment = COMMAND_BOUNDARY.split(line[:start])[-1]
    return UV_TOKEN.search(command_segment) is not None


def test_executable_workflows_use_uv_for_python_tooling() -> None:
    violations: list[str] = []

    for path in _command_surfaces():
        for line_number, line in _command_lines(path):
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: raw Python: {line}"
                for match in PYTHON_TOKEN.finditer(line)
                if not _uv_precedes(line, match.start())
            )
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: raw pip: {line}"
                for match in PIP_TOKEN.finditer(line)
                if not _uv_precedes(line, match.start())
            )
            violations.extend(
                f"{path.relative_to(ROOT)}:{line_number}: direct venv Python: {line}"
                for _match in DIRECT_VENV_PYTHON.finditer(line)
            )

    for path in _python_script_surfaces():
        first_line = path.read_text(encoding="utf-8").partition("\n")[0]
        if first_line.startswith("#!") and PYTHON_TOKEN.search(first_line):
            violations.append(f"{path.relative_to(ROOT)}:1: Python shebang: {first_line}")

    assert not violations, "\n".join(violations)


def test_release_build_invokes_reproducibility_check_as_module() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")

    assert "uv run --locked python -m scripts.repro_build" in makefile
    assert "python scripts/repro_build.py" not in makefile


def test_ci_runs_every_supported_python_after_a_sibling_failure() -> None:
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    python_job = workflow.split("\n  python:\n", maxsplit=1)[1].split("\n  package:\n", maxsplit=1)[
        0
    ]

    assert "fail-fast: false" in python_job
    assert 'python-version: ["3.11", "3.12", "3.13"]' in python_job


def test_testpypi_publish_workflow_is_pinned_and_secret_isolated() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    publish_job = workflow.split("\n  publish:\n", maxsplit=1)[1].split(
        "\n  verify:\n", maxsplit=1
    )[0]

    assert "permissions: {}" in workflow
    assert publish_job.count("permissions: {}") == 1
    assert workflow.count("${{ secrets.TEST_PYPI_TOKEN }}") == 1
    assert "UV_PUBLISH_TOKEN: ${{ secrets.TEST_PYPI_TOKEN }}" in publish_job
    assert "actions/checkout@" not in publish_job
    assert publish_job.index("Validate complete release set and hashes") < publish_job.index(
        "UV_PUBLISH_TOKEN"
    )
    assert publish_job.index("UV_PUBLISH_TOKEN") < publish_job.index("uv publish")
    assert "--publish-url https://test.pypi.org/legacy/" in publish_job
    assert "--check-url https://test.pypi.org/simple/" in publish_job
    assert "--trusted-publishing never" in publish_job
    assert "--no-attestations" in publish_job
    assert "--no-config" in publish_job
    assert "upload.pypi.org" not in workflow
    assert "--download-dir testpypi-dist" in workflow
    assert workflow.count("--default-index https://pypi.org/simple/") == 8

    action_references = re.findall(r"uses:\s+[^@\s]+@([^\s]+)", workflow)
    assert action_references
    assert all(re.fullmatch(r"[0-9a-f]{40}", reference) for reference in action_references)


def test_testpypi_publish_workflow_releases_every_declared_version() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    releases = {
        "0.1.0a1": (
            "1f5450f4ee7bc6710fc0dcedf154c597d94ea2da",
            "4d903f13a7bc1b1d798cd933487f39992ae8e8a79e0a9bb038ca6b7bad43fd38",
            "a83c113f51c549fb521d630f559981d918a3d565dbfe436a13718ba2ae478477",
        ),
        "0.2.0a1": (
            "1a1bf5336a254581d258879ccaf58acbf5446a57",
            "7773a97fe3195f8447c4685a0d9ed2b61c96e2e43af3377fc2888482ab6b3e89",
            "f823f64627425198ed4f188b2b1e0eca44d77ee09fb55abbffcd310237418012",
        ),
        "0.3.0a1": (
            "21b6e89b9ea0c5e6c74b688022d35513dcf25636",
            "4209e5ddc1cc47bbafbf532c39a72ca73e3c38143cae5fa8cc74cc43e2a0c1d3",
            "9ebd4336969a9ed4c6f470f20a5a5090261e1083a8086a5c84c30c84205ddf73",
        ),
    }

    for version, (revision, wheel_sha256, sdist_sha256) in releases.items():
        assert f"version: {version}" in workflow
        assert f"revision: {revision}" in workflow
        assert f"dist/pgviewkit-{version}-py3-none-any.whl" in workflow
        assert f"dist/pgviewkit-{version}.tar.gz" in workflow
        assert wheel_sha256 in workflow
        assert sdist_sha256 in workflow

    assert "version: 0.4.0a1" in workflow
    assert "revision: current" in workflow
    assert "matrix.revision == 'current' && github.sha || matrix.revision" in workflow
    assert "dist/pgviewkit-0.4.0a1-py3-none-any.whl" in workflow
    assert "dist/pgviewkit-0.4.0a1.tar.gz" in workflow
    assert "len(entries) == 8" in workflow
    assert (
        re.search(
            r"pgviewkit-0\.4\.0a1(?:-py3-none-any\.whl|\.tar\.gz)'\s*:\s*'[0-9a-f]{64}",
            workflow,
        )
        is None
    )

    assert workflow.count("if: github.ref == 'refs/heads/main'") == 6
    assert "persist-credentials: false" in workflow


def test_testpypi_secret_is_downstream_of_exact_sha_quality_gates() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    publish_job = workflow.split("\n  publish:\n", maxsplit=1)[1].split(
        "\n  verify:\n", maxsplit=1
    )[0]

    assert 'python-version: ["3.11", "3.12", "3.13"]' in workflow
    assert 'uv run pytest -m "not integration and not e2e" --cov' in workflow
    assert "uv run pytest -o asyncio_mode=strict tests/test_service_fastapi.py" in workflow
    assert "make audit" in workflow
    assert "make spec-check" in workflow
    assert "podman compose -f compose.e2e.yaml up -d --wait postgres" in workflow
    assert "uv run pytest -m integration" in workflow
    assert "podman compose -f compose.e2e.yaml down --volumes" in workflow
    assert "needs: [quality, formal-model, postgres-integration, build]" in publish_job
    assert publish_job.index("needs: [quality, formal-model, postgres-integration, build]") < (
        publish_job.index("UV_PUBLISH_TOKEN")
    )


def test_current_testpypi_wheel_smoke_is_source_isolated_and_fail_closed() -> None:
    workflow = (ROOT / ".github" / "workflows" / "publish-testpypi.yml").read_text(encoding="utf-8")
    smoke = (ROOT / "scripts" / "smoke_alpha_wheel.py").read_text(encoding="utf-8")

    assert workflow.count("scripts/smoke_alpha_wheel.py") == 1
    assert "if: matrix.version == '0.4.0a1'" in workflow
    assert "if: matrix.version != '0.4.0a1'" in workflow
    assert "working-directory: ${{ runner.temp }}" in workflow
    assert (
        '--with "${{ github.workspace }}/dist/pgviewkit-${{ matrix.version }}-py3-none-any.whl"'
        in workflow
    )
    assert 'python "${{ github.workspace }}/scripts/smoke_alpha_wheel.py"' in workflow
    assert "uv run --isolated --no-project --no-cache --python 3.13" in workflow

    assert 'EXPECTED_VERSION = "0.4.0a1"' in smoke
    assert 'importlib.metadata.distribution("pgviewkit")' in smoke
    assert "not module_file.is_relative_to(repository_root)" in smoke
    assert "not checkout_modules" in smoke
    assert "NativePostgresCdcCapability.VERIFIED" in smoke
    assert "RuntimeQualificationReason.KNOWN_BROKEN" in smoke
    assert "RuntimeQualificationReason.UNQUALIFIED_RUNTIME" in smoke
    assert "not report.deployment_eligible" in smoke
    assert "not decision.deployment_eligible" in smoke
    assert "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48" in smoke
    assert "sha256:6832945b559795936d3051dd610618f2d0b716117ad3bb95cecf2028479e7ae5" in smoke
    assert "sha256:e36f644b1dac1445b32112ab3a2fced362213da6ec2f8646b4184d27694855b2" in smoke
    assert 'UPSTREAM_VERSION = "0.324.0"' in smoke
    assert 'UPSTREAM_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"' in smoke
    assert 'RUNTIME_PLATFORM = "linux/arm64"' in smoke
    assert 'STOCK_BUILD_ID = "feldera-official-0.324.0-arm64"' in smoke
    assert 'OVERLAY_BUILD_ID = "pgviewkit-test-postgres-cdc-classifier-v1"' in smoke
    assert 'revision="wheel-smoke"' not in smoke


def test_all_workflow_actions_are_pinned_to_commits() -> None:
    violations: list[str] = []
    for workflow in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        text = workflow.read_text(encoding="utf-8")
        for reference in re.findall(r"uses:\s+([^@\s]+)@([^\s]+)", text):
            action, revision = reference
            if not re.fullmatch(r"[0-9a-f]{40}", revision):
                violations.append(f"{workflow.name}: {action}@{revision}")

    assert not violations, "\n".join(violations)


def test_production_release_uses_trusted_publishing_and_exact_artifacts() -> None:
    workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")

    assert "validate-tag" in workflow
    assert "--require-stable" in workflow
    assert 'git verify-tag "${GITHUB_REF_NAME}"' in workflow
    assert "uses: ./.github/workflows/production-runtime.yml" in workflow
    assert "needs: build" in workflow
    assert "actions: read" in workflow
    assert "distribution-artifact: pgviewkit-production-dist" in workflow
    assert "distribution-wheel: ${{ needs.build.outputs.wheel }}" in workflow
    assert "package-version: ${{ needs.build.outputs.version }}" in workflow
    assert "environment: testpypi" in workflow
    assert "environment: pypi" in workflow
    assert workflow.count("id-token: write") == 2
    assert workflow.count("--trusted-publishing always") == 2
    assert "--no-attestations" not in workflow
    assert "TEST_PYPI_TOKEN" not in workflow
    assert "PYPI_TOKEN" not in workflow
    assert "uv publish" in workflow
    assert "make check" in workflow
    assert "make release-build" in workflow
    assert "actions/download-artifact@" in workflow
    assert "gh release create" in workflow
    assert "PGVIEWKIT_PRODUCTION_FELDERA_IMAGE" in workflow


def test_production_runtime_requires_official_digest_and_podman() -> None:
    workflow = (ROOT / ".github" / "workflows" / "production-runtime.yml").read_text(
        encoding="utf-8"
    )
    runner = (ROOT / "scripts" / "run_production_e2e.sh").read_text(encoding="utf-8")
    compose = (ROOT / "compose.production-e2e.yaml").read_text(encoding="utf-8")

    assert "podman compose" in workflow
    assert "bash scripts/run_production_e2e.sh" in workflow
    assert "Download the exact release distributions" in workflow
    assert "PGVIEWKIT_E2E_WHEEL" in workflow
    assert "PGVIEWKIT_PRODUCTION_FELDERA_IMAGE" in workflow
    assert "@sha256:[0-9a-f]{64}" in runner
    assert "podman pull --platform" in runner
    assert "org.opencontainers.image.revision" in runner
    assert "PGVIEWKIT_E2E_PROFILE=verified-positive" in runner
    assert '--with "${WHEEL}[all]"' in runner
    assert "--isolated --no-project" in runner
    assert "uv run --locked pytest" not in runner
    assert "PGVIEWKIT_PRODUCTION_FELDERA_IMAGE" in compose
    assert "build:" not in compose


def test_verified_positive_pulls_prebuilt_test_only_overlay() -> None:
    workflow = (ROOT / ".github" / "workflows" / "verified-positive.yml").read_text(
        encoding="utf-8"
    )
    builder = (ROOT / ".github" / "workflows" / "build-test-overlay.yml").read_text(
        encoding="utf-8"
    )

    assert "PGVIEWKIT_TEST_OVERLAY_IMAGE" in workflow
    assert "packages: read" in workflow
    assert "podman login ghcr.io" in workflow
    assert "podman pull --platform linux/arm64" in workflow
    assert "podman build" not in workflow
    assert "max-parallel: 7" in workflow
    assert "PGVIEWKIT_E2E_TEST_SHARD: ${{ matrix.shard }}" in workflow
    assert "resolve-overlay:" in workflow
    assert "needs: resolve-overlay" in workflow
    assert "needs.resolve-overlay.outputs.image" in workflow
    assert "scripts/verify_overlay_shards.py" in workflow
    assert workflow.count(r"ghcr\.io/goodhamgupta/pgviewkit-feldera-test@sha256:[0-9a-f]{64}") == 1
    assert "podman logout ghcr.io" in workflow
    assert "localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2" in workflow
    assert "pgviewkit-test-postgres-cdc-atomic-completion-v2" in workflow
    assert "packages: write" in builder
    assert "push:" in builder
    assert "- main" in builder
    assert "tests/infra/feldera-0.324.0-cdc-atomic-completion-v2/**" in builder
    assert (
        "ghcr.io/goodhamgupta/pgviewkit-feldera-test:"
        "0.324.0-cdc-atomic-completion-test-v2-arm64" in builder
    )
    assert "localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2" in builder
    assert "tests/infra/feldera-0.324.0-cdc-atomic-completion-v2" in builder
    assert "if: github.ref == 'refs/heads/main'" in builder
    assert "podman build" in builder
    assert "podman push --digestfile" in builder
    assert "gh variable set" not in builder
    assert "gh workflow run" not in builder
    assert "python/pgviewkit/capabilities.py" in workflow
    assert "tests/infra/feldera-known-broken-images.json" in workflow
    assert "scripts/validate_overlay_reference.py" in workflow
    assert "uv run --no-project python" in workflow
    assert "CAPABILITY_REGISTRY: python/pgviewkit/capabilities.py" in workflow
    assert '--capabilities "${CAPABILITY_REGISTRY}"' in workflow
    assert "workflow_call:" not in workflow
    assert "github.repository == 'goodhamgupta/pgviewset'" in workflow
    assert "github.ref == 'refs/heads/main'" in workflow
    assert workflow.index("scripts/validate_overlay_reference.py") < workflow.index(
        "podman pull --platform linux/arm64"
    )
    assert builder.index("Build locked test-only image") < builder.index("Authenticate to GHCR")
    assert builder.index("Verify overlay labels before publication") < builder.index(
        "Authenticate to GHCR"
    )
    assert builder.index("podman push --digestfile") < builder.index("podman logout ghcr.io")
    assert "io.pgviewkit.production-eligible" in builder


def test_atomic_completion_v2_overlay_consumer_surfaces_are_consistent() -> None:
    local_image = "localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2"
    build_id = "pgviewkit-test-postgres-cdc-atomic-completion-v2"
    context = "tests/infra/feldera-0.324.0-cdc-atomic-completion-v2"
    old_local_image = "localhost/pgviewkit-feldera:0.324.0-cdc-classifier-test-v1"
    old_context = "tests/infra/feldera-0.324.0-cdc-classifier"

    required_tokens = {
        ROOT / ".github" / "workflows" / "build-test-overlay.yml": (local_image, context),
        ROOT / ".github" / "workflows" / "verified-positive.yml": (
            local_image,
            build_id,
        ),
        ROOT / "compose.verified-e2e.yaml": (local_image, build_id, context),
        ROOT / "Makefile": (local_image, context),
        ROOT / "scripts" / "run_verified_overlay_e2e.sh": (
            local_image,
            build_id,
            context,
        ),
        ROOT / "scripts" / "run_dbsp_tutorial_e2e.sh": (local_image, build_id),
    }
    for path, tokens in required_tokens.items():
        text = path.read_text(encoding="utf-8")
        assert all(token in text for token in tokens), path
        assert old_local_image not in text, path
        assert old_context not in text, path

    verified_runner = (ROOT / "scripts" / "run_verified_overlay_e2e.sh").read_text(encoding="utf-8")
    assert "io.pgviewkit.feldera.patch-sha256" not in verified_runner
