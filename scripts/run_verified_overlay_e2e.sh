#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly ROOT_DIR
readonly COMPOSE_FILE="${ROOT_DIR}/compose.verified-e2e.yaml"
readonly IMAGE_REF="localhost/pgviewkit-feldera:0.324.0-cdc-classifier-test-v1"
readonly BUILD_ID="pgviewkit-test-postgres-cdc-classifier-v1"
readonly PLATFORM="linux/arm64"
readonly UPSTREAM_VERSION="0.324.0"
readonly UPSTREAM_REVISION="79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
readonly CLASSIFIER_HUNK_PROVENANCE_COMMIT="19b8d33d8b9fc15049a4b78405e2877dc06cd235"
readonly EXPECTED_BASE_DIGEST="sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
readonly EXPECTED_PATCH_SHA256="sha256:966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd"
readonly EXPECTED_BUILD_NETWORK_MODEL="locked-cargo-fetch-plus-pinned-postgresql-build-download"
readonly EXPECTED_EMBEDDED_POSTGRESQL_VERSION="15.13.0"
readonly EXPECTED_EMBEDDED_POSTGRESQL_ARCHIVE_SHA256="sha256:d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad"
readonly DESTRUCTIVE_ACK="DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
readonly DATABASE_SENTINEL="pgviewkit-local-disposable-database-20260725"
readonly DESTRUCTIVE_DATABASE_ACK="RESET_EXPLICIT_SENTINEL_DATABASE"
readonly BUILD_OBSERVATIONS_PATH="/home/ubuntu/feldera/pgviewkit-test-overlay/build-observations.json"
readonly ATTEST_TOOL="${ROOT_DIR}/tests/infra/feldera-0.324.0-cdc-classifier/attest-overlay.py"
readonly SHARD_MANIFEST="${ROOT_DIR}/scripts/verified_overlay_shards.py"
readonly SHARD_EVIDENCE_VERIFIER="${ROOT_DIR}/scripts/verify_overlay_shards.py"
readonly TEST_SHARD="${PGVIEWKIT_E2E_TEST_SHARD:-all}"

fail() {
  printf 'verified overlay E2E refused: %s\n' "$*" >&2
  exit 1
}

assert_equal() {
  local description="$1"
  local expected="$2"
  local actual="$3"
  if [[ "${actual}" != "${expected}" ]]; then
    fail "${description}: expected '${expected}', got '${actual}'"
  fi
}

uv_python() {
  uv --project "${ROOT_DIR}" run --locked python "$@"
}

resolve_evidence_output() {
  local configured="$1"
  local required_suffix="$2"
  uv_python "${ATTEST_TOOL}" resolve-output \
    --workspace "${ROOT_DIR}" \
    --evidence-root "${EVIDENCE_ROOT}" \
    --path "${configured}" \
    --suffix "${required_suffix}"
}

if [[ "${PGVIEWKIT_ENABLE_TEST_OVERLAY:-}" != "1" ]]; then
  fail "set PGVIEWKIT_ENABLE_TEST_OVERLAY=1 to acknowledge the test-only runtime"
fi
command -v uv >/dev/null || fail "uv is required"

# Each shard receives a fresh PostgreSQL/Feldera stack. Resolve exact pytest
# node IDs from the same pure-stdlib manifest consumed by the evidence
# assembler; a typo or an unmanifested test therefore fails before Podman is
# started. The default remains the ordered union for complete local runs.
TARGETS_OUTPUT="$(uv_python "${SHARD_MANIFEST}" "${TEST_SHARD}")" \
  || fail "unknown PGVIEWKIT_E2E_TEST_SHARD '${TEST_SHARD}'"
readonly TARGETS_OUTPUT
TEST_TARGETS=()
while IFS= read -r target; do
  [[ -n "${target}" ]] && TEST_TARGETS+=("${target}")
done <<<"${TARGETS_OUTPUT}"
((${#TEST_TARGETS[@]} > 0)) || fail "shard '${TEST_SHARD}' resolved to no pytest targets"
readonly TEST_TARGETS
command -v podman >/dev/null || fail "podman is required"

# Runtime identity is public evidence, never a secret. CI may source these
# assertions from public repository variables, but they may not weaken the
# source-controlled overlay lock.
REQUESTED_VERSION="${PGVIEWKIT_E2E_EXPECTED_VERSION:-${UPSTREAM_VERSION}}"
readonly REQUESTED_VERSION
REQUESTED_REVISION="${PGVIEWKIT_E2E_EXPECTED_REVISION:-${UPSTREAM_REVISION}}"
readonly REQUESTED_REVISION
REQUESTED_BUILD_ID="${PGVIEWKIT_E2E_EXPECTED_BUILD_ID:-${BUILD_ID}}"
readonly REQUESTED_BUILD_ID
REQUESTED_PLATFORM="${PGVIEWKIT_E2E_EXPECTED_PLATFORM:-${PLATFORM}}"
readonly REQUESTED_PLATFORM
assert_equal "requested upstream version" "${UPSTREAM_VERSION}" "${REQUESTED_VERSION}"
assert_equal "requested upstream revision" "${UPSTREAM_REVISION}" "${REQUESTED_REVISION}"
assert_equal "requested build ID" "${BUILD_ID}" "${REQUESTED_BUILD_ID}"
assert_equal "requested platform" "${PLATFORM}" "${REQUESTED_PLATFORM}"

image_field() {
  podman image inspect "${IMAGE_REF}" --format "$1"
}

assert_equal "image OS" "linux" "$(image_field '{{.Os}}')"
assert_equal "image architecture" "arm64" "$(image_field '{{.Architecture}}')"
assert_equal \
  "build ID label" \
  "${BUILD_ID}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.build-id" }}')"
assert_equal \
  "test-only purpose label" \
  "test-only" \
  "$(image_field '{{ index .Labels "io.pgviewkit.purpose" }}')"
assert_equal \
  "production eligibility label" \
  "false" \
  "$(image_field '{{ index .Labels "io.pgviewkit.production-eligible" }}')"
assert_equal \
  "official-image label" \
  "false" \
  "$(image_field '{{ index .Labels "io.pgviewkit.official-feldera-image" }}')"
assert_equal \
  "base digest label" \
  "${EXPECTED_BASE_DIGEST}" \
  "$(image_field '{{ index .Labels "org.opencontainers.image.base.digest" }}')"
assert_equal \
  "upstream version label" \
  "${UPSTREAM_VERSION}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.feldera.upstream-version" }}')"
assert_equal \
  "upstream revision label" \
  "${UPSTREAM_REVISION}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.feldera.upstream-revision" }}')"
assert_equal \
  "OCI upstream revision label" \
  "${UPSTREAM_REVISION}" \
  "$(image_field '{{ index .Labels "org.opencontainers.image.revision" }}')"
assert_equal \
  "classifier-hunk provenance commit label" \
  "${CLASSIFIER_HUNK_PROVENANCE_COMMIT}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.feldera.classifier-hunk-provenance-commit" }}')"
assert_equal \
  "patch hash label" \
  "${EXPECTED_PATCH_SHA256}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.feldera.patch-sha256" }}')"
assert_equal \
  "build network model label" \
  "${EXPECTED_BUILD_NETWORK_MODEL}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.build-network-model" }}')"
assert_equal \
  "embedded PostgreSQL version label" \
  "${EXPECTED_EMBEDDED_POSTGRESQL_VERSION}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.postgresql-embedded.version" }}')"
assert_equal \
  "embedded PostgreSQL archive hash label" \
  "${EXPECTED_EMBEDDED_POSTGRESQL_ARCHIVE_SHA256}" \
  "$(image_field '{{ index .Labels "io.pgviewkit.postgresql-embedded.archive-sha256" }}')"

OBSERVED_BINARY_SHA256="$(
  podman run --rm --entrypoint sha256sum "${IMAGE_REF}" \
    /home/ubuntu/feldera/build/pipeline-manager | awk '{print "sha256:" $1}'
)"
readonly OBSERVED_BINARY_SHA256
EXPECTED_BINARY_SHA256="$(
  podman run --rm --entrypoint /bin/sh "${IMAGE_REF}" -c \
    "sed -n 's/.*\"pipeline_manager_sha256\": \"\\([0-9a-f]\\{64\\}\\)\".*/sha256:\\1/p' '${BUILD_OBSERVATIONS_PATH}'"
)"
readonly EXPECTED_BINARY_SHA256
[[ "${EXPECTED_BINARY_SHA256}" =~ ^sha256:[0-9a-f]{64}$ ]] \
  || fail "embedded build observations did not report a valid binary hash"
assert_equal \
  "pipeline-manager binary hash" \
  "${EXPECTED_BINARY_SHA256}" \
  "${OBSERVED_BINARY_SHA256}"

IMAGE_DIGEST="$(image_field '{{.Digest}}')"
readonly IMAGE_DIGEST
[[ "${IMAGE_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]] \
  || fail "container engine did not report an immutable image digest"

readonly PIPELINE_NAME="${PGVIEWKIT_E2E_PIPELINE_NAME:-pgviewkit_chinook_cdc_e2e_local_$$}"
readonly EVIDENCE_ROOT="${ROOT_DIR}/evidence"
[[ ! -L "${EVIDENCE_ROOT}" ]] || fail "evidence root must not be a symlink"
mkdir -p -- "${EVIDENCE_ROOT}"
JUNIT_XML="$(
  resolve_evidence_output \
    "${PGVIEWKIT_E2E_JUNIT_XML:-evidence/verified-positive-e2e.xml}" \
    ".xml"
)"
readonly JUNIT_XML
SBOM_JSON="$(
  resolve_evidence_output \
    "${PGVIEWKIT_E2E_SBOM_JSON:-evidence/pgviewkit-feldera-overlay.cdx.json}" \
    ".json"
)"
readonly SBOM_JSON
ATTESTATION_JSON="$(
  resolve_evidence_output \
    "${PGVIEWKIT_E2E_ATTESTATION_JSON:-evidence/pgviewkit-feldera-overlay.attestation.json}" \
    ".json"
)"
readonly ATTESTATION_JSON
if [[ "${JUNIT_XML}" == "${SBOM_JSON}" \
  || "${JUNIT_XML}" == "${ATTESTATION_JSON}" \
  || "${SBOM_JSON}" == "${ATTESTATION_JSON}" ]]; then
  fail "JUnit, SBOM, and attestation output paths must be distinct"
fi
mkdir -p -- \
  "$(dirname "${JUNIT_XML}")" \
  "$(dirname "${SBOM_JSON}")" \
  "$(dirname "${ATTESTATION_JSON}")"
rm -f -- "${JUNIT_XML}" "${SBOM_JSON}" "${ATTESTATION_JSON}"

cleanup() {
  local status=$?
  if ((status != 0)); then
    {
      podman compose -f "${COMPOSE_FILE}" ps --all
      podman compose -f "${COMPOSE_FILE}" logs --no-color
    } >"${EVIDENCE_ROOT}/verified-positive-${TEST_SHARD}.containers.log" 2>&1 || true
  fi
  if [[ "${PGVIEWKIT_KEEP_E2E_STACK:-0}" != "1" ]]; then
    podman compose -f "${COMPOSE_FILE}" down --volumes --remove-orphans || true
  fi
  exit "${status}"
}
trap cleanup EXIT

cd "${ROOT_DIR}"
podman compose -f "${COMPOSE_FILE}" up -d --no-build --wait

PGVIEWKIT_E2E_PROFILE=verified-positive \
PGVIEWKIT_E2E_FELDERA_URL=http://127.0.0.1:58080 \
PGVIEWKIT_E2E_DATABASE_URL=postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook \
PGVIEWKIT_E2E_SOURCE_URI=postgresql://pgviewkit:pgviewkit@postgres:5432/chinook \
PGVIEWKIT_E2E_EXPECTED_VERSION="${REQUESTED_VERSION}" \
PGVIEWKIT_E2E_EXPECTED_REVISION="${REQUESTED_REVISION}" \
PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST="${IMAGE_DIGEST}" \
PGVIEWKIT_E2E_EXPECTED_BUILD_ID="${REQUESTED_BUILD_ID}" \
PGVIEWKIT_E2E_EXPECTED_PLATFORM="${REQUESTED_PLATFORM}" \
PGVIEWKIT_E2E_PIPELINE_NAME="${PIPELINE_NAME}" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME="${DESTRUCTIVE_ACK}" \
PGVIEWKIT_E2E_DATABASE_SENTINEL="${DATABASE_SENTINEL}" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE="${DESTRUCTIVE_DATABASE_ACK}" \
  uv run pytest "${TEST_TARGETS[@]}" -m e2e -vv \
    --durations=20 \
    -o junit_family=legacy \
    --junitxml="${JUNIT_XML}"

uv_python "${ATTEST_TOOL}" validate-junit \
  --test-report "${JUNIT_XML}" \
  --require-passed

uv_python "${SHARD_EVIDENCE_VERIFIER}" validate-junit \
  "${JUNIT_XML}" \
  --shard "${TEST_SHARD}"

uv_python "${ATTEST_TOOL}" sbom \
  --engine podman \
  --image "${IMAGE_REF}" \
  --output "${SBOM_JSON}" \
  --force

uv_python "${ATTEST_TOOL}" generate \
  --engine podman \
  --image "${IMAGE_REF}" \
  --test-result passed \
  --test-command "PGVIEWKIT_ENABLE_TEST_OVERLAY=1 PGVIEWKIT_E2E_TEST_SHARD=${TEST_SHARD} ./scripts/run_verified_overlay_e2e.sh" \
  --test-report "${JUNIT_XML}" \
  --sbom "${SBOM_JSON}" \
  --output "${ATTESTATION_JSON}" \
  --force

uv_python "${ATTEST_TOOL}" verify \
  --engine podman \
  --attestation "${ATTESTATION_JSON}" \
  --test-report "${JUNIT_XML}" \
  --sbom "${SBOM_JSON}" \
  --require-passed
