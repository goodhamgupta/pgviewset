#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly ROOT_DIR
readonly COMPOSE_FILE="${ROOT_DIR}/compose.verified-e2e.yaml"
readonly IMAGE_REF="localhost/pgviewkit-feldera:0.324.0-cdc-atomic-completion-test-v2"
readonly BUILD_ID="pgviewkit-test-postgres-cdc-atomic-completion-v2"
readonly PLATFORM="linux/arm64"
readonly UPSTREAM_VERSION="0.324.0"
readonly UPSTREAM_REVISION="79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
readonly DESTRUCTIVE_RUNTIME_ACK="DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
readonly DATABASE_SENTINEL="pgviewkit-local-disposable-database-20260725"
readonly DESTRUCTIVE_DATABASE_ACK="RESET_EXPLICIT_SENTINEL_DATABASE"

fail() {
  printf 'DBSP tutorial E2E refused: %s\n' "$*" >&2
  exit 1
}

image_field() {
  podman image inspect "${IMAGE_REF}" --format "$1"
}

if [[ "${PGVIEWKIT_ENABLE_TEST_OVERLAY:-}" != "1" ]]; then
  fail "set PGVIEWKIT_ENABLE_TEST_OVERLAY=1 to acknowledge the test-only runtime"
fi
command -v podman >/dev/null || fail "podman is required"
command -v uv >/dev/null || fail "uv is required"

[[ "$(image_field '{{ index .Labels "io.pgviewkit.build-id" }}')" == "${BUILD_ID}" ]] \
  || fail "the local image has the wrong build ID"
[[ "$(image_field '{{ index .Labels "io.pgviewkit.purpose" }}')" == "test-only" ]] \
  || fail "the local image is not labelled test-only"
[[ "$(image_field '{{ index .Labels "io.pgviewkit.production-eligible" }}')" == "false" ]] \
  || fail "the local image incorrectly claims production eligibility"
[[ "$(image_field '{{ index .Labels "io.pgviewkit.feldera.upstream-version" }}')" \
  == "${UPSTREAM_VERSION}" ]] || fail "the local image has the wrong upstream version"
[[ "$(image_field '{{ index .Labels "io.pgviewkit.feldera.upstream-revision" }}')" \
  == "${UPSTREAM_REVISION}" ]] || fail "the local image has the wrong upstream revision"
[[ "$(image_field '{{.Os}}')" == "linux" ]] || fail "the local image OS is not linux"
[[ "$(image_field '{{.Architecture}}')" == "arm64" ]] \
  || fail "the local image architecture is not arm64"

IMAGE_DIGEST="$(image_field '{{.Digest}}')"
readonly IMAGE_DIGEST
[[ "${IMAGE_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]] \
  || fail "podman did not report an immutable image digest"

readonly PIPELINE_SEED="${PGVIEWKIT_DBSP_E2E_PIPELINE_SEED:-pgviewkit_dbsp_tutorial_e2e_$$}"

cleanup() {
  local status=$?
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
PGVIEWKIT_E2E_EXPECTED_VERSION="${UPSTREAM_VERSION}" \
PGVIEWKIT_E2E_EXPECTED_REVISION="${UPSTREAM_REVISION}" \
PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST="${IMAGE_DIGEST}" \
PGVIEWKIT_E2E_EXPECTED_BUILD_ID="${BUILD_ID}" \
PGVIEWKIT_E2E_EXPECTED_PLATFORM="${PLATFORM}" \
PGVIEWKIT_E2E_PIPELINE_NAME="${PIPELINE_SEED}" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME="${DESTRUCTIVE_RUNTIME_ACK}" \
PGVIEWKIT_E2E_DATABASE_SENTINEL="${DATABASE_SENTINEL}" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE="${DESTRUCTIVE_DATABASE_ACK}" \
  uv --project "${ROOT_DIR}" run --locked pytest \
    tests/e2e/test_dbsp_tutorial.py -m e2e -vv
