#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly ROOT_DIR
readonly COMPOSE_FILE="${ROOT_DIR}/compose.production-e2e.yaml"
readonly DESTRUCTIVE_RUNTIME_ACK="DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
readonly DATABASE_SENTINEL="pgviewkit-local-disposable-database-20260725"
readonly DESTRUCTIVE_DATABASE_ACK="RESET_EXPLICIT_SENTINEL_DATABASE"

fail() {
  printf 'production E2E refused: %s\n' "$*" >&2
  exit 1
}

required() {
  local name="$1"
  local value="${!name:-}"
  [[ -n "${value}" ]] || fail "${name} is required"
  printf '%s' "${value}"
}

command -v podman >/dev/null || fail "podman is required"
command -v uv >/dev/null || fail "uv is required"

IMAGE_REF="$(required PGVIEWKIT_PRODUCTION_FELDERA_IMAGE)"
readonly IMAGE_REF
PLATFORM="$(required PGVIEWKIT_PRODUCTION_FELDERA_PLATFORM)"
readonly PLATFORM
EXPECTED_VERSION="$(required PGVIEWKIT_E2E_EXPECTED_VERSION)"
readonly EXPECTED_VERSION
EXPECTED_REVISION="$(required PGVIEWKIT_E2E_EXPECTED_REVISION)"
readonly EXPECTED_REVISION
EXPECTED_DIGEST="$(required PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST)"
readonly EXPECTED_DIGEST
EXPECTED_BUILD_ID="$(required PGVIEWKIT_E2E_EXPECTED_BUILD_ID)"
readonly EXPECTED_BUILD_ID
WHEEL="$(required PGVIEWKIT_E2E_WHEEL)"
readonly WHEEL

[[ "${IMAGE_REF}" =~ @sha256:[0-9a-f]{64}$ ]] \
  || fail "PGVIEWKIT_PRODUCTION_FELDERA_IMAGE must use an immutable sha256 digest"
[[ "${EXPECTED_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]] \
  || fail "PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST must be a sha256 digest"
[[ "${IMAGE_REF}" == *"@${EXPECTED_DIGEST}" ]] \
  || fail "image reference and expected digest differ"
[[ "${PLATFORM}" == "linux/amd64" || "${PLATFORM}" == "linux/arm64" ]] \
  || fail "platform must be linux/amd64 or linux/arm64"
[[ -f "${WHEEL}" && ! -L "${WHEEL}" ]] \
  || fail "PGVIEWKIT_E2E_WHEEL must name a real wheel file"

podman pull --platform "${PLATFORM}" "${IMAGE_REF}"

image_field() {
  podman image inspect "${IMAGE_REF}" --format "$1"
}

[[ "$(image_field '{{.Os}}')" == "linux" ]] || fail "image OS is not linux"
case "${PLATFORM}" in
  linux/amd64) expected_arch="amd64" ;;
  linux/arm64) expected_arch="arm64" ;;
esac
readonly expected_arch
[[ "$(image_field '{{.Architecture}}')" == "${expected_arch}" ]] \
  || fail "image architecture differs from the qualified platform"

observed_revision="$(image_field '{{ index .Labels "org.opencontainers.image.revision" }}')"
readonly observed_revision
[[ "${observed_revision}" == "${EXPECTED_REVISION}" ]] \
  || fail "OCI source revision differs from the qualified revision"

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
PGVIEWKIT_E2E_EXPECTED_VERSION="${EXPECTED_VERSION}" \
PGVIEWKIT_E2E_EXPECTED_REVISION="${EXPECTED_REVISION}" \
PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST="${EXPECTED_DIGEST}" \
PGVIEWKIT_E2E_EXPECTED_BUILD_ID="${EXPECTED_BUILD_ID}" \
PGVIEWKIT_E2E_EXPECTED_PLATFORM="${PLATFORM}" \
PGVIEWKIT_E2E_PIPELINE_NAME="pgviewkit_production_e2e_${GITHUB_RUN_ID:-local}_$$" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME="${DESTRUCTIVE_RUNTIME_ACK}" \
PGVIEWKIT_E2E_DATABASE_SENTINEL="${DATABASE_SENTINEL}" \
PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE="${DESTRUCTIVE_DATABASE_ACK}" \
  uv run --isolated --no-project --python 3.13 \
    --with "${WHEEL}[all]" \
    --with 'pytest>=9.0.3,<10' \
    --with 'pytest-asyncio>=1.0,<2' \
    pytest tests/e2e/test_chinook_cdc.py -m e2e -vv
