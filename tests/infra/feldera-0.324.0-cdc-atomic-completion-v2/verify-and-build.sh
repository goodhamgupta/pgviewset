#!/usr/bin/env bash
set -Eeuo pipefail

readonly BUILD_ID="pgviewkit-test-postgres-cdc-atomic-completion-v2"
readonly SOURCE_ROOT="/home/ubuntu/feldera"
readonly CLASSIFIER_SOURCE_FILE="crates/pipeline-manager/src/db/types/program.rs"
readonly COMPLETION_SOURCE_FILE="crates/adapters/src/integrated/postgres/cdc_input.rs"
readonly CLASSIFIER_PATCH_NAME="postgres-cdc-classifier.patch"
readonly COMPLETION_PATCH_NAME="postgres-cdc-atomic-completion.patch"
readonly CLASSIFIER_PATCH_FILE="/opt/pgviewkit-overlay/${CLASSIFIER_PATCH_NAME}"
readonly COMPLETION_PATCH_FILE="/opt/pgviewkit-overlay/${COMPLETION_PATCH_NAME}"
readonly TARGET_DIR="/tmp/pgviewkit-feldera-target"
readonly OUTPUT_DIR="/tmp/pgviewkit-feldera-output"
readonly EMPTY_WEBCONSOLE_DIR="/tmp/pgviewkit-empty-web-console"

readonly EXPECTED_CLASSIFIER_SOURCE_PRE_SHA256="6b7c30349dd259b5d367c0a357475e72542b8da5c8d48ea2c3ae6351738dcf57"
readonly EXPECTED_CLASSIFIER_SOURCE_POST_SHA256="027af0d32abf1a155fb63b01a184782058fcc41c7e6fc69647d2372774477c62"
readonly EXPECTED_COMPLETION_SOURCE_PRE_SHA256="d88217b724f17a2978840553162b4169dda520ca27aa6311fa40dd876c491190"
readonly EXPECTED_COMPLETION_SOURCE_POST_SHA256="0e2a67a8f627304d2595baa24da2803ba823cf2a82bf24214d86bb75ddf66b07"
readonly EXPECTED_CLASSIFIER_PATCH_SHA256="966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd"
readonly EXPECTED_COMPLETION_PATCH_SHA256="1aef5d605c317244df3a0a49cdbebae5b00b0bca78325fb9db5f3be5f4a5a651"
readonly EXPECTED_PATCH_SET_SHA256="ba061532909b5e5dc26ad2a0e7b355b782a2dd7a7dd88f08f458e4c908c430fb"
readonly PATCH_SET_CANONICAL_JSON='[{"name":"postgres-cdc-classifier.patch","sha256":"966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd"},{"name":"postgres-cdc-atomic-completion.patch","sha256":"1aef5d605c317244df3a0a49cdbebae5b00b0bca78325fb9db5f3be5f4a5a651"}]'
readonly EXPECTED_CARGO_LOCK_SHA256="dfd2fed55f1518f6002bc4d94e280bc324df41c3ffea921d7fdbe700bc044193"
readonly EXPECTED_RUSTC_VERSION="rustc 1.93.1 (01f6ddf75 2026-02-11)"
readonly EXPECTED_RUSTC_COMMIT="01f6ddf7588f42ae2d7eb0a2f21d44e8e96674cf"
readonly EXPECTED_CARGO_VERSION="cargo 1.93.1 (083ac5135 2025-12-15)"
readonly UPSTREAM_SOURCE_REVISION="79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
readonly POSTGRESQL_VERSION_VALUE="=15.13.0"
readonly POSTGRESQL_ARCHIVE_VERSION="15.13.0"
readonly POSTGRESQL_ARCHIVE_URL="https://github.com/theseus-rs/postgresql-binaries/releases/download/15.13.0/postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz"
readonly POSTGRESQL_ARCHIVE_SHA256="d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad"
readonly SOURCE_DATE_EPOCH_VALUE="1784740136"
readonly EXPECTED_CLASSIFIER_NUMSTAT=$'1\t0\tcrates/pipeline-manager/src/db/types/program.rs'
readonly EXPECTED_COMPLETION_NUMSTAT=$'551\t84\tcrates/adapters/src/integrated/postgres/cdc_input.rs'
readonly EXPECTED_CLASSIFIER_ADDED_LINE="+                | TransportConfig::PostgresCdcInput(_)"
readonly TARGETED_TEST_COMMAND="cargo test --locked --offline --package dbsp_adapters --lib --no-default-features --features with-postgres-cdc cdc_input::tests -- --test-threads=1"

fail() {
  printf 'pgviewkit Feldera test-overlay build refused: %s\n' "$*" >&2
  exit 1
}

sha256_file() {
  sha256sum "$1" | awk '{print $1}'
}

sha256_text() {
  printf '%s' "$1" | sha256sum | awk '{print $1}'
}

assert_equal() {
  local description="$1"
  local expected="$2"
  local actual="$3"
  if [[ "${actual}" != "${expected}" ]]; then
    fail "${description}: expected '${expected}', got '${actual}'"
  fi
}

assert_contains() {
  local description="$1"
  local needle="$2"
  local file="$3"
  grep -Fq -- "${needle}" "${file}" || fail "${description}: missing '${needle}'"
}

assert_not_contains() {
  local description="$1"
  local needle="$2"
  local file="$3"
  if grep -Fq -- "${needle}" "${file}"; then
    fail "${description}: forbidden '${needle}' is present"
  fi
}

assert_patch_shape() {
  local description="$1"
  local patch_file="$2"
  local expected_numstat="$3"
  assert_equal \
    "${description} file scope and line count" \
    "${expected_numstat}" \
    "$(git apply --numstat -- "${patch_file}")"
  assert_equal \
    "${description} diff count" \
    "1" \
    "$(grep -Ec '^diff --git ' "${patch_file}")"
  assert_equal \
    "${description} binary-patch marker count" \
    "0" \
    "$(grep -Ec '^(GIT binary patch|Binary files )' "${patch_file}" || true)"
  assert_equal \
    "${description} mode-change marker count" \
    "0" \
    "$(grep -Ec '^(old mode|new mode|new file mode|deleted file mode) ' "${patch_file}" || true)"
}

assert_equal "kernel" "Linux" "$(uname -s)"
assert_equal "architecture" "aarch64" "$(uname -m)"
assert_equal "rustc version" "${EXPECTED_RUSTC_VERSION}" "$(rustc --version)"
assert_equal \
  "rustc commit" \
  "${EXPECTED_RUSTC_COMMIT}" \
  "$(rustc -vV | awk -F ': ' '$1 == "commit-hash" { print $2 }')"
assert_equal "cargo version" "${EXPECTED_CARGO_VERSION}" "$(cargo --version)"

cd "${SOURCE_ROOT}"

assert_equal \
  "unpatched classifier source SHA-256" \
  "${EXPECTED_CLASSIFIER_SOURCE_PRE_SHA256}" \
  "$(sha256_file "${CLASSIFIER_SOURCE_FILE}")"
assert_equal \
  "unpatched completion source SHA-256" \
  "${EXPECTED_COMPLETION_SOURCE_PRE_SHA256}" \
  "$(sha256_file "${COMPLETION_SOURCE_FILE}")"
assert_equal \
  "Cargo.lock SHA-256" \
  "${EXPECTED_CARGO_LOCK_SHA256}" \
  "$(sha256_file Cargo.lock)"
assert_equal \
  "classifier patch SHA-256" \
  "${EXPECTED_CLASSIFIER_PATCH_SHA256}" \
  "$(sha256_file "${CLASSIFIER_PATCH_FILE}")"
assert_equal \
  "completion patch SHA-256" \
  "${EXPECTED_COMPLETION_PATCH_SHA256}" \
  "$(sha256_file "${COMPLETION_PATCH_FILE}")"
assert_equal \
  "ordered canonical-JSON patch-set SHA-256" \
  "${EXPECTED_PATCH_SET_SHA256}" \
  "$(sha256_text "${PATCH_SET_CANONICAL_JSON}")"

assert_patch_shape \
  "classifier patch" \
  "${CLASSIFIER_PATCH_FILE}" \
  "${EXPECTED_CLASSIFIER_NUMSTAT}"
assert_patch_shape \
  "completion patch" \
  "${COMPLETION_PATCH_FILE}" \
  "${EXPECTED_COMPLETION_NUMSTAT}"
assert_equal \
  "classifier patch semantic addition" \
  "${EXPECTED_CLASSIFIER_ADDED_LINE}" \
  "$(grep -E '^\+[^+]' "${CLASSIFIER_PATCH_FILE}" || true)"
assert_equal \
  "classifier patch semantic deletion count" \
  "0" \
  "$(grep -Ec '^-[^-]' "${CLASSIFIER_PATCH_FILE}" || true)"
assert_equal \
  "pre-patch PostgresCdcInput arm count" \
  "0" \
  "$(grep -Fc 'TransportConfig::PostgresCdcInput(_)' "${CLASSIFIER_SOURCE_FILE}" || true)"
assert_not_contains \
  "pre-patch completion source" \
  "struct CompletionRegistry" \
  "${COMPLETION_SOURCE_FILE}"

# The complete source hashes are exact-context guards. Apply the two frozen
# patches in their declared order; each must be independently applicable and
# independently reversible after mutation.
git apply --check -- "${CLASSIFIER_PATCH_FILE}"
git apply -- "${CLASSIFIER_PATCH_FILE}"
assert_equal \
  "patched classifier source SHA-256" \
  "${EXPECTED_CLASSIFIER_SOURCE_POST_SHA256}" \
  "$(sha256_file "${CLASSIFIER_SOURCE_FILE}")"
assert_equal \
  "post-patch PostgresCdcInput arm count" \
  "1" \
  "$(grep -Fc 'TransportConfig::PostgresCdcInput(_)' "${CLASSIFIER_SOURCE_FILE}")"
git apply --reverse --check -- "${CLASSIFIER_PATCH_FILE}"

git apply --check -- "${COMPLETION_PATCH_FILE}"
git apply -- "${COMPLETION_PATCH_FILE}"
assert_equal \
  "patched completion source SHA-256" \
  "${EXPECTED_COMPLETION_SOURCE_POST_SHA256}" \
  "$(sha256_file "${COMPLETION_SOURCE_FILE}")"
assert_not_contains \
  "patched completion source" \
  "pending_senders" \
  "${COMPLETION_SOURCE_FILE}"
assert_contains \
  "patched completion source" \
  "struct CompletionRegistry" \
  "${COMPLETION_SOURCE_FILE}"
assert_contains \
  "patched completion source" \
  "fn begin_shutdown(&self)" \
  "${COMPLETION_SOURCE_FILE}"
assert_contains \
  "patched completion source" \
  "fn terminal_completion_is_visible_at_buffered_wakeup()" \
  "${COMPLETION_SOURCE_FILE}"
assert_contains \
  "patched completion source" \
  "async fn shutdown_unblocks_destination_waiting_while_pipeline_is_paused()" \
  "${COMPLETION_SOURCE_FILE}"
git apply --reverse --check -- "${COMPLETION_PATCH_FILE}"

test ! -e "${TARGET_DIR}" || fail "target directory already exists: ${TARGET_DIR}"
test ! -e "${OUTPUT_DIR}" || fail "output directory already exists: ${OUTPUT_DIR}"
test ! -e "${EMPTY_WEBCONSOLE_DIR}" \
  || fail "empty web-console directory already exists: ${EMPTY_WEBCONSOLE_DIR}"
mkdir -p "${TARGET_DIR}" "${OUTPUT_DIR}" "${EMPTY_WEBCONSOLE_DIR}"

export CARGO_BUILD_JOBS="1"
export CARGO_INCREMENTAL="0"
export CARGO_NET_OFFLINE="true"
export CARGO_PROFILE_TEST_DEBUG="0"
export CARGO_TARGET_DIR="${TARGET_DIR}"
export CMAKE_BUILD_PARALLEL_LEVEL="1"
export FELDERA_BUILD_ORIGIN="pgviewkit-test-only"
# Keep Feldera's server-reported revision tied to the exact upstream source
# baseline. The independent build ID and OCI digest distinguish this overlay.
export FELDERA_PLATFORM_VERSION_SUFFIX="${UPSTREAM_SOURCE_REVISION}"
export LC_ALL="C"
export LANG="C"
export POSTGRESQL_VERSION="${POSTGRESQL_VERSION_VALUE}"
export SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH_VALUE}"
export TZ="UTC"
export VERGEN_GIT_SHA="${UPSTREAM_SOURCE_REVISION}"
export WEBCONSOLE_BUILD_DIR="${EMPTY_WEBCONSOLE_DIR}"

cargo test \
  --locked \
  --offline \
  --package dbsp_adapters \
  --lib \
  --no-default-features \
  --features with-postgres-cdc \
  cdc_input::tests \
  -- \
  --test-threads=1

# Do not carry the large debug/test graph into the release build. Cargo will
# recreate this same isolated target directory with release artifacts only.
cargo clean --target-dir "${TARGET_DIR}"

cargo build \
  --locked \
  --offline \
  --release \
  --package pipeline-manager \
  --bin pipeline-manager \
  --features fips

shopt -s nullglob
postgresql_archives=(
  "${TARGET_DIR}"/release/build/postgresql_embedded-*/out/postgresql.tar.gz
)
shopt -u nullglob
assert_equal \
  "staged postgresql_embedded archive count" \
  "1" \
  "${#postgresql_archives[@]}"
readonly POSTGRESQL_ARCHIVE_PATH="${postgresql_archives[0]}"
assert_equal \
  "staged PostgreSQL ${POSTGRESQL_ARCHIVE_VERSION} archive SHA-256" \
  "${POSTGRESQL_ARCHIVE_SHA256}" \
  "$(sha256_file "${POSTGRESQL_ARCHIVE_PATH}")"

# postgresql_embedded 0.20.0 currently stages the archive without a mandatory
# version sidecar. If that behavior changes and an adjacent version marker is
# emitted, it must corroborate the pinned version rather than silently drift.
readonly POSTGRESQL_ARCHIVE_DIR="${POSTGRESQL_ARCHIVE_PATH%/*}"
postgresql_version_markers=()
while IFS= read -r -d '' marker; do
  postgresql_version_markers+=("${marker}")
done < <(
  find "${POSTGRESQL_ARCHIVE_DIR}" \
    -maxdepth 1 \
    -type f \
    -iname '*version*' \
    -print0
)
for marker in "${postgresql_version_markers[@]}"; do
  grep -Fq "${POSTGRESQL_ARCHIVE_VERSION}" "${marker}" \
    || fail "PostgreSQL version marker does not contain ${POSTGRESQL_ARCHIVE_VERSION}: ${marker}"
done

cp "${TARGET_DIR}/release/pipeline-manager" "${OUTPUT_DIR}/pipeline-manager"
chmod 0555 "${OUTPUT_DIR}/pipeline-manager"

PIPELINE_MANAGER_SHA256="$(sha256_file "${OUTPUT_DIR}/pipeline-manager")"
readonly PIPELINE_MANAGER_SHA256
printf '%s\n' \
  '{' \
  '  "schema_version": 2,' \
  '  "artifact_kind": "pgviewkit-feldera-overlay-build-observation",' \
  "  \"build_id\": \"${BUILD_ID}\"," \
  "  \"pipeline_manager_sha256\": \"${PIPELINE_MANAGER_SHA256}\"," \
  "  \"cargo_lock_sha256\": \"${EXPECTED_CARGO_LOCK_SHA256}\"," \
  '  "patch_set": {' \
  '    "canonicalization": "UTF-8 JSON array; object keys sorted; compact separators; array order preserved",' \
  "    \"sha256\": \"${EXPECTED_PATCH_SET_SHA256}\"," \
  '    "patch_count": 2,' \
  '    "ordered_patches": [' \
  "      {\"name\": \"${CLASSIFIER_PATCH_NAME}\", \"sha256\": \"${EXPECTED_CLASSIFIER_PATCH_SHA256}\"}," \
  "      {\"name\": \"${COMPLETION_PATCH_NAME}\", \"sha256\": \"${EXPECTED_COMPLETION_PATCH_SHA256}\"}" \
  '    ]' \
  '  },' \
  '  "source_observations": {' \
  "    \"${CLASSIFIER_SOURCE_FILE}\": {" \
  "      \"pre_patch_sha256\": \"${EXPECTED_CLASSIFIER_SOURCE_PRE_SHA256}\"," \
  "      \"post_patch_sha256\": \"${EXPECTED_CLASSIFIER_SOURCE_POST_SHA256}\"" \
  '    },' \
  "    \"${COMPLETION_SOURCE_FILE}\": {" \
  "      \"pre_patch_sha256\": \"${EXPECTED_COMPLETION_SOURCE_PRE_SHA256}\"," \
  "      \"post_patch_sha256\": \"${EXPECTED_COMPLETION_SOURCE_POST_SHA256}\"" \
  '    }' \
  '  },' \
  '  "targeted_tests": {' \
  "    \"command\": \"${TARGETED_TEST_COMMAND}\"," \
  '    "result": "passed",' \
  '    "cargo_build_jobs": 1,' \
  '    "cmake_build_parallel_level": 1,' \
  '    "cargo_profile_test_debug": 0,' \
  '    "cargo_incremental": 0,' \
  '    "test_threads": 1,' \
  '    "target_directory_cleaned_before_release": true' \
  '  },' \
  '  "postgresql_embedded_archive": {' \
  "    \"version\": \"${POSTGRESQL_ARCHIVE_VERSION}\"," \
  "    \"source_url\": \"${POSTGRESQL_ARCHIVE_URL}\"," \
  "    \"sha256\": \"${POSTGRESQL_ARCHIVE_SHA256}\"," \
  '    "staged_archive_count": 1,' \
  "    \"adjacent_version_marker_count\": ${#postgresql_version_markers[@]}" \
  '  },' \
  '  "network_observation": {' \
  '    "cargo_dependency_fetch": true,' \
  '    "cargo_resolver_offline_during_tests": true,' \
  '    "cargo_resolver_offline_during_compile": true,' \
  '    "compile_process_network_access": true,' \
  '    "compile_time_postgresql_archive_download": true' \
  '  }' \
  '}' \
  >"${OUTPUT_DIR}/build-observations.json"
chmod 0444 "${OUTPUT_DIR}/build-observations.json"

printf 'pgviewkit Feldera test-overlay build ID: %s\n' "${BUILD_ID}"
printf 'patch-set SHA-256: %s\n' "${EXPECTED_PATCH_SET_SHA256}"
printf 'patched pipeline-manager SHA-256: %s\n' \
  "${PIPELINE_MANAGER_SHA256}"
printf 'staged PostgreSQL archive SHA-256: %s\n' \
  "${POSTGRESQL_ARCHIVE_SHA256}"
