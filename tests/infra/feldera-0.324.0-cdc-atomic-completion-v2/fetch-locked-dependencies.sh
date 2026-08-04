#!/usr/bin/env bash
set -Eeuo pipefail

readonly SOURCE_ROOT="/home/ubuntu/feldera"
readonly EXPECTED_CARGO_LOCK_SHA256="dfd2fed55f1518f6002bc4d94e280bc324df41c3ffea921d7fdbe700bc044193"
readonly EXPECTED_RUSTC_VERSION="rustc 1.93.1 (01f6ddf75 2026-02-11)"
readonly EXPECTED_CARGO_VERSION="cargo 1.93.1 (083ac5135 2025-12-15)"
readonly RUST_TARGET="aarch64-unknown-linux-gnu"

fail() {
  printf 'pgviewkit Feldera dependency fetch refused: %s\n' "$*" >&2
  exit 1
}

sha256_file() {
  sha256sum "$1" | awk '{print $1}'
}

test "$(uname -s)" = "Linux" || fail "expected Linux"
test "$(uname -m)" = "aarch64" || fail "expected aarch64"
test "$(rustc --version)" = "${EXPECTED_RUSTC_VERSION}" \
  || fail "unexpected rustc version: $(rustc --version)"
test "$(cargo --version)" = "${EXPECTED_CARGO_VERSION}" \
  || fail "unexpected cargo version: $(cargo --version)"

cd "${SOURCE_ROOT}"
test "$(sha256_file Cargo.lock)" = "${EXPECTED_CARGO_LOCK_SHA256}" \
  || fail "Cargo.lock hash does not match the pinned upstream input"

# The exact base image's Cargo cache is incomplete. This is the sole networked
# Cargo dependency-population phase. Cargo.lock pins package versions,
# checksums, and git revisions. The next layer invokes Cargo with --offline,
# but postgresql_embedded's bundled build script independently downloads one
# separately pinned PostgreSQL archive during compilation.
cargo fetch --locked --target "${RUST_TARGET}"

test "$(sha256_file Cargo.lock)" = "${EXPECTED_CARGO_LOCK_SHA256}" \
  || fail "cargo fetch changed Cargo.lock"
