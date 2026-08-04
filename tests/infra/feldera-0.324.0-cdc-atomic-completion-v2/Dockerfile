# syntax=docker/dockerfile:1.7

FROM --platform=linux/arm64 images.feldera.com/feldera/pipeline-manager:0.324.0@sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48 AS builder

ARG PGVIEWKIT_ENABLE_TEST_OVERLAY
USER ubuntu
WORKDIR /home/ubuntu/feldera

RUN test "${PGVIEWKIT_ENABLE_TEST_OVERLAY}" = "1"

COPY --chown=ubuntu:ubuntu --chmod=0444 postgres-cdc-classifier.patch /opt/pgviewkit-overlay/postgres-cdc-classifier.patch
COPY --chown=ubuntu:ubuntu --chmod=0444 postgres-cdc-atomic-completion.patch /opt/pgviewkit-overlay/postgres-cdc-atomic-completion.patch
COPY --chown=ubuntu:ubuntu --chmod=0555 fetch-locked-dependencies.sh /opt/pgviewkit-overlay/fetch-locked-dependencies.sh
COPY --chown=ubuntu:ubuntu --chmod=0555 verify-and-build.sh /opt/pgviewkit-overlay/verify-and-build.sh
COPY --chown=ubuntu:ubuntu --chmod=0444 .dockerignore Dockerfile provenance.lock.json /opt/pgviewkit-overlay/

# The immutable runtime base does not contain a complete Cargo registry cache.
# The first network phase populates that cache. Cargo dependency resolution in
# the compile phase is --locked --offline, but postgresql_embedded's bundled
# build script performs one separately pinned archive download.
RUN /opt/pgviewkit-overlay/fetch-locked-dependencies.sh
RUN /opt/pgviewkit-overlay/verify-and-build.sh

FROM --platform=linux/arm64 images.feldera.com/feldera/pipeline-manager:0.324.0@sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48 AS runtime

LABEL org.opencontainers.image.title="Feldera 0.324.0 pgviewkit PostgreSQL CDC atomic-completion diagnostic overlay" \
      org.opencontainers.image.description="TEST ONLY: immutable Feldera 0.324.0 base plus one upstream classifier hunk and one local, unsubmitted PostgreSQL CDC atomic-completion diagnostic patch" \
      org.opencontainers.image.version="0.324.0+pgviewkit-test-postgres-cdc-atomic-completion-v2" \
      org.opencontainers.image.revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214" \
      org.opencontainers.image.source="https://github.com/goodhamgupta/pgviewset" \
      org.opencontainers.image.url="https://github.com/goodhamgupta/pgviewset/tree/main/tests/infra/feldera-0.324.0-cdc-atomic-completion-v2" \
      org.opencontainers.image.licenses="NOASSERTION" \
      org.opencontainers.image.base.name="images.feldera.com/feldera/pipeline-manager:0.324.0" \
      org.opencontainers.image.base.digest="sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48" \
      io.pgviewkit.build-id="pgviewkit-test-postgres-cdc-atomic-completion-v2" \
      io.pgviewkit.build-network-model="locked-cargo-fetch-plus-pinned-postgresql-build-download" \
      io.pgviewkit.purpose="test-only" \
      io.pgviewkit.production-eligible="false" \
      io.pgviewkit.official-feldera-image="false" \
      io.pgviewkit.target-platform="linux/arm64" \
      io.pgviewkit.feldera.upstream-source="https://github.com/feldera/feldera" \
      io.pgviewkit.feldera.upstream-version="0.324.0" \
      io.pgviewkit.feldera.upstream-revision="79b56b76bc4f23b7d518ce5d48c6f5b21b269214" \
      io.pgviewkit.feldera.classifier-hunk-provenance-pr="6652" \
      io.pgviewkit.feldera.classifier-hunk-provenance-commit="19b8d33d8b9fc15049a4b78405e2877dc06cd235" \
      io.pgviewkit.feldera.classifier-hunk-provenance-status="unmerged-red-ci-test-only" \
      io.pgviewkit.feldera.completion-patch-provenance-status="pgviewkit-local-unsubmitted-diagnostic-test-only" \
      io.pgviewkit.feldera.classifier-patch-sha256="sha256:966b8f594a9235c5d0a476b0d9d7de72f59e8958572c317c2a219a531cacd9bd" \
      io.pgviewkit.feldera.completion-patch-sha256="sha256:1aef5d605c317244df3a0a49cdbebae5b00b0bca78325fb9db5f3be5f4a5a651" \
      io.pgviewkit.feldera.patch-count="2" \
      io.pgviewkit.feldera.patch-set-sha256="sha256:ba061532909b5e5dc26ad2a0e7b355b782a2dd7a7dd88f08f458e4c908c430fb" \
      io.pgviewkit.postgresql-embedded.version="15.13.0" \
      io.pgviewkit.postgresql-embedded.archive-url="https://github.com/theseus-rs/postgresql-binaries/releases/download/15.13.0/postgresql-15.13.0-aarch64-unknown-linux-gnu.tar.gz" \
      io.pgviewkit.postgresql-embedded.archive-sha256="sha256:d3336f290eeaae41bf3d323940d0922aea7c77ef8a8f7d872367f712dbd68fad"

USER ubuntu
WORKDIR /home/ubuntu

COPY --from=builder --chown=ubuntu:ubuntu --chmod=0444 \
  /home/ubuntu/feldera/crates/pipeline-manager/src/db/types/program.rs \
  /home/ubuntu/feldera/crates/pipeline-manager/src/db/types/program.rs
COPY --from=builder --chown=ubuntu:ubuntu --chmod=0444 \
  /home/ubuntu/feldera/crates/adapters/src/integrated/postgres/cdc_input.rs \
  /home/ubuntu/feldera/crates/adapters/src/integrated/postgres/cdc_input.rs
COPY --from=builder --chown=ubuntu:ubuntu --chmod=0555 \
  /tmp/pgviewkit-feldera-output/pipeline-manager \
  /home/ubuntu/feldera/build/pipeline-manager
COPY --from=builder --chown=ubuntu:ubuntu --chmod=0444 \
  /tmp/pgviewkit-feldera-output/build-observations.json \
  /home/ubuntu/feldera/pgviewkit-test-overlay/build-observations.json
COPY --from=builder --chown=ubuntu:ubuntu \
  /opt/pgviewkit-overlay/ \
  /home/ubuntu/feldera/pgviewkit-test-overlay/build-inputs/

# Entrypoint, runtime arguments, and all remaining filesystem content are
# inherited from the exact Feldera base digest.
