#!/bin/sh
# One shard of the Linux test check of CI (.anthub/ci.toml), run from the root of the workspace that
# scripts/ci-workspace.sh gives it, or of the checkout: the pinned nats-server on PATH, every tool required, one shard of
# the tests (ANTHUB_SHARD, I/N) run by scripts/test-shard.sh, with the host feature in the same build.
set -eu

cd "$(dirname "$0")/.."
date -u "+Linux test check ${ANTHUB_SHARD:-1/1} started at %Y-%m-%dT%H:%M:%SZ"
# The pinned archive is kept beside the workspaces, so a shard downloads it only once per runner.
NATS_SERVER_CACHE=${ANTS_CI_CACHE:-${HOME:-/nonexistent}/.cache/ants-ci}/nats-server \
    scripts/nats-server.sh linux-amd64 "$PWD/target/ci-bin"
export PATH="$PWD/target/ci-bin:$PATH"
export ANTS_REQUIRE_TOOLS=1 CARGO_BUILD_JOBS=3 CARGO_BUILD_WARNINGS=deny
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 RUST_TEST_THREADS=4
export ANTS_E2E_SERVICE_HOST=1
# The host tests and node use the same build as the other tests, not a second build in shard 1.
scripts/test-shard.sh "${ANTHUB_SHARD:-1/1}" -- --features ants-server/host
date -u "+Linux test check ${ANTHUB_SHARD:-1/1} finished at %Y-%m-%dT%H:%M:%SZ"
