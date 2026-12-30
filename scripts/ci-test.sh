#!/bin/sh
# One shard of the Linux test check of CI (.anthub/ci.toml), run from the root of the workspace that
# scripts/ci-workspace.sh gives it, or of the checkout: the pinned nats-server on PATH, every tool required, one shard of
# the tests (ANTHUB_SHARD, I/N) run by scripts/test-shard.sh, with the host feature in the same build. Warm the
# shared dependencies and small test targets at three jobs before serializing the workspace's heavy test targets.
set -eu

cd "$(dirname "$0")/.."
. scripts/ci-memory.sh
date -u "+Linux test check ${ANTHUB_SHARD:-1/1} started at %Y-%m-%dT%H:%M:%SZ"
# The pinned archive is kept beside the workspaces, so a shard downloads it only once per runner.
NATS_SERVER_CACHE=${ANTS_CI_CACHE:-${HOME:-/nonexistent}/.cache/ants-ci}/nats-server \
    scripts/nats-server.sh linux-amd64 "$PWD/target/ci-bin"
export PATH="$PWD/target/ci-bin:$PATH"
export ANTS_REQUIRE_TOOLS=1 CARGO_BUILD_WARNINGS=deny
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 RUST_TEST_THREADS=4
export ANTS_E2E_SERVICE_HOST=1 ANTS_E2E_SERVICE_BINARY=1
# The dependency guards must see edges for targets other than the Linux runner's host.
export ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1
cargo fetch --locked
date -u "+Linux test check ${ANTHUB_SHARD:-1/1}: build warmup (3 jobs) started at %Y-%m-%dT%H:%M:%SZ"
CARGO_BUILD_JOBS=3 memory_build warmup cargo test --locked --no-run --workspace --bin ants-node \
    --test api --test host_cli --features ants-server/host
date -u "+Linux test check ${ANTHUB_SHARD:-1/1}: workspace build (1 job) started at %Y-%m-%dT%H:%M:%SZ"
# The host tests and node use the same build as the other tests, not a second build in another shard.
CARGO_BUILD_JOBS=1 ANTS_CI_BUILD_PHASE=workspace scripts/test-shard.sh "${ANTHUB_SHARD:-1/1}" -- --features ants-server/host
date -u "+Linux test check ${ANTHUB_SHARD:-1/1} finished at %Y-%m-%dT%H:%M:%SZ"
