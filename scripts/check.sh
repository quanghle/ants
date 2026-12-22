#!/usr/bin/env bash
# Run the checks of CI's check and deny jobs (.github/workflows/ci.yml) locally: formatting, lints, the build of
# ants-client for a browser (wasm32-unknown-unknown; `rustup target add wasm32-unknown-unknown` installs the target),
# rustdoc, the test suite with JetStream v2 ack and flow control, cargo-deny and,
# with --footprint, the release build and the idle footprint check, all with lint and rustdoc warnings fatal. The builds
# first wait for one of the machine's check slots (scripts/check-slot.sh): at most ANTS_CHECK_SLOTS (default 3) checks
# build at once, ANTS_CHECK_SLOTS=0 skipping the wait.
#
#   scripts/check.sh               # every check but the release build and footprint; stops at the first failure
#   scripts/check.sh --footprint   # also `cargo build --release` and scripts/footprint.sh
#
# Without nats-server on PATH, the tests needing it skip instead of failing (no ANTS_REQUIRE_TOOLS=1). Without
# cargo-deny (`cargo install --locked cargo-deny`), the dependency check is skipped. With --footprint, the footprint
# check is skipped where scripts/footprint.sh cannot measure: off Linux and macOS, without nats-server, or on macOS
# without `footprint`. The summary lists what was skipped.
set -euo pipefail

die() {
    printf 'check: %s\n' "$*" >&2
    exit 1
}

skipped=()
skip() {
    skipped+=("$1")
    printf 'check: skipping %s\n' "$1" >&2
}

run() {
    printf '\n==> %s\n' "$*" >&2
    "$@"
}

args="$*"
footprint=0
while [ $# -gt 0 ]; do
    case "$1" in
    --footprint) footprint=1; shift ;;
    -h | --help) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown argument: $1" ;;
    esac
done

cd "$(dirname "$0")/.."

export CARGO_BUILD_WARNINGS=deny

# The tests take any value but 1 as unset.
require_tools=1
if ! command -v nats-server >/dev/null 2>&1; then
    require_tools=0
    skip "the tests needing nats-server (not on PATH)"
fi

# Why scripts/footprint.sh cannot measure here, if it cannot.
footprint_unmeasurable() {
    case "$(uname -s)" in
    Linux) ;;
    Darwin) command -v footprint >/dev/null 2>&1 || { echo "footprint not found"; return; } ;;
    *) echo "Linux and macOS only"; return ;;
    esac
    command -v nats-server >/dev/null 2>&1 || echo "nats-server not on PATH"
}

run scripts/test-release-notes.sh
run scripts/test-check-slot.sh
run scripts/test-ci-workspace.sh
run scripts/test-ci-test.sh
run scripts/test-nats-server.sh
run scripts/test-footprint.sh
run cargo fmt --all --check

# The builds wait for one of the machine's check slots (scripts/check-slot.sh, ANTS_CHECK_SLOTS=0 to skip).
# shellcheck source=check-slot.sh
. scripts/check-slot.sh
slot_acquire "$PWD: scripts/check.sh${args:+ $args}"
run cargo clippy --all-targets
run cargo clippy --all-targets -p ants-server --features host
run cargo check -p ants-client --target wasm32-unknown-unknown
run env RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
run env RUSTDOCFLAGS="-D warnings" cargo doc -p ants-server --features host --no-deps --document-private-items
run env ANTS_REQUIRE_TOOLS=$require_tools cargo test
# The host services (`ants host`) are built only with the `host` feature: their tests run apart.
run env ANTS_REQUIRE_TOOLS=$require_tools cargo test -p ants-server -p ants-operator --features ants-server/host -- host:: cli::tests::

if [ $footprint -eq 0 ]; then
    skip "the release build and footprint check (pass --footprint)"
else
    run cargo build --release
    why=$(footprint_unmeasurable)
    if [ -z "$why" ]; then
        run scripts/footprint.sh --ants target/release/ants-node --port 14722 --max-mb 10
    else
        skip "the footprint check ($why)"
    fi
fi

if cargo deny --version >/dev/null 2>&1; then
    run cargo deny --locked check
else
    skip "cargo deny check (cargo-deny not installed: cargo install --locked cargo-deny)"
fi

if [ ${#skipped[@]} -eq 0 ]; then
    printf '\ncheck: all checks passed\n' >&2
else
    printf '\ncheck: checks passed, except the skipped:\n' >&2
    printf '  %s\n' "${skipped[@]}" >&2
fi
