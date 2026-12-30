#!/usr/bin/env bash
# Run the checks of CI's check and deny jobs (.github/workflows/ci.yml) locally: formatting, lints, the build of
# ants-client for a browser (wasm32-unknown-unknown; `rustup target add wasm32-unknown-unknown` installs the target),
# rustdoc, the test suite with JetStream v2 ack and flow control, cargo-deny and,
# with --footprint, the release build and the idle footprint check, all with lint and rustdoc warnings fatal. The builds
# first wait for one of the machine's check slots (scripts/check-slot.sh): at most ANTS_CHECK_SLOTS (default 3) checks
# build at once, ANTS_CHECK_SLOTS=0 skipping the wait. Unix raises the soft open-file limit to at least 10240 when
# allowed, so default test-thread counts do not inherit launchd's 256.
#
#   scripts/check.sh               # every check but the release build and footprint; stops at the first failure
#   scripts/check.sh --footprint   # also `cargo build --release` and scripts/footprint.sh
#
# Without nats-server on PATH, the tests needing it skip instead of failing (no ANTS_REQUIRE_TOOLS=1). Without
# cargo-deny (`cargo install --locked cargo-deny`), the dependency check is skipped. With --footprint, the footprint
# check is skipped where scripts/footprint.sh cannot measure: off Linux and macOS, without nats-server, or on macOS
# without `footprint`. The summary lists what was skipped.
#
# Before building, a read-only disk guard refuses to start when the file system of the cargo target dir has less free
# than ANTS_CHECK_DISK_FLOOR_PERCENT percent (default 15) or ANTS_CHECK_DISK_FLOOR_GB GiB (default 50), whichever asks
# more, listing with their sizes idle target/ dirs of ~/.ants/agents/*/worktrees/*, this checkout and verified
# ~/.copilot/session-state/*/files/* checkouts and $ANTS_HOME/scratch-targets: candidates to delete by hand.
# External checkouts route Cargo there unless CARGO_TARGET_DIR is set; ANTS_SCRATCH_TARGETS overrides the route and
# is not swept. Legacy /private/tmp targets are listed read-only when they cannot be relocated. It deletes nothing.
# `--no-disk-guard` skips it.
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
disk_guard=1
while [ $# -gt 0 ]; do
    case "$1" in
    --footprint) footprint=1; shift ;;
    --no-disk-guard) disk_guard=0; shift ;;
    -h | --help) sed -n '2,24p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown argument: $1" ;;
    esac
done

cd "$(dirname "$0")/.."

# The path hash matches the daemon's POSIX cksum, including its path length.
scratch_hash() {
    local sum
    sum=$(printf '%s' "$1" | cksum) || return
    sum=${sum%% *}
    printf '%08x' "$sum"
}

scratch_marker() {
    local target=$1 path base hash
    [ -d "$target" ] && [ ! -L "$target" ] && [ -f "$target/.ants-checkout" ] && [ ! -L "$target/.ants-checkout" ] || return 1
    path=$(head -c 4097 "$target/.ants-checkout") || return 1
    case "$path" in /*) ;; *) return 1 ;; esac
    printf '%s\n' "$path" | cmp -s - "$target/.ants-checkout" || return 1
    base=${path##*/}
    [ -n "$base" ] || return 1
    hash=$(scratch_hash "$path") || return 1
    [ "${target##*/}" = "$base-$hash" ]
}

route_target() {
    local checkout parent home canonical_home root target base hash marker
    checkout=$(pwd -P)
    home=${ANTS_HOME:-$HOME/.ants}
    canonical_home=$home
    if [ -d "$home" ]; then canonical_home=$(cd "$home" && pwd -P); fi
    parent=${checkout%/*}
    case "$parent" in "$home"/agents/*/worktrees|"$canonical_home"/agents/*/worktrees) return ;; esac
    if [ "${CARGO_TARGET_DIR+x}" ]; then return; fi
    root=${ANTS_SCRATCH_TARGETS:-$home/scratch-targets}
    [ ! -L "$root" ] || die "scratch target root is a symlink: $root"
    mkdir -p "$root"
    base=${checkout##*/}
    hash=$(scratch_hash "$checkout")
    target="$root/$base-$hash"
    [ ! -L "$target" ] || die "scratch target is a symlink: $target"
    mkdir -p "$target"
    marker="$target/.ants-checkout"
    [ ! -L "$marker" ] || die "scratch checkout marker is a symlink: $marker"
    if [ -e "$marker" ]; then
        [ "$(cat "$marker")" = "$checkout" ] && scratch_marker "$target" || die "scratch checkout marker disagrees: $marker"
    else
        printf '%s\n' "$checkout" > "$marker"
    fi
    export CARGO_TARGET_DIR="$target"
}

route_target
export CARGO_BUILD_WARNINGS=deny
# shellcheck source=check-open-files.sh
. scripts/check-open-files.sh
raise_check_open_files

# The target/ dirs of the ants' worktrees and of this checkout with nothing written in the last hour, with their sizes.
idle_targets() {
    local dir checkout top first tracked recent root
    for dir in "$HOME"/.ants/agents/*/worktrees/*/target "$PWD/target"; do
        [ -d "$dir" ] && [ ! -L "$dir" ] || continue
        [ -z "$(find "$dir" -mmin -60 -print -quit 2>/dev/null)" ] || continue
        du -sh "$dir" 2>/dev/null || true
    done
    root=${ANTS_HOME:-$HOME/.ants}/scratch-targets
    [ ! -L "$root" ] && [ -d "$root" ] || root=
    if [ -n "$root" ]; then
        for dir in "$root"/*; do
            scratch_marker "$dir" 2>/dev/null || continue
            [ -z "$(find "$dir" -mmin -60 -print -quit 2>/dev/null)" ] || continue
            du -sh "$dir" 2>/dev/null || true
        done
    fi
    root=${ANTS_CHECK_LEGACY_TMP:-/private/tmp}
    [ ! -L "$root" ] && [ -d "$root" ] || root=
    for dir in "${root:-/dev/null}"/*/target; do
        [ -n "$root" ] || break
        checkout=${dir%/target}
        [ -d "$checkout" ] && [ ! -L "$checkout" ] && [ -d "$dir" ] && [ ! -L "$dir" ] || continue
        [ -f "$dir/CACHEDIR.TAG" ] && [ ! -L "$dir/CACHEDIR.TAG" ] || continue
        first=$(head -n 1 "$dir/CACHEDIR.TAG" 2>/dev/null) || continue
        [ "$first" = "Signature: 8a477f597d28d172789f06886806bc55" ] || continue
        [ -z "$(find "$dir" -mmin -60 -print -quit 2>/dev/null)" ] || continue
        du -sh "$dir" 2>/dev/null || true
    done
    for dir in "$HOME"/.copilot/session-state/*/files/*/target; do
        checkout="${dir%/target}"
        [ ! -L "$HOME/.copilot" ] && [ ! -L "$HOME/.copilot/session-state" ] || continue
        [ ! -L "${checkout%/files/*}" ] && [ ! -L "${checkout%/*}" ] && [ ! -L "$checkout" ] || continue
        [ -d "$dir" ] && [ ! -L "$dir" ] && [ -f "$dir/CACHEDIR.TAG" ] && [ ! -L "$dir/CACHEDIR.TAG" ] || continue
        first=$(head -n 1 "$dir/CACHEDIR.TAG" 2>/dev/null) || continue
        [ "$first" = "Signature: 8a477f597d28d172789f06886806bc55" ] || continue
        [ -e "$checkout/.git" ] && [ ! -L "$checkout/.git" ] || continue
        top=$(git -C "$checkout" rev-parse --show-toplevel 2>/dev/null) || continue
        [ "$top" = "$(cd "$checkout" && pwd -P)" ] || continue
        git -C "$checkout" check-ignore --quiet --no-index target/ 2>/dev/null || continue
        tracked=$(git -C "$checkout" ls-files -- target 2>/dev/null) || continue
        [ -z "$tracked" ] || continue
        recent=$(find "$dir" -mmin -60 -print -quit 2>/dev/null) || continue
        [ -z "$recent" ] || continue
        du -sh "$dir" 2>/dev/null || true
    done
}

# Refuse to build below the floor of the disk the build writes to. Reads only.
disk_guard() {
    local percent="${ANTS_CHECK_DISK_FLOOR_PERCENT:-15}" gib="${ANTS_CHECK_DISK_FLOOR_GB:-50}" at total free listed reading
    case "$percent$gib" in *[!0-9]*) die "ANTS_CHECK_DISK_FLOOR_PERCENT and ANTS_CHECK_DISK_FLOOR_GB take whole numbers" ;; esac
    at="${CARGO_TARGET_DIR:-target}"
    while [ ! -d "$at" ]; do at="$(dirname "$at")"; done
    if ! reading=$(df -Pk "$at"); then
        skip "the disk guard (df could not read $at)"; return
    fi
    if ! read -r total free <<< "$(awk 'NR == 2 { print $2, $4 }' <<< "$reading")"; then
        skip "the disk guard (df could not read $at)"; return
    fi
    case "$total" in ''|*[!0-9]*) skip "the disk guard (df could not read $at)"; return ;; esac
    case "$free" in ''|*[!0-9]*) skip "the disk guard (df could not read $at)"; return ;; esac
    if [ $((free * 100)) -ge $((total * percent)) ] && [ "$free" -ge $((gib * 1024 * 1024)) ]; then
        return
    fi
    printf 'check: %s has %s GiB free of %s GiB, below the floor of %s%% or %s GiB\n' \
        "$at" $((free / 1024 / 1024)) $((total / 1024 / 1024)) "$percent" "$gib" >&2
    listed="$(idle_targets)"
    if [ -n "$listed" ]; then
        printf 'check: target dirs with nothing written in the last hour, to delete by hand once unused:\n%s\n' "$listed" >&2
    else
        printf 'check: no target dir is idle for an hour\n' >&2
    fi
    die "not enough free disk to build (--no-disk-guard skips this check)"
}

if [ "$disk_guard" = 1 ]; then
    disk_guard
else
    skip "the disk guard (--no-disk-guard)"
fi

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

run scripts/test-check-disk.sh
run scripts/test-check-open-files.sh
run scripts/test-release-notes.sh
run scripts/test-check-slot.sh
run scripts/test-ci-workspace.sh
run scripts/test-ci-test.sh
run scripts/test-e2e-service.sh
run scripts/test-nats-server.sh
run scripts/test-footprint.sh
run python3 scripts/test-release-packaging.py
run cargo fmt --all --check

# The builds wait for one of the machine's check slots (scripts/check-slot.sh, ANTS_CHECK_SLOTS=0 to skip).
# shellcheck source=check-slot.sh
. scripts/check-slot.sh
slot_acquire "$PWD: scripts/check.sh${args:+ $args}"
# The dependency guards must see edges for targets other than the machine's host.
run cargo fetch --locked
run cargo clippy --all-targets
run cargo clippy --all-targets -p ants-server --features host
run cargo check -p ants-client --target wasm32-unknown-unknown
run env RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
run env RUSTDOCFLAGS="-D warnings" cargo doc -p ants-server --features host --no-deps --document-private-items
run env ANTS_REQUIRE_TOOLS=$require_tools ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1 cargo test
# The host services (`ants host`) are built only with the `host` feature: their tests run apart.
run env ANTS_REQUIRE_TOOLS=$require_tools cargo test -p ants-server -p ants-operator --features ants-server/host -- host:: cli::tests::

if [ $footprint -eq 0 ]; then
    skip "the release build and footprint check (pass --footprint)"
else
    run cargo build --release
    why=$(footprint_unmeasurable)
    if [ -z "$why" ]; then
        run scripts/footprint.sh --ants "${CARGO_TARGET_DIR:-target}${CARGO_BUILD_TARGET:+/$CARGO_BUILD_TARGET}/release/ants-node" --port 14722 --max-mb 10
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
