#!/usr/bin/env bash
# The dependency guards run offline with only the host target's crates; no Android or other non-host crate is fetched.
set -euo pipefail

cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CARGO_HOME="$work/cargo"
export CARGO_TARGET_DIR="$work/target"
unset ANTS_DEPENDENCY_GUARD_ALL_TARGETS

host=$(cargo -vV | sed -n 's/^host: //p')
[ -n "$host" ] || { echo "cargo did not report its host" >&2; exit 1; }
cargo fetch --locked --target "$host"
if find "$CARGO_HOME/registry" -name 'android_system_properties-*' -print -quit | grep -q .; then
    echo "host-only cargo fetch downloaded android_system_properties" >&2
    exit 1
fi
cargo test --locked --offline -p ants --test dependencies
