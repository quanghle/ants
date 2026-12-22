#!/usr/bin/env bash
# Tests that footprint initializes through the service and measures the worker node.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unset ANTS_BIN ANTS_SERVER_BIN NATS_SERVER

fail() {
    printf 'test-footprint: FAIL: %s\n' "$*" >&2
    cat "$work/out" >&2 2>/dev/null || true
    exit 1
}

mkdir -p "$work/bin"
cat >"$work/bin/fixture" <<'EOF'
#!/bin/sh
set -eu
binary=${0##*/}
if [ "$binary" = footprint ]; then
    printf 'phys_footprint: 1048576\n'
    exit 0
fi
if [ "$binary" = nats-server ]; then
    printf 'Server is ready\n'
    sleep 60 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; exit 0' INT TERM
    wait "$pid"
    exit 0
fi
while [ $# -gt 0 ]; do
    case "$1" in
    --nats) shift 2 ;;
    *) break ;;
    esac
done
case "$binary:$1" in
ants-node:--version) printf 'ants-node fixture\n' ;;
ants-node:daemon)
    printf 'node:daemon\n' >>"$FOOTPRINT_CALLS"
    mkdir -p "$HOME/lifecycle" "$HOME/.sense"
    touch "$HOME/lifecycle/identity" "$HOME/.sense/cache.db"
    printf 'serving inbox\n'
    sleep 60 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; exit 0' INT TERM
    wait "$pid"
    ;;
ants-server:init) printf 'server:init\n' >>"$FOOTPRINT_CALLS" ;;
ants-node:ask)
    [ "$2" = --wait ] && [ "$3" = @footprint ] && [ "$4" = "reply with ok" ] || exit 1
    printf 'node:ask\n' >>"$FOOTPRINT_CALLS"
    ;;
*)
    if [ "$binary:$1" = ants-node:init ]; then
        printf 'init: not an ants-node command (use ants-server)\n' >&2
    else
        printf '%s: not an %s command (use the owning binary)\n' "$1" "$binary" >&2
    fi
    exit 1
    ;;
esac
EOF
chmod +x "$work/bin/fixture"
for binary in ants-node ants-server nats-server footprint; do
    ln -s fixture "$work/bin/$binary"
done
export PATH="$work/bin:$PATH" FOOTPRINT_SAMPLES=1 FOOTPRINT_CALLS="$work/calls"

if ! "$scripts/footprint.sh" --ants "$work/bin/ants-node" --ask "reply with ok" >"$work/out" 2>&1; then
    fail "service init and node daemon/ask did not succeed"
fi
printf 'server:init\nnode:daemon\nnode:ask\n' >"$work/expected"
cmp "$work/expected" "$work/calls" || fail "default mode did not use service init and node daemon/ask in order"
grep -q "host connection up, its sense data open" "$work/out" || fail "default mode did not report sense data"

: >"$work/calls"
cp "$work/bin/fixture" "$work/ants-server"
rm "$work/bin/ants-server"
if ! ANTS_SERVER_BIN="$work/ants-server" "$scripts/footprint.sh" --ants "$work/bin/ants-node" >"$work/out" 2>&1; then
    fail "service override did not work"
fi
printf 'server:init\nnode:daemon\n' >"$work/expected"
cmp "$work/expected" "$work/calls" || fail "service override did not use service init and node daemon"

if "$scripts/footprint.sh" --ants "$work/bin/ants-node" >"$work/out" 2>&1; then
    fail "default mode succeeded without a service binary"
fi
grep -q "no ants-server binary at $work/bin/ants-server" "$work/out" || fail "missing service binary was not named"

: >"$work/calls"
if ! "$scripts/footprint.sh" --ants "$work/bin/ants-node" --bare >"$work/out" 2>&1; then
    fail "bare mode did not work without the service binary"
fi
printf 'node:daemon\n' >"$work/expected"
cmp "$work/expected" "$work/calls" || fail "bare mode did not run just the node daemon"
grep -q "no host connection, no sense data" "$work/out" || fail "bare mode did not report no sense data"

echo "test-footprint: ok"
