#!/usr/bin/env bash
# Tests shared host builds, debug-free Cargo profiles and doc tests in shard 1 only.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
    printf 'test-ci-test: FAIL: %s\n' "$*" >&2
    cat "$work/log" >&2 2>/dev/null || true
    exit 1
}

mkdir -p "$work/repo/scripts" "$work/repo/crates/ants" "$work/bin"
cp "$scripts/ci-test.sh" "$scripts/test-shard.sh" "$work/repo/scripts/"
printf 'name = "ants"\n' >"$work/repo/crates/ants/Cargo.toml"
cat >"$work/repo/scripts/nats-server.sh" <<'EOF'
#!/bin/sh
set -eu
[ "$1" = linux-amd64 ] && mkdir -p "$2"
EOF
cat >"$work/bin/cargo" <<'EOF'
#!/bin/sh
set -eu
[ "$CARGO_PROFILE_TEST_DEBUG" = 0 ] && [ "$CARGO_PROFILE_DEV_DEBUG" = 0 ] &&
    [ "$CARGO_INCREMENTAL" = 0 ] && [ "$ANTS_E2E_SERVICE_HOST" = 1 ] ||
    { echo "missing shard Cargo profile or service fixture settings" >&2; exit 1; }
printf '%s\n' "$*" >>"$work/cargo"
case " $* " in
    *" --no-run "*) printf '{"manifest_path":"%s/repo/crates/ants/Cargo.toml","target":{"kind":["test"],"name":"suite"},"profile":{"test":true},"executable":"%s/bin/suite"}\n' "$work" "$work" ;;
    *" --doc "*) ;;
    *) echo "unexpected cargo invocation: $*" >&2; exit 1 ;;
esac
EOF
cat >"$work/bin/suite" <<'EOF'
#!/bin/sh
set -eu
case "$1" in
    --list) printf 'suite::a: test\nsuite::b: test\nsuite::c: test\n' ;;
    --exact) shift; printf '%s\n' "$@" >>"$work/tests" ;;
    *) echo "unexpected suite invocation: $*" >&2; exit 1 ;;
esac
EOF
chmod +x "$work/repo/scripts/"* "$work/bin/"*
export work PATH="$work/bin:$PATH"

for shard in 1/3 2/3 3/3; do
    : >"$work/cargo"
    (cd "$work/repo" && ANTHUB_SHARD=$shard scripts/ci-test.sh >"$work/out" 2>"$work/log") ||
        fail "$shard exited nonzero"
    grep -q "^test --locked --no-run --message-format=json-render-diagnostics --features ants-server/host$" "$work/cargo" ||
        fail "$shard did not build once with the host feature"
    if [ "$shard" = 1/3 ]; then
        grep -q "^test --locked --doc --workspace --features ants-server/host$" "$work/cargo" ||
            fail "$shard did not run workspace doc tests with the host feature"
        [ "$(wc -l <"$work/cargo")" -eq 2 ] || fail "$shard built or tested again"
    else
        [ "$(wc -l <"$work/cargo")" -eq 1 ] || fail "$shard built or tested again"
    fi
    grep -q "Linux test check $shard finished" "$work/out" || fail "$shard did not finish"
done

[ "$(wc -l <"$work/tests")" -eq 3 ] || fail "not exactly three tests ran"
for test in suite::a suite::b suite::c; do
    [ "$(grep -c "^$test$" "$work/tests")" -eq 1 ] || fail "$test did not run exactly once"
done
echo "test-ci-test: ok"
