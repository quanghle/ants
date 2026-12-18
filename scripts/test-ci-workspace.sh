#!/usr/bin/env bash
# Tests of scripts/ci-workspace.sh, the persistent workspaces of CI's test shards: a slot keeps its target across runs
# and across changes of Cargo.lock, removes it when the toolchain changes, keeps it while rustc cannot answer, adopts
# a target built before the slot recorded its toolchain, and removes one over ANTS_CI_TARGET_MAX_MB, its ready line
# then giving the size left. Runs in seconds in a throwaway directory, with a
# stand-in rustc, and a stand-in flock where the system has none (the locking is not under test).
set -euo pipefail

script=$(cd "$(dirname "$0")" && pwd)/ci-workspace.sh
work=$(mktemp -d)
failed=
cleanup() {
    if [ -n "$failed" ]; then echo "test-ci-workspace: work directory kept: $work" >&2; else rm -rf "$work"; fi
}
trap cleanup EXIT

fail() {
    failed=1
    printf 'test-ci-workspace: FAIL: %s\n' "$*" >&2
    cat "$work/log" >&2 2>/dev/null || true
    exit 1
}

mkdir -p "$work/bin" "$work/repo/scripts"
printf '#!/bin/sh\ncat "%s/rustc-version"\n' "$work" >"$work/bin/rustc"
command -v flock >/dev/null 2>&1 || printf '#!/bin/sh\nexit 0\n' >"$work/bin/flock"
chmod +x "$work/bin/"*
echo "rustc 1.90.0" >"$work/rustc-version"
export PATH=$work/bin:$PATH ANTS_CI_CACHE=$work/cache ANTS_CI_SLOTS=1
unset ANTS_CI_TARGET_MAX_MB

cp "$script" "$work/repo/scripts/ci-workspace.sh"
echo /target >"$work/repo/.gitignore"
lock() {
    cat >"$work/repo/Cargo.lock" <<EOF
version = 4

[[package]]
name = "ants"
version = "$1"
dependencies = [
 "serde",
]

[[package]]
name = "serde"
version = "$2"
source = "registry+https://github.com/rust-lang/crates.io-index"
EOF
    git -C "$work/repo" add -A
    git -C "$work/repo" -c user.name=t -c user.email=t@t -c commit.gpgsign=false commit -q -m "lock $1 $2"
}
git -C "$work/repo" init -q
lock 0.1.0 1.0.0

# Runs a shard whose command builds target/artifact unless it is there, and records whether it was.
shard() {
    (cd "$work/repo" && scripts/ci-workspace.sh t sh -c \
        'if [ -f target/artifact ]; then echo kept; else echo built; mkdir -p target && echo x >target/artifact; fi' \
        >"$work/out" 2>"$work/log") || fail "the shard failed"
    cat "$work/out"
}
expect() {
    got=$(shard)
    [ "$got" = "$1" ] || fail "$2: expected the target $1, got $got"
}

expect built "a new slot"
expect kept "a second run at the same commit"
lock 0.2.0 1.0.0
expect kept "a version bump of the workspace's own package"
echo "rustc 1.91.0" >"$work/rustc-version"
expect built "a new toolchain"
grep -q "the toolchain changed since the last build" "$work/log" ||
    fail "the log does not say why the target was removed"
expect kept "a second run on the new toolchain"
lock 0.2.0 1.0.1
expect kept "a bump of a package from outside the workspace"

mv "$work/rustc-version" "$work/rustc-version.off"
expect kept "a run where rustc cannot answer"
mv "$work/rustc-version.off" "$work/rustc-version"
expect kept "the next run with the same toolchain"

rm "$work/cache/t-1/target/.ants-ci-rustc"
echo "rustc 1.92.0" >"$work/rustc-version"
expect kept "a target without a record of its toolchain"

dd if=/dev/zero of="$work/cache/t-1/target/big" bs=1024 count=2048 2>/dev/null
export ANTS_CI_TARGET_MAX_MB=1
expect built "a target over the bound"
grep -q "target is 2 MB, over 1 MB" "$work/log" || fail "the log does not give the size removed"
grep -q "ready in .*, target 0 MB of 1 MB" "$work/log" || fail "the ready line does not give the size left"

echo "test-ci-workspace: ok"
