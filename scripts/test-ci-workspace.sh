#!/usr/bin/env bash
# Tests of scripts/ci-workspace.sh, the persistent workspaces of CI's test shards: a slot keeps its target across runs
# and across changes of Cargo.lock, removes it when the toolchain changes, keeps it while rustc cannot answer, adopts
# a target built before the slot recorded its toolchain, and removes one over ANTS_CI_TARGET_MAX_MB, its ready line
# then giving the size left; without an override a target up to 8 GiB is retained when 8 GiB is free, but not when
# disk is low; commands report cgroup v2 memory and the OOM
# counter change, without changing status.
# Runs in seconds in a throwaway directory, with a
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
cat >"$work/bin/df" <<'EOF'
#!/bin/sh
if [ -r "$work/free" ]; then
    read -r free <"$work/free"
    printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\nnone 1 1 %s 1 /cache\n' "$((free * 1024))"
else
    exec /bin/df "$@"
fi
EOF
chmod +x "$work/bin/"*
echo "rustc 1.90.0" >"$work/rustc-version"
printf '12000\n' >"$work/free"
export work PATH=$work/bin:$PATH ANTS_CI_CACHE=$work/cache ANTS_CI_SLOTS=1
unset ANTS_CI_TARGET_MAX_MB

cp "$script" "$work/repo/scripts/ci-workspace.sh"
cp "$(dirname "$script")/ci-memory.sh" "$work/repo/scripts/ci-memory.sh"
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

# The disk fixture is in MB; a small stand-in for the target size is enough to exercise the real threshold.
cat >"$work/bin/du" <<'EOF'
#!/bin/sh
if [ -r "$work/used" ]; then
    read -r used <"$work/used"
    printf '%s\t%s\n' "$((used * 1024))" "$2"
else
    exec /usr/bin/du "$@"
fi
EOF
chmod +x "$work/bin/du"
printf '6800\n' >"$work/used"
printf '12000\n' >"$work/free"
expect kept "a 6.8 GiB target on a runner with headroom"
grep -q 'retaining target 6800 MB above 6144 MB with 12000 MB free' "$work/log" ||
    fail "a normal full target was not retained with disk headroom"
grep -q 'target 6800 MB of 8192 MB' "$work/log" || fail "the raised cap was not reported"
printf '8192\n' >"$work/free"
expect kept "a target at the headroom boundary"
printf '12000\n' >"$work/free"
echo "rustc 1.93.0" >"$work/rustc-version"
expect built "a toolchain change still removes a large target with disk headroom"
grep -q 'the toolchain changed since the last build' "$work/log" ||
    fail "disk headroom hid a toolchain change"
printf '8191\n' >"$work/free"
expect built "a 6.8 GiB target without headroom"
grep -q 'target is 6800 MB, over 6144 MB (only 8191 MB free, needs 8192 MB)' "$work/log" ||
    fail "low disk did not explain the eviction"
printf '6144\n' >"$work/used"
expect kept "a target at the base cap without disk headroom"
printf '12000\n' >"$work/free"
printf '8192\n' >"$work/used"
expect kept "a target at the raised cap"
printf '8193\n' >"$work/used"
expect built "a target above the raised cap even with disk headroom"
grep -q 'target is 8193 MB, over 8192 MB' "$work/log" || fail "the raised cap did not evict an oversized target"
printf '6800\n' >"$work/used"
export ANTS_CI_TARGET_MAX_MB=6144
expect built "an explicit cap remains strict even with disk headroom"
unset ANTS_CI_TARGET_MAX_MB
rm "$work/used"

rm "$work/cache/t-1/target/.ants-ci-rustc"
echo "rustc 1.92.0" >"$work/rustc-version"
expect kept "a target without a record of its toolchain"

dd if=/dev/zero of="$work/cache/t-1/target/big" bs=1024 count=2048 2>/dev/null
export ANTS_CI_TARGET_MAX_MB=1
expect built "a target over the bound"
grep -q "target is 2 MB, over 1 MB" "$work/log" || fail "the log does not give the size removed"
grep -q "ready in .*, target 0 MB of 1 MB" "$work/log" || fail "the ready line does not give the size left"

unset ANTS_CI_TARGET_MAX_MB
expect kept "a target below the default bound"
grep -q 'target 0 MB of 8192 MB' "$work/log" || fail "the default headroom bound was not reported"

export ANTS_CI_CGROUP_ROOT=$work/cgroup ANTS_CI_CGROUP_FILE=$work/cgroup-list
mkdir -p "$work/cgroup/runner/job"
printf '0::/runner/job\n' >"$work/cgroup-list"
for key in current peak max high swap.current swap.max; do
    case $key in
    max | swap.max) value=max ;;
    *) value=42 ;;
    esac
    printf '%s\n' "$value" >"$work/cgroup/runner/job/memory.$key"
done
printf 'oom 0\noom_kill 0\n' >"$work/cgroup/runner/job/memory.events"
printf 'oom 9\noom_kill 9\n' >"$work/cgroup/memory.events"
if (cd "$work/repo" && scripts/ci-workspace.sh t sh -c \
    'printf "oom 1\noom_kill 1\n" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.events"; exit 137' \
    >"$work/out" 2>"$work/log"); then
    fail "a failed command was reported as successful"
else
    [ "$?" -eq 137 ] || fail "the command's failure status changed"
fi
grep -q 'cgroup v2 memory at .*/runner/job: memory.current=42 memory.peak=42 memory.max=max memory.high=42 memory.swap.current=42 memory.swap.max=max memory.events.before=oom=0,oom_kill=0 memory.events.after=oom=1,oom_kill=1' "$work/log" ||
    fail "the command's cgroup memory and OOM counter change were not reported"

if (cd "$work/repo" && scripts/ci-workspace.sh t sh -c \
    'printf "64\n" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.current"' >"$work/out" 2>"$work/log"); then
    grep -q 'cgroup v2 memory at .*/runner/job: memory.current=64 memory.peak=42' "$work/log" ||
        fail "a successful command did not report current and peak cgroup memory"
    grep -q 'memory.current.before=42' "$work/log" || fail "a successful command did not report initial memory"
    printf '42\n' >"$work/cgroup/runner/job/memory.current"
else
    fail "a successful command was reported as failed"
fi

printf '0::/../../outside\n' >"$work/cgroup-list"
if (cd "$work/repo" && scripts/ci-workspace.sh t sh -c 'exit 3' >"$work/out" 2>"$work/log"); then
    fail "a failed command was reported as successful without a job cgroup"
else
    [ "$?" -eq 3 ] || fail "the command's failure status changed without a job cgroup"
fi
grep -q 'cgroup v2 memory at .*/cgroup: memory.events.before=oom=9,oom_kill=9 memory.events.after=oom=9,oom_kill=9' "$work/log" ||
    fail "an unsafe cgroup did not fall back to the mounted root"

printf '0::/missing\n' >"$work/cgroup-list"
rm "$work/cgroup/memory.events"
if (cd "$work/repo" && scripts/ci-workspace.sh t sh -c 'exit 3' >"$work/out" 2>"$work/log"); then
    fail "a failed command was reported as successful without memory counters"
else
    [ "$?" -eq 3 ] || fail "the command's failure status changed without memory counters"
fi
grep -q 'memory.events.before=unavailable memory.events.after=unavailable' "$work/log" ||
    fail "missing memory counters were not reported as unavailable"

export ANTS_CI_CGROUP_ROOT=$work/missing
if (cd "$work/repo" && scripts/ci-workspace.sh t sh -c 'exit 3' >"$work/out" 2>"$work/log"); then
    fail "a failed command was reported as successful without cgroup v2"
else
    [ "$?" -eq 3 ] || fail "the command's failure status changed without cgroup v2"
fi
grep -q 'cgroup v2 memory unavailable' "$work/log" || fail "an absent cgroup was not reported"

echo "test-ci-workspace: ok"
