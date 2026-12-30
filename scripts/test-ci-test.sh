#!/usr/bin/env bash
# Tests the Linux shard's bounded build phases, shared host feature and doc-test assignment without running a real build.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
    printf 'test-ci-test: FAIL: %s\n' "$*" >&2
    cat "$work/log" >&2 2>/dev/null || true
    exit 1
}

awk '
    /^\[check\.test\]$/ { test = 1; next }
    /^\[/ { test = 0 }
    test && /^shards = 4$/ { shards = 1 }
    test && /^timeout = "30m"$/ { timeout = 1 }
    END { exit !(shards && timeout) }
' "$scripts/../.anthub/ci.toml" || fail "hosted test must use four shards and keep the 30-minute timeout"

mkdir -p "$work/repo/scripts" "$work/repo/crates/ants" "$work/repo/crates/ants-node" "$work/bin"
cp "$scripts/ci-test.sh" "$scripts/ci-memory.sh" "$scripts/test-shard.sh" "$work/repo/scripts/"
printf 'name = "ants"\n' >"$work/repo/crates/ants/Cargo.toml"
printf 'name = "ants-node"\n' >"$work/repo/crates/ants-node/Cargo.toml"
cat >"$work/repo/scripts/nats-server.sh" <<'EOF'
#!/bin/sh
set -eu
[ "$1" = linux-amd64 ] && mkdir -p "$2"
EOF
cat >"$work/bin/cargo" <<'EOF'
#!/bin/sh
set -eu
[ "$CARGO_PROFILE_TEST_DEBUG" = 0 ] && [ "$CARGO_PROFILE_DEV_DEBUG" = 0 ] &&
    [ "$CARGO_INCREMENTAL" = 0 ] && [ "$ANTS_E2E_SERVICE_HOST" = 1 ] && [ "$ANTS_E2E_SERVICE_BINARY" = 1 ] &&
    [ "$ANTS_DEPENDENCY_GUARD_ALL_TARGETS" = 1 ] ||
    { echo "missing shard Cargo profile or service fixture settings" >&2; exit 1; }
printf '%s\n' "$*" >>"$work/cargo"
sample() {
    phase=$1
    high=$2
    swap_high=$3
    anon_high=$4
    low=$5
    swap_low=$6
    anon_low=$7
    printf '%s\n' "$high" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.current"
    printf '%s\n' "$swap_high" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.swap.current"
    printf 'file 999\ninactive_anon 999\nanon %s\n' "$anon_high" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.stat"
    if [ "$phase" = warmup ]; then
        printf '321 warmup_crate\n' >"$work/process"
    else
        printf '654 ants_daemon\n' >"$work/process"
    fi
    IFS= read -r _ <"$work/ready-$phase"
    printf 'wake\n' >"$work/wake-$phase"
    IFS= read -r _ <"$work/ready-$phase"
    printf '%s\n' "$low" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.current"
    printf '%s\n' "$swap_low" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.swap.current"
    printf 'file 999\ninactive_anon 999\nanon %s\n' "$anon_low" >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.stat"
    printf '100 small_crate\n' >"$work/process"
}
case " $* " in
    " fetch --locked ")
        [ "${FAIL_FETCH:-0}" != 1 ] || exit 24
        [ "${CARGO_BUILD_JOBS:-unset}" = "$ANTS_TEST_FETCH_JOBS" ] ||
            { echo "fetch changed inherited Cargo jobs" >&2; exit 1; }
        exit 0 ;;
    *" --bin ants-node "*)
        [ "${FAIL_WARMUP:-0}" != 1 ] || exit 23
        [ "${ANTS_TEST_MEMORY:-0}" = 0 ] || sample warmup 100 11 41 20 2 4 ;;
    *" --no-run "*)
        [ "${ANTS_TEST_MEMORY:-0}" = 0 ] || sample workspace 200 22 52 30 3 5
        printf '{"manifest_path":"%s/repo/crates/ants/Cargo.toml","target":{"kind":["test"],"name":"suite"},"profile":{"test":true},"executable":"%s/bin/suite"}\n' "$work" "$work"
        if [ "${ANTS_TEST_E2E:-0}" = 1 ]; then
            printf '{"manifest_path":"%s/repo/crates/ants-node/Cargo.toml","target":{"kind":["test"],"name":"e2e"},"profile":{"test":true},"executable":"%s/bin/e2e"}\n' "$work" "$work"
        fi ;;
    *" --doc "*)
        if [ "${ANTS_TEST_MEMORY:-0}" = 1 ]; then
            printf '900\n' >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.current"
            printf '99\n' >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.swap.current"
            printf 'anon 90\n' >"$ANTS_CI_CGROUP_ROOT/runner/job/memory.stat"
        fi ;;
    *) echo "unexpected cargo invocation: $*" >&2; exit 1 ;;
esac
printf '%s\n' "${CARGO_BUILD_JOBS:-unset}" >>"$work/jobs"
EOF
cat >"$work/bin/sleep" <<'EOF'
#!/usr/bin/env bash
if [ "${ANTS_TEST_MEMORY:-0}" = 1 ]; then
    printf 'ready\n' >"$work/ready-$ANTS_CI_MEMORY_PHASE"
    IFS= read -r -t 1 _ <>"$work/wake-$ANTS_CI_MEMORY_PHASE" || :
else
    exec /bin/sleep "$@"
fi
EOF
cat >"$work/bin/ps" <<'EOF'
#!/bin/sh
if [ "${ANTS_TEST_MEMORY:-0}" = 1 ]; then
    if [ -r "$work/process" ]; then
        read -r rss crate <"$work/process"
        printf '1 999 /bin/bash --crate-name ignored\n2 900 /bin/rustc --crate-name invalid.crate\n3 %s /bin/rustc --crate-name %s\n' "$rss" "$crate"
    fi
else
    exit 0
fi
EOF
cat >"$work/bin/suite" <<'EOF'
#!/bin/sh
set -eu
case "$1" in
    --list) printf 'suite::a: test\nsuite::b: test\nsuite::c: test\n' ;;
    --exact)
        [ "$ANTS_DEPENDENCY_GUARD_ALL_TARGETS" = 1 ] || { echo "missing full-target dependency guards" >&2; exit 1; }
        shift; printf '%s\n' "$@" >>"$work/tests" ;;
    *) echo "unexpected suite invocation: $*" >&2; exit 1 ;;
esac
EOF
cat >"$work/bin/e2e" <<'EOF'
#!/bin/sh
set -eu
case "$1" in
    --list) printf '%s\n' 'an_ant_moves_between_leaf_machines_and_back: test' 'ants_move_between_machines_and_back: test' 'a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart: test' 'a_flapping_uplink_loses_no_message: test' 'a_channel_storm_ends_at_the_turn_budget: test' 'files_are_attached_listed_and_saved: test' 'many_ants_in_worktrees_answer_once_and_clean_up: test' 'worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest: test' ;;
    --exact) shift; printf '%s\n' "$@" >>"$work/e2e-tests" ;;
    *) echo "unexpected e2e invocation: $*" >&2; exit 1 ;;
esac
EOF
chmod +x "$work/repo/scripts/"* "$work/bin/"*
export work PATH="$work/bin:$PATH" ANTS_CI_CGROUP_ROOT="$work/missing"
export ANTS_TEST_FETCH_JOBS="${CARGO_BUILD_JOBS:-unset}"

for shard in 1/4 2/4 3/4 4/4; do
    : >"$work/cargo"
    : >"$work/jobs"
    (cd "$work/repo" && ANTHUB_SHARD=$shard scripts/ci-test.sh >"$work/out" 2>"$work/log") ||
        fail "$shard exited nonzero"
    [ "$(sed -n '1p' "$work/cargo")" = "fetch --locked" ] ||
        fail "$shard did not fetch all targets before building"
    grep -q "^test --locked --no-run --workspace --bin ants-node --test api --test host_cli --features ants-server/host$" "$work/cargo" ||
        fail "$shard did not warm the daemon, protocol and service dependencies with the host feature"
    grep -q "^test --locked --no-run --message-format=json-render-diagnostics --features ants-server/host$" "$work/cargo" ||
        fail "$shard did not build the whole workspace once with the host feature"
    [ "$(sed -n '2p' "$work/cargo")" = "test --locked --no-run --workspace --bin ants-node --test api --test host_cli --features ants-server/host" ] ||
        fail "$shard did not warm the shared build before the workspace build"
    [ "$(sed -n '3p' "$work/cargo")" = "test --locked --no-run --message-format=json-render-diagnostics --features ants-server/host" ] ||
        fail "$shard did not build the workspace after warming it"
    [ "$(sed -n '1,2p' "$work/jobs")" = "$(printf '3\n1')" ] ||
        fail "$shard did not use 3 jobs for the warmup and 1 for the workspace build"
    if [ "$shard" = 4/4 ]; then
        grep -q "^test --locked --doc --workspace --features ants-server/host$" "$work/cargo" ||
            fail "$shard did not run workspace doc tests with the host feature"
        [ "$(wc -l <"$work/cargo")" -eq 4 ] || fail "$shard built or tested again"
        [ "$(sed -n '3p' "$work/jobs")" = 1 ] || fail "$shard did not serialize the doc build"
    else
        [ "$(wc -l <"$work/cargo")" -eq 3 ] || fail "$shard built or tested again"
    fi
    grep -q "Linux test check $shard: build warmup (3 jobs) started" "$work/out" ||
        fail "$shard did not report the warmup"
    grep -q "Linux test check $shard: workspace build (1 job) started" "$work/out" ||
        fail "$shard did not report the workspace build"
    grep -q "Linux test check $shard finished" "$work/out" || fail "$shard did not finish"
    grep -q 'warmup build peak memory.current=unavailable memory.swap.current=unavailable memory.stat.anon=unavailable rustc.rss_kb=unavailable rustc.crate=unavailable' "$work/log" ||
        fail "$shard did not report unavailable warmup memory"
    grep -q 'workspace build peak memory.current=unavailable memory.swap.current=unavailable memory.stat.anon=unavailable rustc.rss_kb=unavailable rustc.crate=unavailable' "$work/log" ||
        fail "$shard did not report unavailable workspace memory"
done

[ "$(wc -l <"$work/tests")" -eq 3 ] || fail "not exactly three tests ran"
for test in suite::a suite::b suite::c; do
    [ "$(grep -c "^$test$" "$work/tests")" -eq 1 ] || fail "$test did not run exactly once"
done

for shard in 1/3 2/3 3/3; do
    (cd "$work/repo" && CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
        ANTS_E2E_SERVICE_HOST=1 ANTS_E2E_SERVICE_BINARY=1 ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1 \
        scripts/test-shard.sh --plan "$shard" -- --features ants-server/host >"$work/plan-${shard%/*}") ||
        fail "$shard did not plan"
done
cp "$work/plan-1" "$work/plan"
cmp -s "$work/plan" "$work/plan-2" && cmp -s "$work/plan" "$work/plan-3" ||
    fail "shard plans disagreed"
[ "$(wc -l <"$work/plan")" -eq 3 ] || fail "plan did not assign exactly three tests"
for test in suite::a suite::b suite::c; do
    [ "$(grep -c "::$test$" "$work/plan")" -eq 1 ] || fail "plan did not assign $test exactly once"
done

mkdir -p "$work/cgroup/runner/job"
printf '0::/runner/job\n' >"$work/cgroup-list"
printf '10\n' >"$work/cgroup/runner/job/memory.current"
printf '1\n' >"$work/cgroup/runner/job/memory.swap.current"
printf 'file 999\ninactive_anon 999\nanon 8\n' >"$work/cgroup/runner/job/memory.stat"
for phase in warmup workspace; do
    mkfifo "$work/ready-$phase" "$work/wake-$phase"
done
(cd "$work/repo" && ANTHUB_SHARD=1/3 ANTS_TEST_MEMORY=1 ANTS_CI_CGROUP_ROOT=$work/cgroup \
    ANTS_CI_CGROUP_FILE=$work/cgroup-list ANTS_CI_MEMORY_PROCESS_SAMPLES=1 ANTS_CI_MEMORY_REPORT_SAMPLES=2 \
    scripts/ci-test.sh >"$work/out" 2>"$work/log") ||
    fail "sampled shard failed"
grep -q 'warmup build peak memory.current=100 memory.swap.current=11 memory.stat.anon=41 rustc.rss_kb=321 rustc.crate=warmup_crate' "$work/log" ||
    fail "the warmup did not sample an intermediate peak"
grep -q 'workspace build peak memory.current=200 memory.swap.current=22 memory.stat.anon=52 rustc.rss_kb=654 rustc.crate=ants_daemon' "$work/log" ||
    fail "the workspace build did not sample an intermediate peak separately from the warmup"
grep -q 'warmup build progress peak memory.current=100 memory.swap.current=11 memory.stat.anon=41 rustc.rss_kb=321 rustc.crate=warmup_crate' "$work/log" ||
    fail "the warmup did not log progress before finishing"
grep -q 'workspace build progress peak memory.current=200 memory.swap.current=22 memory.stat.anon=52 rustc.rss_kb=654 rustc.crate=ants_daemon' "$work/log" ||
    fail "the workspace did not log progress before finishing"
if grep -q 'peak memory.current=900' "$work/log"; then fail "doc tests were sampled as part of the workspace build"; fi
if grep -q 'memory.stat.anon=90' "$work/log"; then fail "doc tests changed the anonymous memory peak"; fi

printf 'inactive_anon 99\nanon invalid\n' >"$work/cgroup/runner/job/memory.stat"
(cd "$work/repo" && ANTHUB_SHARD=2/3 ANTS_CI_CGROUP_ROOT=$work/cgroup \
    ANTS_CI_CGROUP_FILE=$work/cgroup-list scripts/ci-test.sh >"$work/out" 2>"$work/log") ||
    fail "a shard with missing anonymous memory failed"
grep -q 'memory.stat.anon=unavailable' "$work/log" || fail "missing anonymous memory was not reported"

: >"$work/cargo"
if (cd "$work/repo" && ANTHUB_SHARD=2/3 FAIL_FETCH=1 scripts/ci-test.sh >"$work/out" 2>"$work/log"); then
    fail "a failed fetch was reported as successful"
else
    [ "$?" -eq 24 ] || fail "a failed fetch did not preserve its status"
fi
[ "$(wc -l <"$work/cargo")" -eq 1 ] || fail "the warmup ran after a failed fetch"
if grep -q 'build warmup (3 jobs) started' "$work/out"; then fail "a failed fetch started the warmup"; fi

: >"$work/cargo"
if (cd "$work/repo" && ANTHUB_SHARD=2/3 FAIL_WARMUP=1 scripts/ci-test.sh >"$work/out" 2>"$work/log"); then
    fail "a failed warmup was reported as successful"
else
    [ "$?" -eq 23 ] || fail "a failed warmup did not preserve its status"
fi
[ "$(wc -l <"$work/cargo")" -eq 2 ] || fail "the workspace ran after a failed warmup"
[ "$(sed -n '1p' "$work/cargo")" = "fetch --locked" ] || fail "all targets were not fetched before the warmup"
if grep -q 'workspace build (1 job) started' "$work/out"; then fail "a failed warmup started the workspace build"; fi

for shard in 1/3 2/3 3/3 1/4 2/4 3/4 4/4 1/1; do
    : >"$work/e2e-tests"
    (cd "$work/repo" && ANTS_TEST_E2E=1 ANTHUB_SHARD=$shard scripts/ci-test.sh >"$work/out" 2>"$work/log") ||
        fail "$shard e2e exited nonzero"
    if [ "$shard" = 1/3 ]; then
        grep -qx 'an_ant_moves_between_leaf_machines_and_back' "$work/e2e-tests" || fail "leaf move was not assigned to shard 1"
        if grep -q 'ants_move_between_machines_and_back' "$work/e2e-tests"; then fail "direct move shared shard 1 with the leaf move"; fi
    elif [ "$shard" = 2/3 ]; then
        grep -qx 'a_flapping_uplink_loses_no_message' "$work/e2e-tests" || fail "the unrelated e2e lost its hash assignment"
        grep -qx 'ants_move_between_machines_and_back' "$work/e2e-tests" || fail "direct move was not assigned to shard 2"
        grep -qx 'a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart' "$work/e2e-tests" || fail "shared milestone was not assigned to shard 2"
        [ "$(wc -l <"$work/e2e-tests")" -eq 4 ] || fail "unexpected e2e shared shard 2"
    elif [ "$shard" = 3/3 ]; then
        grep -qx 'a_channel_storm_ends_at_the_turn_budget' "$work/e2e-tests" || fail "the storm e2e lost its hash assignment"
        [ "$(wc -l <"$work/e2e-tests")" -eq 2 ] || fail "a reassigned e2e still shared shard 3"
    elif [ "$shard" = 1/4 ]; then
        grep -qx 'files_are_attached_listed_and_saved' "$work/e2e-tests" || fail "unrelated e2e lost its four-shard hash"
        if grep -q 'ants_move_between_machines_and_back' "$work/e2e-tests"; then fail "direct move still shares cold shard 1"; fi
        [ "$(wc -l <"$work/e2e-tests")" -eq 1 ] || fail "unexpected e2e shared shard 1 of 4"
    elif [ "$shard" = 2/4 ]; then
        grep -qx 'a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart' "$work/e2e-tests" || fail "milestone lost its four-shard hash"
        [ "$(wc -l <"$work/e2e-tests")" -eq 1 ] || fail "unexpected e2e shared shard 2 of 4"
    elif [ "$shard" = 3/4 ]; then
        grep -qx 'an_ant_moves_between_leaf_machines_and_back' "$work/e2e-tests" || fail "leaf move lost its four-shard hash"
        grep -qx 'ants_move_between_machines_and_back' "$work/e2e-tests" || fail "direct move did not leave cold shard 1"
        [ "$(wc -l <"$work/e2e-tests")" -eq 2 ] || fail "unexpected e2e shared shard 3 of 4"
    elif [ "$shard" = 4/4 ]; then
        grep -qx 'a_flapping_uplink_loses_no_message' "$work/e2e-tests" || fail "flapping uplink lost its four-shard hash"
        grep -qx 'a_channel_storm_ends_at_the_turn_budget' "$work/e2e-tests" || fail "storm lost its four-shard hash"
        grep -qx 'many_ants_in_worktrees_answer_once_and_clean_up' "$work/e2e-tests" || fail "many worktrees did not leave cold shard 1"
        grep -qx 'worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest' "$work/e2e-tests" || fail "worktree cleanup did not leave cold shard 1"
        [ "$(wc -l <"$work/e2e-tests")" -eq 4 ] || fail "unexpected e2e shared shard 4 of 4"
    else
        [ "$(wc -l <"$work/e2e-tests")" -eq 8 ] || fail "a single shard did not run all e2e tests"
    fi
    grep -q "test-shard $shard: ants-node:test:e2e started at" "$work/out" || fail "$shard did not timestamp e2e start"
    grep -q "test-shard $shard: ants-node:test:e2e finished at" "$work/out" || fail "$shard did not timestamp e2e finish"
done

for shard in 1/3 2/3 3/3 1/4 2/4 3/4 4/4 1/2 2/2 1/1; do
    (cd "$work/repo" && ANTS_TEST_E2E=1 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 \
        CARGO_INCREMENTAL=0 ANTS_E2E_SERVICE_HOST=1 ANTS_E2E_SERVICE_BINARY=1 ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1 \
        scripts/test-shard.sh --plan "$shard" >"$work/plan" 2>"$work/log") ||
        fail "$shard e2e plan exited nonzero"
    if [ "$shard" = 1/3 ]; then
        grep -qx '1 ants-node:test:e2e::an_ant_moves_between_leaf_machines_and_back' "$work/plan" || fail "leaf move plan was wrong"
    elif [ "$shard" = 2/3 ]; then
        grep -qx '2 ants-node:test:e2e::ants_move_between_machines_and_back' "$work/plan" || fail "direct move plan was wrong"
        grep -qx '2 ants-node:test:e2e::a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart' "$work/plan" || fail "shared milestone plan was wrong"
    elif [ "$shard" = 3/3 ]; then
        grep -qx '3 ants-node:test:e2e::a_channel_storm_ends_at_the_turn_budget' "$work/plan" || fail "storm e2e plan was wrong"
    elif [ "$shard" = 1/4 ]; then
        grep -qx '1 ants-node:test:e2e::files_are_attached_listed_and_saved' "$work/plan" || fail "unrelated four-shard plan was wrong"
        grep -qx '3 ants-node:test:e2e::ants_move_between_machines_and_back' "$work/plan" || fail "direct move four-shard plan was wrong"
    elif [ "$shard" = 2/4 ]; then
        grep -qx '2 ants-node:test:e2e::a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart' "$work/plan" || fail "milestone four-shard plan was wrong"
    elif [ "$shard" = 3/4 ]; then
        grep -qx '3 ants-node:test:e2e::an_ant_moves_between_leaf_machines_and_back' "$work/plan" || fail "leaf move four-shard plan was wrong"
    elif [ "$shard" = 4/4 ]; then
        grep -qx '4 ants-node:test:e2e::a_channel_storm_ends_at_the_turn_budget' "$work/plan" || fail "storm four-shard plan was wrong"
        grep -qx '4 ants-node:test:e2e::many_ants_in_worktrees_answer_once_and_clean_up' "$work/plan" || fail "many worktrees four-shard plan was wrong"
        grep -qx '4 ants-node:test:e2e::worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest' "$work/plan" || fail "worktree cleanup four-shard plan was wrong"
    elif [ "$shard" = 1/2 ]; then
        grep -qx '1 ants-node:test:e2e::an_ant_moves_between_leaf_machines_and_back' "$work/plan" || fail "the leaf move did not retain its two-shard hash"
        grep -qx '1 ants-node:test:e2e::ants_move_between_machines_and_back' "$work/plan" || fail "the direct move did not retain its two-shard hash"
    elif [ "$shard" = 2/2 ]; then
        grep -qx '2 ants-node:test:e2e::a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart' "$work/plan" || fail "the shared milestone did not retain its two-shard hash"
    fi
done

mkdir -p "$work/guard-bin" "$work/guard-repo/scripts"
cp "$scripts/test-dependency-guard.sh" "$work/guard-repo/scripts/"
cat >"$work/guard-bin/cargo" <<'EOF'
#!/bin/sh
set -eu
case "$1" in
    -vV) printf 'host: fixture-host\n' ;;
    fetch)
        [ "$2" = --locked ] && [ "$3" = --target ] && [ "$4" = fixture-host ]
        [ "${CARGO_HOME%/cargo}" = "${CARGO_TARGET_DIR%/target}" ]
        mkdir -p "$CARGO_HOME/registry/src/index"
        printf '%s\n' "$CARGO_TARGET_DIR" >"$GUARD_TARGET"
        if [ "${ANTS_TEST_GUARD_ANDROID:-0}" = 1 ]; then
            mkdir -p "$CARGO_HOME/registry/src/index/android_system_properties-0.1.7"
        fi
        printf 'fetch\n' >>"$GUARD_EVENTS" ;;
    test)
        [ "$*" = "test --locked --offline -p ants --test dependencies" ]
        [ "${ANTS_DEPENDENCY_GUARD_ALL_TARGETS+x}" != x ]
        printf 'test\n' >>"$GUARD_EVENTS" ;;
    *) echo "unexpected cargo invocation: $*" >&2; exit 1 ;;
esac
EOF
chmod +x "$work/guard-bin/cargo"
: >"$work/guard-events"
(cd "$work/guard-repo" && PATH="$work/guard-bin:$PATH" ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1 \
    GUARD_EVENTS="$work/guard-events" GUARD_TARGET="$work/guard-target" \
    scripts/test-dependency-guard.sh >"$work/out" 2>"$work/log") || fail "host-only guard failed"
[ "$(cat "$work/guard-events")" = "$(printf 'fetch\ntest')" ] || fail "host-only guard did not fetch before testing offline"
target=$(cat "$work/guard-target")
[ ! -e "$target" ] || fail "host-only guard left its separate build target behind"
: >"$work/guard-events"
if (cd "$work/guard-repo" && PATH="$work/guard-bin:$PATH" ANTS_TEST_GUARD_ANDROID=1 \
    GUARD_EVENTS="$work/guard-events" GUARD_TARGET="$work/guard-target" \
    scripts/test-dependency-guard.sh >"$work/out" 2>"$work/log"); then
    fail "host-only guard accepted a cached Android package"
fi
grep -q 'host-only cargo fetch downloaded android_system_properties' "$work/log" ||
    fail "host-only guard did not report the Android package"
[ "$(cat "$work/guard-events")" = fetch ] || fail "host-only guard tested with an Android package cached"

echo "test-ci-test: ok"
