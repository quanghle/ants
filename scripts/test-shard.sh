#!/bin/sh
# Run shard I of N of the workspace's tests: `scripts/test-shard.sh I/N` (default $ANTHUB_SHARD, else 1/1).
#
# Every test lands in exactly one shard, by a hash of its test binary's target and its name, except for selected slow
# node E2Es when explicitly running three or four shards. A test or binary added later needs no list update.
# Each binary must answer libtest's `--list --format terse` and `--exact`, a
# `harness = false` one too (the e2e binary does), and list a test: one listing none fails every shard, as its tests
# would run in none; so does a built test binary whose cargo JSON line is not parsed. Doc tests run in shard 4 of 4,
# otherwise shard 1, for the workspace or, with `-p PKG` among the arguments, for those packages. A malformed shard exits 2. With `--plan`, prints
# the assignment of every test instead of running it. Arguments after `--` go to `cargo test` building them.
set -eu

cd "$(dirname "$0")/.."
plan=0
if [ "${1:-}" = --plan ]; then
    plan=1
    shift
fi
shard=${1:-${ANTHUB_SHARD:-1/1}}
[ $# -gt 0 ] && shift
[ "${1:-}" = -- ] && shift
case $shard in
[0-9]*/[0-9]*) ;;
*) echo "test-shard: shard must be I/N, got $shard" >&2; exit 2 ;;
esac
case $shard in
*[!0-9/]* | */*/*) echo "test-shard: shard must be I/N, got $shard" >&2; exit 2 ;;
esac
i=${shard%/*}
n=${shard#*/}
if [ "$i" -lt 1 ] || [ "$i" -gt "$n" ]; then
    echo "test-shard: shard $shard out of range" >&2
    exit 2
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Stable across machines: a polynomial hash over the bytes' positions in printable ASCII.
hash_awk='
function h(s,   i, c, x) {
    x = 0
    for (i = 1; i <= length(s); i++) {
        c = index(chars, substr(s, i, 1))
        x = (x * 31 + c) % 1000003
    }
    return x
}
BEGIN {
    chars = ""
    for (c = 32; c < 127; c++) chars = chars sprintf("%c", c)
}'

# The node E2E harness runs its tests serially. In four shards, leave the longest leaf move (3) and milestone (2)
# where hashed; move the direct move (3), worktree scenarios (4) and doc tests (4) off shard 1, which has the most
# pre-E2E tests and the most expensive cold build. With three shards separate the leaf and direct moves and move the
# milestone off shard 3. Other tests and shard counts retain their hash assignment; a single shard runs everything.
assign_awk='{
    shard = h(t "::" $0) % n + 1
    if (t == "ants-node:test:e2e") {
        if (n == 3) {
            if ($0 == "an_ant_moves_between_leaf_machines_and_back") shard = 1
            if ($0 == "ants_move_between_machines_and_back") shard = 2
            if ($0 == "a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart") shard = 2
        } else if (n == 4) {
            if ($0 == "ants_move_between_machines_and_back") shard = 3
            if ($0 == "many_ants_in_worktrees_answer_once_and_clean_up") shard = 4
            if ($0 == "worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest") shard = 4
        }
    }
    print shard, $0
}'

if [ -n "${ANTS_CI_BUILD_PHASE:-}" ]; then
    . scripts/ci-memory.sh
    memory_build "$ANTS_CI_BUILD_PHASE" cargo test --locked --no-run --message-format=json-render-diagnostics "$@" >"$tmp/build.json"
else
    cargo test --locked --no-run --message-format=json-render-diagnostics "$@" >"$tmp/build.json"
fi

# One line per test binary: package directory, target kind, target name, executable. A line of cargo's JSON the
# pattern does not fit (a target with several kinds, reordered fields) is not dropped silently: the parsed lines are
# counted against the test executables cargo reported.
sed -n '/"profile":{[^}]*"test":true}/{
    /"executable":"/!d
    s/.*"manifest_path":"\([^"]*\)\/Cargo.toml".*"target":{"kind":\["\([a-z-]*\)"\][^}]*"name":"\([^"]*\)".*"executable":"\([^"]*\)".*/\1 \2 \3 \4/p
}' "$tmp/build.json" >"$tmp/binaries"
reported=$(grep '"executable":"' "$tmp/build.json" | grep -c '"profile":{[^}]*"test":true}' || true)
parsed=$(wc -l <"$tmp/binaries" | tr -d ' ')
if [ "$reported" -ne "$parsed" ]; then
    echo "test-shard: cargo built $reported test binaries but $parsed were parsed, so some would run in no shard" >&2
    exit 1
fi
[ "$plan" = 1 ] || date -u "+test-shard $shard: tests built at %Y-%m-%dT%H:%M:%SZ"
[ -s "$tmp/binaries" ] || { echo "test-shard: cargo built no test binary" >&2; exit 1; }

# Runs the binary as `cargo test` does, from its package's directory; through cargo, each package's own feature
# resolution would build the dependencies again.
run() {
    (cd "$dir" && CARGO_MANIFEST_DIR=$dir CARGO_PKG_NAME=$pkg "$exe" "$@" </dev/null)
}

status=0
while read -r dir kind name exe; do
    pkg=$(sed -n 's/^name = "\(.*\)"$/\1/p' "$dir/Cargo.toml" | head -n 1)
    target="$pkg:$kind:$name"
    run --list --format terse >"$tmp/list" || {
        echo "test-shard: $target does not list its tests" >&2
        exit 1
    }
    grep -q ': test$' "$tmp/list" || {
        echo "test-shard: $target lists no tests, so no shard would run them" >&2
        exit 1
    }
    sed -n 's/: test$//p' "$tmp/list" |
        awk -v t="$target" -v n="$n" "$hash_awk $assign_awk" >"$tmp/assigned"
    if [ "$plan" = 1 ]; then
        sed "s|^\([0-9]*\) |\1 $target::|" "$tmp/assigned"
        continue
    fi
    awk -v i="$i" '$1 == i { print $2 }' "$tmp/assigned" >"$tmp/mine"
    count=$(wc -l <"$tmp/mine" | tr -d ' ')
    total=$(wc -l <"$tmp/assigned" | tr -d ' ')
    [ "$count" -gt 0 ] || continue
    echo "test-shard $shard: $target, $count of $total tests"
    if [ "$target" = "ants-node:test:e2e" ]; then
        date -u "+test-shard $shard: $target started at %Y-%m-%dT%H:%M:%SZ"
    fi
    # shellcheck disable=SC2046
    run --exact $(cat "$tmp/mine") || status=1
    if [ "$target" = "ants-node:test:e2e" ]; then
        date -u "+test-shard $shard: $target finished at %Y-%m-%dT%H:%M:%SZ"
    fi
done <"$tmp/binaries"

doc_shard=1
[ "$n" -eq 4 ] && doc_shard=4
if [ "$plan" = 0 ] && [ "$i" -eq "$doc_shard" ]; then
    echo "test-shard $shard: doc tests"
    # The whole workspace, unless the arguments select packages: --workspace would override their -p.
    scope=--workspace
    for arg in "$@"; do
        case $arg in
        -p | -p* | --package | --package=* | --workspace | --all) scope= ;;
        esac
    done
    cargo test --locked --doc ${scope:+"$scope"} "$@" || status=1
fi
exit "$status"
