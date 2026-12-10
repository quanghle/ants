#!/bin/sh
# Run shard I of N of the workspace's tests: `scripts/test-shard.sh I/N` (default $ANTHUB_SHARD, else 1/1).
#
# Every test lands in exactly one shard, by a hash of its test binary's target and its name, so a test or binary added
# later is sharded with no list to update. A binary without libtest (`harness = false` in a Cargo.toml) cannot list
# its tests and goes whole to the shard of its target's hash. Doc tests run in shard 1. With `--plan`, prints the
# assignment of every test instead of running it. Arguments after `--` go to `cargo test` building them.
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
i=${shard%/*}
n=${shard#*/}
case "$i/$n" in
*[!0-9/]* | /* | */) echo "test-shard: shard must be I/N, got $shard" >&2; exit 2 ;;
esac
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

# Targets built without libtest, as package:name.
for manifest in crates/*/Cargo.toml; do
    pkg=$(sed -n 's/^name = "\(.*\)"$/\1/p' "$manifest" | head -n 1)
    awk -v pkg="$pkg" '
        /^\[/ { name = "" }
        /^name *= *"/ { split($0, a, "\""); name = a[2] }
        /^harness *= *false/ && name != "" { print pkg ":" name }
    ' "$manifest"
done >"$tmp/no-harness"

cargo test --locked --no-run --message-format=json "$@" >"$tmp/build.json"

# One line per test binary: package directory, target kind, target name, executable.
sed -n '/"test":true},"features"/{
    /"executable":"/!d
    s/.*"manifest_path":"\([^"]*\)\/Cargo.toml".*"target":{"kind":\["\([a-z-]*\)"\][^}]*"name":"\([^"]*\)".*"executable":"\([^"]*\)".*/\1 \2 \3 \4/p
}' "$tmp/build.json" >"$tmp/binaries"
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
    if grep -qx "$pkg:$name" "$tmp/no-harness"; then
        mine=$(echo "$target" | awk -v n="$n" "$hash_awk"' { print h($0) % n + 1 }')
        [ "$plan" = 1 ] && { echo "$mine $target (whole)"; continue; }
        [ "$mine" = "$i" ] || continue
        echo "test-shard $shard: $target (whole)"
        run || status=1
        continue
    fi
    run --list --format terse >"$tmp/list" || {
        echo "test-shard: $target does not list its tests" >&2
        exit 1
    }
    sed -n 's/: test$//p' "$tmp/list" |
        awk -v t="$target" -v n="$n" "$hash_awk"' { print h(t "::" $0) % n + 1, $0 }' >"$tmp/assigned"
    if [ "$plan" = 1 ]; then
        sed "s|^\([0-9]*\) |\1 $target::|" "$tmp/assigned"
        continue
    fi
    awk -v i="$i" '$1 == i { print $2 }' "$tmp/assigned" >"$tmp/mine"
    count=$(wc -l <"$tmp/mine" | tr -d ' ')
    total=$(wc -l <"$tmp/assigned" | tr -d ' ')
    [ "$count" -gt 0 ] || continue
    echo "test-shard $shard: $target, $count of $total tests"
    # shellcheck disable=SC2046
    run --exact $(cat "$tmp/mine") || status=1
done <"$tmp/binaries"

if [ "$plan" = 0 ] && [ "$i" = 1 ]; then
    echo "test-shard $shard: doc tests"
    cargo test --locked --doc --workspace "$@" || status=1
fi
exit "$status"
