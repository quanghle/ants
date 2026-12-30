#!/bin/sh
# Run a command of a CI check in a persistent workspace of the runner, so that its build starts from the previous run's
# instead of from nothing: `scripts/ci-workspace.sh NAME COMMAND [ARG...]`, with the command run from the root of the
# workspace.
#
# A CI checkout is new for each job at a path of its own, which the tests compile into their binaries (the
# CARGO_MANIFEST_DIR of their package), so a build cannot be shared between checkouts, only kept in one place. The
# workspace is a git clone under $ANTS_CI_CACHE (default ~/.cache/ants-ci), one of up to $ANTS_CI_SLOTS (default 3) slots
# named NAME-1, NAME-2, …, the first one no other job holds: a job takes it with flock, moves it to the commit of the
# checkout that runs it, which rewrites only the files that differ from the slot's last commit, and so rebuilds only the
# crates that changed or depend on one that did. Its target directory is removed first when it is above
# $ANTS_CI_TARGET_MAX_MB, or when the toolchain (`rustc -vV`) changed since its last build, which would rebuild
# everything beside the old artifacts. By default the cap is 6144 MB, raised to 8192 MB when at least 8192 MB is
# free; an explicit cap is always strict. The log reports its size before and after the command, and the space left
# on the cache's file system. Linux cgroup v2 memory limits, usage and OOM counters are reported when available,
# including for successful commands; failures report missing counters too.
#
# Where this cannot be done (no flock or git, an unwritable cache, no free slot) the command runs in the checkout as it
# is, as it would without this script.
set -u

. "$(dirname "$0")/ci-memory.sh"

[ $# -ge 2 ] || { echo "usage: scripts/ci-workspace.sh NAME COMMAND [ARG...]" >&2; exit 2; }
name=$1
shift
case $name in
*[!a-z0-9-]* | '') echo "ci-workspace: NAME is lower-case letters, digits and dashes, got '$name'" >&2; exit 2 ;;
esac

root=$(cd "$(dirname "$0")/.." && pwd)
cache=${ANTS_CI_CACHE:-${HOME:-/nonexistent}/.cache/ants-ci}
slots=${ANTS_CI_SLOTS:-3}
max_mb=${ANTS_CI_TARGET_MAX_MB:-6144}
base_max_mb=6144
headroom_mb=8192

fall_back() {
    reason=$1
    shift
    echo "ci-workspace: $reason: running in the checkout $root" >&2
    cd "$root" && exec "$@"
}

command -v flock >/dev/null 2>&1 || fall_back "no flock" "$@"
command -v git >/dev/null 2>&1 || fall_back "no git" "$@"
sha=$(git -C "$root" rev-parse HEAD 2>/dev/null) || fall_back "the checkout is no git repository" "$@"
mkdir -p "$cache" 2>/dev/null && [ -w "$cache" ] || fall_back "$cache is not writable" "$@"

slot=
k=1
while [ "$k" -le "$slots" ]; do
    exec 9>"$cache/$name-$k.lock"
    if flock -n 9; then
        slot=$k
        break
    fi
    k=$((k + 1))
done
[ -n "$slot" ] || fall_back "all $slots slots of $name are taken" "$@"

dir=$cache/$name-$slot
start=$(date +%s)
prev=none
if [ -d "$dir/.git" ]; then
    prev=$(git -C "$dir" rev-parse --short HEAD 2>/dev/null || echo none)
else
    mkdir -p "$dir" && git -C "$dir" init -q || fall_back "cannot create the workspace $dir" "$@"
fi
if ! {
    git -C "$dir" fetch -q --no-tags "$root" "$sha" &&
        git -C "$dir" checkout -q -f --detach FETCH_HEAD &&
        git -C "$dir" clean -q -f -d
}; then
    echo "ci-workspace: the workspace $dir does not take $sha, starting it again" >&2
    rm -rf "$dir" && mkdir -p "$dir" && git -C "$dir" init -q &&
        git -C "$dir" fetch -q --no-tags "$root" "$sha" &&
        git -C "$dir" checkout -q -f --detach FETCH_HEAD || fall_back "cannot fill the workspace $dir" "$@"
    prev=none
fi
target_mb() {
    if [ -d "$dir/target" ]; then echo $(($(du -sk "$dir/target" | cut -f 1) / 1024)); else echo 0; fi
}
free_mb() {
    df -Pk "$cache" | awk 'NR == 2 { print int($4 / 1024); found = 1 } END { if (!found) exit 1 }'
}
memory_events() {
    if [ -r "$1/memory.events" ]; then
        awk '{ printf "%s%s=%s", sep, $1, $2; sep = "," } END { if (sep) print ""; else print "unavailable" }' "$1/memory.events"
    else
        echo unavailable
    fi
}
memory_current() {
    if [ -r "$1/memory.current" ]; then cat "$1/memory.current"; else echo unavailable; fi
}
memory_report() {
    group=$1
    current_before=$2
    events_before=$3
    if [ ! -d "$group" ]; then
        echo "ci-workspace: cgroup v2 memory unavailable ($group)" >&2
        return
    fi
    printf 'ci-workspace: cgroup v2 memory at %s:' "$group" >&2
    for key in memory.current memory.peak memory.max memory.high memory.swap.current memory.swap.max; do
        if [ -r "$group/$key" ]; then
            value=$(cat "$group/$key")
            printf ' %s=%s' "$key" "$value" >&2
        fi
    done
    printf ' memory.events.before=%s memory.events.after=%s memory.current.before=%s\n' \
        "$events_before" "$(memory_events "$group")" "$current_before" >&2
}
# A new compiler makes every artifact stale: cargo rebuilds them all beside the old ones, which it keeps, doubling a
# full target. A change of locked packages rebuilds only them and their dependents, which the size bound covers.
rm -rf "$dir/target/tmp"
used_mb=$(target_mb)
free=$(free_mb) || free=0
if [ -z "${ANTS_CI_TARGET_MAX_MB:-}" ] && [ "$free" -ge "$headroom_mb" ]; then
    max_mb=$headroom_mb
    if [ "$used_mb" -gt "$base_max_mb" ]; then
        echo "ci-workspace: retaining target $used_mb MB above $base_max_mb MB with $free MB free" >&2
    fi
fi
# Where rustc cannot answer (rustup fetching the pinned toolchain), the target is neither removed nor stamped.
compiler=$(cd "$dir" && rustc -vV 2>/dev/null) && compiler=$(printf '%s\n' "$compiler" | cksum | cut -d ' ' -f 1) ||
    compiler=
stamp=$dir/target/.ants-ci-rustc
removed=
if [ "$used_mb" -gt "$max_mb" ]; then
    removed="target is $used_mb MB, over $max_mb MB"
    if [ -z "${ANTS_CI_TARGET_MAX_MB:-}" ] && [ "$max_mb" -eq "$base_max_mb" ] && [ "$used_mb" -le "$headroom_mb" ]; then
        removed="$removed (only $free MB free, needs $headroom_mb MB)"
    fi
elif [ -n "$compiler" ] && [ -f "$stamp" ] && [ "$(cat "$stamp")" != "$compiler" ]; then
    removed="the toolchain changed since the last build"
fi
if [ -n "$removed" ]; then
    echo "ci-workspace: $removed: removed the target ($used_mb MB)" >&2
    rm -rf "$dir/target"
    used_mb=0
    prev=none
fi
[ -z "$compiler" ] || { mkdir -p "$dir/target" && echo "$compiler" >"$stamp"; }
echo "ci-workspace: $(hostname) $name-$slot at $(git -C "$dir" rev-parse --short HEAD), last at $prev, ready in $(($(date +%s) - start)) s, target $used_mb MB of $max_mb MB, $(free_mb) MB free" >&2
cd "$dir" || exit 1
group=$(cgroup)
current_before=$(memory_current "$group")
events_before=$(memory_events "$group")
"$@" 9>&-
status=$?
if [ "$status" -ne 0 ] || [ -r "$group/memory.current" ] || [ -r "$group/memory.peak" ] ||
    [ -r "$group/memory.events" ]; then
    memory_report "$group" "$current_before" "$events_before"
fi
echo "ci-workspace: $name-$slot target $(target_mb) MB after the command, $(free_mb) MB free" >&2
exit "$status"
