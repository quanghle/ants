#!/bin/sh
# Linux cgroup v2 lookup and sampled build memory for the CI shard scripts.

cgroup() {
    root=${ANTS_CI_CGROUP_ROOT:-/sys/fs/cgroup}
    file=${ANTS_CI_CGROUP_FILE:-/proc/self/cgroup}
    if [ -r "$file" ]; then
        while read -r line; do
            case $line in
            0::*)
                path=${line#0::}
                case /$path/ in
                */../*) continue ;;
                esac
                [ "$path" = / ] && break
                if [ -d "$root/${path#/}" ]; then
                    echo "$root/${path#/}"
                    return
                fi
                ;;
            esac
        done <"$file"
    fi
    echo "$root"
}

memory_value() {
    if [ -r "$1" ]; then
        value=$(cat "$1")
        case $value in
        '' | *[!0-9]*) ;;
        *) echo "$value"; return ;;
        esac
    fi
    echo unavailable
}

memory_anon() {
    if [ -r "$1" ]; then
        awk '$1 == "anon" && $2 ~ /^[0-9]+$/ { print $2; found = 1; exit } END { if (!found) print "unavailable" }' "$1"
    else
        echo unavailable
    fi
}

memory_max() {
    max=unavailable
    for value in "$@"; do
        case $value in
        unavailable | '' | *[!0-9]*) continue ;;
        esac
        if [ "$max" = unavailable ] || [ "$value" -gt "$max" ]; then max=$value; fi
    done
    echo "$max"
}

memory_process() {
    command -v ps >/dev/null 2>&1 || { echo 'unavailable unavailable'; return; }
    ps -ww -eo pid=,rss=,args= | awk '
        $3 ~ /(^|\/)rustc(\.exe)?$/ && $2 ~ /^[0-9]+$/ {
            for (i = 4; i < NF; i++) {
                if ($i == "--crate-name" && $(i + 1) ~ /^[A-Za-z0-9_-]+$/) {
                    if (rss == "" || $2 + 0 > rss) { rss = $2 + 0; crate = $(i + 1) }
                    break
                }
            }
        }
        END { if (rss == "") print "unavailable unavailable"; else print rss, crate }
    '
}

memory_watch() {
    group=$1
    tmp=$2
    current=$(cat "$tmp/current")
    swap=$(cat "$tmp/swap")
    anon=$(cat "$tmp/anon")
    rss=$(cat "$tmp/rss")
    crate=$(cat "$tmp/crate")
    ticks=0
    while :; do
        current=$(memory_max "$current" "$(memory_value "$group/memory.current")")
        swap=$(memory_max "$swap" "$(memory_value "$group/memory.swap.current")")
        anon=$(memory_max "$anon" "$(memory_anon "$group/memory.stat")")
        printf '%s\n' "$current" >"$tmp/current"
        printf '%s\n' "$swap" >"$tmp/swap"
        printf '%s\n' "$anon" >"$tmp/anon"
        ticks=$((ticks + 1))
        if [ $((ticks % ${ANTS_CI_MEMORY_PROCESS_SAMPLES:-1})) -eq 0 ]; then
            read -r process_rss process_crate <<EOF
$(memory_process)
EOF
            if [ "$process_rss" != unavailable ] &&
                { [ "$rss" = unavailable ] || [ "$process_rss" -gt "$rss" ]; }; then
                rss=$process_rss
                crate=$process_crate
                printf '%s\n' "$rss" >"$tmp/rss"
                printf '%s\n' "$crate" >"$tmp/crate"
            fi
        fi
        if [ $((ticks % ${ANTS_CI_MEMORY_REPORT_SAMPLES:-60})) -eq 0 ]; then
            printf 'ci-test: %s build progress peak memory.current=%s memory.swap.current=%s memory.stat.anon=%s rustc.rss_kb=%s rustc.crate=%s\n' \
                "$ANTS_CI_MEMORY_PHASE" "$current" "$swap" "$anon" "$rss" "$crate" >&2
        fi
        sleep "${ANTS_CI_MEMORY_INTERVAL:-1}" || break
    done
}

memory_build() (
    phase=$1
    shift
    export ANTS_CI_MEMORY_PHASE=$phase
    group=$(cgroup)
    if [ ! -r "$group/memory.current" ] && [ ! -r "$group/memory.swap.current" ] && [ ! -r "$group/memory.stat" ]; then
        printf 'ci-test: %s build peak memory.current=unavailable memory.swap.current=unavailable memory.stat.anon=unavailable rustc.rss_kb=unavailable rustc.crate=unavailable\n' "$phase" >&2
        "$@"
        exit $?
    fi
    tmp=$(mktemp -d) || exit 1
    watcher=
    cleanup() {
        if [ -n "$watcher" ]; then
            kill "$watcher" 2>/dev/null || :
            wait "$watcher" 2>/dev/null || :
        fi
        rm -rf "$tmp"
    }
    trap cleanup EXIT
    trap 'exit 1' HUP INT TERM
    current=$(memory_value "$group/memory.current")
    swap=$(memory_value "$group/memory.swap.current")
    anon=$(memory_anon "$group/memory.stat")
    printf '%s\n' "$current" >"$tmp/current"
    printf '%s\n' "$swap" >"$tmp/swap"
    printf '%s\n' "$anon" >"$tmp/anon"
    printf 'unavailable\n' >"$tmp/rss"
    printf 'unavailable\n' >"$tmp/crate"
    memory_watch "$group" "$tmp" &
    watcher=$!
    if "$@"; then status=0; else status=$?; fi
    end_current=$(memory_value "$group/memory.current")
    end_swap=$(memory_value "$group/memory.swap.current")
    end_anon=$(memory_anon "$group/memory.stat")
    kill "$watcher" 2>/dev/null || :
    wait "$watcher" 2>/dev/null || :
    watcher=
    current=$(memory_max "$current" "$(cat "$tmp/current")" "$end_current")
    swap=$(memory_max "$swap" "$(cat "$tmp/swap")" "$end_swap")
    anon=$(memory_max "$anon" "$(cat "$tmp/anon")" "$end_anon")
    printf 'ci-test: %s build peak memory.current=%s memory.swap.current=%s memory.stat.anon=%s rustc.rss_kb=%s rustc.crate=%s\n' \
        "$phase" "$current" "$swap" "$anon" "$(cat "$tmp/rss")" "$(cat "$tmp/crate")" >&2
    exit "$status"
)
