#!/usr/bin/env bash
# Machine-wide check slots: at most ANTS_CHECK_SLOTS (default 3) builds hold a slot at once, the others wait their
# turn first-come, first-served, printing who holds the slots. scripts/check.sh takes a slot before building; this
# script runs any other command under one.
#
#   scripts/check-slot.sh [--] COMMAND [ARG]...   # run COMMAND holding a slot; exits with its status
#   scripts/check-slot.sh --status                # list the slots' holders and the queue
#
# ANTS_CHECK_SLOTS=0 disables the gate. The slots live under ANTS_CHECK_SLOT_DIR (default /tmp/ants-check-slots),
# shared by every run on the machine using the same directory. A slot is released on exit, a signal included; one
# whose process died without releasing it (SIGKILL) is reclaimed by the next waiter. A command run under a slot
# (ANTS_CHECK_SLOT_HELD set) takes no second one, so scripts/check-slot.sh scripts/check.sh takes one slot.
#
# Sourced (as scripts/check.sh does), it defines slot_acquire DESCRIPTION, which waits for a slot and releases it when
# the shell exits, and slot_status.

slot_n=${ANTS_CHECK_SLOTS:-3}
slot_dir=${ANTS_CHECK_SLOT_DIR:-/tmp/ants-check-slots}
slot_poll=${ANTS_CHECK_SLOT_POLL:-2}
slot_ticket=
slot_held=

slot_say() {
    printf 'check-slot: %s\n' "$*" >&2
}

# The start time of process $1, which tells it apart from a later process given the same PID: in UTC and the C locale,
# so that every run records and compares the same text whatever its TZ and LC_* are. Fails as ps does: 1 with no output
# for no such process, another status where ps cannot run (such as a sandbox refusing its exec).
slot_lstart() {
    local t
    t=$(LC_ALL=C TZ=UTC0 ps -o lstart= -p "$1" 2>/dev/null) || return
    echo $t
}

# Whether the owner recorded in file $1 (its PID, then its start time) still runs. Where ps cannot tell, it counts as
# alive: a slot is never taken from a holder that may run.
slot_alive() {
    local pid lstart now status=0
    { read -r pid && read -r lstart; } 2>/dev/null <"$1" || return 1
    [ -n "$pid" ] || return 1
    now=$(slot_lstart "$pid") || status=$?
    case $status in
    0) [ "$now" = "$lstart" ] ;;
    1) [ -n "$now" ] ;;
    *) return 0 ;;
    esac
}

# The state is changed only under this lock, held for milliseconds; a lock whose holder died is broken. The lock is a
# file naming its holder (its PID, then its start time), hard-linked into place whole: no lock is ever without its
# owner, so a holder killed at any point, its ln included (as by a Ctrl-C to its process group), leaves one that names
# it, which its own release recognises and another run breaks.
slot_lock() {
    local tries=0 owner="$slot_dir/lock-owner.$$" lock="$slot_dir/lock"
    printf '%s\n%s\n' "$$" "$(slot_lstart $$)" >"$owner"
    while :; do
        # The lock directory of a gate older than this one is held by that gate. ln would link the file inside it,
        # refreshing the mtime by which an ownerless one is found stale, so it is not tried while one is there.
        if [ ! -d "$lock" ] && ln "$owner" "$lock" 2>/dev/null; then
            [ -d "$lock" ] || { rm -f "$owner"; return 0; }
            rm -f "$lock/${owner##*/}"
        fi
        # A signal ending the shell while it held the lock releases the slot under that same lock.
        if [ "$(head -n 1 "$lock" 2>/dev/null)" = "$$" ]; then
            rm -f "$owner"
            return 0
        elif [ -f "$lock" ]; then
            slot_alive "$lock" || rm -f "$lock"
        elif [ -f "$lock/owner" ]; then
            slot_alive "$lock/owner" || rm -rf "$lock"
        elif [ -n "$(find "$lock" -maxdepth 0 -type d -mmin +1 2>/dev/null)" ]; then
            rm -rf "$lock"
        fi
        tries=$((tries + 1))
        [ $tries -lt 600 ] || { rm -f "$owner"; slot_say "cannot take $lock"; return 1; }
        sleep 0.1
    done
}

slot_unlock() {
    rm -rf "$slot_dir/lock"
}

# Removes the slots and queue entries of processes that died without releasing them. Under the lock.
slot_reclaim() {
    local f
    for f in "$slot_dir"/slots/* "$slot_dir"/queue/*; do
        [ -f "$f" ] || continue
        slot_alive "$f" && continue
        slot_say "reclaiming $(basename "$(dirname "$f")") entry $(basename "$f") of dead pid $(head -n 1 "$f")"
        rm -f "$f"
    done
    for f in "$slot_dir"/lock-owner.*; do
        [ -f "$f" ] && ! slot_alive "$f" && rm -f "$f"
    done
    return 0
}

slot_count() {
    local n=0 f
    for f in "$slot_dir/$1"/*; do
        [ -f "$f" ] && n=$((n + 1))
    done
    echo $n
}

# One line per entry of slots/ or queue/ ($1): PID, since when, and what it runs.
slot_list() {
    local f pid lstart since what now
    now=$(date +%s)
    for f in "$slot_dir/$1"/*; do
        [ -f "$f" ] || continue
        pid= since=$now what=
        { read -r pid && read -r lstart && read -r since && read -r what; } <"$f" 2>/dev/null || true
        printf '  pid %s, %s min: %s\n' "$pid" "$(((now - since) / 60))" "$what"
    done
}

slot_status() {
    printf 'slots: %s of %s taken (%s)\n' "$(slot_count slots)" "$slot_n" "$slot_dir"
    slot_list slots
    printf 'queue: %s waiting\n' "$(slot_count queue)"
    slot_list queue
}

# Releases the slot or queue entry, and the lock if a signal ended the shell holding it. A further signal ends the
# release, leaving what it did not remove to be reclaimed by the next waiter.
slot_release() {
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM
    if [ -n "$slot_ticket" ]; then
        if slot_lock; then
            rm -f "$slot_dir/slots/$slot_ticket" "$slot_dir/queue/$slot_ticket"
            slot_unlock
        fi
    elif [ "$(head -n 1 "$slot_dir/lock" 2>/dev/null)" = "$$" ]; then
        slot_unlock
    fi
    slot_ticket=
}

# Waits for a slot, first-come, first-served, and holds it until the shell exits. $1 says what runs, for the list.
slot_acquire() {
    local what=${1:-$PWD} next head taken shown= view
    case "$slot_n" in
    '' | *[!0-9]*) slot_say "ANTS_CHECK_SLOTS must be a number, not '$slot_n'"; return 1 ;;
    esac
    [ "$slot_n" -gt 0 ] || return 0
    if [ -z "$(slot_lstart $$)" ]; then
        slot_say "ps cannot read process start times here, so the gate cannot tell a live slot holder from a dead one;"
        slot_say "ANTS_CHECK_SLOTS=0 runs without the gate"
        return 1
    fi
    if [ -n "${ANTS_CHECK_SLOT_HELD:-}" ] && slot_alive "$ANTS_CHECK_SLOT_HELD"; then
        return 0
    fi
    mkdir -p "$slot_dir/slots" "$slot_dir/queue" || return 1

    trap slot_release EXIT
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM

    slot_lock || return 1
    next=$(cat "$slot_dir/next" 2>/dev/null || echo 0)
    next=$((10#${next:-0} + 1))
    echo "$next" >"$slot_dir/next"
    slot_ticket=$(printf '%012d' "$next")
    printf '%s\n%s\n%s\n%s\n' "$$" "$(slot_lstart $$)" "$(date +%s)" "$what" >"$slot_dir/queue/$slot_ticket"
    slot_unlock

    while :; do
        slot_lock || return 1
        slot_reclaim
        head=$(ls "$slot_dir/queue" | head -n 1)
        taken=$(slot_count slots)
        if [ "$head" = "$slot_ticket" ] && [ "$taken" -lt "$slot_n" ]; then
            mv "$slot_dir/queue/$slot_ticket" "$slot_dir/slots/$slot_ticket"
            slot_unlock
            break
        fi
        view=$(slot_list slots; printf 'ahead in the queue: %s\n' "$(($(ls "$slot_dir/queue" | sed -n "/^$slot_ticket\$/q;p" | wc -l)))")
        slot_unlock
        if [ "$view" != "$shown" ]; then
            slot_say "waiting for a check slot ($taken of $slot_n taken), held by:"
            printf '%s\n' "$view" >&2
            if [ -z "$shown" ] && [ ! -t 0 ]; then
                slot_say "not on a terminal: if this is an agent's turn, run it as a background job that outlives"
                slot_say "the turn instead (docs/operations.md#running-a-gated-check-in-the-background)"
            fi
            shown=$view
        fi
        sleep "$slot_poll"
    done
    [ -z "$shown" ] || slot_say "took a check slot"
    export ANTS_CHECK_SLOT_HELD="$slot_dir/slots/$slot_ticket"
}

[ "${BASH_SOURCE[0]}" = "$0" ] || return 0

set -euo pipefail

case "${1:-}" in
--status)
    if [ -d "$slot_dir/slots" ]; then slot_status; else echo "slots: none taken ($slot_dir)"; fi
    exit 0
    ;;
-h | --help | '') sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
--) shift ;;
esac
[ $# -gt 0 ] || { slot_say "no command given"; exit 2; }

slot_acquire "$PWD: $*"
# The command runs in the background, keeping stdin, so that a signal ends the wait at once; the command gets SIGTERM
# (a background command ignores SIGINT).
child=
trap '[ -z "$child" ] || kill -TERM "$child" 2>/dev/null; exit 143' TERM
trap '[ -z "$child" ] || kill -TERM "$child" 2>/dev/null; exit 130' INT
trap '[ -z "$child" ] || kill -TERM "$child" 2>/dev/null; exit 129' HUP
"$@" <&0 &
child=$!
status=0
wait "$child" || status=$?
child=
exit $status
