#!/usr/bin/env bash
# Tests of scripts/check-slot.sh, the machine-wide check slots: at most N runs hold a slot, the next waits and starts
# when one frees, waiters are served in arrival order, a killed holder's slot is reclaimed, a signal releases a slot
# and a queue entry, also while it takes the lock, a waiter with another TZ and locale sees a live holder alive, the
# gate stops where ps cannot run, a nested run takes no second slot, and ANTS_CHECK_SLOTS=0 skips the gate. Runs in
# seconds, in a throwaway slot directory.
set -euo pipefail

gate=$(cd "$(dirname "$0")" && pwd)/check-slot.sh
work=$(mktemp -d)
pids=()
cleanup() {
    for f in "$work"/*.started; do [ -f "$f" ] && touch "${f%.started}.done"; done
    for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    [ ! -f "$work/orphan" ] || kill -9 "$(cat "$work/orphan")" 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT

export ANTS_CHECK_SLOT_DIR=$work/slots ANTS_CHECK_SLOT_POLL=0.1
unset ANTS_CHECK_SLOT_HELD

fail() {
    printf 'test-check-slot: FAIL: %s\n' "$*" >&2
    for f in "$work"/*.log; do [ -f "$f" ] && { echo "--- $f"; cat "$f"; } >&2; done
    exit 1
}

# Waits up to 10 s for the condition $@.
until_true() {
    local i
    for i in $(seq 100); do
        "$@" && return 0
        sleep 0.1
    done
    return 1
}

# Starts a run named $1 under the gate: it touches $1.started and holds its slot until $1.done exists, or the work
# directory is gone, so that no run outlives the test.
start() {
    "$gate" sh -c "touch '$work/$1.started'; while [ ! -f '$work/$1.done' ] && [ -d '$work' ]; do sleep 0.05; done" \
        >"$work/$1.log" 2>&1 &
    pids+=($!)
    disown $!
}
started() { [ -f "$work/$1.started" ]; }
finish() { touch "$work/$1.done"; }
queued() { [ "$(ls "$ANTS_CHECK_SLOT_DIR/queue" 2>/dev/null | wc -l)" -eq "$1" ]; }
held() { [ "$(ls "$ANTS_CHECK_SLOT_DIR/slots" 2>/dev/null | wc -l)" -eq "$1" ]; }

# Disabled: no slot directory is made.
ANTS_CHECK_SLOTS=0 "$gate" true || fail "ANTS_CHECK_SLOTS=0 does not run the command"
[ ! -e "$ANTS_CHECK_SLOT_DIR" ] || fail "ANTS_CHECK_SLOTS=0 made the slot directory"
ANTS_CHECK_SLOTS=x "$gate" true 2>/dev/null && fail "a non-numeric ANTS_CHECK_SLOTS is accepted"

# The exit status passes through.
status=0
ANTS_CHECK_SLOTS=1 "$gate" sh -c 'exit 7' || status=$?
[ $status -eq 7 ] || fail "the command's exit status 7 came back as $status"

# Three slots: a fourth run waits, printing the holders, and starts once a slot frees.
export ANTS_CHECK_SLOTS=3
start a; start b; start c
until_true started a && until_true started b && until_true started c || fail "three runs did not all start"
start d
until_true queued 1 || fail "the fourth run is not queued"
sleep 0.5
started d && fail "a fourth run started while three slots were held"
until_true grep -q 'waiting for a check slot (3 of 3 taken)' "$work/d.log" || fail "the waiting run does not say so"
until_true eval '[ "$(grep -c "  pid " "$work/d.log")" -ge 3 ]' || fail "the waiting run does not list the three holders"
status_out=$("$gate" --status)
grep -q 'slots: 3 of 3 taken' <<<"$status_out" || fail "--status does not show three slots taken"
finish b
until_true started d || fail "the fourth run did not start when a slot freed"
finish a; finish c; finish d
until_true held 0 || fail "finished runs left slots behind"

# First-come, first-served: with one slot, waiters start in arrival order.
export ANTS_CHECK_SLOTS=1
start h
until_true started h || fail "the holder did not start"
start w1
until_true queued 1 || fail "w1 is not queued"
start w2
until_true queued 2 || fail "w2 is not queued"
finish h
until_true started w1 || fail "w1, first in the queue, did not start"
sleep 0.5
started w2 && fail "w2 started before w1 finished"
finish w1
until_true started w2 || fail "w2 did not start after w1"
finish w2
until_true held 0 || fail "slots left behind after the queue ran"

# A holder killed with SIGKILL leaves its slot, which the next waiter reclaims.
"$gate" sh -c "echo \$\$ > '$work/orphan'; exec sleep 600" >"$work/k.log" 2>&1 &
killed=$!
pids+=($killed)
disown $killed
until_true held 1 || fail "the run to kill took no slot"
until_true test -s "$work/orphan" || fail "the run to kill did not start its command"
kill -9 "$killed"
kill -9 "$(cat "$work/orphan")"
start after
until_true started after || fail "the slot of a killed run was not reclaimed"
grep -q 'reclaiming slots entry' "$work/after.log" || fail "the reclaim is not reported"
finish after
until_true held 0 || fail "slot left behind after the reclaim"

# SIGTERM releases a held slot and a queue entry, and stops the command.
start t
until_true started t || fail "t did not start"
start q
until_true queued 1 || fail "q is not queued"
kill -TERM "${pids[${#pids[@]} - 1]}"
until_true queued 0 || fail "a waiter's SIGTERM left its queue entry"
kill -TERM "${pids[${#pids[@]} - 2]}"
until_true held 0 || fail "a holder's SIGTERM left its slot"
until_true eval '! pgrep -f "$work/t.done" >/dev/null' || fail "SIGTERM did not stop the holder's command"
started q && fail "the terminated waiter ran its command"

# A SIGTERM between the lock's mkdir and the mv of its owner file, held open by a slow mkdir, still releases the queue
# entry and the lock at once.
mkdir "$work/slowmkdir"
printf '#!/bin/sh\n/bin/mkdir "$@" || exit\ncase "$*" in */lock) sleep 1 ;; esac\n' >"$work/slowmkdir/mkdir"
chmod +x "$work/slowmkdir/mkdir"
start s
until_true started s || fail "s did not start"
(PATH="$work/slowmkdir:$PATH" exec "$gate" touch "$work/slow.ran" >"$work/slow.log" 2>&1) &
slow=$!
pids+=($slow)
until_true queued 1 || fail "the slow waiter is not queued"
ownerless() { [ -d "$ANTS_CHECK_SLOT_DIR/lock" ] && [ ! -f "$ANTS_CHECK_SLOT_DIR/lock/owner" ]; }
until_true ownerless || fail "the slow waiter never took the lock's directory"
kill -TERM "$slow"
until_true queued 0 || fail "a SIGTERM while taking the lock left the waiter's queue entry"
until_true eval '[ ! -d "$ANTS_CHECK_SLOT_DIR/lock" ]' || fail "a SIGTERM while taking the lock left the lock"
# The same before the waiter's first lock wrote its queue entry: the lock is released.
(PATH="$work/slowmkdir:$PATH" exec "$gate" touch "$work/slow.ran" >"$work/slow2.log" 2>&1) &
slow=$!
pids+=($slow)
until_true ownerless || fail "the second slow waiter never took the lock's directory"
kill -TERM "$slow"
until_true eval '[ ! -d "$ANTS_CHECK_SLOT_DIR/lock" ]' || fail "a SIGTERM while first taking the lock left the lock"
queued 0 || fail "a SIGTERM while first taking the lock left a queue entry"
finish s
until_true held 0 || fail "slots left behind after the SIGTERM while taking the lock"
[ ! -f "$work/slow.ran" ] || fail "the waiter terminated while taking the lock ran its command"

# A waiter whose TZ and locale differ from the holder's still sees the holder alive: it waits and reclaims nothing.
start z
until_true started z || fail "z did not start"
(TZ=Pacific/Auckland LC_ALL=fr_FR.UTF-8 LANG=fr_FR.UTF-8 "$gate" touch "$work/other-tz.ran" >"$work/other-tz.log" 2>&1) &
pids+=($!)
until_true queued 1 || fail "the run with another TZ and locale is not queued"
sleep 0.5
[ -f "$work/other-tz.ran" ] && fail "a run with another TZ and locale took the slot of a live holder"
grep -q reclaiming "$work/other-tz.log" && fail "a run with another TZ and locale reclaimed a live holder's slot"
finish z
until_true test -f "$work/other-tz.ran" || fail "the run with another TZ and locale did not start after the holder"
until_true held 0 || fail "slots left behind after the TZ check"

# Where ps cannot run (a sandbox refusing its exec), the gate stops rather than run unchecked or reclaim live slots.
mkdir "$work/noexec"
printf '#!/bin/sh\necho "ps: Operation not permitted" >&2\nexit 126\n' >"$work/noexec/ps"
chmod +x "$work/noexec/ps"
status=0
PATH="$work/noexec:$PATH" "$gate" touch "$work/noexec.ran" >"$work/noexec.log" 2>&1 || status=$?
[ $status -ne 0 ] || fail "the gate ran a command without a working ps"
[ ! -f "$work/noexec.ran" ] || fail "the gate ran the command without a working ps"
grep -q 'ANTS_CHECK_SLOTS=0' "$work/noexec.log" || fail "the gate does not say how to run without it"
PATH="$work/noexec:$PATH" ANTS_CHECK_SLOTS=0 "$gate" true || fail "ANTS_CHECK_SLOTS=0 does not run without ps"

# A run under a slot takes no second one: no deadlock with one slot.
("$gate" "$gate" touch "$work/nested.ran" >"$work/nested.log" 2>&1) &
pids+=($!)
until_true test -f "$work/nested.ran" || fail "a nested run under one slot did not complete"
until_true held 0 || fail "the nested run left its slot"

echo "test-check-slot: all passed"
