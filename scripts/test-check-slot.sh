#!/usr/bin/env bash
# Tests of scripts/check-slot.sh, the machine-wide check slots: at most N runs hold a slot, the next waits and starts
# when one frees, waiters are served in arrival order, waiters behind a held slot take the lock only to queue, a killed
# holder's slot is reclaimed, holder and waiter ages start at acquisition and queueing respectively, a signal releases
# a slot and a queue entry, also a signal to the process group while it
# takes the lock, and ends a waiter at once while a live process holds the lock, a waiter with another TZ and locale sees
# a live holder alive, the gate stops where ps cannot run, a nested run takes no second slot, and ANTS_CHECK_SLOTS=0
# skips the gate; a command keeps SIGINT and ends with its process group. The slot directory's lock: an older gate's
# owner-less lock directory is broken within seconds, a waiter that finds a holder dead after its lock changed hands
# leaves the new holder's lock alone, the lock of a dead or
# reused PID is broken, a waiter on a live holder stuck with the lock names it once, a taker whose link of the lock
# fails leaves none, a taker whose link went into an older gate's lock directory replaced by a live lock file meanwhile
# neither takes that lock nor ends, a stale owner file of a taker's PID is replaced, dead processes' owner files are
# removed and live ones kept, --status marks a dead waiter, and an incomplete queue entry is reclaimed. With ANTS_STRESS
# set, also the contention cases: 20 waiters with a slow ps and a planted owner-less lock break it within seconds, none
# gives up and each takes a ticket; 15 waiters polling behind three held slots neither give up nor print a shell error;
# lockers taking and releasing it in a tight loop never hold it together, also while they are killed holding it and the
# others race to break it; of 30 waiters whose slots free while a live process holds the lock, the head alone retries
# it, 600 times, and breaks it once the holder is killed, none gives up and all start in ticket order. Runs in under two
# minutes, and in several more with ANTS_STRESS, in a throwaway slot directory.
set -euo pipefail

gate=$(cd "$(dirname "$0")" && pwd)/check-slot.sh
work=$(mktemp -d)
pids=()
locking_pid=
group_child=
cleanup() {
    for f in "$work"/*.started; do [ -f "$f" ] && { touch "${f%.started}.done" 2>/dev/null || true; }; done
    [ -z "$locking_pid" ] || kill -9 "$locking_pid" 2>/dev/null || true
    [ -z "$group_child" ] || kill -9 "$group_child" 2>/dev/null || true
    for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    [ ! -f "$work/orphan" ] || kill -9 "$(cat "$work/orphan")" 2>/dev/null || true
    if [ -n "$failed" ]; then echo "test-check-slot: work directory kept: $work" >&2; else rm -rf "$work"; fi
}
failed=
trap cleanup EXIT

export ANTS_CHECK_SLOT_DIR=$work/slots ANTS_CHECK_SLOT_POLL=0.1 ANTS_CHECK_SLOT_LOG=$work/events
unset ANTS_CHECK_SLOT_HELD

fail() {
    failed=1
    printf 'test-check-slot: FAIL: %s\n' "$*" >&2
    for f in "$work"/*.log; do [ -f "$f" ] && { echo "--- $f"; cat "$f"; } >&2; done
    exit 1
}

# Waits up to wait_tenths tenths of a second (default 100) for the condition $@.
until_true() {
    local i
    for i in $(seq "${wait_tenths:-100}"); do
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
gone() { ! kill -0 "$1" 2>/dev/null; }
entry() {
    local f
    for f in "$ANTS_CHECK_SLOT_DIR/$1"/*; do
        [ -f "$f" ] && [ "$(head -n 1 "$f")" = "$2" ] && { echo "$f"; return 0; }
    done
    return 1
}
entry_since() { sed -n '3p' "$1"; }
set_entry_since() {
    bash -c '. "$1"; slot_lock
        awk -v since="$3" "NR == 3 { \$0 = since } { print }" "$2" >"$slot_dir/entry.new.$$" &&
            mv -f "$slot_dir/entry.new.$$" "$2"
        status=$?; slot_unlock; exit "$status"' timestamp "$gate" "$1" "$2"
}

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
a_pid=${pids[${#pids[@]} - 3]} b_pid=${pids[${#pids[@]} - 2]} c_pid=${pids[${#pids[@]} - 1]}
now=$(date +%s)
set_entry_since "$(entry slots "$a_pid")" "$((now - 120))"
set_entry_since "$(entry slots "$b_pid")" "$((now - 300))"
start d
d_pid=${pids[${#pids[@]} - 1]}
until_true queued 1 || fail "the fourth run is not queued"
sleep 0.5
started d && fail "a fourth run started while three slots were held"
until_true grep -q 'waiting for a check slot (3 of 3 taken)' "$work/d.log" || fail "the waiting run does not say so"
until_true eval '[ "$(grep -c "  pid " "$work/d.log")" -ge 3 ]' || fail "the waiting run does not list the three holders"
for holder in "$a_pid, held 2 min" "$b_pid, held 5 min" "$c_pid, held 0 min"; do
    grep -q "pid $holder:" "$work/d.log" || fail "the waiting run does not show the holder's age: $holder"
done
grep -q 'ahead in the queue: 0 (waiting 0 min)' "$work/d.log" || fail "the waiting run does not show its own fresh age"
status_out=$("$gate" --status)
grep -q 'slots: 3 of 3 taken' <<<"$status_out" || fail "--status does not show three slots taken"
for holder in "$a_pid, held 2 min" "$b_pid, held 5 min" "$c_pid, held 0 min"; do
    grep -q "pid $holder:" <<<"$status_out" || fail "--status does not show the holder's age: $holder"
done
grep -q "pid $d_pid, waiting 0 min:" <<<"$status_out" || fail "--status does not show the fresh waiter's age"
finish b
until_true started d || fail "the fourth run did not start when a slot freed"
status_out=$("$gate" --status)
grep -q "pid $d_pid, held 0 min:" <<<"$status_out" || fail "--status does not show a fresh holder's age"
finish a; finish c; finish d
until_true held 0 || fail "finished runs left slots behind"

# A run queued for several minutes starts a fresh holder age when it takes a slot; later polls keep that acquisition time.
export ANTS_CHECK_SLOTS=1
start older
until_true started older || fail "the older holder did not start"
start aged
aged_pid=${pids[${#pids[@]} - 1]}
until_true queued 1 || fail "the aging waiter did not queue"
aged_queue=$(entry queue "$aged_pid")
queued_at=$(entry_since "$aged_queue")
now=$(date +%s)
[ "$queued_at" -le "$now" ] && [ "$queued_at" -ge $((now - 10)) ] || fail "the queue timestamp is not fresh: $queued_at"
set_entry_since "$aged_queue" "$((now - 420))"
until_true grep -q 'ahead in the queue: 0 (waiting 7 min)' "$work/aged.log" ||
    fail "the waiting run did not report the age since queueing"
status_out=$("$gate" --status)
grep -q "pid $aged_pid, waiting 7 min:" <<<"$status_out" || fail "--status did not report the age since queueing"
finish older
until_true started aged || fail "the aging waiter did not take the freed slot"
aged_slot=$(entry slots "$aged_pid")
acquired_at=$(entry_since "$aged_slot")
[ "$acquired_at" -ge "$now" ] && [ "$acquired_at" -le "$(date +%s)" ] ||
    fail "the holder timestamp $acquired_at was not reset to its acquisition time"
status_out=$("$gate" --status)
grep -q "pid $aged_pid, held 0 min:" <<<"$status_out" || fail "the holder retained its queue age"
start following
following_pid=${pids[${#pids[@]} - 1]}
until_true queued 1 || fail "the following waiter did not queue"
until_true grep -q "pid $aged_pid, held 0 min:" "$work/following.log" ||
    fail "the next waiter did not see the holder's fresh acquisition age"
sleep 0.5
status_out=$("$gate" --status)
grep -q "pid $aged_pid, held 0 min:" <<<"$status_out" || fail "the holder age changed on another poll"
grep -q "pid $following_pid, waiting 0 min:" <<<"$status_out" || fail "the following waiter did not start at 0 minutes"
[ "$(entry_since "$aged_slot")" = "$acquired_at" ] || fail "another poll changed the acquisition timestamp"
finish aged
until_true started following || fail "the following waiter did not start"
finish following
until_true held 0 || fail "the aging waiter left its slot behind"

# The gate leaves SIGINT at its default for the command, although it starts it asynchronously. A shell cannot trap a
# signal ignored on entry; the command must be able to interrupt itself.
status=0
"$gate" sh -c 'trap "exit 42" INT; kill -INT "$$"; exit 99' || status=$?
[ "$status" -eq 42 ] || fail "the gate left SIGINT ignored for its command (exit $status)"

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

# Waiters behind a held slot take the lock only to queue while it is held, not on each poll, the head included.
start p
until_true started p || fail "the holder did not start"
start p1
until_true queued 1 || fail "p1 is not queued"
start p2
until_true queued 2 || fail "p2 is not queued"
sleep 1
for p in "${pids[@]: -2}"; do
    n=$(grep -c "^$p took\$" "$work/events" || true)
    [ "$n" -eq 1 ] || fail "a waiter behind a held slot took the lock $n times in a second, not once"
done
finish p
until_true started p1 || fail "p1 did not start after the holder"
finish p1
until_true started p2 || fail "p2 did not start after p1"
finish p2
until_true held 0 || fail "slots left behind after the waiters behind a held slot"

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
grep -qE "reclaiming slots entry [0-9]+ of dead pid $killed\$" "$work/after.log" ||
    fail "the reclaim is not reported, once with the dead pid: $(grep reclaiming "$work/after.log")"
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

# The command's process group gets SIGTERM too, including a child it started, without ending the gate's own group.
"$gate" sh -c 'sleep 600 & echo $! > "$1"; wait' sh "$work/group.pid" >"$work/group.log" 2>&1 &
group_gate=$!
pids+=($group_gate)
until_true test -s "$work/group.pid" || fail "the group holder did not start its command"
group_child=$(cat "$work/group.pid")
kill -TERM "$group_gate"
status=0
wait "$group_gate" 2>/dev/null || status=$?
[ "$status" -eq 143 ] || fail "a signalled gate exited $status, not 143"
until_true gone "$group_child" || fail "SIGTERM did not stop the command's child"
group_child=

# A signal while the lock is being taken, to the gate or to its whole process group (a Ctrl-C or hangup at a terminal,
# which also kills the command taking the lock), leaves no lock and no queue entry, and the gate exits at once. Each
# command taking the lock (mkdir, mv, ln) is wrapped to publish its case and PID, before or after doing its work, and
# block for an acknowledgment of that PID. The parent releases earlier stalls and signals at the requested one.
for when in before after; do
    mkdir "$work/slow-$when"
    for cmd in mkdir mv ln; do
        real=$(command -v $cmd)
        cat >"$work/slow-$when/$cmd" <<EOF
#!/bin/sh
stall() {
    case "\$*" in */lock | */lock/owner) ;; *) return 0 ;; esac
    case=\${ANTS_TEST_SLOT_HANDSHAKE##*/}
    printf '%s %s %s\n' "\$case" "\$\$" "\${0##*/}" >"\$ANTS_TEST_SLOT_HANDSHAKE.events" || exit 1
    IFS=' ' read -r ack_case ack_pid <"\$ANTS_TEST_SLOT_HANDSHAKE.acks" || exit 1
    [ "\$ack_case" = "\$case" ] && [ "\$ack_pid" = "\$\$" ] || {
        printf 'wrong acknowledgment: %s %s (expected %s %s)\n' "\$ack_case" "\$ack_pid" "\$case" "\$\$" >&2
        exit 1
    }
}
EOF
        if [ $when = before ]; then
            printf 'stall "$@"\nexec %s "$@"\n' "$real" >>"$work/slow-$when/$cmd"
        else
            printf '%s "$@" || exit\nstall "$@"\n' "$real" >>"$work/slow-$when/$cmd"
        fi
        chmod +x "$work/slow-$when/$cmd"
    done
done
nolock() { [ ! -e "$ANTS_CHECK_SLOT_DIR/lock" ]; }
signal_failure() {
    local name=$1 pid=$2 seen=$3 last=$4 reason=$5
    if [ -s "$work/$name.launch" ]; then
        printf '%s\n' "--- $work/$name.launch" >&2
        cat "$work/$name.launch" >&2
    fi
    df -h "$work" >&2 || true
    fail "$name: $reason (gate pid $pid, stalls seen $seen, last event: ${last:-none})"
}
# $1: before or after, $2: the stall to signal at (1 takes the queue entry, 2 takes the free slot), $3: the signal, $4:
# pid or group.
signal_while_locking() {
    local name="lock-$1-$2-$3-$4" pid status=0 seen=0 last= deadline event_case event_pid event_cmd expected
    case "$3" in HUP) expected=129 ;; INT) expected=130 ;; TERM) expected=143 ;; esac
    locking_pid=
    mkfifo "$work/$name.events" "$work/$name.acks" || signal_failure "$name" none 0 '' "could not create the handshake"
    : >"$work/$name.launch" || signal_failure "$name" none 0 '' "could not open the launch diagnostics"
    exec 3<>"$work/$name.events" 4<>"$work/$name.acks"
    if [ "$4" = group ]; then set -m; fi
    # A shell run as a background command, as scripts/check.sh is under scripts/check-slot.sh, ignores SIGINT, and so
    # would the gate started here: perl restores the default dispositions the gate's traps need. The launch stderr is
    # opened outside the gate's log, so a failed gate-log redirection is still captured.
    (PATH="$work/slow-$1:$PATH" ANTS_TEST_SLOT_HANDSHAKE="$work/$name" \
        exec perl -e '$SIG{$_} = "DEFAULT" for qw(HUP INT TERM); exec @ARGV or die "$!\n"' \
        "$gate" touch "$work/$name.ran" >"$work/$name.log" 2>&1) 2>"$work/$name.launch" 3>&- 4>&- &
    pid=$!
    if [ "$4" = group ]; then set +m; fi
    pids+=($pid)
    deadline=$((SECONDS + 10))
    while [ $SECONDS -lt $deadline ]; do
        # Bash 3.2 on macOS accepts only integer read timeouts; a FIFO wakes it immediately when an event is written.
        if IFS=' ' read -r -t 1 -u 3 event_case event_pid event_cmd; then
            [ "$event_case" = "$name" ] && [[ "$event_pid" =~ ^[0-9]+$ ]] &&
                [[ "$event_cmd" = mkdir || "$event_cmd" = mv || "$event_cmd" = ln ]] ||
                signal_failure "$name" "$pid" "$seen" "$last" "invalid stall event: $event_case $event_pid $event_cmd"
            locking_pid=$event_pid
            seen=$((seen + 1))
            last="$event_case $event_pid $event_cmd (stall $seen)"
            if [ $seen -eq "$2" ]; then
                break
            fi
            printf '%s %s\n' "$name" "$event_pid" >&4
        fi
        if gone "$pid"; then
            wait "$pid" 2>/dev/null || status=$?
            if [ ! -f "$work/$name.log" ]; then
                signal_failure "$name" "$pid" "$seen" "$last" "the waiter exited ($status) before stall $2; its log could not be opened: $work/$name.log"
            fi
            signal_failure "$name" "$pid" "$seen" "$last" "the waiter exited ($status) before stall $2"
        fi
    done
    if [ $seen -lt "$2" ] && gone "$pid"; then
        wait "$pid" 2>/dev/null || status=$?
        signal_failure "$name" "$pid" "$seen" "$last" "the waiter exited ($status) before stall $2"
    fi
    [ $seen -eq "$2" ] || signal_failure "$name" "$pid" "$seen" "$last" "the waiter did not reach its stall $2 taking the lock"
    if [ "$4" = group ]; then kill -"$3" -- -"$pid"; else kill -"$3" "$pid"; fi
    # Bash defers a gate-PID signal until its foreground wrapper returns; a group signal can already have ended it.
    printf '%s %s\n' "$name" "$event_pid" >&4
    until_true gone "$pid" || signal_failure "$name" "$pid" "$seen" "$last" "the waiter did not exit"
    wait "$pid" 2>/dev/null || status=$?
    [ $status -eq "$expected" ] ||
        signal_failure "$name" "$pid" "$seen" "$last" "the waiter exited with unexpected status $status"
    locking_pid=
    exec 3>&- 4>&-
    nolock || fail "$name: the waiter left the lock"
    queued 0 || fail "$name: the waiter left its queue entry"
    [ ! -f "$work/$name.ran" ] || fail "$name: the waiter ran its command"
}
for when in before after; do
    for nth in 1 2; do
        signal_while_locking $when $nth INT group
    done
    signal_while_locking $when 2 HUP group
    signal_while_locking $when 2 TERM group
    signal_while_locking $when 2 TERM pid
done
# A failed redirection exits the waiter before it can reach a stall. It must report that, not a timing failure.
mkdir "$work/lock-unwritable-1-TERM-pid.log"
status=0
(trap - EXIT; signal_while_locking unwritable 1 TERM pid) >"$work/signal-start.out" 2>&1 &
startup_pid=$!
wait "$startup_pid" || status=$?
[ "$status" -eq 1 ] || fail "a waiter whose log could not be opened exited $status, not 1"
grep -q 'the waiter exited (1) before stall 1; its log could not be opened' "$work/signal-start.out" ||
    fail "a waiter whose log could not be opened did not report its startup failure"
grep -qF -- "--- $work/lock-unwritable-1-TERM-pid.launch" "$work/signal-start.out" ||
    fail "a waiter whose log could not be opened did not name its launch diagnostic"
grep -q 'Is a directory' "$work/signal-start.out" ||
    fail "a waiter whose log could not be opened did not preserve the launch diagnostic"
grep -q 'Filesystem' "$work/signal-start.out" || fail "an early waiter exit did not report disk capacity"
rmdir "$work/lock-unwritable-1-TERM-pid.log"

# A signal ends a waiter at once even while a live process holds the lock: its release removes its own queue entry
# without taking the lock.
start s
until_true started s || fail "s did not start"
sleep 600 &
locker=$!
pids+=($locker)
"$gate" touch "$work/stuck.ran" >"$work/stuck.log" 2>&1 &
stuck=$!
pids+=($stuck)
until_true queued 1 || fail "the stuck waiter is not queued"
printf '%s\n%s\n' "$locker" "$(LC_ALL=C TZ=UTC0 ps -o lstart= -p "$locker" | xargs)" >"$work/lock-of-locker"
until_true ln "$work/lock-of-locker" "$ANTS_CHECK_SLOT_DIR/lock" 2>/dev/null || fail "the lock was never free to plant"
kill -TERM "$stuck"
wait_tenths=20 until_true gone "$stuck" || fail "a signal did not end a waiter while a live process held the lock"
queued 0 || fail "the signalled waiter left its queue entry"
kill -9 "$locker"
finish s
until_true held 0 || fail "slots left behind after the signals while taking the lock"
"$gate" true >"$work/after-stuck.log" 2>&1 || fail "the run after the stuck waiter failed"
nolock || fail "the lock of the dead locker was left behind"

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

# No log of a run under the gate shows a shell error, such as a redirect from an owner file that vanished. Bash's
# warning for a locale the machine lacks (the other-TZ run's fr_FR.UTF-8 on a minimal Linux) is not one.
shell_errors() { grep -v 'warning: setlocale:' "$@" 2>/dev/null | grep -qE 'line [0-9]+:|No such file'; }
# Lets the runs $1 1 to $2, queued in any order, start and finish, failing past 60 s.
drain() {
    local i n t=0
    while :; do
        n=0
        for i in $(seq "$2"); do
            started "$1$i" && { finish "$1$i"; n=$((n + 1)); }
        done
        [ $n -lt "$2" ] || return 0
        [ $t -lt 600 ] || fail "only $n of the $2 $1 runs started"
        sleep 0.1
        t=$((t + 1))
    done
}
inode() { local i; i=$(ls -di "$1" 2>/dev/null) || return 1; read -r i _ <<<"$i"; echo "$i"; }

# A slot removed without the lock can vanish between a sweep's glob and its read; it is not an incomplete entry.
# A real incomplete entry is still collected, and a candidate that disappears while a waiter waits is discarded.
(
    . "$gate"
    slot_dir=$work/vanished
    mkdir -p "$slot_dir/slots" "$slot_dir/queue"
    vanished="$slot_dir/slots/000000000001"
    incomplete="$slot_dir/queue/000000000002"
    : >"$vanished"
    : >"$incomplete"
    slot_read() {
        [ "$1" != "$vanished" ] || rm -f "$1"
        return 1
    }
    slot_sweep
    [ ${#slot_dead_files[@]} -eq 1 ] && [ "${slot_dead_files[0]}" = "$incomplete" ] ||
        fail "a sweep collected a vanished slot or missed an incomplete queue entry"
    slot_reclaim_needed || fail "a sweep dropped an incomplete queue entry"
    rm -f "$incomplete"
    if slot_reclaim_needed; then fail "a vanished candidate still needs the lock"; fi
    [ ${#slot_dead_files[@]} -eq 0 ] || fail "a vanished candidate remained in the sweep"
)
(
    . "$gate"
    slot_dir=$work/cancel
    mkdir -p "$slot_dir/slots" "$slot_dir/queue" "$slot_dir/lock"
    checks=0
    condition() { checks=$((checks + 1)); [ "$checks" -eq 1 ]; }
    if slot_lock condition; then exit 1; fi
    [ "$checks" -eq 2 ] || exit 1
    touch "$work/cancelled"
) &
cancel_pid=$!
pids+=($cancel_pid)
until_true test -f "$work/cancelled" || fail "a waiter kept retrying a lock after its condition stopped needing it"
wait "$cancel_pid" || fail "a waiter did not stop cleanly when its condition stopped needing the lock"

# Many waiters at once, with a slow ps, an older gate's fresh owner-less lock directory and the owner files of runs that
# died while taking the lock: the lock is broken within seconds, no waiter gives up on it, each takes its own ticket, all run their
# command, and nothing is left behind.
export ANTS_CHECK_SLOTS=3
# The lock directory of an older gate, left without an owner file, is removed within seconds.
mkdir "$ANTS_CHECK_SLOT_DIR/lock"
wait_tenths=80 until_true "$gate" true 2>"$work/ownerless.log" || fail "an owner-less lock was not broken"
grep -q 'broke a lock left without an owner' "$work/ownerless.log" || fail "the owner-less lock's break is not reported"

# The cases of many processes contending for the lock run with ANTS_STRESS set (as when scripts/check-slot.sh changes),
# not in every scripts/check.sh: they take minutes and load the machine.
if [ "${ANTS_STRESS:-0}" != 0 ]; then
mkdir "$work/slowps"
printf '#!/bin/sh\nsleep 0.2\nexec %s "$@"\n' "$(command -v ps)" >"$work/slowps/ps"
chmod +x "$work/slowps/ps"
tickets_before=$(cat "$ANTS_CHECK_SLOT_DIR/next")
mkdir "$ANTS_CHECK_SLOT_DIR/lock"
planted=$(inode "$ANTS_CHECK_SLOT_DIR/lock")
for i in 1 2 3; do
    dead=$(sh -c 'echo $$')
    printf '%s\nThu Jan  1 00:00:00 2020\n' "$dead" >"$ANTS_CHECK_SLOT_DIR/lock-owner.$dead"
done
dead=$(sh -c 'echo $$')
: >"$ANTS_CHECK_SLOT_DIR/lock-owner.$dead"
many=()
for i in $(seq 20); do
    (PATH="$work/slowps:$PATH" exec "$gate" touch "$work/many$i.ran" >"$work/many$i.log" 2>&1) &
    many+=($!)
done
pids+=("${many[@]}")
broken_after=0
while [ "$(inode "$ANTS_CHECK_SLOT_DIR/lock")" = "$planted" ] && [ $broken_after -lt 1000 ]; do
    sleep 0.1
    broken_after=$((broken_after + 1))
done
gave_up=0
for p in "${many[@]}"; do wait "$p" || gave_up=$((gave_up + 1)); done
grep -l 'cannot take' "$work"/many*.log && fail "a waiter gave up on the lock"
[ $gave_up -eq 0 ] || fail "$gave_up of 20 waiters failed"
[ $broken_after -le 50 ] || fail "the owner-less lock was broken after $broken_after tenths of a second, not within 5 s"
[ "$(ls "$work" | grep -c '^many[0-9]*\.ran$')" -eq 20 ] || fail "not all of 20 waiters ran their command"
tickets=$(($(cat "$ANTS_CHECK_SLOT_DIR/next") - tickets_before))
[ $tickets -eq 20 ] || fail "20 waiters took $tickets tickets"
shell_errors "$work"/many*.log && fail "a waiter printed a shell error"
until_true held 0 || fail "the many waiters left slots behind"
queued 0 || fail "the many waiters left queue entries behind"
until_true nolock || fail "the many waiters left the lock"
leftover=$(ls -A "$ANTS_CHECK_SLOT_DIR" | grep '^lock' || true)
[ -z "$leftover" ] || fail "lock or owner files left behind: $leftover"

# While three slots are held, 15 waiters polling every 0.1 s wait behind them for seconds: none gives up or prints a
# shell error, each stays queued, and all run once the slots free.
start ha; start hb; start hc
until_true started ha && until_true started hb && until_true started hc || fail "three holders did not all start"
for i in $(seq 15); do start "hands$i"; done
wait_tenths=200 until_true queued 15 || fail "the 15 waiters are not all queued"
sleep 8
grep -l 'cannot take' "$work"/hands*.log && fail "a waiter gave up on the lock while it changed hands"
shell_errors "$work"/hands*.log && fail "a waiter printed a shell error while the lock changed hands"
queued 15 || fail "a waiter left the queue while the lock changed hands"
held 3 || fail "the slots changed while their holders ran"
finish ha; finish hb; finish hc
drain hands 15
until_true held 0 || fail "the waiters left slots behind"
queued 0 || fail "the waiters left queue entries behind"

# A deep queue under a long hold: 30 waiters queue behind three held slots, then a live process holds the slot
# directory's lock while the slots free, until the head of the queue has failed to take it 600 times (the cap an older
# gate gave up at), counted by a sleep that shortens and counts each retry's jittered pause; the other waiters, not at
# the head, never try it. Killed with SIGKILL, its lock is broken by one waiter. None gives up, all stay queued, and
# then each starts in ticket order: when one starts, no lower ticket is still queued.
mkdir "$work/fastsleep"
printf '#!/bin/sh\ncase $1 in 0.0[5-9] | 0.1[0-9] | 0.20) echo >>"%s/tries.$PPID"; exec %s 0.01 ;; esac\nexec %s "$@"\n' \
    "$work" "$(command -v sleep)" "$(command -v sleep)" >"$work/fastsleep/sleep"
chmod +x "$work/fastsleep/sleep"
start fa; start fb; start fc
until_true started fa && until_true started fb && until_true started fc || fail "three holders did not all start"
: >"$work/fifo-started"
: >"$work/fifo-violations"
fifo=()
for i in $(seq 30); do
    (PATH="$work/fastsleep:$PATH" exec "$gate" bash -c '
        t=${ANTS_CHECK_SLOT_HELD##*/}
        for f in "$ANTS_CHECK_SLOT_DIR"/queue/*; do
            [ -f "$f" ] && [ $((10#${f##*/})) -lt $((10#$t)) ] && echo "$t started before ${f##*/}" >>"$1/fifo-violations"
        done
        echo "$t" >>"$1/fifo-started"' fifo "$work" >"$work/fifo$i.log" 2>&1) &
    fifo+=($!)
done
pids+=("${fifo[@]}")
wait_tenths=300 until_true queued 30 || fail "the 30 waiters are not all queued"
for f in "$ANTS_CHECK_SLOT_DIR"/queue/*; do
    [ -f "$f" ] && { read -r fifo_head <"$f"; break; }
done
bash -c '. "$1"; slot_lock; echo $$ >"$2/fifo.locked"; exec sleep 600' holder "$gate" "$work" >"$work/fifo-holder.log" 2>&1 &
fifo_holder=$!
pids+=($fifo_holder)
until_true test -s "$work/fifo.locked" || fail "the holder of the lock for the deep queue did not take it"
finish fa; finish fb; finish fc
until_true held 0 || fail "the three holders of the deep queue's slots did not release them"
rm -f "$work"/tries.*
# The waiters that tried the held lock $1 times or more, and those that tried it at all.
tried() {
    local f n=0
    tried_enough=0 tried_any=0
    for f in "$work"/tries.*; do
        [ -f "$f" ] || continue
        n=$(wc -l <"$f")
        tried_any=$((tried_any + 1))
        [ "${f##*.}" != "$fifo_head" ] || [ $((n)) -lt "$1" ] || tried_enough=$((tried_enough + 1))
    done
    [ $tried_enough -ge 1 ]
}
wait_tenths=3000 until_true tried 600 || fail "the head of the deep queue did not retry the held lock 600 times within 300 s"
if [ $tried_any -ne 1 ]; then
    for f in "$work"/tries.*; do
        [ -f "$f" ] && printf '%s: %s retries\n' "${f##*.}" "$(wc -l <"$f")" >&2
    done
    fail "$tried_any waiters, not the head ($fifo_head) alone, tried the held lock"
fi
queued 30 || fail "a waiter left the deep queue"
[ ! -s "$work/fifo-started" ] || fail "a waiter started while a live process held the lock"
kill -9 "$fifo_holder"
wait "$fifo_holder" 2>/dev/null || true
until_true eval '[ "$(cat "$ANTS_CHECK_SLOT_DIR/lock" 2>/dev/null | head -n 1)" != "$fifo_holder" ]' ||
    fail "the lock of the killed holder was not broken"
sleep 2
breakers=$(grep -l "broke the lock of dead pid $fifo_holder\$" "$work"/fifo*.log | wc -l || true)
[ $((breakers)) -eq 1 ] || fail "$((breakers)) waiters, not one, reported breaking the killed holder's lock"
grep -l 'cannot take' "$work"/fifo*.log && fail "a waiter in the deep queue gave up on the lock"
wait_tenths=600 until_true eval '[ "$(wc -l <"$work/fifo-started")" -ge 30 ]' ||
    fail "only $(wc -l <"$work/fifo-started") of the 30 waiters in the deep queue started"
gave_up=0
for p in "${fifo[@]}"; do wait "$p" || gave_up=$((gave_up + 1)); done
[ $gave_up -eq 0 ] || fail "$gave_up of the 30 waiters in the deep queue failed"
[ ! -s "$work/fifo-violations" ] || fail "the deep queue was not served in ticket order: $(head -n 5 "$work/fifo-violations")"
[ "$(sort -u "$work/fifo-started" | wc -l)" -eq 30 ] || fail "the 30 waiters did not start on 30 distinct tickets"
shell_errors "$work"/fifo*.log && fail "a waiter in the deep queue printed a shell error"
until_true held 0 || fail "the deep queue left slots behind"
queued 0 || fail "the deep queue left queue entries behind"
until_true nolock || fail "the deep queue left the lock"
fi

# Mutual exclusion: processes taking and releasing the lock in a tight loop, beside waiters polling, never hold it
# together, which a counter written under the lock shows, also while lockers are killed with SIGKILL holding it and the
# others race to break their locks. Each locker runs under a supervisor that reaps it and starts another. By default 4
# lockers, 5 waiters and 6 kills; with ANTS_STRESS, 8 lockers, 15 waiters and 25 kills. A locker writes the counter
# through a file of its own renamed over it, so a kill mid-write leaves the old value or the new, never an empty one.
# At least 10 completed iterations and a broken lock are observed before stopping the lockers, not assumed from a sleep.
if [ "${ANTS_STRESS:-0}" != 0 ]; then mx_lockers=8 mx_polls=15 mx_kills=25; else mx_lockers=4 mx_polls=5 mx_kills=6; fi
mx_min=10
echo 0 >"$work/counter"
: >"$work/violations"
: >"$work/killed"
: >"$work/iterations"
locker_iterations() { wc -l <"$work/iterations"; }
locker_minimum() { [ "$(locker_iterations)" -ge "$mx_min" ]; }
locker='
    . "$1"
    while :; do
        slot_lock
        c=$(cat "$2/counter")
        echo "$$ enter, counter $c" >>"$2/events"
        [ "$c" = 0 ] || grep -qx "$c" "$2/killed" || echo "$$ found $c" >>"$2/violations"
        echo $$ >"$2/counter.$$" && mv -f "$2/counter.$$" "$2/counter"
        sleep 0.05
        echo 0 >"$2/counter.$$" && mv -f "$2/counter.$$" "$2/counter"
        echo "$$ leave" >>"$2/events"
        slot_unlock
        echo >>"$2/iterations"
        [ ! -f "$2/stop" ] || exit 0
    done'
lockers=()
for i in $(seq $mx_lockers); do
    bash -c 'exec 3>&2 2>/dev/null; while [ ! -f "$3/stop" ]; do bash -c "$1" locker "$2" "$3" 2>&3 & wait $!; done' \
        supervisor "$locker" "$gate" "$work" >"$work/locker$i.log" 2>&1 &
    lockers+=($!)
done
pids+=("${lockers[@]}")
start mx; start my; start mz
for i in $(seq $mx_polls); do start "poll$i"; done
kills=0
for i in $(seq $mx_kills); do
    sleep 0.2
    for t in $(seq 300); do
        c=$(cat "$work/counter")
        [ "$c" = 0 ] || grep -qx "$c" "$work/killed" || break
        c=0
        sleep 0.01
    done
    [ "$c" != 0 ] || continue
    echo "$c" >>"$work/killed"
    echo "test kills $c" >>"$work/events"
    kill -9 "$c" 2>/dev/null && kills=$((kills + 1))
done
wait_tenths=100 until_true locker_minimum ||
    fail "the lockers took the lock only $(locker_iterations) times in 10 s (minimum $mx_min)"
wait_tenths=100 until_true grep -q 'broke the lock of dead pid' "$work"/locker*.log "$work"/poll*.log 2>/dev/null ||
    fail "no killed locker's lock was broken in 10 s"
touch "$work/stop"
for p in "${lockers[@]}"; do wait "$p" || fail "a locker's supervisor failed"; done
[ ! -s "$work/violations" ] ||
    fail "two processes held the lock at once: $(head -n 5 "$work/violations"); each take, release and break is in $work/events"
[ $kills -ge $((mx_kills * 4 / 5)) ] || fail "only $kills of $mx_kills lockers were killed holding the lock"
shell_errors "$work"/locker*.log "$work"/poll*.log && fail "a shell error under the lock's handoffs"
grep -l 'cannot take' "$work"/poll*.log && fail "a waiter gave up on the lock beside the lockers"
finish mx; finish my; finish mz
drain poll $mx_polls
until_true held 0 || fail "the pollers left slots behind"
# A locker killed while releasing the lock may have left it without an owner, which the next run removes.
"$gate" true >"$work/after-lockers.log" 2>&1 || fail "a run after the lockers failed"
until_true nolock || fail "the lock is left after the lockers"

# A waiter that finds the holder dead only after another broke its lock and a live holder took it leaves that holder's
# lock alone: its ps of the dead holder is slowed for 4 s, while the live holder breaks the lock and takes it.
dead=$(sh -c 'echo $$')
printf '%s\nThu Jan  1 00:00:00 2020\n' "$dead" >"$ANTS_CHECK_SLOT_DIR/lock"
mkdir "$work/late"
printf '#!/bin/sh\ncase " $* " in *" %s "*) touch "%s"; sleep 4; touch "%s.done" ;; esac\nexec %s "$@"\n' \
    "$dead" "$work/late.ps" "$work/late.ps" "$(command -v ps)" >"$work/late/ps"
chmod +x "$work/late/ps"
(PATH="$work/late:$PATH" exec "$gate" touch "$work/late.ran" >"$work/late.log" 2>&1) &
pids+=($!)
until_true test -f "$work/late.ps" || fail "the late waiter never checked the dead holder"
bash -c '. "$1"; slot_lock; echo $$ >"$2/c.locked"; while [ ! -f "$2/c.release" ]; do sleep 0.05; done; slot_unlock' \
    holder "$gate" "$work" >"$work/c.log" 2>&1 &
pids+=($!)
until_true test -s "$work/c.locked" || fail "a live holder did not take the dead holder's lock"
("$gate" touch "$work/d.ran" >"$work/d.log" 2>&1) &
pids+=($!)
[ ! -f "$work/late.ps.done" ] || fail "the live holder took the lock only after the late waiter's slowed ps"
grep -q "broke the lock of dead pid $dead" "$work/c.log" || fail "the live holder did not break the dead holder's lock"
until_true test -f "$work/late.ps.done" || fail "the late waiter's slowed ps never returned"
sleep 1.5
! grep -q 'broke the lock' "$work/late.log" || fail "the late waiter broke a lock: $(cat "$work/late.log")"
owner=$(head -n 1 "$ANTS_CHECK_SLOT_DIR/lock" 2>/dev/null || echo none)
[ "$owner" = "$(cat "$work/c.locked")" ] || fail "the late waiter broke a live holder's lock: now owned by $owner"
[ ! -f "$work/d.ran" ] && queued 0 || fail "a run took the lock while a live holder held it"
touch "$work/c.release"
until_true test -f "$work/late.ran" || fail "the late waiter did not run after the holder unlocked"
until_true test -f "$work/d.ran" || fail "the third run did not run after the holder unlocked"
until_true held 0 || fail "the late waiter left its slot"
until_true nolock || fail "the late waiter left the lock"

# A waiter on a live holder stuck with the lock (stopped, or its ps hanging) names it once, then runs once it is freed.
bash -c '. "$1"; slot_lock; echo $$ >"$2/stuck.locked"; while [ ! -f "$2/stuck.release" ]; do sleep 0.05; done
    slot_unlock' holder "$gate" "$work" >"$work/stuck-holder.log" 2>&1 &
pids+=($!)
until_true test -s "$work/stuck.locked" || fail "the stuck holder did not take the lock"
(ANTS_CHECK_SLOT_STUCK=1 exec "$gate" true >"$work/stuck.log" 2>&1) &
stuck=$!
pids+=($stuck)
until_true grep -q "held for 1s and more by pid $(cat "$work/stuck.locked")\$" "$work/stuck.log" ||
    fail "a waiter on a stuck holder does not name it: $(cat "$work/stuck.log")"
sleep 1.5
touch "$work/stuck.release"
wait "$stuck" || fail "the waiter on a stuck holder failed once it was freed"
[ "$(grep -c "slot directory's lock" "$work/stuck.log")" -eq 1 ] || fail "the stuck holder is named more than once"

# A lock whose holder died is broken: a dead PID, or a live PID with another start time (a reused PID).
dead=$(sh -c 'echo $$')
printf '%s\nThu Jan  1 00:00:00 2020\n' "$dead" >"$ANTS_CHECK_SLOT_DIR/lock"
wait_tenths=50 until_true "$gate" true 2>"$work/deadlock.log" || fail "the lock of a dead holder was not broken"
grep -q "broke the lock of dead pid $dead" "$work/deadlock.log" || fail "the broken lock is not reported"
printf '%s\nThu Jan  1 00:00:00 2020\n' "$$" >"$ANTS_CHECK_SLOT_DIR/lock"
wait_tenths=50 until_true "$gate" true 2>"$work/reused.log" || fail "the lock of a reused PID was not broken"
[ ! -e "$ANTS_CHECK_SLOT_DIR/lock" ] || fail "the lock of a reused PID is left"

# A taker whose link of its owner file as the lock fails leaves no lock, and takes it on its next try.
mkdir "$work/failln"
printf '#!/bin/sh\ncase "$*" in */lock) [ -f "%s" ] || { touch "%s"; exit 1; } ;; esac\nexec /bin/ln "$@"\n' \
    "$work/failln.failed" "$work/failln.failed" >"$work/failln/ln"
chmod +x "$work/failln/ln"
(PATH="$work/failln:$PATH" exec "$gate" touch "$work/failln.ran" >"$work/failln.log" 2>&1) &
pids+=($!)
wait_tenths=25 until_true test -f "$work/failln.ran" || fail "a taker whose link failed did not run its command at once"
[ -f "$work/failln.failed" ] || fail "the fake ln never failed"
until_true held 0 || fail "the taker whose link failed left its slot"
until_true nolock || fail "the taker whose link failed left the lock"
leftover=$(ls -A "$ANTS_CHECK_SLOT_DIR" | grep '^lock' || true)
[ -z "$leftover" ] || fail "the taker whose link failed left: $leftover"

# A taker whose link went into an older gate's lock directory, which is then broken and replaced by a live waiter's
# lock file, takes no lock it does not hold and does not end: whether the swap comes before it tells the directory
# from the owner file (fake ln) or before it removes its link from the directory (fake rm, which then fails).
sleep 600 &
swapper=$!
pids+=($swapper)
printf '%s\n%s\n' "$swapper" "$(LC_ALL=C TZ=UTC0 ps -o lstart= -p "$swapper" | xargs)" >"$work/lock-of-swapper"
for race in ln rm; do
    mkdir "$work/swap$race"
    cat >"$work/swap$race/swap" <<EOF
#!/bin/sh
[ ! -f "$work/swap$race.done" ] || exit 0
touch "$work/swap$race.done"
/bin/rm -rf "$ANTS_CHECK_SLOT_DIR/lock"
/bin/cp "$work/lock-of-swapper" "$ANTS_CHECK_SLOT_DIR/lock.swap"
/bin/mv "$ANTS_CHECK_SLOT_DIR/lock.swap" "$ANTS_CHECK_SLOT_DIR/lock"
EOF
    cat >"$work/swap$race/ln" <<EOF
#!/bin/sh
case "\$2" in
*/lock)
    [ -f "$work/swap$race.done" ] && exec /bin/ln "\$@"
    mkdir "\$2" && /bin/ln "\$@"
    [ $race = rm ] || "$work/swap$race/swap"
    exit 0
    ;;
esac
exec /bin/ln "\$@"
EOF
    cat >"$work/swap$race/rm" <<EOF
#!/bin/sh
case "\$*" in */lock/lock-owner.*) [ $race = ln ] || "$work/swap$race/swap" ;; esac
exec /bin/rm "\$@"
EOF
    chmod +x "$work/swap$race/swap" "$work/swap$race/ln" "$work/swap$race/rm"
    (PATH="$work/swap$race:$PATH" exec "$gate" touch "$work/swap$race.ran" >"$work/swap$race.log" 2>&1) &
    pids+=($!)
    until_true test -f "$work/swap$race.done" || fail "the fake $race never swapped the lock"
    sleep 1
    queued 0 || fail "a taker queued while the swapped-in lock was held (race at $race)"
    [ "$(head -n 1 "$ANTS_CHECK_SLOT_DIR/lock" 2>/dev/null)" = "$swapper" ] ||
        fail "the swapped-in lock was taken from its live holder (race at $race)"
    /bin/rm -f "$ANTS_CHECK_SLOT_DIR/lock"
    until_true test -f "$work/swap$race.ran" || fail "the taker did not run once the swapped-in lock freed ($race)"
    ! grep -q 'Not a directory' "$work/swap$race.log" || fail "the race at $race printed a shell error"
    until_true held 0 || fail "the taker of the swapped lock left its slot (race at $race)"
done
kill -9 "$swapper"

# A live waiter's owner file, empty while it is being written, is kept; once its process is gone, it is removed.
sleep 600 &
live=$!
pids+=($live)
: >"$ANTS_CHECK_SLOT_DIR/lock-owner.$live"
"$gate" true >"$work/owner-live.log" 2>&1 || fail "a run beside a live waiter's owner file failed"
[ -f "$ANTS_CHECK_SLOT_DIR/lock-owner.$live" ] || fail "the owner file of a live waiter was removed"
kill -9 "$live"
wait "$live" 2>/dev/null || true
"$gate" true >"$work/owner-dead.log" 2>&1 || fail "a run beside a dead waiter's owner file failed"
[ ! -f "$ANTS_CHECK_SLOT_DIR/lock-owner.$live" ] || fail "the owner file of a dead waiter was not removed"

# An owner file left by a dead process given the PID of a live taker, with another start time or empty, is replaced
# rather than linked as the lock's owner: a waiter leaves the live holder's lock alone, and its unlock frees it.
for stale in 'Thu Jan  1 00:00:00 2020' ''; do
    if [ -n "$stale" ]; then n=old; else n=empty; fi
    rm -f "$work/s.locked" "$work/s.release" "$work/t.locked"
    bash -c '. "$1"; f="$slot_dir/lock-owner.$$"
        if [ -n "$3" ]; then printf "%s\n%s\n" "$$" "$3" >"$f"; else : >"$f"; fi
        slot_lock; echo $$ >"$2/s.locked"
        while [ ! -f "$2/s.release" ]; do sleep 0.05; done; slot_unlock' \
        stale "$gate" "$work" "$stale" >"$work/stale-$n.log" 2>&1 &
    pids+=($!)
    until_true test -s "$work/s.locked" || fail "a taker with a stale owner file of its PID ($n) did not take the lock"
    bash -c '. "$1"; slot_lock; echo $$ >"$2/t.locked"; slot_unlock' \
        other "$gate" "$work" >"$work/stale-other-$n.log" 2>&1 &
    other=$!
    pids+=($other)
    sleep 5
    [ ! -f "$work/t.locked" ] || fail "a waiter took a live holder's lock beside its PID's stale owner file ($n)"
    ! grep -q broke "$work/stale-other-$n.log" || fail "a waiter broke a live holder's lock ($n)"
    touch "$work/s.release"
    until_true test -f "$work/t.locked" || fail "the waiter did not take the lock once the holder released it ($n)"
    wait "$other" || fail "the waiter beside a stale owner file failed ($n)"
    until_true nolock || fail "the lock is left after a stale owner file ($n)"
done

# A taker whose owner file is removed after slot_owner wrote it (as a sweep removes a fresh owner file just renamed over
# a dead same-PID one) links no empty lock: it writes the file again and takes a lock naming it, which it releases.
rm -f "$work/gone.locked"
bash -c '. "$1"; eval "real_$(declare -f slot_owner)"
    gone=0
    slot_owner() { real_slot_owner; [ $gone -ge 3 ] || { rm -f "$slot_dir/lock-owner.$$"; gone=$((gone + 1)); }; }
    slot_lock; slot_read "$slot_dir/lock" && [ "$slot_rpid" = $$ ] && echo $$ >"$2/gone.locked"; slot_unlock' \
    gone "$gate" "$work" >"$work/gone.log" 2>&1 &
gone=$!
pids+=($gone)
wait_tenths=100 until_true test -s "$work/gone.locked" || fail "a taker whose owner file was removed took no lock naming it"
wait "$gone" || fail "a taker whose owner file was removed failed"
until_true nolock || fail "a taker whose owner file was removed left the lock"
shell_errors "$work/gone.log" && fail "a taker whose owner file was removed printed a shell error"

# --status marks a dead waiter's queue entry dead and leaves it out of the count, and a waiter reclaims it.
dead=$(sh -c 'echo $$')
printf '%s\nThu Jan  1 00:00:00 2020\n%s\ngone\n' "$dead" "$(date +%s)" >"$ANTS_CHECK_SLOT_DIR/queue/999999999999"
status_out=$("$gate" --status)
grep -q "pid $dead, waiting 0 min: gone (dead)" <<<"$status_out" || fail "--status does not mark a dead waiter: $status_out"
grep -q 'queue: 0 waiting' <<<"$status_out" || fail "--status counts a dead waiter: $status_out"
"$gate" true >"$work/dead-waiter.log" 2>&1 || fail "a run beside a dead waiter failed"
queued 0 || fail "a dead waiter's queue entry was not reclaimed"
grep -q "reclaiming queue entry 999999999999 of dead pid $dead\$" "$work/dead-waiter.log" ||
    fail "the reclaim of a dead waiter's entry does not name its pid once"
# An entry left incomplete by a writer that died under the lock is reclaimed rather than block the queue's head.
: >"$ANTS_CHECK_SLOT_DIR/queue/000000000000"
wait_tenths=50 until_true "$gate" true 2>"$work/incomplete.log" || fail "an incomplete queue entry blocked the queue"
queued 0 || fail "an incomplete queue entry was not reclaimed"
grep -q 'reclaiming queue entry [0-9]* left incomplete$' "$work/incomplete.log" ||
    fail "the reclaim of an incomplete entry is not reported as such"
shell_errors "$work"/*.log && fail "a run printed a shell error"

echo "test-check-slot: all passed"
