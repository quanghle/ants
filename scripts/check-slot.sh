#!/usr/bin/env bash
# Machine-wide check slots: at most ANTS_CHECK_SLOTS (default 3) builds hold a slot at once, the others wait their
# turn first-come, first-served, printing who holds the slots. scripts/check.sh takes a slot before building; this
# script runs any other command under one.
#
#   scripts/check-slot.sh [--] COMMAND [ARG]...   # run COMMAND holding a slot; exits with its status
#   scripts/check-slot.sh --status                # list the slots' holders and the queue, marking dead ones
#
# ANTS_CHECK_SLOTS=0 disables the gate. The slots live under ANTS_CHECK_SLOT_DIR (default /tmp/ants-check-slots), shared
# by every run on the machine using the same directory. A slot is released on exit, a signal included; one whose process
# died without releasing it (SIGKILL) is reclaimed by the next waiter. A command run under a slot (ANTS_CHECK_SLOT_HELD
# set) takes no second one, so scripts/check-slot.sh scripts/check.sh takes one slot. ANTS_CHECK_SLOT_LOG names a file
# each take, release and break of the internal lock is appended to, for debugging. A waiter never gives up on the
# directory's internal lock: a lock whose holder died is broken by one waiter at a time.
#
# Sourced (as scripts/check.sh does), it defines slot_acquire DESCRIPTION, which waits for a slot and releases it when
# the shell exits, and slot_status.

slot_n=${ANTS_CHECK_SLOTS:-3}
slot_dir=${ANTS_CHECK_SLOT_DIR:-/tmp/ants-check-slots}
slot_poll=${ANTS_CHECK_SLOT_POLL:-2}
# Seconds an older gate's lock directory may stay without an owner file before a waiter breaks it.
slot_grace=3
# Seconds a waiter waits on the lock of the same live holder before saying who holds it.
slot_stuck=${ANTS_CHECK_SLOT_STUCK:-10}
# A waiter sweeps the slots and the queue for dead processes' entries every this many polls.
slot_sweep_every=5
slot_ticket=
slot_me_lstart=
slot_rpid=
slot_rlstart=
slot_dead_files=()
slot_dead_texts=()

# With ANTS_CHECK_SLOT_LOG set, each take, release and break of the lock is appended to that file, for debugging.
slot_log() {
    [ -z "${ANTS_CHECK_SLOT_LOG:-}" ] || echo "$$ $*" >>"$ANTS_CHECK_SLOT_LOG"
}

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

# Reads the owner recorded in file $1, its PID and start time, into slot_rpid and slot_rlstart. Fails, silently, where
# the file is gone or incomplete.
slot_read() {
    slot_rpid= slot_rlstart=
    { read -r slot_rpid && read -r slot_rlstart; } 2>/dev/null <"$1" && [ -n "$slot_rpid" ] && [ -n "$slot_rlstart" ]
}

# Whether process $1, started at $2, is known to have ended. Where ps cannot tell, it is not: nothing is taken from a
# process that may run.
slot_dead() {
    local now status=0
    now=$(slot_lstart "$1") || status=$?
    case $status in
    0) [ "$now" != "$2" ] ;;
    1) [ -z "$now" ] ;;
    *) return 1 ;;
    esac
}

# Whether no process $1 runs, as ps says.
slot_gone() {
    local status=0
    slot_lstart "$1" >/dev/null || status=$?
    [ $status -eq 1 ]
}

# Whether the owner recorded in file $1 still runs: 0 alive, 1 dead, 2 unreadable (the file is gone or incomplete,
# which is never taken for dead).
slot_alive() {
    slot_read "$1" || return 2
    slot_dead "$slot_rpid" "$slot_rlstart" && return 1
    return 0
}

# The owner $1 (PID and start time on two lines) as part of a file name.
slot_key() {
    local k=${1//$'\n'/.}
    k=${k// /_}
    echo "${k//:/-}"
}

# Writes this shell's owner file, lock-owner.PID, unless it already names this shell. It is written whole under another
# name and renamed into place, so that no one reads a half-written owner. A file left by a dead process given the same
# PID is replaced rather than reused, as it would make a live holder's lock look dead; renaming over it leaves any
# link to it, such as a dead process's lock, as it was.
slot_owner() {
    local f="$slot_dir/lock-owner.$$" pid= lstart=
    [ -n "$slot_me_lstart" ] || slot_me_lstart=$(slot_lstart $$) || true
    { read -r pid && read -r lstart; } 2>/dev/null <"$f" || true
    [ "$pid" != "$$" ] || [ "$lstart" != "$slot_me_lstart" ] || return 0
    printf '%s\n%s\n' "$$" "$slot_me_lstart" >"$slot_dir/lock-owner.new.$$" &&
        mv -f "$slot_dir/lock-owner.new.$$" "$f"
}

# Removes owner file $1 if it still names the dead process $2 (PID and start time on two lines); fails where it does not,
# or where another remover is at it. Removers take turns: the one that links this shell's owner file to
# $3.<the dead process> holds that claim, and while it does, file $1 cannot change, as its owner is dead and only the
# claim's holder removes it. A claim whose holder died is removed the same way, under a claim of the same base named for
# that holder, for the next try.
slot_unlink_dead() {
    local claim status=1
    claim=$3.$(slot_key "$2")
    slot_owner
    if ! ln "$slot_dir/lock-owner.$$" "$claim" 2>/dev/null; then
        if slot_read "$claim" && slot_dead "$slot_rpid" "$slot_rlstart"; then
            slot_unlink_dead "$claim" "$slot_rpid"$'\n'"$slot_rlstart" "$3" || true
        fi
        return 1
    fi
    if slot_read "$1" && [ "$slot_rpid"$'\n'"$slot_rlstart" = "$2" ]; then
        slot_log "unlink ${1##*/} of dead ${2%%$'\n'*}"
        rm -f "$1"
        status=0
    fi
    rm -f "$claim"
    return $status
}

# The state is changed only under this lock, held for milliseconds. The lock is a file naming its holder (its PID, then
# its start time), this shell's owner file hard-linked into place whole: no lock is ever without its owner, so a holder
# killed at any point, its ln included (as by a Ctrl-C to its process group), leaves one that names it, which its own
# release recognises and another run breaks. A waiter keeps trying until it has the lock. A dead holder's lock is
# removed by one waiter at a time (see slot_unlink_dead), so a lock taken since is never touched.
# An optional condition can end the wait when a non-head waiter's candidates to reclaim disappear.
slot_lock() {
    local owner="$slot_dir/lock-owner.$$" lock="$slot_dir/lock" checked= checked_at=0 held_by= held_since=0 told=
    local idle_ino= idle_since=0 ino
    while :; do
        [ -z "${1:-}" ] || "$1" || return 1
        slot_owner || true
        # The lock directory of a gate older than this one is held by that gate: ln would link the file inside it. The
        # owner file is touched first, so that the lock's mtime is that of its take, not of a wait begun minutes
        # before, as an older gate removes a lock found a minute old. touch -c creates no owner file where a sweep
        # removed it since slot_owner: an empty one linked as the lock would name no one, and never be released.
        if [ ! -d "$lock" ] && touch -c "$owner" 2>/dev/null && ln "$owner" "$lock" 2>/dev/null; then
            # The lock is this shell's only if it is the owner file itself: a directory linked into may have been
            # broken and replaced by another waiter's lock file since, and the link removed from it then fails with
            # "Not a directory", which must not end the check under errexit.
            [ ! "$lock" -ef "$owner" ] || { slot_log took; rm -f "$owner"; return 0; }
            rm -f "$lock/${owner##*/}" 2>/dev/null || true
        fi
        [ -z "${1:-}" ] || "$1" || return 1
        if [ -d "$lock" ]; then
            # An older gate's lock directory: its dead owner's file is removed as a lock is, and a directory left
            # without an owner file past slot_grace (the same one, by its inode) is removed with rmdir, which fails
            # once an owner file is moved into it.
            if slot_read "$lock/owner"; then
                idle_ino=
                if slot_dead "$slot_rpid" "$slot_rlstart" &&
                    slot_unlink_dead "$lock/owner" "$slot_rpid"$'\n'"$slot_rlstart" "$slot_dir/lock.break"; then
                    rmdir "$lock" 2>/dev/null || true
                    slot_say "broke an older gate's lock of dead pid $slot_rpid"
                fi
            elif ino=$(ls -di "$lock" 2>/dev/null) && read -r ino _ <<<"$ino" && [ -n "$ino" ]; then
                if [ "$ino" != "$idle_ino" ]; then
                    idle_ino=$ino idle_since=$SECONDS
                elif [ $((SECONDS - idle_since)) -gt "$slot_grace" ]; then
                    ! rmdir "$lock" 2>/dev/null || slot_say "broke a lock left without an owner"
                    idle_ino=
                fi
            fi
        elif slot_read "$lock"; then
            idle_ino=
            # A signal ending the shell while it held the lock releases it; a lock naming this PID with another start
            # time is a dead process's.
            [ "$slot_rpid" != "$$" ] || [ "$slot_rlstart" != "$slot_me_lstart" ] || {
                slot_log "took, held already"
                rm -f "$owner"
                return 0
            }
            # The same owner is checked at most once a second, as each check runs ps.
            if [ "$slot_rpid"$'\n'"$slot_rlstart" != "$checked" ] || [ $SECONDS -gt $checked_at ]; then
                checked="$slot_rpid"$'\n'"$slot_rlstart" checked_at=$SECONDS
                if slot_dead "$slot_rpid" "$slot_rlstart" &&
                    slot_unlink_dead "$lock" "$checked" "$slot_dir/lock.break"; then
                    slot_say "broke the lock of dead pid ${checked%%$'\n'*}"
                fi
            fi
            # A live holder stuck with the lock (stopped, or its ps hanging) is named once, for a hung run to be told.
            if [ "$slot_rpid"$'\n'"$slot_rlstart" != "$held_by" ]; then
                held_by="$slot_rpid"$'\n'"$slot_rlstart" held_since=$SECONDS told=
            elif [ -z "$told" ] && [ $((SECONDS - held_since)) -ge "$slot_stuck" ]; then
                slot_say "waiting on the slot directory's lock, held for ${slot_stuck}s and more by pid $slot_rpid"
                told=1
            fi
        else
            idle_ino=
        fi
        sleep "$(printf '0.%02d' $((RANDOM % 16 + 5)))"
    done
}

# Releases the lock if this shell holds it. Only its holder removes a live holder's lock, so it cannot change between
# the check and the removal.
slot_unlock() {
    slot_read "$slot_dir/lock" && [ "$slot_rpid" = "$$" ] && [ "$slot_rlstart" = "$slot_me_lstart" ] || return 0
    slot_log released
    rm -f "$slot_dir/lock"
}

# Without the lock: collects the slots and queue entries of dead processes, for slot_reclaim, and removes the owner
# files and claims to break a lock that dead processes left.
slot_sweep() {
    local f pid status
    slot_dead_files=() slot_dead_texts=()
    for f in "$slot_dir"/slots/* "$slot_dir"/queue/*; do
        [ -f "$f" ] || continue
        # An incomplete entry is collected too: as entries are written under the lock, one still the same there was
        # left by a writer that died. A slot released without the lock can disappear between the glob and the read:
        # recheck unreadable entries before collecting them so they do not send a non-head waiter to the lock.
        status=0
        slot_alive "$f" || status=$?
        case $status in
        0) continue ;;
        2) [ -f "$f" ] && ! slot_alive "$f" || continue ;;
        esac
        slot_dead_files+=("$f")
        slot_dead_texts+=("$(cat "$f" 2>/dev/null || true)")
    done
    # Also the link a run killed while taking the lock left inside an older gate's lock directory.
    for f in "$slot_dir"/lock-owner.* "$slot_dir"/lock/lock-owner.*; do
        pid=${f##*.}
        [ -f "$f" ] && [ "$pid" != "$$" ] || continue
        # An empty or half-written file is being written by a live process, told by its PID alone.
        if slot_read "$f"; then
            slot_dead "$slot_rpid" "$slot_rlstart" || continue
        else
            slot_gone "$pid" || continue
        fi
        rm -f "$f"
    done
    for f in "$slot_dir"/lock.break.*; do
        slot_read "$f" && slot_dead "$slot_rpid" "$slot_rlstart" || continue
        slot_unlink_dead "$f" "$slot_rpid"$'\n'"$slot_rlstart" "$slot_dir/lock.break" || true
    done
    return 0
}

# A non-head waiter can stop waiting for the lock if every candidate it swept has since vanished or become live.
slot_reclaim_needed() {
    local f
    for f in "${slot_dead_files[@]}"; do
        [ -f "$f" ] || continue
        slot_alive "$f" && continue
        return 0
    done
    slot_dead_files=() slot_dead_texts=()
    return 1
}

# Under the lock: removes the entries slot_sweep found dead or incomplete that are still there unchanged.
slot_reclaim() {
    local i f pid why
    [ ${#slot_dead_files[@]} -gt 0 ] || return 0
    for i in "${!slot_dead_files[@]}"; do
        f=${slot_dead_files[$i]}
        [ -f "$f" ] && [ "$(cat "$f" 2>/dev/null)" = "${slot_dead_texts[$i]}" ] || continue
        pid=${slot_dead_texts[$i]%%$'\n'*}
        if [ -n "$pid" ]; then why="of dead pid $pid"; else why="left incomplete"; fi
        slot_say "reclaiming $(basename "$(dirname "$f")") entry $(basename "$f") $why"
        rm -f "$f"
    done
    slot_dead_files=() slot_dead_texts=()
}

slot_count() {
    local n=0 f
    for f in "$slot_dir/$1"/*; do
        [ -f "$f" ] && n=$((n + 1))
    done
    echo $n
}

# The whole minutes since a recorded Unix time, at least zero if the clock moved back.
slot_age() {
    local since=${1:-} now=${2:-$(date +%s)}
    since=${since:-$now}
    [ "$since" -le "$now" ] || since=$now
    echo $(((now - since) / 60))
}

# The time recorded on an entry's third line.
slot_since() {
    local pid lstart since
    { read -r pid && read -r lstart && read -r since; } 2>/dev/null <"$1" || return 1
    [ -n "$since" ] || return 1
    echo "$since"
}

# One line per entry of slots/ or queue/ ($1): PID, since when, and what it runs; with $2 set, an entry whose process
# is dead is marked so.
slot_list() {
    local f pid lstart since what now mark age
    now=$(date +%s)
    case "$1" in slots) age=held ;; queue) age=waiting ;; esac
    for f in "$slot_dir/$1"/*; do
        [ -f "$f" ] || continue
        pid= lstart= since=$now what= mark=
        { read -r pid && read -r lstart && read -r since && read -r what; } 2>/dev/null <"$f" || true
        if [ -n "${2:-}" ] && [ -n "$pid" ] && slot_dead "$pid" "$lstart"; then mark=' (dead)'; fi
        printf '  pid %s, %s %s min: %s%s\n' "$pid" "$age" "$(slot_age "$since" "$now")" "$what" "$mark"
    done
}

# The number of lines of slot_list output $1 not marked dead.
slot_live() {
    local n=0 l
    while IFS= read -r l; do
        case $l in '' | *' (dead)') ;; *) n=$((n + 1)) ;; esac
    done <<<"$1"
    echo $n
}

# Lists the slots' holders and the queue; dead entries, left for the next waiter to reclaim, are marked and not counted.
slot_status() {
    local slots queue
    slots=$(slot_list slots mark)
    queue=$(slot_list queue mark)
    printf 'slots: %s of %s taken (%s)\n' "$(slot_live "$slots")" "$slot_n" "$slot_dir"
    [ -z "$slots" ] || printf '%s\n' "$slots"
    printf 'queue: %s waiting\n' "$(slot_live "$queue")"
    [ -z "$queue" ] || printf '%s\n' "$queue"
}

# Releases the slot or queue entry, and the lock if a signal ended the shell holding it. The entry is this shell's own,
# so it is removed without the lock: a waiter that saw it just waits one poll more. A further signal ends the release,
# leaving what it did not remove to be reclaimed by the next waiter.
slot_release() {
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM
    [ -z "$slot_ticket" ] || rm -f "$slot_dir/slots/$slot_ticket" "$slot_dir/queue/$slot_ticket"
    rm -f "$slot_dir/slot-new.$$"
    slot_unlock
    rm -f "$slot_dir/lock-owner.$$" "$slot_dir/lock-owner.new.$$"
    slot_ticket=
}

# Waits for a slot, first-come, first-served, and holds it until the shell exits. $1 says what runs, for the list.
slot_acquire() {
    local what=${1:-$PWD} next head taken shown= view f queued polls=0
    case "$slot_n" in
    '' | *[!0-9]*) slot_say "ANTS_CHECK_SLOTS must be a number, not '$slot_n'"; return 1 ;;
    esac
    [ "$slot_n" -gt 0 ] || return 0
    slot_me_lstart=$(slot_lstart $$) || true
    if [ -z "$slot_me_lstart" ]; then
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

    slot_lock
    next=$(cat "$slot_dir/next" 2>/dev/null || echo 0)
    next=$((10#${next:-0} + 1))
    echo "$next" >"$slot_dir/next"
    slot_ticket=$(printf '%012d' "$next")
    printf '%s\n%s\n%s\n%s\n' "$$" "$slot_me_lstart" "$(date +%s)" "$what" >"$slot_dir/queue/$slot_ticket"
    slot_unlock

    # The lock is taken only to reclaim what the sweep found dead, or by the head of the queue when a slot looks free:
    # with a long queue, every waiter taking it on each poll keeps it busy and starves the head. Read without the lock,
    # the head and the slots can only be stale in the waiter's disfavour: tickets only grow, so no entry ever goes
    # ahead of a waiter's, and a slot is freed by its holder without the lock. The head checks again under the lock.
    while :; do
        [ $((polls % slot_sweep_every)) -ne 0 ] || slot_sweep
        polls=$((polls + 1))
        head=
        for f in "$slot_dir"/queue/*; do
            [ -f "$f" ] && { head=${f##*/}; break; }
        done
        taken=$(slot_count slots)
        if [ ${#slot_dead_files[@]} -gt 0 ] || { [ "$head" = "$slot_ticket" ] && [ "$taken" -lt "$slot_n" ]; }; then
            if [ "$head" = "$slot_ticket" ] && [ "$taken" -lt "$slot_n" ]; then
                slot_lock
            else
                slot_lock slot_reclaim_needed || continue
            fi
            slot_reclaim
            head=
            for f in "$slot_dir"/queue/*; do
                [ -f "$f" ] && { head=${f##*/}; break; }
            done
            taken=$(slot_count slots)
            if [ "$head" = "$slot_ticket" ] && [ "$taken" -lt "$slot_n" ]; then
                # A queued timestamp is not a held timestamp. Replace the entry whole, then move it between the
                # queue and slots atomically; readers see either the complete queue entry or the complete slot.
                if ! printf '%s\n%s\n%s\n%s\n' "$$" "$slot_me_lstart" "$(date +%s)" "$what" >"$slot_dir/slot-new.$$" ||
                    ! mv -f "$slot_dir/slot-new.$$" "$slot_dir/queue/$slot_ticket" ||
                    ! mv -f "$slot_dir/queue/$slot_ticket" "$slot_dir/slots/$slot_ticket"; then
                    rm -f "$slot_dir/slot-new.$$"
                    slot_unlock
                    slot_say "cannot record the take time for $slot_ticket"
                    return 1
                fi
                slot_unlock
                break
            fi
            slot_unlock
        fi
        queued=$(slot_since "$slot_dir/queue/$slot_ticket") || { slot_say "cannot read the queue time for $slot_ticket"; return 1; }
        view=$(slot_list slots; printf 'ahead in the queue: %s (waiting %s min)\n' \
            "$(($(ls "$slot_dir/queue" | sed -n "/^$slot_ticket\$/q;p" | wc -l)))" "$(slot_age "$queued")")
        if [ "$view" != "$shown" ]; then
            slot_say "waiting for a check slot ($taken of $slot_n taken), held by:"
            printf '%s\n' "$view" >&2
            if [ -z "$shown" ] && [ ! -t 0 ]; then
                slot_say "not on a terminal: if this is an agent's turn, run it as a background job that outlives"
                slot_say "the turn instead (docs/operations.md#running-a-gated-check-in-the-background)"
            fi
            shown=$view
        fi
        # Jittered, half to one and a half polls: waiters that queued together, no longer spread by taking the lock,
        # would poll in step, each next head having looked just before the slot freed, a whole poll late. The head,
        # the only waiter a freed slot is for, looks four times as often, without the lock while the slots are full.
        sleep "$(LC_ALL=C awk -v p="$slot_poll" -v r=$RANDOM -v h=$([ "$head" = "$slot_ticket" ] && echo 4 || echo 1) \
            'BEGIN { printf "%.3f", p * (0.5 + r / 32768) / h }')"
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
-h | --help | '') sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
--) shift ;;
esac
[ $# -gt 0 ] || { slot_say "no command given"; exit 2; }

slot_acquire "$PWD: $*"
# The command runs in the background, keeping stdin, so that a signal ends the wait at once. Job control gives it its
# own process group and leaves SIGINT at its default, as for a foreground command: tests can interrupt their children
# with it. Turn it off again once started so Bash does not print a job notification on completion.
child=
slot_stop() {
    [ -n "$child" ] || return 0
    kill -TERM -- "-$child" 2>/dev/null || kill -TERM "$child" 2>/dev/null || true
}
trap 'slot_stop; exit 143' TERM
trap 'slot_stop; exit 130' INT
trap 'slot_stop; exit 129' HUP
set -m
"$@" <&0 &
child=$!
set +m
status=0
wait "$child" || status=$?
child=
exit $status
