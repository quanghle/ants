# Raise the soft Unix open-file limit for Cargo's default test concurrency, never lowering it or failing if a
# platform has no such limit or cannot raise it. launchd's 256 is too low for simultaneous test runtimes and Git pipes.
raise_check_open_files() {
    local target=10240 soft hard
    soft=$(ulimit -Sn 2>/dev/null) || return 0
    hard=$(ulimit -Hn 2>/dev/null) || return 0
    case "$soft" in unlimited) return 0 ;; ''|*[!0-9]*) return 0 ;; esac
    if [ "$soft" -ge "$target" ]; then return 0; fi
    case "$hard" in
        unlimited) ;;
        ''|*[!0-9]*) return 0 ;;
        *) if [ "$hard" -lt "$target" ]; then target=$hard; fi ;;
    esac
    if [ "$target" -gt "$soft" ]; then
        ulimit -Sn "$target" 2>/dev/null || printf 'check: could not raise the open-file limit from %s to %s\n' "$soft" "$target" >&2
    fi
}
