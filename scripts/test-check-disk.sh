#!/usr/bin/env bash
# The read-only disk guard of scripts/check.sh: failed, empty or malformed df output is reported and skipped; a short
# disk stops before running checks, and a readable disk above the floor lets them start.
set -euo pipefail

check=$(cd "$(dirname "$0")" && pwd)/check.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/scripts" "$work/bin" "$work/home" "$work/target"
cp "$check" "$work/scripts/check.sh"
printf 'raise_check_open_files() { :; }\n' > "$work/scripts/check-open-files.sh"
for script in test-check-disk test-check-open-files test-release-notes test-check-slot test-ci-workspace test-ci-test test-e2e-service test-nats-server test-footprint; do
    printf '#!/usr/bin/env bash\nexit 0\n' > "$work/scripts/$script.sh"
    chmod +x "$work/scripts/$script.sh"
done
printf 'pass\n' > "$work/scripts/test-release-packaging.py"
printf 'slot_acquire() { :; }\n' > "$work/scripts/check-slot.sh"
printf '#!/usr/bin/env bash\nexit 42\n' > "$work/bin/cargo"
chmod +x "$work/bin/cargo"
export HOME="$work/home" PATH="$work/bin:$PATH" ANTS_CHECK_SLOTS=0
export CARGO_TARGET_DIR=target

status=0
run() {
    status=0
    bash "$work/scripts/check.sh" >"$work/output" 2>&1 || status=$?
}
fail() { echo "test-check-disk: FAIL: $*" >&2; cat "$work/output" >&2; exit 1; }

df() { return 1; }
export -f df
run
[ "$status" -eq 42 ] || fail "failed df did not skip the guard and reach cargo (status $status)"
grep -q 'skipping the disk guard (df could not read target)' "$work/output" || fail "failed df was not reported"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 102400 0 0 100%% /\n'; return 1; }
export -f df
run
[ "$status" -eq 42 ] || fail "failed df with output did not skip the guard (status $status)"
grep -q 'skipping the disk guard (df could not read target)' "$work/output" || fail "failed df with output was not reported"

df() { return 0; }
export -f df
run
[ "$status" -eq 42 ] || fail "empty df output did not skip the guard (status $status)"
grep -q 'skipping the disk guard (df could not read target)' "$work/output" || fail "empty df was not reported"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 100\n'; }
export -f df
run
[ "$status" -eq 42 ] || fail "missing df fields did not skip the guard (status $status)"
grep -q 'skipping the disk guard (df could not read target)' "$work/output" || fail "missing df fields were not reported"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test bad 0 nope 0%% /\n'; }
export -f df
run
[ "$status" -eq 42 ] || fail "nonnumeric df fields did not skip the guard (status $status)"
grep -q 'skipping the disk guard (df could not read target)' "$work/output" || fail "nonnumeric df fields were not reported"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 102400 0 0 100%% /\n'; }
export -f df
run
[ "$status" -eq 1 ] || fail "a short disk did not refuse to build (status $status)"
grep -q 'below the floor of 15% or 50 GiB' "$work/output" || fail "a short disk did not name the floor"
grep -q 'not enough free disk to build' "$work/output" || fail "a short disk did not stop the check"
! grep -q '==> scripts/' "$work/output" || fail "a short disk ran the checks"

session="$HOME/.copilot/session-state/session"
mkdir -p "$session/files/checkout/target" "$session/files/warm/target" "$session/files/linked" \
    "$session/files/nested/target" "$session/files/nested/deeper/target" "$session/files/tracked/target"
printf 'session history\n' > "$session/history.json"
printf 'source\n' > "$session/files/checkout/source"
printf 'output\n' > "$session/files/checkout/target/output"
printf 'output\n' > "$session/files/warm/target/output"
printf 'output\n' > "$session/files/nested/deeper/target/output"
printf 'output\n' > "$session/files/tracked/target/output"
for checkout in checkout warm nested tracked; do
    git -C "$session/files/$checkout" init -q
    printf 'target/\n' > "$session/files/$checkout/.gitignore"
    printf 'Signature: 8a477f597d28d172789f06886806bc55\n' > "$session/files/$checkout/target/CACHEDIR.TAG"
done
printf 'Signature: wrong\n' > "$session/files/nested/target/CACHEDIR.TAG"
git -C "$session/files/tracked" add -f target/output
ln -s "$session/files/checkout/target" "$session/files/linked/target"
touch -t 202001010000 "$session/files/checkout/target/output" "$session/files/checkout/target" \
    "$session/files/checkout/target/CACHEDIR.TAG" \
    "$session/files/nested/deeper/target/output" "$session/files/nested/deeper/target" \
    "$session/files/nested/target/CACHEDIR.TAG" "$session/files/nested/target" \
    "$session/files/tracked/target/output" "$session/files/tracked/target/CACHEDIR.TAG" "$session/files/tracked/target"
run
[ "$status" -eq 1 ] || fail "a short disk with session targets did not stop (status $status)"
grep -q "$session/files/checkout/target" "$work/output" || fail "cold Copilot checkout target was not listed"
! grep -q "$session/files/warm/target" "$work/output" || fail "warm Copilot target was listed"
! grep -q "$session/files/nested/deeper/target" "$work/output" || fail "nested Copilot target was listed"
! grep -q "$session/files/linked/target" "$work/output" || fail "linked Copilot target was listed"
! grep -q "$session/files/tracked/target" "$work/output" || fail "tracked Copilot target was listed"
[ "$(cat "$session/history.json")" = "session history" ] || fail "session history changed"
[ "$(cat "$session/files/checkout/source")" = source ] || fail "session checkout source changed"
[ -f "$session/files/checkout/target/output" ] || fail "disk guard deleted a target"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 104857600 0 52428800 50%% /\n'; }
export -f df
run
[ "$status" -eq 42 ] || fail "a roomy disk did not reach cargo (status $status)"
! grep -q 'skipping the disk guard' "$work/output" || fail "a readable disk was reported as skipped"

unset CARGO_TARGET_DIR
export ANTS_HOME="$work/ants"
checkout="$work/external/checkout"
mkdir -p "$checkout" "$ANTS_HOME/agents/dev/worktrees/thread" "$work/external/another" "$work/external/second/checkout"
for dir in "$checkout" "$ANTS_HOME/agents/dev/worktrees/thread" "$work/external/another" "$work/external/second/checkout"; do
    git -C "$dir" init -q
done
cp "$work/scripts/check.sh" "$work/scripts/original.sh"
for dir in "$checkout" "$ANTS_HOME/agents/dev/worktrees/thread" "$work/external/another" "$work/external/second/checkout"; do
    mkdir -p "$dir/scripts"
    cp "$work/scripts/original.sh" "$dir/scripts/check.sh"
    cp "$work/scripts/check-open-files.sh" "$work/scripts/check-slot.sh" "$dir/scripts/"
    for script in test-check-disk test-check-open-files test-release-notes test-check-slot test-ci-workspace test-ci-test test-e2e-service test-nats-server test-footprint; do
        cp "$work/scripts/$script.sh" "$dir/scripts/"
    done
    cp "$work/scripts/test-release-packaging.py" "$dir/scripts/"
done
cat > "$work/bin/cargo" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "${CARGO_TARGET_DIR-unset}" > "$CARGO_CAPTURE"
exit 42
EOF
chmod +x "$work/bin/cargo"
export CARGO_CAPTURE="$work/capture"
run_checkout() {
    status=0
    bash "$1/scripts/check.sh" >"$work/output" 2>&1 || status=$?
}
run_checkout "$checkout"
[ "$status" -eq 42 ] || fail "external checkout did not reach cargo (status $status)"
target=$(cat "$work/capture")
case "$target" in "$ANTS_HOME/scratch-targets/checkout-"*) ;; *) fail "external checkout target $target not under scratch root";; esac
[ -d "$target" ] && [ "$(cat "$target/.ants-checkout")" = "$(cd "$checkout" && pwd -P)" ] || fail "external checkout target or marker missing"
first=$target
run_checkout "$checkout"
[ "$(cat "$work/capture")" = "$first" ] || fail "checkout target changed between runs"
run_checkout "$work/external/another"
[ "$(cat "$work/capture")" != "$first" ] || fail "different checkouts shared a target"
run_checkout "$work/external/second/checkout"
[ "$(cat "$work/capture")" != "$first" ] || fail "same basename at different paths shared a target"
run_checkout "$ANTS_HOME/agents/dev/worktrees/thread"
[ "$(cat "$work/capture")" = unset ] || fail "ant worktree routed to scratch target"
export CARGO_TARGET_DIR="$work/explicit"
run_checkout "$checkout"
[ "$(cat "$work/capture")" = "$work/explicit" ] || fail "explicit Cargo target lost precedence"
unset CARGO_TARGET_DIR
export ANTS_SCRATCH_TARGETS="$work/override"
run_checkout "$checkout"
override=$(cat "$work/capture")
case "$override" in "$work/override/checkout-"*) ;; *) fail "scratch override not used";; esac
touch -t 202001010000 "$override/.ants-checkout" "$override"
bash "$checkout/scripts/check.sh" --help | grep -q 'not swept' || fail "help did not say overrides are not swept"
unset ANTS_SCRATCH_TARGETS
legacy="$work/private-tmp/legacy"
mkdir -p "$legacy/target"
git -C "$legacy" init -q
printf 'Signature: 8a477f597d28d172789f06886806bc55\n' > "$legacy/target/CACHEDIR.TAG"
touch -t 202001010000 "$legacy/target/CACHEDIR.TAG" "$legacy/target"
df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 102400 0 0 100%% /\n'; }
export -f df
export ANTS_CHECK_LEGACY_TMP="$work/private-tmp"
touch -t 202001010000 "$first/.ants-checkout" "$first"
run_checkout "$checkout"
[ "$status" -eq 1 ] || fail "guard did not stop before build for a short disk"
grep -q "$first" "$work/output" || fail "scratch target not listed"
! grep -q "$override" "$work/output" || fail "overridden scratch target was listed"
grep -q "$legacy/target" "$work/output" || fail "legacy target not listed read-only"
[ -f "$legacy/target/CACHEDIR.TAG" ] || fail "legacy target was deleted"

df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/test 104857600 0 52428800 50%% /\n'; }
export -f df
cat > "$work/bin/cargo" <<'EOF'
#!/usr/bin/env bash
if [ "$1" = build ] && [ "$2" = --release ]; then
    dir="${CARGO_TARGET_DIR:-target}${CARGO_BUILD_TARGET:+/$CARGO_BUILD_TARGET}/release"
    mkdir -p "$dir"
    touch "$dir/ants-node"
    chmod +x "$dir/ants-node"
    printf '%s\n' "$dir/ants-node" > "$CARGO_CAPTURE"
fi
if [ "$1" = deny ] && [ "$2" = --version ]; then exit 0; fi
exit 0
EOF
chmod +x "$work/bin/cargo"
cat > "$checkout/scripts/footprint.sh" <<'EOF'
#!/usr/bin/env bash
[ "$1" = --ants ] && [ -x "$2" ] && [ "$2" = "$(cat "$CARGO_CAPTURE")" ] || exit 43
printf '%s\n' "$2" > "$FOOTPRINT_CAPTURE"
EOF
chmod +x "$checkout/scripts/footprint.sh"
cat > "$work/bin/nats-server" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
chmod +x "$work/bin/nats-server"
uname() { echo Linux; }
export -f uname
export FOOTPRINT_CAPTURE="$work/footprint-capture"
unset CARGO_TARGET_DIR CARGO_BUILD_TARGET
status=0
bash "$checkout/scripts/check.sh" --footprint >"$work/output" 2>&1 || status=$?
[ "$status" -eq 0 ] || fail "external --footprint did not find the routed Cargo binary (status $status)"
grep -Fq "$ANTS_HOME/scratch-targets/checkout-" "$FOOTPRINT_CAPTURE" || fail "footprint did not get the external scratch binary"
export CARGO_TARGET_DIR="$work/explicit" CARGO_BUILD_TARGET="mock-target"
status=0
bash "$checkout/scripts/check.sh" --footprint >"$work/output" 2>&1 || status=$?
[ "$status" -eq 0 ] || fail "explicit Cargo target and target triple did not reach footprint (status $status)"
[ "$(cat "$FOOTPRINT_CAPTURE")" = "$work/explicit/mock-target/release/ants-node" ] || fail "footprint did not resolve the explicit Cargo target and triple"

echo "test-check-disk: ok"
