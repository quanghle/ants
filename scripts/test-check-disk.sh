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
unset CARGO_TARGET_DIR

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

echo "test-check-disk: ok"
