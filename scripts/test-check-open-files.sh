#!/usr/bin/env bash
# The Unix checks raise a low soft open-file limit, preserving a higher one and reporting failures; the detached
# macOS launcher gives its children the same limit before Cargo starts.
set -euo pipefail

cd "$(dirname "$0")/.."
. scripts/check-open-files.sh
fail() { printf 'test-check-open-files: FAIL: %s\n' "$*" >&2; exit 1; }

case "$(uname -s)" in
    Darwin|Linux)
        soft=$(ulimit -Sn)
        hard=$(ulimit -Hn)
        if [ "$soft" != unlimited ] && [ "$soft" -gt 10240 ] 2>/dev/null; then
            raise_check_open_files
            [ "$(ulimit -Sn)" = "$soft" ] || fail "lowered an existing higher soft limit"
        fi
        if [ "$hard" = unlimited ] || [ "$hard" -ge 10240 ] 2>/dev/null; then
            (
                ulimit -Sn 256
                raise_check_open_files
                [ "$(ulimit -Sn)" = 10240 ] || fail "did not raise 256 to 10240"
            )
        fi
        (
            ulimit() {
                case "$1" in
                    -Sn) if [ "$#" -eq 1 ]; then echo 256; else echo "$2" > "$raised"; fi ;;
                    -Hn) echo 512 ;;
                esac
            }
            raised=$(mktemp)
            trap 'rm -f "$raised"' EXIT
            raise_check_open_files
            [ "$(cat "$raised")" = 512 ] || fail "raised beyond a finite hard limit"
        )
        (
            ulimit() {
                case "$1" in
                    -Sn) if [ "$#" -eq 1 ]; then echo 256; else return 1; fi ;;
                    -Hn) echo unlimited ;;
                esac
            }
            report=$(raise_check_open_files 2>&1)
            [ "$report" = "check: could not raise the open-file limit from 256 to 10240" ] || fail "did not report a failed raise"
        )
        ;;
esac

python3 - <<'PY'
import os
import plistlib
import runpy
from pathlib import Path

launcher = runpy.run_path("scripts/ants-build")
job = launcher["job"]("test", Path("/tmp/job"), "gui/1/test", ["cargo", "test"], "/checkout",
                     {"PATH": "/tools", "CARGO_TARGET_DIR": "/target", "ANTS_HOME": "/ants",
                      "ANTS_SCRATCH_TARGETS": "/scratch", "SECRET": "no"})
assert job["SoftResourceLimits"] == {"NumberOfFiles": 10240}
assert job["KeepAlive"] is False and job["ProcessType"] == "Interactive"
assert job["WorkingDirectory"] == "/checkout"
assert job["ProgramArguments"][-2:] == ["cargo", "test"]
assert job["EnvironmentVariables"] == {"PATH": "/tools", "CARGO_TARGET_DIR": "/target",
                                       "ANTS_HOME": "/ants", "ANTS_SCRATCH_TARGETS": "/scratch"}
assert plistlib.loads(plistlib.dumps(job)) == job
PY

echo "test-check-open-files: ok"
