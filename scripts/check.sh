#!/bin/sh
# Everything to pass before a change is done. ANTHUB_TEST_POSTGRES=postgres://USER:PASSWORD@HOST runs the tests on
# PostgreSQL too.
set -eu
cd "$(dirname "$0")/.."
export CARGO_BUILD_WARNINGS=deny
cargo fmt --all --check
cargo clippy --all-targets
cargo test
cargo deny --locked check
