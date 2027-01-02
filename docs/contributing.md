# Contributing

Use the anthub repository for development. With `ANTHUB_CREDS` set, clone with
`ANTHUB_URL=https://anthub.quangle.net anthub clone ants` and open pull requests on anthub.

Workspace crates: `ants-proto` (wire types and NATS permissions, no I/O), `ants-client` (what a human's client shows and sends, with no I/O, and its reads and writes over a transport trait; also built for `wasm32-unknown-unknown`), `ants-sense` (built-in identity, memory and work provider), `ants-trail` (trails: Python scripts run by Monty in one-shot `ants subprocess` workers), `ants-process` (the start of a child process in the blocking pool and the wait for it that the daemon and the trail runner share, the wait on macOS by a kqueue of its own), `ants-native` (shared credential and CLI profile parsing), `ants-device` (standalone device selection and Anthub sign-in proofs), `ants-daemon` (bus, ACP pool, delivery, approvals, MCP server), `ants` (CLI and service binary), and `ants-test-support` (test helpers).

Run the full CI check suite locally before submitting changes (`rust-toolchain.toml` pins Rust 1.100):

```sh
scripts/check.sh               # fmt, clippy, the wasm32 check of ants-client, test, and cargo-deny with warnings denied
scripts/check.sh --footprint   # also the release build and the idle footprint check
ANTS_CHECK_SLOTS=0 scripts/check.sh  # without waiting for one of the machine's check slots (default 3)
```

Anthub pull requests run the Linux lint, test, and dependency checks and a Windows lint check in
[`.anthub/ci.toml`](../.anthub/ci.toml). Anthub skips all four checks in the trial and merge queue when every
changed path is the root `README.md` or a Markdown file (`*.md`) under `docs/`. Review requirements still apply.
For documentation-only changes, run `cargo test -p ants-node --test doc_links` locally to catch broken links and anchors.

The Windows check runs `cargo clippy --all-targets` for
`x86_64-pc-windows-gnu` on a Linux runner (no linking, so no Windows host), failing a change that uses unix-only code
where Windows builds it; the runner needs `x86_64-w64-mingw32-gcc` (`gcc-mingw-w64-x86-64`) for the bundled SQLite, and
`anthub ci run windows` reproduces it.
On `windows-latest`, [GitHub CI](../.github/workflows/ci.yml) also enables `core.autocrlf=true` before checkout
and runs `cargo test -p ants-proto --test api`. To reproduce that checkout and API test locally on Windows, use a
fresh clone with `git config --global core.autocrlf true`, then run `cargo test -p ants-proto --test api` from it.
The tracked API document, vectors and snapshots must show `i/lf` and `w/lf` in
`git ls-files --eol -- api/openapi.json 'api/vectors/*.json' 'crates/ants-proto/tests/snapshots/*.snap'`.
The required Linux test check runs as four shards of up to 45 minutes each, every one building the tests and
running its share: `scripts/test-shard.sh I/N` assigns each test to a shard by a hash of its binary and name, so a new
test lands in one with no list to update (`--plan` prints the assignment; `anthub ci run test --shard 2/4` reproduces
a shard). The E2E harness runs its tests serially; four shards place the leaf and direct moves in shard 3, the shared
three-board milestone in shard 2, and the worktree scenarios, storm and loaded task board in shard 4. This keeps the
most expensive cold shard (1) from also running several slow E2Es and the workspace doc tests, which run in shard 4.
With three shards, the leaf move overrides
its hash to shard 1 and the milestone overrides to shard 2, keeping the direct move in shard 2; three-shard runs are
still supported for diagnosis but are not the hosted check. The harness logs start and finish timestamps for the E2E
binary in each shard. Other tests and shard counts retain their hash assignment; `1/1` still runs everything. Every test binary answers
libtest's `--list` and `--exact`, the e2e binary's own main too; one listing no
tests, or a built test binary the script does not parse, fails the check. `I/N` takes exactly one slash (`2` or
`1/2/3` exit 2), and `-- -p PKG` limits the doc tests to that package. Other shard counts run docs in shard 1. Start and finish
timestamps in each job's log show its elapsed time. Every shard builds with `ants-server/host` enabled, so the test runner does not
compile the service again for the host and CLI tests; the host tests are assigned like any other test. The node E2E
fixture uses the `ants-server` binary beside `ants-node` when `ANTS_E2E_SERVICE_BINARY=1` (exported by the shard script)
and fails if it is missing; local runs retain their default Cargo build, using `ANTS_E2E_SERVICE_HOST=1` and the prepared
Rust toolchain when requested. Both test and dev profiles omit debug info, so a nested service build does not exhaust
the shared target's size bound. The check installs the
pinned `nats-server` and fails if a test dependency is missing. Its archive is kept in `~/.cache/ants-ci/nats-server`
(under `ANTS_CI_CACHE`) and used from there while its digest matches the pin, so a runner downloads it from GitHub once;
a download gives up within four minutes rather than stalling the shard (`scripts/nats-server.sh`, tested by
`scripts/test-nats-server.sh`).
On the 8 GB Linux runners, each shard first builds `ants-node`'s binary and the `ants-proto` API and `ants-server` host
CLI integration targets with the host feature and workspace feature resolution at three Cargo jobs to warm shared
dependencies, then builds the whole workspace at one job so its large test targets, including `ants-daemon`'s library
tests, do not compile together. The full build still includes every target and feature; the warmup runs no tests.
Both phases print their start and sample cgroup `memory.current`, `memory.swap.current` and
`memory.stat`'s `anon` every second, reporting each maximum separately and logging progress about once a minute,
including the largest sampled `rustc` process's RSS (KiB) and crate name, so a timed-out phase retains evidence.
The workspace build sample ends before the tests or doc tests run. `memory.current` includes page cache; use anonymous
memory and swap to compare build pressure.
Each shard has a 45-minute limit and runs four test threads.
A shard builds in a persistent workspace of its runner rather than in its fresh checkout: `scripts/ci-workspace.sh`
(`scripts/ci-test.sh` is the shard's own script) keeps a git clone with its `target` directory under
`~/.cache/ants-ci` (`ANTS_CI_CACHE`), up to three slots named `test-1` to `test-3` (`ANTS_CI_SLOTS`), each held by one
job at a time with `flock`, moves it to the commit under test, and so recompiles only the crates that changed or
depend on one that did. A checkout cannot share its build: tests compile their package directory into their binaries
(`env!("CARGO_MANIFEST_DIR")`), and a checkout lives at a new path for each job. By default, a `target` above 6 GiB
is removed unless at least 8 GiB is free on the cache's file system; then it is retained up to 8 GiB, so a normal
full build (about 6.8 GiB) need not rebuild from nothing on every shard. `ANTS_CI_TARGET_MAX_MB` sets a strict
override in MB, without the disk-based increase. A target built by another toolchain (a hash of
`rustc -vV`, kept in `target/.ants-ci-rustc`) is also removed: cargo would rebuild every crate beside the old
artifacts, about 3.7 GB more, which the smallest runners have no room for. A change of `Cargo.lock` keeps the target: cargo rebuilds only the packages that
changed and the crates depending on them, and the size bound covers their growth. The log reports its size before and after the shard and
the disk left free. Linux cgroup v2 memory limits, usage and `memory.events` are reported when available, including on
successful shards; failures report missing counters too. The log includes `memory.current` before and after the command;
`memory.peak` is the cgroup's lifetime peak, not a per-build reset. The separate build samples above are the
run-scoped measurements and include all concurrent processes in the cgroup. `oom` and
`oom_kill` increasing together indicate an OOM kill in that cgroup, not which process was killed. The files are read
from the job's cgroup (`/proc/self/cgroup`, under `/sys/fs/cgroup`); when its path is unavailable the mounted root is
used. `ANTS_CI_CGROUP_ROOT` and `ANTS_CI_CGROUP_FILE` override those paths. Missing counters are reported as unavailable;
the disk report does not measure memory. Runners with less than 8 GiB free keep the 6 GiB bound; the larger bound
leaves at least 8 GiB free before a build, not including its later growth. With no `flock`, no git or no free slot the shard
builds in the checkout, as it does with `anthub ci run test` on a machine without `flock`. The log's `ci-workspace:`
line names the host, the slot and the commit of its last run.
The slots are not a trust boundary: pull request trials and merge queue runs take the same slots, and a job runs as the
runner's user, whose home (`~/.cargo`, `~/.rustup`, the slots) every job on the runner can write. A pull request's
`build.rs` or tests can change what a later run of the check builds against, so a pass of a merge queue run vouches
for the code only as far as the pull requests run on the runner before it are trusted: those of the colony's members,
reviewed before they merge. Releases do not build on these runners but on GitHub's.
No compiler cache (sccache) is used: it would only spare rebuilding the packages from outside the workspace after a
slot's target is removed, about 70 s on the one shard in eight that rebuilds from nothing, and it would add a second
cache to the runners' disk.
GitHub Actions still runs the macOS and Windows test checks, Linux release build and footprint check, weekly advisory
scan, releases, and manual scaled stress tests.

- **Dependencies:** `.cargo/config.toml` enforces a 24-hour minimum publish age; `deny.toml` governs allowed permissive licenses and advisories.
  `cargo test -p ants --test dependencies` checks dependency boundaries offline with Cargo's host target. Anthub CI,
  GitHub CI and `scripts/check.sh` also fetch all targets and run the guards over the full graph
  (`ANTS_DEPENDENCY_GUARD_ALL_TARGETS=1`), including target-specific edges. `scripts/test-dependency-guard.sh` verifies
  the guards against a fresh host-only Cargo cache and separate target directory on macOS and Linux; it downloads host
  crates once, checks that `android_system_properties` is absent, then runs
  `cargo test -p ants --test dependencies --offline`.
- **Wire changes:** `crates/ants-proto/tests/wire_snapshots.rs` pins wire JSON formats with [insta](https://insta.rs) snapshots, a changed snapshot being a wire change reviewed per [docs/hooks.md](hooks.md#versioning).
- **Work & spec tracking:** work is tracked on the boards of ants (`ants task`, [docs/cli.md](cli.md)); requirements live in [docs/spec](spec), not on the boards.
- **Security:** report vulnerabilities privately per [SECURITY.md](../SECURITY.md).
