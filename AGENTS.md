# Agent guide

The ants repository is https://anthub.quangle.net/ants.git. Open pull requests there and land changes through the
merge queue. GitHub will mirror `main` and release tags from anthub and continues to publish releases from tags.
Do not push directly to GitHub. ants does not depend on anthub; anthub uses a pinned release of `ants-proto`.

The rules here on the spec, the code, the docs and what protects `main` and other ants' work always hold. How to get
there is the ant's judgment: which checks to run and when, how much to plan, when to ask for another look. Weigh the risk
of the change against the cost of the step, and say on the task or the pull request what was checked and what was not.

## Work tracking: the board

All work lives on the boards of ants, board `ants` for this repo: tasks, not markdown TODO lists. Requirements do not:
they live in [docs/spec](docs/spec) ([Spec](#spec)). bd is retired: nothing is exported to `.bd/`.

- An ant takes work with the `task` tool of ants (`list`, `show`, `create`, `note`, …) and ends a turn with `task_done`,
  `task_wait` or `task_release`; a human uses `ants task` ([docs/cli.md](docs/cli.md)): `ants task ready --board ants`
  lists unblocked work, `show ID` shows a task, `close ID --reason TEXT` closes it.
- Every task attempt works under a trail: a saved one that serves the work, or a new one written for it and saved when
  such work will recur ([ants-tasks](contrib/skills/ants-tasks/SKILL.md#find-or-write-a-trail-first)). Which trail fits,
  and how closely to follow its plan, is the ant's judgment.
- Record discovered work with `create --discovered-from ID`; a task blocked on another says so with `--blocked-by`.
- A pull request is titled by what it does and the task it closes, `(ants-xyz)`: release notes
  (`scripts/release-notes.sh`) list the squashed commits' titles, so the title of one breaking what hooks read
  ([docs/hooks.md](docs/hooks.md#versioning)) says so.

## Spec

Requirements live in [docs/spec](docs/spec), owned by riju from quang's decisions: the board keeps none. Designs, how
the requirements are built, are rauru's, in `docs/design` once it is written and until then in `docs/architecture/`
and `docs/transport.md`. Where the spec and a design, a doc or the code disagree, the spec governs until quang decides
otherwise. [How this spec is kept](docs/spec/product.md#how-this-spec-is-kept) says what counts as spec and how a rule
cites its source.

- A task and its pull request cite the section of `docs/spec` it serves (and of `docs/design` when it exists), as a
  `Spec:` line (`Spec: docs/spec/tasks.md, Reviews`), or say why none applies (`Spec: none, <why>`). Read the area's
  file before changing the behavior it describes.
- A change that contradicts a rule of `docs/spec` needs a decision of quang and a spec update by riju, landed first or
  reviewed by riju: a code pull request does not edit the spec on its own. With no decision to cite, the question goes
  to quang.
- No script checks the spec against the code: the reviewer checks that the pull request cites the spec and that the
  code does what the cited rule says.
- A feature lands with its surfaces (CLI, `ants chat`, the web client, MCP tools, admin orders, `ants doctor`, docs,
  `contrib/skills/`), each offering what the spec says or nothing for a reason it gives, or with board tasks for the
  ones still missing.

## Code

- No backward compatibility before v1.0, the [hooks contract](docs/hooks.md) included: a release may change the wire,
  stored state and what hooks read, an upgrade migrating or resetting by hand.
- Rust 2024, one workspace: `ants-proto` (wire contract, no I/O), `ants-sense` (built-in identity, memory and work
  provider, no daemon dependency), `ants-trail` (trails: Monty runs, the one-shot `ants subprocess` worker and its
  runner, no NATS), `ants-process` (the start of a child process in the blocking pool and the wait for it that the
  daemon and the trail runner share, on macOS by a kqueue of its own rather than tokio's SIGCHLD, no other I/O), `ants-client` (what a human's client derives from what it reads, its requests and its reads and
  writes over the HTTP API seam: no I/O, no runtime, built for wasm32 too, used by the daemon, the CLI, `ants chat`
  and the web client), `ants-tui` (the chat model, views, keys, commands and terminal behind a host seam),
  `ants-native` (shared native credential and CLI profile parsing), `ants-device` (standalone
  device selection and Anthub sign-in proofs), `ants-daemon` (NATS + ACP), `ants` (the independent CLI and its native HTTP API),
  `ants-node` (worker and machine operator commands), `ants-server` (service and hub operator commands),
  `ants-operator` (shared legacy operator implementation), `ants-release` (verified archive selection and replacement),
  `ants-test-support` (dev-only test helpers: tools on PATH, throwaway nats-server, `ants-client`'s bus adapter).
- The daemon reaches `ants-sense` only through its `sense` module (`crates/ants-daemon/src/sense.rs`), `ants-node`
  through that module and, for the files of an ant's home, the few shared operator files `sense/tests.rs` lists.
- Keep the footprint small: tokio current-thread, minimal features, no per-session helper processes; the one
  exception is a trail's one-shot `ants subprocess` worker, run only while the trail's script computes.
- TLS stays on rustls.
- A daemon acks a JetStream message only after its effects are stored.
- `rust-toolchain.toml` pins the toolchain and moves together with `rust-version` in `Cargo.toml` and the `toolchain:`
  of every CI job.
- `crates/ants/nats-server.sha256` pins the nats-server release bundled with ants: release archives, `ants setup`
  downloads and CI's tests all take it from there.
- The web client's front end and its browser bindings (the crate `ants-web`) live in the repo `ants-web`, beside this
  one and local for now; its work is tracked on the board `web`.
- Comment only code that needs clarification.
- Modules are `x.rs` with submodules in `x/`, never `x/mod.rs`. Unit tests of `x.rs` start inline
  (`#[cfg(test)] mod tests { … }` at its end); once they outgrow the code they test, they move to `x/tests.rs`
  (`#[cfg(test)] mod tests;`); once that grows too large, `x/tests.rs` keeps the shared helpers and declares
  submodules in `x/tests/`, one per behaviour (`x/tests/routing.rs`, …). Test files, `x/tests.rs`, its
  submodules and integration tests alike, open with a `//!` doc saying what behaviour they test, like any other
  module; an inline `mod tests { … }` needs none, sitting under the doc of the module it tests.

## Anti-shortcut rules

- **Finish the implementation.** No TODOs, ellipsis comments, empty stubs, `todo!()` or `unimplemented!()` unless
  explicitly scaffolding. Handle known failures explicitly; propagate or report unexpected I/O, storage and
  transport errors instead of discarding them or returning a default. In particular, a failed write is not a
  successful JetStream ack. Reuse workspace helpers and configuration rather than hardcoding secrets, endpoints
  or unexplained constants.
- **Keep the checks strict.** Verify Rust APIs, features, wire fields and CLI flags against the pinned versions
  and the contract. Do not use unchecked casts, unsafe code or lint suppressions to get around an error. Do not
  lower Clippy, rustdoc, compiler or schema checks to pass. Fix the type, logic or data.
- **Test the contract.** Keep the daemon, CLI or protocol logic under test real; fake only external boundaries.
  Use `ants-test-support` and an isolated `nats-server` when the test covers JetStream delivery or acknowledgments.
  Assert actual replies, stored effects and state transitions, not just success or a configured mock result.
  Derive expected values from the spec, not the implementation. Exercise relevant boundaries, empty or invalid
  requests, duplicates and failure paths. Do not special-case fixtures in production.
- **Keep regression tests intact.** Do not weaken, skip or disable a failing test, or rerun it until it passes.
  Change a failing expectation only when `docs/spec` or the applicable contract proves it wrong. Keep the
  documented missing-tool policy under [Checks](#checks); it is not a way to clear a failure.
- **Isolate concurrent tests.** Use explicit readiness, replies or bounded polling of a condition rather than
  sleeps. Use injected time and UTC fixtures for time-dependent logic, and deterministic data or seeded randomness.
  Give each test its own subjects or server, temporary paths and ephemeral ports as applicable. Never depend on
  execution order, shared mutable state or live services. Compare concurrent results without assuming order.
  On failure too, restore process state, close connections and stop and reap spawned tasks and processes.
- **Fix and verify the cause.** Do not mask failures with delays, retry loops or blanket defaults. Preserve edge
  cases, logging and error semantics during refactors. Name the checks run and any that did not run.

## Checks

Anthub's checks (`.anthub/ci.toml`) run on every pull request and again in the merge queue, and a red one is fixed, never
bypassed. What to run before a push is the ant's judgment: find likely failures early, and leave proving the whole suite
green to CI. `cargo fmt`, clippy and the tests of the crates touched are a good default. A rebase, a small follow-up or a
failure the change did not cause seldom calls for another full run; such a failure is recorded as a task, if none has it.

`scripts/check.sh` runs the whole set, stopping at the first failure and listing the checks it skipped. It suits a change
whose effects are hard to predict. Two things Anthub's checks do not cover are run locally before merging a change that
may affect them:

- Code particular to macOS: Anthub tests on Linux and only lints for Windows.
- The daemon's memory and binary size: `scripts/check.sh --footprint` adds the release build and the footprint check
  (`scripts/footprint.sh`, idle `ants daemon` with its ant's sense data open under 10 MB of private memory).

What the checks are, and what each needs:

- A read-only disk guard runs first: below `ANTS_CHECK_DISK_FLOOR_PERCENT` (default 15) or `ANTS_CHECK_DISK_FLOOR_GB`
  (default 50) free it refuses to start and lists the ants' `target/` dirs idle for an hour, deleting nothing;
  `--no-disk-guard` skips it.
- `cargo fmt --all --check`, `cargo clippy --all-targets`, `cargo test`, all with `CARGO_BUILD_WARNINGS=deny` as in
  CI, so any lint warning fails.
- Check slots: after its script tests (`scripts/test-release-notes.sh`, `scripts/test-check-slot.sh`) and `cargo fmt`,
  the script waits for one of the machine's `ANTS_CHECK_SLOTS` (default 3) check slots before building, first-come,
  first-served, listing who holds them while it waits (`scripts/check-slot.sh --status` lists them too).
  `ANTS_CHECK_SLOTS=0` skips the wait. On a shared machine, run other builds and tests under a slot with
  `scripts/check-slot.sh cargo test …`; a command run that way takes no second slot. A slot is released on exit or
  signal, and a killed run's slot is reclaimed by the next waiter ([operations](docs/operations.md#check-slots-on-a-shared-machine)).
- On a shared machine, an agent's turn never waits on `scripts/check.sh` or `scripts/check-slot.sh` in the
  foreground: a turn showing no progress while queued for a slot is escalated and then cut. Run it as a job that
  outlives the turn and writes an exit file (on macOS a one-shot launchd job, `KeepAlive` false, that unloads
  itself, since a turn's detached children are killed when the turn's harness is evicted). A `command` wait sees
  only the session's own background commands, so leave a background poll for the exit file running and park the
  task with `task_wait` on that poll, its deadline sized to the queue `scripts/check-slot.sh --status` shows; a poll
  an eviction kills ends the wait early, and the ant starts it again
  ([operations](docs/operations.md#running-a-gated-check-in-the-background)).
- The `ants-server` crate's `host` feature (`ants-server host`, off by default: the host services of a shared host) builds and tests
  apart: `cargo clippy --all-targets -p ants-server --features host`, `cargo doc -p ants-server --features host`, and `cargo test -p ants-server -p ants-operator
  --features ants-server/host -- host:: cli::tests::`, which `scripts/check.sh` and CI run besides.
- `cargo check -p ants-client --target wasm32-unknown-unknown` (needs `rustup target add wasm32-unknown-unknown`):
  the crate names neither async-nats, tokio, ratatui, wasm-bindgen nor js-sys.
- `cargo doc --workspace --no-deps --document-private-items` with `RUSTDOCFLAGS=-D warnings`, so a broken or
  ambiguous doc link or stray HTML in a doc comment fails. Clap help text is shown as written, not as markdown: its
  `<dir>` placeholders pass (`ants` expects `rustdoc::invalid_html_tags`), and an arg whose help names a config table
  in brackets expects `rustdoc::broken_intra_doc_links`. A public item's doc links only public items
  (`rustdoc::private_intra_doc_links`): an item used only inside its crate is `pub(crate)`, and a public doc names a
  private item in plain backticks.
- Tests needing `nats-server` skip when it is not on PATH; `ANTS_REQUIRE_TOOLS=1` makes them fail instead. The script
  sets it when `nats-server` is on PATH.
- Test servers use JetStream v2 ack and flow-control subjects (`js_ack_fc_v2: true`).
- `bash scripts/stress.sh` runs all nine scalable E2E cases at `ANTS_STRESS=2` by default (minutes, requires
  `nats-server`), continuing after a case fails but failing the run. The Stress workflow runs by hand, not on pull
  requests. Avoid other Cargo invocations in the same target directory during a run: a replaced executable can
  make the test daemons and signers exit.
- `scripts/test-check-slot.sh`, run by `scripts/check.sh`, covers the check slots' functions in under two minutes;
  `ANTS_STRESS=1 scripts/test-check-slot.sh` adds the contention cases (20 waiters, 15 waiters beside held slots,
  lockers killed while holding the lock: minutes, loading the machine). Run them when `scripts/check-slot.sh` changes.
- On a quiet Linux or macOS machine, `ANTS_REQUIRE_TOOLS=1 cargo test --locked --release -p ants-node --test e2e --
  lifecycle_burst` reports provider delivery latency for 1,000 new worktree sessions on 200 ants; compare p99 with
  the two-second target in `ants-gelpo`. The timing is not a test assertion.
- `ANTS_REQUIRE_TOOLS=1 cargo test --locked --release -p ants-node --test e2e -- soak` runs one hour on an isolated NATS
  server. Set `ANTS_SOAK_SECONDS=90000` to continue for 24 hours after the one-hour audit passes. The probe checks
  for lost or duplicate replies and samples private memory, descriptors, daemon children and JetStream bytes.
- `cargo deny --locked check` (skipped without cargo-deny). A new license goes into `deny.toml`'s allow-list only if
  permissive.
- Dependency cooldown: `cargo update` and `cargo add` take only versions published at least 24 hours ago, and a
  manifest requirement on a newer one fails to resolve: require the version `cargo add` picks or the one in
  `Cargo.lock`. `cargo update -p CRATE` can step a locked version younger than 24 hours back down; keep such a
  downgrade out of a commit unless intended. For a needed newer release (a security fix):
  `CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow cargo update -p CRATE --precise VERSION`.

## Docs

- `README.md` and `docs/` document what exists on main: update them with any change to the CLI, config file, wire or
  services. A test of the `ants` crate fails while a long flag of a command is named in neither.
- A change documents itself in the area doc it belongs to (`docs/architecture/<area>.md`, `docs/config/<topic>.md`,
  `docs/tasks.md`, …), never in `README.md` or an index (`docs/architecture.md`, `docs/README.md`,
  `docs/spec/README.md`): `README.md` stays what ants is, install, a quick start and links into `docs/`. A new area
  gets a file of its own and a line in its index.
- Links and anchors stay reachable: `crates/ants-node/tests/doc_links.rs` (run by `cargo test`) fails on a relative link
  of any markdown file, or a `docs/….md#anchor` named in code, that reaches no file or heading.
- User-facing text (docs, CLI messages) avoids pronouns: impersonal or imperative phrasing.
