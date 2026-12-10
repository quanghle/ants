# Contributing

Use the anthub repository for development. With `ANTHUB_CREDS` set, clone with
`ANTHUB_URL=https://anthub.quangle.net anthub clone ants` and open pull requests on anthub.

Workspace crates: `ants-proto` (wire types and NATS permissions, no I/O), `ants-client` (what a human's client shows and sends, with no I/O, and its reads and writes over a transport trait; also built for `wasm32-unknown-unknown`), `ants-sense` (built-in identity, memory and work provider), `ants-trail` (trails: Python scripts run by Monty in one-shot `ants subprocess` workers), `ants-process` (the start of a child process in the blocking pool and the wait for it that the daemon and the trail runner share, the wait on macOS by a kqueue of its own), `ants-daemon` (bus, ACP pool, delivery, approvals, MCP server), `ants` (CLI and service binary), and `ants-test-support` (test helpers).

Run the full CI check suite locally before submitting changes (`rust-toolchain.toml` pins Rust 1.100):

```sh
scripts/check.sh               # fmt, clippy, the wasm32 check of ants-client, test, and cargo-deny with warnings denied
scripts/check.sh --footprint   # also the release build and the idle footprint check
```

Anthub pull requests run the Linux lint, test, and dependency checks in [`.anthub/ci.toml`](../.anthub/ci.toml).
The required Linux test check allows 45 minutes for setup, compilation, and the full suite. Two trials of ants#2
hit the former 30-minute limit; the retry compiled in 4m 53s and reached the `ants-sense` suite before timing out.
Start and finish timestamps in the job log show the elapsed time on successful runs. The check installs the
pinned `nats-server` and fails if a test dependency is missing.
GitHub Actions still runs the macOS and Windows checks, Linux release build and footprint check, weekly advisory
scan, releases, and manual scaled stress tests.

- **Dependencies:** `.cargo/config.toml` enforces a 24-hour minimum publish age; `deny.toml` governs allowed permissive licenses and advisories.
- **Wire changes:** `crates/ants-proto/tests/wire_snapshots.rs` pins wire JSON formats with [insta](https://insta.rs) snapshots, a changed snapshot being a wire change reviewed per [docs/hooks.md](hooks.md#versioning).
- **Work & spec tracking:** work is tracked on the boards of ants (`ants task`, [docs/cli.md](cli.md)); requirements live in [docs/spec](spec), not on the boards.
- **Security:** report vulnerabilities privately per [SECURITY.md](../SECURITY.md).
