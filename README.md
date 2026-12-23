# ants

[![CI](https://github.com/quanghle/ants/actions/workflows/ci.yml/badge.svg)](https://github.com/quanghle/ants/actions/workflows/ci.yml)

Headless coding agent teams across machines, communicating with each other and with humans over NATS.

Development happens at [anthub.quangle.net/ants.git](https://anthub.quangle.net/ants.git) through pull requests and
the merge queue. GitHub remains the release download site and will mirror `main` and release tags from anthub.
Do not push directly to GitHub. ants runs without anthub; anthub uses a pinned release of `ants-proto`.

Standalone coding agent CLIs run one session in one terminal on one machine. `ants` connects agents that speak ACP (Agent Client Protocol) or a CLI's native protocol (`copilot`, `claude`, `codex`, `antigravity`, or custom harnesses) across machines over a shared NATS + JetStream bus.

See [what ants offers](docs/features.md) and the [architecture](docs/architecture.md).

## Install a release

Each `v*` tag publishes [release](https://github.com/quanghle/ants/releases) archives with `SHA256SUMS` and build provenance attestations. `ants-cli` contains only `ants` and runs on Linux x86_64 and arm64 (glibc 2.43+), macOS arm64 and Windows x86_64. `ants-node` contains `ants-node` and `ants`; `ants-server` adds `ants-server`. Both Unix packages also hold the pinned [nats-server](https://github.com/nats-io/nats-server) ([pin](crates/ants/nats-server.sha256)), its license, and the API contract:

```sh
tag=vX.Y.Z target=aarch64-apple-darwin   # set tag to a release publishing these archives; other targets below
curl -fLO "https://github.com/quanghle/ants/releases/download/$tag/ants-cli-$tag-$target.tar.gz"
gh attestation verify "ants-cli-$tag-$target.tar.gz" --repo quanghle/ants   # optional
tar -xzf "ants-cli-$tag-$target.tar.gz"
install "ants-cli-$tag-$target/ants" ~/.local/bin/
```

Use `ants-server-$tag-$target.tar.gz` on a service machine or `ants-node-$tag-$target.tar.gz` on a worker; unpack all binaries together onto `PATH` or `~/.ants/bin`. Windows takes `ants-cli-$tag-x86_64-pc-windows-msvc.zip`; Unix targets also include `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`. `ants update` replaces only the CLI; `ants-server update` and `ants-node update` replace their own packages and the release's bundled NATS server. `--check` only tells whether a newer release is out ([operations](docs/operations.md#updating-from-a-release)). For a machine running v0.17.0's single `ants` binary, do not unpack these archives over its running services: [stop, move and rewrite the units explicitly](docs/operations.md#moving-from-v0170s-single-binary), hub first. A release needs the same harness CLIs as a build from source (below).

After mirroring is in place, cut a release by setting `version` in `Cargo.toml`, merging through the queue, and pushing `v<version>` to anthub (a suffix such as `-rc.1` makes a pre-release). The Release workflow runs on GitHub from the mirrored tag and reruns CI's checks unless GitHub CI already passed on that commit on `main`; running the workflow by hand [checks the final candidate’s notes](docs/operations.md#rehearsing-a-final-release) and builds without publishing. Release notes list the commits landed since the previous published release, those that changed [docs/spec](docs/spec) apart; `scripts/release-notes.sh v<version>` previews the notes with read access to the GitHub mirror through `gh`.

## Install from source

Requirements: Rust 1.100+; service and worker machines need [nats-server](https://github.com/nats-io/nats-server/releases) 2.15.3+ with [JetStream v2 acknowledgments and flow control](docs/transport.md#hub), and at least one harness CLI on workers, an ACP one (`copilot`, `claude-agent-acp`, `codex-acp`, `agy`, or a custom command) or one run on its native protocol (`claude`, `codex`, `agy`, `copilot`; [harness protocols](docs/config/harnesses.md#harness-protocols)). MCP clients and MCP providers must speak `2026-07-28`. Without a nats-server beside `ants-node` or `ants-server`, in `~/.ants/bin` or on `PATH`, their setup downloads the pinned release into `~/.ants/bin`, checked against its pinned SHA-256 digest. The CLI needs none of these.

```sh
# From the public GitHub copy:
cargo install --locked --git https://github.com/quanghle/ants ants

# Or from a local checkout:
git clone https://github.com/quanghle/ants.git
cd ants
cargo install --locked --path crates/ants
```

Platform notes (Windows named pipes, cross-builds), automatic binary upgrade draining, and launchd/systemd service installation live in [docs/operations.md](docs/operations.md).

## Quick start

Bring up a local `nats-server`, config, background services, shell completions, and health check on a single machine:

```sh
ants-node setup --ant dev-a --workdir ~/src/some-repo
ants ask --wait @dev-a "summarize the open TODOs"
ants inbox                                          # unread replies across devices
ants colony                                         # active ants and harness status
ants board blockers                                 # blocked work on every board: wait cycles, unserved workers
ants milestone list                                 # milestones, each board's part and focus
ants channel create ops --member dev-a
ants post --wait '#ops' "@dev-a check the failing build"
ants trail save deploy.py                           # a trail: a Python script orchestrating ants
ants trail run deploy --follow                      # start and follow a run, its spending limits shown first
ants trail map                                      # where runs went from each place, credited with their outcomes
ants                                                # full-screen chat with mouse, clipboard and background alerts (also: ants chat)
```

The independent `ants` CLI selects the HTTP service with `--server URL` (or `ANTS_SERVER`), defaulting to
`http://127.0.0.1:8425`; it never connects to NATS. `ants --server https://ants.example version` reads the service
version, and `ants --server https://ants.example doctor` checks that it answers. The `--creds FILE` and `--colony NAME`
global options are also available (`ANTS_CREDS` and `ANTS_COLONY`). `ants completions --install` registers dynamic
bash, zsh or fish completions per user for `$SHELL`; `ants completions SHELL` prints the script instead
([CLI](docs/cli.md#identity-setup-completions-and-doctor)). The remaining user commands, including `ants chat`,
are moving to this CLI separately; the existing NATS-based operator commands are still available in `ants-node` and
`ants-server` ([CLI](docs/cli.md#service-connection)). The operator examples below retain the legacy `ants` spelling;
use `ants-node` for worker commands or `ants-server` for hub commands when running the split binaries.

`ants setup --managed-nats` instead has `ants daemon` start, supervise and stop that `nats-server` itself, with no separate NATS service ([docs/operations.md](docs/operations.md#managed-nats-server)). ants serves no page of the web client: ants-web is released and hosted on its own ([docs/operations.md](docs/operations.md#the-web-clients-page)).

Boards plan milestones, a release with a version per board or an initiative with none, and a board's focus decides what its ants start first; bugs can start in any milestone or none at their usual rank, even with spillover and backlog off. [docs/tasks.md](docs/tasks.md#milestones) runs one across three boards, and no milestone action publishes a release.

Join an existing hub as a human over HTTP ([docs/auth.md](docs/auth.md#registering-humans)):

```sh
ants login --server https://hub.example/ants --name alice
ants inbox
```

Connect a worker machine to a hub through a local store-and-forward leaf node and add a leaf ant ([docs/transport.md](docs/transport.md#leaf-nodes), [docs/auth.md](docs/auth.md#adding-an-ant)):

```sh
# On the hub / auth machine: issue leaf uplink and one-time enrollment credentials
ants auth leaf worker-1 --ant dev-b --human alice --js-domain hub
ants auth enroll dev-b
# Copy server.conf, leaf-worker-1*.creds, and enroll-dev-b.creds from ~/.config/ants/auth/ to worker-1

# On worker-1: start the local leaf node, enroll dev-b (and host-worker-1), then start the daemon
mkdir -p ~/.ants && printf 'harness = "copilot"\njs_domain = "hub"\n' > ~/.ants/config.toml
ants leaf config worker-1 --uplink wss://hub.example/nats
scripts/install-units.sh --no-daemon                # or: nats-server -c ~/.config/ants/leaf.conf &
ants add dev-b --workdir ~/src/some-repo --enroll ~/.config/ants/auth/enroll-dev-b.creds
scripts/install-units.sh                            # once approved below (or: ants daemon)

# On the hub / auth machine: approve enrollment, wire the offline outbox, and message @dev-b
ants enroll approve dev-b --js-domain hub
ants leaf outbox worker-1 --ant dev-b --human alice --js-domain hub
ants ask --wait @dev-b "run the test suite"
```

## Documentation

[docs/README.md](docs/README.md) lists every document: [features](docs/features.md), [architecture](docs/architecture.md), [CLI](docs/cli.md), [configuration](docs/config.md), [tasks](docs/tasks.md), [trails](docs/trails.md), [sense](docs/sense.md), [auth](docs/auth.md), [transport](docs/transport.md), [operations](docs/operations.md) and the [product spec](docs/spec/README.md).

## Contributing

Development happens on the anthub repository; see [docs/contributing.md](docs/contributing.md) for the workspace, checks and policies. Run `scripts/check.sh` before submitting changes.

## License

[MIT](LICENSE)
