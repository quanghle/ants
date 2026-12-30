# Operations, services, monitoring and footprint

The independently installed CLI's `ants doctor` checks service reachability, device credentials, API versions and
colony health. It does not inspect a local bus or worker. Use `ants-server doctor` for service diagnostics and
`ants-node doctor` for a worker machine's bus, daemons, listeners and storage.
The CLI doctor reports configuration, service and API versions, device credentials, clock skew and colony health.
`ants-server doctor` reports service-local checks, while `ants-node doctor` reports worker and machine checks; neither
substitutes for the independent CLI's credential and HTTP checks.
When the service config lists ants, `ants-server setup` (including `--no-services`) and `ants-server doctor` also
check the trail worker: an installed daemon unit wins; otherwise the companion `ants-node` must be beside `ants-server`,
in `~/.ants/bin` or on `PATH`. A missing node fails that check, not the service binary as a worker. A service-only
config with no ants omits the check from service doctor.
It exits unsuccessfully when credentials cannot be read or the service is incompatible.

## Platforms and upgrades

- **Linux & macOS:** supported natively with Unix domain sockets (`0600`) for the stdio MCP bridge, `0600` secret file modes, and user services via `systemd --user` or `launchd`.
- **Windows:** the release publishes only `ants-cli`; `ants update` replaces only `ants.exe`, without a bus or daemon. Build the CLI with MSVC or cross-build `--target x86_64-pc-windows-gnu` (mingw-w64 on `PATH`). Stdio MCP uses a current-user named pipe (`\\.\pipe\ants-mcp-<random>`); bare harness names resolve `.exe`/`.cmd`/`.bat` on `PATH`. Secret files inherit `%USERPROFILE%` ACLs instead of Unix `0600`. The `ants-node` daemon and `ants-server` services are Unix only: `scripts/install-units.sh` and automatic service reloads use launchd and systemd, not Windows. The node daemon handles `SIGTERM` and auto-reloads edited config files (`webhooks.toml` included) on Linux and macOS.
- **Binary upgrades:** `ants-server serve`, `ants-server keeper`, `ants daemon`, `ants channel serve`, `ants webhook serve`, `ants signer`, `ants bridge serve`, and `ants bridge connect` check every `30s` (`--upgrade-check DURATION` / `ANTS_UPGRADE_CHECK`, `0` disables) whether their executable on disk was replaced by a settled, non-empty executable file, then exit with status `75` (`ants daemon` drains prompts in flight first; `ants-server serve` and `ants webhook serve` finish in-flight requests, as on `SIGTERM`). `ants-server serve` records the running executable before opening its listener, so a replacement after it starts listening is detected. The daemon takes no messages while it drains, so the drain is limited: after `--upgrade-drain DURATION` / `ANTS_UPGRADE_DRAIN` (`10m` by default, `0` for no limit) prompts still in flight stop as on a second `SIGTERM`, and their messages are redelivered to the new daemon. A task attempt such a stop cuts, like one a restart or a config reload's drain past its grace cuts, ends interrupted and counts no miss ([tasks.md](tasks.md#attempts)). Installed launchd and systemd units restart automatically on status `75`.

- **Forge cutover (accounts in the forge's keys, subjects and members):** upgrade `ants keeper` and the bus forge
  together, and have the forge announce `meta.<source>` with its `account` before it publishes events. The keeper reads
  an event of a source with no such announcement only after 2 minutes from when the server stored it, as an event of a
  forge none of whose members is the colony's own: it links no task and silences no notice, and nothing replays it. Until
  then each such event holds the events of every other source. Waits on pull requests and check runs are judged from the
  state again once the forge has put its keys in the form `pull.<account>.<repo>.<n>`, `run.<account>.<repo>.<id>`.
- **Milestones:** the keeper in `ants-server serve` answers the milestone reads on `ants.taskread.*`, rights of
  permissions version 5, which v0.16.0 and earlier releases lack: `ants auth push`, then credentials renewed into
  staged files installed with the new clients, then `ants init`, as
  [Credentials across upgrades](auth.md#credentials-across-upgrades) says. Nothing changes for a board until a
  milestone is active on it, and no milestone action tags, publishes or deploys a release
  ([tasks.md](tasks.md#rollout)).
- **Task keeper cutover:** issue `ants auth server` for the bus and configure `[server] colony`, `nats`, `creds`
  and `js_domain` (when the hub names one). Stop the old signer keeper before starting `ants-server serve`; a new
  signer does not answer task requests and may run alongside the service only for its other work. Run exactly one task
  keeper. The standalone `ants-server keeper` skips tasks when its config names that bus; use `--no-tasks` when it runs
  on another machine sharing the service's bus. It still serves teams, trails and reactions. On rollback, stop the
  service keeper and start the standalone keeper without `--no-tasks` or the service bus config; do not run both task
  keepers together. The task log
  and queue stay on the bus. The service keeps its cursor key under `[server] state_dir`; preserve it across restarts
  to resume streams.
- **Dead letters' `log_seq`:** a dead letter names the message it buried by `log_seq`, formerly `stream_seq`, with no
  alias, so a release with `log_seq` cannot read the dead letters an earlier one stored: `ants dead list` skips them
  with a warning, and `ants dead replay` and `ants dead drop` refuse them. Nor can its daemon read those kept in an
  ant's `<home>/buried`, the dead letters waiting in the machine's outbox for the hub ([storage](architecture/storage.md)):
  it would handle their messages again rather than bury them, and never finish one kept on its last delivery. Before
  upgrading, with each machine's uplink up, leave the old daemons running until every ant's `<home>/buried` is empty;
  then stop the daemons and `ants dead watch` and, with the old release, replay or drop every dead letter
  `ants dead list` shows. Install the new executables only once it shows none: a replaced executable restarts the
  services at their next upgrade check. A dead letter left in the old form is cleared with the old release's
  `ants dead drop`, or by deleting its message from stream `ANTS` (`nats stream rmm ANTS SEQ`).

### Updating from a release

`ants update` replaces only the independently installed CLI; `ants-node update` and `ants-server update` replace their own packages from a [GitHub release](https://github.com/quanghle/ants/releases):

```sh
ants update --check            # exit 0: up to date; exit 10: a newer release is out
ants update                    # install the latest release when newer
ants update --version v0.2.0   # install this release, even when not newer
ants update --pre              # consider pre-releases too
ants-server update             # service archive: ants-server, ants-node, ants and nats-server
ants-node update               # worker archive: ants-node, ants and nats-server
```

Binary installation does not migrate state. Before starting an upgraded deployment, stop the services and back up the
bus, credentials and local homes. Review the release for incompatible formats and migrate or remove the affected
state manually. For example, an unreadable `ants_sessions` entry, `chat-state.json` or `chat-bar.json` (`chat-state.COLONY.json` and `chat-bar.COLONY.json` under a colony profile) is left in place.
Recover pending sense writes before replacing a cache. An incompatible trail snapshot is kept and its run fails;
manually migrate the run's records or start a new run. Do not remove a whole store to repair one record.

- **What it does:** resolves the release through the GitHub API, downloads the archive for the compiled target (`x86_64`/`aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`, `x86_64-pc-windows-msvc`; other targets are refused) and the release's `SHA256SUMS`, checks the archive's SHA-256 digest, unpacks it with the system `tar` (Windows 10+ ships one that reads zip), runs its binaries with `--version`, then renames them over their real paths. `ants-cli` contains only `ants`; `ants-node` contains `ants-node` and `ants`; `ants-server` contains `ants-server`, `ants-node` and `ants`. A failed download, missing asset or binary, digest mismatch or failed `--version` leaves the executables untouched. On Windows the running `ants.exe` is first renamed aside to `ants.exe.old`, deleted by a later run of `ants`.
- **nats-server:** the [nats-server of the node and service archives](#bundled-nats-server) must report a version. The archive is verified against the published digest and can bundle a different NATS version than the updater was built with, including when rolling back. It goes beside the executable first when none is there or the one there reports an older version; a newer one, or one not telling its version, stays. The CLI archive has no nats-server and never downloads or replaces it. On Windows the CLI has no NATS dependency.
- **Network:** the requests go through the HTTP CONNECT proxy `HTTPS_PROXY` names (`http://[user:password@]host:port`), except to hosts `NO_PROXY` lists.
- **Refusals:** an executable under `$CARGO_HOME/bin` (`~/.cargo/bin`) is left to `cargo install --locked --git https://github.com/quanghle/ants PACKAGE`: use `ants`, `ants-node` or `ants-server`, matching the executable being updated. A directory not writable makes it print the command to rerun with `sudo` (an administrator's prompt on Windows).
- **Services:** running services pick the new executable up through their upgrade check (above); `ants-node update` and `ants-server update` print the restart command of an installed unit whose check is off, and of the `ants.nats` / `ants-nats` unit running a nats-server it replaced. A [managed nats-server](#managed-nats-server) restarts on the new one with its daemon. The CLI updater never restarts a service.

A release raising the permissions version refuses the credentials of the old one, and the old release refuses the
renewed ones. With the new release, push the accounts, renew or reissue every credential into staged files, restart
the leaf nodes' nats-servers on reissued uplinks and restart `ants signer` and `ants keeper`; then replace each daemon's
or service's executable and credentials in one step before it restarts. `ants update` and `auto_update` replace only the
executable: stop a service, or turn its upgrade check off, until its staged credentials are ready to install with the
new one ([Credentials across upgrades](auth.md#credentials-across-upgrades)).

### Moving from v0.17.0's single binary

v0.17.0's `ants` runs `daemon`, `signer` (also the task, team, trail and reactions keeper), `channel serve`,
`webhook serve` and the bridge roles. The split releases
publish `ants` as a CLI only: it cannot run those commands. The old `ants update` looks for the old archive name, no
longer published, and leaves the installation untouched. Do not unpack any split archive over a running v0.17.0
installation or let its upgrade check restart a service: even the CLI archive replaces `ants`, and the old unit then
starts a command that fails to parse. Moving is a one-time operator step, not an in-place `ants update`.

1. Record the installed units and their paths, binaries and config files; back up the bus, credentials and local homes
   and read the release's state-migration notes. Stop and disable the old services through their managers before
   replacing any binary: on macOS, `launchctl bootout gui/$(id -u)/<label>` and move the recorded plist out of
   `~/Library/LaunchAgents/` to a backup directory (keep it for rollback); on Linux,
   `systemctl --user disable --now <unit>`. Stop the old daemon,
   signer (including its keeper roles), channel manager, webhook and bridge roles where installed, plus the HTTP service
   if already present. Stop
   a separate NATS service too when moving that machine's hub or upgrading its bundled NATS; leave a shared hub's NATS
   to its operator. Do not leave the old units enabled: a reboot or login between steps could start the CLI-only
   `ants` in place of an operator binary. Use the unit names in [Services](#services), including `ants.daemon.<colony>` /
   `ants-daemon@<colony>` and `ants.signer.<colony>` / `ants-signer@<colony>` for second colonies.
2. Download and verify the matching service archive on hub/account-key machines and the node archive on workers;
   on CLI-only machines use the CLI archive. For Unix, for example:

   ```sh
   tag=vX.Y.Z target=aarch64-apple-darwin   # set the split release tag and target
   role=server                             # node on a worker
   archive="ants-$role-$tag-$target"
   bin="$HOME/.local/bin"                  # use the directory holding the old ants binary
   curl -fLO "https://github.com/quanghle/ants/releases/download/$tag/$archive.tar.gz"
   curl -fLO "https://github.com/quanghle/ants/releases/download/$tag/SHA256SUMS"
   grep "  $archive.tar.gz$" SHA256SUMS | shasum -a 256 -c   # Linux: sha256sum -c
   tar -xzf "$archive.tar.gz"
   mkdir -p "$bin"
   install -m 0755 "$archive"/ants* "$archive"/nats-server "$bin/"
   ```

   Unpack all binaries together; keep `ants-node` and `ants-server` at the paths the rewritten units will run. The
   archive is not a state migration and does not install units. The CLI remains `ants` in every archive; do not run
   `ants daemon` from it.
3. On the hub/account-key machine issue dedicated keeper credentials before replacing the old signer:
   `ants auth keeper` writes `keeper.creds` in the auth directory by default; use `ants auth keeper --out FILE` to
   stage them at a different path. Copy that file to a separate OS user if isolating the keeper from the account keys.
   Rewrite every old unit, using the same config and credentials paths. The [source checkout](https://github.com/quanghle/ants)
   supplies `scripts/install-units.sh` and `contrib/`; neither is in the archives. Fetch the matching source tag:
   `git clone --branch "$tag" https://github.com/quanghle/ants.git` (or use an existing checkout at that tag).
   Run from that checkout on each machine, naming the installed paths explicitly when not on `PATH`. For example:

   ```sh
   scripts/install-units.sh --ants "$bin/ants-node" --ants-server "$bin/ants-server" \
     --nats-server "$bin/nats-server" --nats-conf ~/.config/ants/nats.conf \
     --server-service --signer --keeper ~/.config/ants/auth/keeper.creds --no-tasks --webhook \
     --channel-manager ~/.config/ants/auth/channel-manager.creds
   ```

   Choose the roles the machine had; add `--keeper CREDS` in place of the keeper roles the old signer served.
   The example assumes `ants-server serve` owns tasks; `--no-tasks` leaves the standalone keeper answering only teams,
   trails and reactions and keeping the hub's in-memory buckets. Omit it when the HTTP service does not own tasks.
   `--no-daemon` omits the daemon on a service-only machine;
   `--colony NAME` rewrites the named daemon, NATS, signer and keeper units (repeat per colony), not the machine's
   other units. For a separate OS user on a machine whose bus is remote or already run by another user, install
   only the keeper there: `scripts/install-units.sh --no-daemon --no-nats --keeper CREDS --no-tasks` when the
   service owns tasks (omit `--no-tasks` when it does not); `--keeper-only CREDS` is shorthand for
   `--no-daemon --no-nats --keeper CREDS`.
   `--bridge URL` and `--bridge-serve` rewrite the bridge roles, keeping their old token/URL options; Dev Tunnel
   uses `--devtunnel TUNNEL` or `--devtunnel-host TUNNEL`. The example's `--nats-conf ~/.config/ants/nats.conf`
   is for a single machine set up by v0.17.0's `ants setup`; select the actual config for a nondefault location.
   Use `--managed-nats` instead when the daemon already owned NATS; drop both `--nats-conf` and `--nats-server`
   from the command, as the script refuses either with `--managed-nats`. The daemon's config file names the NATS
   configuration in `[nats_server]`; set `command` there to the binary path when it is not found automatically.
   A daemon-only machine that connects to NATS on
   another machine may have neither local config: remove the old daemon unit with the command setup prints, then
   rerun `ants-node setup --config FILE --nats URL` (or `ants-server setup` for an old HTTP service). This route
   does not create a local NATS unit or require a local config. Run the source script on the hub/account-key machine
   first, then on workers after that machine is verified: the script rewrites and starts the selected units.
   It runs `ants-node daemon` for the daemon, and `ants-server` for signer, keeper, channel manager, webhook and
   both bridge roles; add `--server-service` for the HTTP service. Recheck `--out DIR` output before installing
   where desired. `ants-node setup` / `ants-server setup` skip an old unit for another program and print its removal
   command and `setup` again rather than reporting it installed or starting it; they do not rewrite the signer,
   channel, webhook or bridge units, so run the script for those explicitly.
4. Start the hub/account-key machine first, and verify its bus, signer and keeper before starting workers; enable and start
   the rewritten units in that order. Verify `ants-node --version`, `ants-server --version` where installed and
   `ants --version`; then check the daemon, signer, keeper and HTTP service and confirm clients reconnect.

To roll back, stop the split services, put back the old `ants` from the v0.17.0 single archive (and the old
`nats-server` if changed), then use `scripts/install-units.sh` from the **v0.17.0** source checkout to rewrite units
back to that old `ants` (pass `--ants /absolute/path/to/old/ants`); select the old roles, including signer (which
again owns tasks, teams, trails and reactions), but omit the standalone keeper unit, which the old binary lacks:
channels, webhook and bridges as applicable. Start the hub first, then workers. Do not roll back through
`ants update`: the new CLI cannot restore operator commands. Roll back state and credentials only if compatible
with v0.17.0; pre-1.0 releases may require a manual restore from the backup. Keep state and credentials with their
matching release.
### Service-split CI and e2e

GitHub's `ci.yml` has a ten-minute contract job for API drift, recorded CLI/SSE transcripts and the service-split
fixture checks; the existing Linux/macOS and Windows checks still run. Windows records the `windows-transcripts`
artifact and builds only the CLI; it never starts a service. Anthub runs the fixture and shard tests in its lint job.
`scripts/check.sh` runs the same fixture tests locally. `scripts/test-shard.sh --plan 1/3` prints deterministic
assignments without running tests; the three Anthub shards preserve all targets, with doc tests on shard one.

`e2e.yml` runs nightly, by hand, and as a required dependency of tagged release publication. Its jobs are capped
at 45 minutes and a failed e2e job blocks publication, even when the ordinary CI already passed. Linux and macOS
build the CLI, service and node and use a clean `HOME` holding only `ants`; no `nats-server`, bus credentials or bus
URL are exposed to that client. The Windows job uses `ANTS_E2E_SERVICE_URL` when a reachable Linux service URL is
configured; it checks CLI help, service version and doctor, not authenticated operations, and otherwise Windows
remains covered by the per-PR transcripts. The manual Apple-container drill remains separate
([scenarios](e2e-scenarios.md)).

Run `scripts/e2e-service.sh fixture --service target/debug/ants-server --cli target/debug/ants --probe` to check
the available unsigned CLI and service from a clean home, or omit `--probe` to require real authenticated CLI
operations from that home. Set `ANTS_E2E_NODE` to the node binary to start a real daemon alongside the fixture;
the full fixture refuses to run without that built binary.
`cargo test -p ants --test cli_api` also exercises authenticated CLI operations against a real service and
isolated bus, including provider-free native login.
The e2e job also runs the registrar's explicit admin, ordinary web approval, denial and redemption tests, plus
cross-colony revocation isolation.
The recovery integration test starts and kills real service processes, preserving the state directory and replaying
from open SSE cursors. Its 1,290 revocations across ten concurrent connections are ten times the writes in the
129-write per-PR message reconnect test; the recovery job tests only `revocations`, not the message scope, and
uses no bus. Writers retry unanswered requests under the same key across each outage and all ten streams must
contain exactly the same writes without loss or duplicates, including after slow-consumer resyncs. Run
`cargo test -p ants-server --test e2e_recovery -- --ignored` (nightly/release only). Set `ANTS_E2E_PREVIOUS` to the verified
older service binary when a predecessor exists to exercise rollback to that binary.

The version job builds the CLI at N and at N+1, probes its advertised protocol, checks service support and requires
`426 version_mismatch` and the appropriate fix outside the service's window. When N-1 exists, it also runs the pinned
CLI against service N, in addition to checking its advertised protocol. The pin in
[`crates/ants-server/previous.sha256`](../crates/ants-server/previous.sha256) is empty for protocol 1, the first
API release. A protocol bump moves it to the latest published predecessor with that previous protocol; later releases
at the same protocol keep it. Pin each target with the SHA-256 of its GitHub release asset; a missing or mismatched
digest refuses the download and no predecessor is inferred from N/N-1. The matrix is not a promise that the
old daemon or the CLI user surfaces are implemented before their owning tasks land.
### Bundled nats-server

ants runs with the nats-server release pinned, with the SHA-256 digest of each platform's archive, in [`crates/ants/nats-server.sha256`](../crates/ants/nats-server.sha256), the release CI tests with.

- **Release archives** for `ants-node` and `ants-server` hold it beside their binaries (`nats-server`) with its license, `LICENSE-nats-server`; the CLI archive has none. The node and service update commands keep it current.
- **Lookup:** the default nats-server, of [`[nats_server]`](config.md#managed-nats-server), `ants setup` and `scripts/install-units.sh`, is the one beside the `ants` executable (its real path), else in `~/.ants/bin`, else on `PATH`. `--nats-server` and `[nats_server] command` override it.
- **Download:** when that finds none, `ants setup` downloads the pinned archive for this OS and architecture (macOS arm64 and x86_64, Linux x86_64 and arm64, Windows x86_64) from the nats-server GitHub releases through `HTTPS_PROXY` as `ants update` does, refuses a digest not matching the pin or an executable not reporting the pinned version, and puts `nats-server` into `~/.ants/bin`. `scripts/nats-server.sh PLATFORM DIR` does the same for CI and the release workflow, with each connect bounded to 15 s, each attempt to 60 s and its retries to 3 started within 150 s; with `NATS_SERVER_CACHE` set to a directory it uses an archive there matching the pin without downloading, and keeps a downloaded one there. CI's Linux test shards keep it in `~/.cache/ants-ci/nats-server` (under `ANTS_CI_CACHE`), so a runner downloads it once.
- **Moving the pin:** replace the lines of `crates/ants/nats-server.sha256` with those of the new release's `SHA256SUMS`, for every platform listed.

### Feature flags of the hub

ants needs two `nats-server` feature flags on the hub: `js_ack_fc_v2`, as credentials allow only v2 ack and flow
control subjects (`$JS.ACK.<domain>.<account_hash>.<stream>.…`), and `js_api_reply_v2`, as outbox sourcing under
scoped leaf credentials takes only v2 JetStream API replies. The pinned release, 2.15.3, leaves both off. Without
`js_ack_fc_v2`, every ack is refused and messages are redelivered until they become dead letters, while all else
works; without `js_api_reply_v2`, `ants leaf outbox` finds `ANTS_IN` inactive. `ants doctor` fails the first as its
`acks` check and warns of the second in a leaf node's outbox check, the fix of each naming both flags and a restart
([cli.md](cli.md)).

- **Self-hosted hub:** the `server.conf` of `ants auth init` turns both on, and so does each command writing it again
  (`ants auth revoke`, `ants auth push`). Whichever `feature_flags` block comes last, the hub's own or
  `server.conf`'s, replaces the other whole: leave the hub's own out, or keep both flags in it. [transport.md](transport.md#hub) shows the configuration.
- **Shared host:** `hub-base.conf` of `ants host operator init-offline` turns both on; `ants auth host-spec` lists them
  under `required_server_settings`.
- **Leaf nodes:** `ants leaf config` writes `js_ack_fc_v2` into `leaf.conf`, `ants setup` into the local server's
  configuration.
- **Restart:** `nats-server` reloads no change of feature flags (`config reload not supported for FeatureFlags`) and
  then applies nothing else of that reload either: restart the hub after the flags change, as after the first
  `server.conf` carrying them is copied to it.

### Automatic updates

The top-level `auto_update` of `~/.ants/config.toml` ([config.md](config.md)) lets `ants daemon`, serving the whole file (no `--ant`), keep the machine current, opt-in:

| `auto_update` | Effect |
|---|---|
| `"off"` (default) | No polling. |
| `"check"` | Logs a warning naming a newer stable release; `ants doctor` reports it as the `update` check (`warn`, fix `ants update`, see below). |
| `"install"` | Installs a newer stable release as `ants update` does, up to the version the bus runs: the latest release, but none newer than the one `ants signer` runs; the daemon's upgrade check then drains prompts in flight and exits with status `75` for its service to start the new executable (with `--upgrade-check 0` it keeps running the old one until restarted). |

Use `"check"` or stop the services until any manual migration is complete. `"install"` does not migrate state or renew
credentials.

The first poll comes within 10 minutes of the start, then about every 24 hours (± 1 hour, at random, so a bus's machines do not poll together). Only stable releases count and an older release is never installed. A failed poll or install logs a warning and is retried after 1 hour, doubling up to 24 hours. A change to `auto_update` takes effect on a daemon restart. With `auto_update` on, `ants doctor` asks GitHub for the latest release too, and reports it as the `update` check with the version the bus runs, read with the CLI's credentials (a human's read it), where the machine stands to it (behind, ahead or the same) and, with `"install"`, the release `"install"` would take: it warns of a newer release (fix `ants update`, or, while the machine runs the bus's version, `ants update` on the signer's machine first), of a machine behind the bus (fix `ants update --version VERSION`, the bus's) and of one ahead of it (fix updating the signer's machine to the machine's version).

The version the bus runs is the one `ants signer` records running in `ants_machines` (`_account`, with the machine holding the account key), each time it connects. The daemon's host connection ([host credentials](auth.md), `ants auth host`) reads it on connecting and every hour. Until 1.0 a release may change the wire, so a bus moves by its operator updating the hub and the signer's machine first, the other machines following: on a bus whose signer runs 0.4.0, `"install"` does not take 0.5.0, and takes it at the first poll after the signer runs it. A machine behind the bus catches up to the bus's version, even with a newer release out. Without host credentials, or before `ants signer` recorded a version, `"install"` installs nothing and says why in its warning. Both `"check"` and `"install"` log a warning at each poll while the machine runs behind or ahead of the bus.

## Rehearsing a final release

Run the GitHub mirror’s Release workflow manually on the candidate branch and verify the run SHA against the
approved commit. Set the expected previous final tag and full commit SHA. The defaults pin v0.17.0.
For a local rehearsal, use a full mirror clone with current tags and authenticate `gh` with read access to
the GitHub mirror. Set `candidate` to the exact mirrored commit SHA and run

```sh
scripts/release-notes.sh --check v0.17.0 53df6994fbbe7566f53a319a3d890453b8fed667 "$candidate"
```

The check requires the expected baseline, a higher untagged final workspace version (no prerelease suffix), a nonempty range and identical
notes from two runs. To rehearse an unbumped candidate, select `allow_unbumped` in the manual workflow (default `false`),
or add `--allow-unbumped` after `--check` locally. This skips only the version-bump and local tag-exists checks;
the final workspace version format, published baseline tag and SHA, nonempty range, determinism and commit subjects still
apply. The option is not available for tag pushes. After `version`, manual runs invoke the reusable CI workflow
(`ci.yml`, including `cargo test`, which runs the `ants-node` e2e integration suite) unless that exact commit already
passed CI on `main`. The four-target `build` also waits on `version` and runs in parallel with CI, while the separate
service e2e workflow (`e2e.yml`) runs unconditionally alongside them. The standalone CI workflow is disabled for manual
runs on GitHub; Release is the manual entry point. Publishing remains gated on tag pushes only.

The notes follow first-parent history: a merged PR is represented by its merge subject, not its intermediate branch
commits. A merge whose parents are all in the baseline does not count as a nonempty range. Each Changes entry must
include an ants task ID or PR number. Crate names such as
`ants-daemon` and `ants-sense` do not count. Use a reference such as `(ants-abc.2)` or `(#123)` in the commit
subject. Spec-only entries are exempt.
The rehearsal and the tagged release both query GitHub for the most recently published eligible release in the
candidate’s history. Final releases skip prereleases. The next published release includes changes from any
intervening unpublished tags. A lookup failure stops the run. To render a known range offline, use
`scripts/release-notes.sh --since BASE_TAG REV`. Manual runs show the checked notes in the summary and save
the release-notes artifact without tagging or publishing.
For a local packaging rehearsal without publishing, build the three binaries with `cargo build --release --target TARGET`,
then run `scripts/package-release.sh TARGET NATS_PLATFORM vVERSION-dry release DIST`; for example, use
`aarch64-apple-darwin darwin-arm64` on macOS arm64. The script packs the actual binaries and pinned NATS, and verifies
the archives; `python3 scripts/test-release-packaging.py` checks all targets with fixtures.

## Services

On a local hub holding colony keys, `ants-server setup` also issues `keeper.creds` and installs the standalone keeper.
It runs as the setup user; `ants doctor` warns (`keeper key isolation`) when that user can read either account key. To
isolate it, run it as another OS user that cannot read the auth directory.

`ants-node setup` installs single-machine `nats` and `daemon` units (the `daemon` unit alone when the config file already names `[nats_server]`, with or without `--managed-nats`, or when that flag writes a new config). `ants-server setup` uses the same steps and finds `ants-node` beside `ants-server`, in `~/.ants/bin` or on `PATH` for its daemon unit; service setup fails when no executable node is installed. With `--no-services` and ants in the config, its doctor check still needs that node for `ants-node subprocess`; it uses the installed daemon's executable when present, otherwise looks in those same locations and fails with the install hint when none is found. With no ants in the config it skips the trail worker check. It also installs `ants.server` / `ants-server`, running `ants-server serve --config FILE`: when `[server] colony` is missing, setup reads `account.nk` from the config's top-level `auth_dir` (relative to the config), else `~/.config/ants/auth`; an explicit `auth_dir` without an account key never falls back to the default. If the file's TOML cannot be safely edited, setup leaves it untouched and reports the line to add by hand. Without an account key, it skips installing and starting the service until `[server] colony` (or `colonies` for a hosted service) is set. The service starts again after every exit, including upgrade exit `75`; restart it explicitly with `launchctl kickstart -k gui/$(id -u)/ants.server` or `systemctl --user restart ants-server`. On shutdown or binary replacement it closes event streams at once, so clients reconnect and resume from their cursors; ordinary requests finish within 30 seconds. For multi-machine hubs, workers, and tunnels, `scripts/install-units.sh` renders and starts `contrib/launchd/` (`~/Library/LaunchAgents`) or `contrib/systemd/` (`~/.config/systemd/user`) units:

```sh
scripts/install-units.sh                                                                    # nats + daemon
scripts/install-units.sh --managed-nats                                                     # daemon, running nats-server itself
scripts/install-units.sh --server-service                                                   # + ants-server serve
scripts/install-units.sh --devtunnel ants-hub.usw2                                          # + devtunnel connect
scripts/install-units.sh --no-daemon --channel-manager ~/.config/ants/auth/channel-manager.creds --webhook --signer
scripts/install-units.sh --keeper-only ~/.config/ants/keeper.creds                           # ants keeper, holding no key
scripts/install-units.sh --bridge https://hub.example/bridge --bridge-token ~/.config/ants/bridge.token
scripts/install-units.sh --out ./rendered-units                                             # render only
```

Options: `--ants PATH` (or `--node PATH`, default `ants-node` on PATH), `--ants-server PATH` (or `--server PATH`, default `ants-server` on PATH), `--nats-server PATH`, `--nats-conf FILE` (default `~/.config/ants/leaf.conf`), `--config FILE` (default `~/.ants/config.toml`), `--colony NAME` ([below](#several-colonies-on-one-machine)), `--managed-nats`, `--no-daemon`, `--no-nats`, `--channel-manager CREDS`, `--signer`, `--server-service`, `--keeper CREDS`, `--keeper-only CREDS`, `--no-tasks`, `--webhook`, `--webhook-config FILE` (default `~/.ants/webhooks.toml`), `--devtunnel TUNNEL`, `--devtunnel-host TUNNEL`, `--devtunnel-bin PATH`, `--devtunnel-token FILE`, `--bridge URL`, `--bridge-serve`, `--bridge-token FILE`, `--bridge-proxy URL`, `--bridge-ca FILE` (`SSL_CERT_FILE`), `--out DIR`. The daemon uses `ants-node`; signer, keeper, HTTP service, channel manager, webhook and both bridge roles use `ants-server`. `--devtunnel` and `--bridge` are mutually exclusive (`127.0.0.1:7422`). `--managed-nats` installs no NATS unit, needs a `[nats_server]` table in `--config`, and refuses `--nats-conf`, `--nats-server` and `--no-daemon` ([Managed nats-server](#managed-nats-server)). `--no-nats` installs no NATS unit and needs no local NATS configuration or binary; it is separate from `--managed-nats` and does not stop an existing NATS service. `--keeper-only CREDS` is `--no-daemon --no-nats --keeper CREDS`; add `--no-tasks` when the HTTP service owns task changes. Register shell completions with the independent `ants completions --install [SHELL]`; node and service setup call it for the login shell unless `--no-completions` is given.

| Service | macOS (`~/Library/Logs/ants/`) | Linux & WSL (`systemd --user`) | Installed when |
|---|---|---|---|
| NATS (`nats-server`) | `ants.nats` (`nats.log`) | `ants-nats.service` | Default (omit with `--managed-nats` or `--no-nats`) |
| Ant daemon (`ants-node daemon`) | `ants.daemon` (`daemon.log`) | `ants-daemon.service` | Default (omit with `--no-daemon`) |
| HTTP service (`ants-server serve`) | `ants.server` (`server.log`) | `ants-server.service` | `--server-service`; `ants-server setup` when a colony is configured |
| Channel manager (`ants-server channel serve`) | `ants.channels` (`channels.log`) | `ants-channels.service` | `--channel-manager CREDS` |
| Webhook ingress (`ants-server webhook serve`) | `ants.webhook` (`webhook.log`) | `ants-webhook.service` | `--webhook` |
| Signer (`ants-server signer`) | `ants.signer` (`signer.log`) | `ants-signer.service` | `--signer` |
| Keeper (`ants-server keeper`) | `ants.keeper` (`keeper.log`) | `ants-keeper.service` | `--keeper CREDS` or `--keeper-only CREDS` |
| Dev Tunnel (`devtunnel connect` / `host`) | `ants.devtunnel[-host]` | `ants-devtunnel[-host].service` | `--devtunnel` / `--devtunnel-host` |
| HTTPS bridge (`ants-server bridge connect` / `serve`) | `ants.bridge[-serve]` | `ants-bridge[-serve].service` | `--bridge URL` / `--bridge-serve` |
| Log rotation (macOS) | `ants.logrotate` (`logrotate.log`) | — (`journald` rotates) | Always on macOS |

- **Restart policy:** every unit but `ants.logrotate` starts its program again after any exit, a clean one included: nats-server, `ants daemon` and the other `ants` services exit `0` on `SIGTERM`, so a `SIGTERM` the service manager did not send (a stray `pkill`, a `kill` by hand) would otherwise leave the machine's leaf node, and with it every ant of the machine, down. launchd agents set `KeepAlive` `true` (at most one start per `ThrottleInterval`: 5 s for `ants.nats`, 10 s for the `ants` services, 30 s for Dev Tunnels), systemd units `Restart=always` (after `RestartSec`). Only a stop through the service manager keeps a service stopped, until the next login loads the agents or starts the enabled units again: `launchctl bootout gui/$(id -u)/<label>`, `systemctl --user stop <unit>`. A daemon whose reload leaves it no ants exits once they drain and, started again, fails on its config file every `ThrottleInterval` / `RestartSec` until it lists an ant or the unit is removed. Reloads (`launchctl kill SIGHUP`, `systemctl --user reload`) leave the process running and restarts (`launchctl kickstart -k`, `systemctl --user restart`) start one new process, as before.
- **Server out of reach:** once a NATS server the daemon's connections go to (its host connection's or an ant's, at start or after a disconnect) has been out of reach for a minute, the daemon logs one ERROR per outage, `the NATS server is out of reach for over 60s: …`, naming its address (`url=`) and what runs it: `ants daemon` itself from its `[nats_server]`; for an address on the machine, the `ants.nats` / `ants-nats` service with the command starting it when it is not running (`launchctl kickstart gui/<uid>/ants.nats`, `systemctl --user start ants-nats`) or restarting it when it runs yet does not answer; else nothing known. Once every connection to it is up again it logs `the NATS server answers again` with `out_for=`. A shorter outage logs no ERROR, only the warnings of the connections retrying. Through a leaf node that answers while its uplink to the hub is down, the ants' colony heartbeats go unanswered: after a minute the daemon logs one ERROR, `JetStream does not answer through the NATS server for over 60s, as when a leaf node's uplink to the hub is down: …`, naming, for an address on the machine, the `ants.bridge` / `ants-bridge` or `ants.devtunnel` / `ants-devtunnel` service carrying the uplink, with the command starting it when it is not running or restarting it when it runs, else `ants doctor`, which checks the leaf node and its uplink; once every heartbeat is answered again it logs `JetStream answers again` with `out_for=`. While the server itself is out of reach, only its own ERROR is logged.
- **Reload & restart:** `ants.daemon` and `ants.webhook` auto-reload edited config files (~6 s) and accept `SIGHUP` (`launchctl kill SIGHUP gui/$(id -u)/<label>`, `systemctl --user reload <unit>`); `ants add`, `ants webhook add`, `ants renew`, `ants leaf config`, `request_ant`, and `ants tools approve --rule` reload or restart matching running units automatically. For renewed leaf uplink credentials (`ants add --enroll`, `ants renew`, `request_ant`, admin `add`/`clone`/`retire` orders), `ants.nats` (or the [managed nats-server](#managed-nats-server)) gets a reload that reconnects only the uplink while keeping local client connections. A plain reload of an unchanged `leaf.conf` keeps the uplinks connected as the users they connected as, so uplink credentials `ants auth leaf` reissued in place take effect only once their uplinks connect again: `ants auth leaf` respells their paths in this machine's `leaf.conf` and reloads, as does `ants leaf config` run again over an unchanged configuration; for a leaf node on another machine, restart its `nats-server` (`launchctl kickstart -k gui/$(id -u)/ants.nats`, `systemctl --user restart ants-nats`) once the files are in place, or run `ants leaf config` there again ([transport.md](transport.md#leaf-uplink-credentials)).
- **Leaf uplink keys:** `ants doctor`, where the operator's keys are and the CLI reaches the hub itself (`--nats` at the hub, not through a leaf node), asks the hub as a user of the bus's system account (`$SYS.REQ.ACCOUNT.<account>.CONNZ` with `auth`) which users the leaf node connections of the bus, store and system accounts connected as, and compares them with the keys of the uplink credentials files: those `leaf.conf` names and every `leaf-<machine>.creds` in the team's directory with the store and system ones beside it. A team's copy keeps the key `ants auth leaf` gave it while `ants renew` and the signer's renewals write the new key only on the leaf node's machine, so an uplink connected with a key renewed from the copy's, as `issued.jsonl` records (`renewed_from`), counts as on its file's key; a file `leaf.conf` names counts only with its own key. `leaf uplink keys` fails naming each file whose uplink the hub sees connected as another user, with the fix to restart that machine's leaf node `nats-server` for the reissued uplink credentials to take effect, or run `ants leaf config` there again; it passes when each connected uplink uses its file's key, naming the files with no uplink connected, and skips when the hub sees none of them connected, or cannot be asked.
- **Open files:** an ant takes about 4 open files idle and each live harness about 3 more (4 on macOS, where a kqueue tells the daemon of its exit), so 50 ants with `max_harnesses = 8` need over 1300. At start `ants daemon` raises its soft open-file limit (`RLIMIT_NOFILE`) to its hard one, on macOS at most `kern.maxfilesperproc` (falling back to `OPEN_MAX`, 10240), and logs `open-file limit` with `soft`, `hard`, `before` and `needed` (about 4 per ant plus 3 per `max_harnesses`, 4 on macOS, plus 64); below `needed` the line is a warning naming how to raise the hard limit. Its harnesses and managed nats-server inherit the raised limit. The `ants.daemon` plist sets `SoftResourceLimits` `NumberOfFiles` to 10240 (launchd's own soft limit is 256), the `ants-daemon` unit `LimitNOFILE=65536` (systemd's default soft limit is 1024). A harness start or prompt that still fails with `Too many open files` (EMFILE, ENFILE) spends no attempt and opens no harness breaker: its message waits in hand as for a rate limit (30 s doubling to 10 min, the colony entry's `limited` of kind `open_files`, `out-of-files` in `ants colony`) and the daemon logs `the daemon is out of open files; messages wait`. `ants doctor` reports the limit a daemon started from its shell would reach (`open files`), warning with the fix when it is below what the config file's ants need.
- **Host connection:** once the daemon's host connection (or, with `--ant`, sense's link of its own) stops with an error, such as credentials the server refuses, it logs a warning and is tried again after 1 s, the wait doubling up to 5 min, and at once on a reload; meanwhile the colony entries of the ants using sense say why ([sense.md](sense.md#items-and-cache)).
- **Logs & linger:** `ants daemon` writes its log lines to stderr from a thread of its own, so a slow log (a terminal, a pipe read late) holds back no other work until 1024 lines wait; at an exit or a panic it waits up to 1 s for those still waiting. On macOS, `ants.logrotate` copy-truncates logs > 10 MiB hourly (keeping `.1`..`.5.gz`). On Linux, enable `loginctl enable-linger $USER` (`[boot] systemd=true` in `/etc/wsl.conf` on WSL 2). Remove units with `launchctl bootout gui/$(id -u)/<label>` or `systemctl --user disable --now <unit>`.
- **Keeper apart from the keys:** `ants-server keeper` answers ants' reactions requests, trail saves, team changes and task changes (forge waits and notices included), and on the hub creates the buckets held in memory again after a nats-server restart; run one standalone keeper per colony. When `ants-server serve` owns task changes (the [cutover](#platforms-and-upgrades)), the standalone keeper skips those changes and still serves the other three; `ants doctor` warns when its installed unit does not name that configuration. It connects with the credentials of `ants auth keeper` (refusing any other kind), or with none behind a leaf node whose uplink carries `ants auth leaf MACHINE --keeper`, and never reads the auth directory, so it needs no access to `account.nk` or `store.nk`. Without keeper credentials it cannot identify the trusted account and refuses every admin proof; only a keeper with those credentials or `ants-server serve` can accept them. On the machine holding the keys, run it as an OS user that cannot read the auth directory: copy `keeper.creds` to that user and, as that user, run `scripts/install-units.sh --keeper-only CREDS`; add `--no-tasks` if `ants-server serve` owns task changes, since the isolated user need not read the service's config. The command installs no NATS unit or local NATS configuration; use `--config FILE` if the isolated user needs a config for its remote bus, and ensure the credentials' NATS address is reachable. Without a named colony, the keeper takes its bus and JetStream domain from that file when flags or environment variables do not set them; `--colony NAME` or `ANTS_COLONY` selects the colony's profile in the machine's config for those defaults instead. `--config` still selects the file for HTTP task ownership. Then remove the original user's keeper service and `keeper.creds` beside the keys. `ants doctor` warns (`keeper key isolation`) while the user running an installed keeper service can read either key, or while `keeper.creds` lies in the auth directory beside keys this user reads. A service of the keeper that fails, as on a bucket `ants init` has not made yet, starts again every 10 s. Logs: `~/Library/Logs/ants/keeper.log`, `journalctl --user -u ants-keeper`.

### Several colonies on one machine

A machine serving a second colony runs a daemon, and a nats-server unless the daemon manages it, for each, as units named after the colony ([Several colonies on one machine](config.md#several-colonies-on-one-machine) in the config guide: the colony's config file sets `auth_dir`, `homes` and, where it has a leaf node, `leaf_config`). `scripts/install-units.sh --colony NAME` installs them beside the machine's own, without touching those:

```sh
scripts/install-units.sh --colony work --signer     # ants-daemon@work, ants-nats@work, ants-signer@work
scripts/install-units.sh --colony work --no-daemon --keeper ~/.config/ants/colonies/work/keeper.creds   # ants-keeper@work
scripts/install-units.sh --colony work --managed-nats --config ~/.ants/colonies/work/config.toml
```

`--config` defaults to `~/.ants/colonies/NAME/config.toml` and `--nats-conf` to `~/.config/ants/colonies/NAME/leaf.conf` with `--colony`. NAME uses lowercase ASCII letters, ASCII digits, `-` and `_`, starting with a letter or digit, at most 63 bytes, as for `[colonies.NAME]`. The channel manager, webhook ingress, tunnels and bridge are the machine's services and take no colony.

| Service | macOS (`~/Library/Logs/ants/NAME/`) | Linux & WSL |
|---|---|---|
| NATS | `ants.nats.NAME` (`nats.log`) | `ants-nats@NAME.service` |
| Ant daemon | `ants.daemon.NAME` (`daemon.log`) | `ants-daemon@NAME.service` |
| Signer | `ants.signer.NAME` (`signer.log`) | `ants-signer@NAME.service` |
| Keeper | `ants.keeper.NAME` (`keeper.log`) | `ants-keeper@NAME.service` |

The units are the machine's templates, each rendered into a file of its own (`ants-daemon@NAME.service` is no systemd template unit), the daemon waiting for `ants-nats@NAME`. `ants.logrotate` reaches the colonies' log directories too (it looks one directory down), once reinstalled after an upgrade. Replacing the `ants` binary restarts every daemon, signer and keeper of the machine independently (exit status 75). With `--colony NAME` or `ANTS_COLONY` selecting a colony whose `[colonies.NAME]` table names a `config`, `ants add` (which also puts the ant's home under the file's `homes`), `ants tools approve --rule`, `ants ant import`, `ants assistant enable`, `ants auth` renewals, the leaf node reloads and restarts of `ants leaf` and `ants retire`, and `ants doctor` (its services, the trail worker and the commands it suggests) take the colony's config file and find, reload and restart the colony's daemon and nats-server (`systemctl --user reload ants-daemon@NAME`, `launchctl kill SIGHUP gui/$(id -u)/ants.daemon.NAME`, `ants-nats@NAME`, `ants.nats.NAME`) in place of the machine's, which they act on with no colony. The colony's signer unit runs `ants signer --colony NAME --config FILE`, so it connects with `[colonies.NAME]`'s `nats`, `js_domain` and `auth_dir` (the table is required) and signs with that account's keys, not the machine's; its keeper unit runs `ants keeper --colony NAME --creds CREDS --config FILE`. The keeper also takes its bus and JetStream domain from `[colonies.NAME]` in the machine's config, while `--config FILE` selects the colony's file for HTTP task ownership. `ants doctor --config FILE` checks the leaf node the file's daemon inspects (`leaf_config`, else its `[nats_server]` configuration, else `leaf.conf` in its `auth_dir`, the machine's only with the default `auth_dir`), and fails on a file that does not parse rather than checking another colony's.

### Moving ants to another machine

To take load off a machine, or before retiring it, move its ants to others of the same bus, one at a time, with a human device's admin credentials and `ants signer` running:

```sh
ants ant move dev-a --to worker-2 --check   # what moves, what stays behind, what is missing there
ants ant move dev-a --to worker-2           # waits for both machines; dev-a has to be idle within 2 minutes
ants ant moves                              # the moves in progress and what holds them up
```

Before the other machine takes the ant, a failed move leaves it where it was. After that the move goes on by itself, across restarts of either daemon. Work in the ant's worktrees stays on the old machine, for 7 days where it is only there ([config.md](config/moving.md#moving-an-ant-to-another-machine)). `ants doctor` warns of a move stuck for 10 minutes. A daemon whose last ant moved away runs on until stopped, but does not start again with no ants in its config file: keep one there, such as the messenger, for moves to that machine.

### Restoring a snapshot and rolling back

A snapshot of a colony is taken with its services stopped: the hub's and leaf nodes' JetStream stores, resolver JWTs
and configurations, the credentials and the ants' homes, all at once. Restoring the hub's stores, among them stream
`ANTS_FORGE` and buckets `ants_tasks`, `ants_forge_state` and `ants_forge_cursors`, rewinds tasks, waits and forge
cursors to the snapshot: every change stored after it is undone. A wait that fired after the snapshot is armed again in
the restored `ants_tasks` and fires again on its own condition:

- a wait on a pull request or a CI run of the colony's own forge at the keeper's first pass over the restored
  `ants_forge_state` when its value already satisfies the wait (the keeper judges such waits at its start, at each
  change and every minute: [tasks.md](tasks.md#waits-on-the-forges-own-pull-requests-and-runs)), else on the next
  forge change that does;
- a wait on reviews, a task, a person or a command as before the snapshot, and a wait on a time at that time;
- a wait on input only when the input is supplied again, the supply having been rewound with `ants_tasks`;
- any wait at its deadline.

Its wake has the same id as the first time (`task:<id>:<attempt>:wait:<micros>`, from the task, the attempt and the
time the wait was set, or `task:<id>:<attempt>:input:<revision>` for supplied input), and the ant is prompted again:
whatever recorded the first firing was either in memory or in the stores the restore rewound, so a second firing looks
like a first one. Within the restored stores nothing is lost or duplicated. An external effect of a turn after the
snapshot, such as a push, a comment on a forge outside the snapshot or a message to a human's device, is made again
when the wait that started the turn fires again.

To roll back to the previous release with a snapshot taken at a cutoff time:

1. Before the cutoff, pause every board (`ants board pause PREFIX`) and let the prompts in flight drain, then stop the
   services and take the snapshot. A board paused at the cutoff is paused in the snapshot too: `ants board resume
   PREFIX` once the restored colony runs.
2. Before stopping the new release to restore, list the waits that fired after the cutoff and the inputs supplied
   after it, while the task histories still hold them, with the cutoff's UTC time in `cutoff` (events within its
   second are listed too). `ants task list` prints a `warning:` line for each task record it cannot read, which the
   filter skips:

   ```sh
   cutoff=2026-12-15T11:40:00Z
   ants task list --all --json | jq -rR 'fromjson? | .task.id' | while read -r id; do
     ants task history "$id" --json | jq -r --arg id "$id" --arg cutoff "$cutoff" \
       'select((.event.change.op == "wait_fired" and .event.change.outcome != "answered")
           or .event.change.op == "input_supplied")
         | select(.event.at[:19] >= $cutoff[:19])
         | "\($id) \(.event.at) \(.event.change.outcome // "supplied")"'
   done
   ```

   An `answered` firing is left out: the person's answer was the prompt, and no wake follows it. A `supplied` line is
   an input the restore rewinds: its wait stays parked until the input is supplied again, or fires at its deadline,
   so keep the input to supply it again once the restored colony runs. For each task listed, `ants task history ID`
   names the wait and the attempt's thread, and `ants thread show THREAD` what the turns after
   the firing did. Note the external effects of those turns: the restored colony wakes the same ants again and the new
   turns redo that work.

   List the revocations made after the cutoff too: the restore rewinds `revoked.json` and `ants_devices`, so the
   readers of `ants_devices` accept a key revoked since at once, and on a self-hosted colony it rewinds the account
   JWTs too, so the key connects again. On a [shared cluster](auth.md#revoking-on-a-shared-cluster) the host keeps its
   account JWT, and the bus refuses the key until the restored colony's next push posts its rewound revocations, which
   the host takes in place of its own; a leaf node there hears no push, and the restored `leaf-server.conf` accepts the
   key on the leaf node at once. Where the account keys are, `ants auth revoked` prints each revoked key with its name
   and when it was revoked; note the keys revoked at or after the cutoff, leaving out the earlier keys of an upgrade
   (those `ants enroll renew` printed for `ants auth revoke --key K --earlier`): the restored credentials of the
   previous release run on them. Note too the names revoked whole after the cutoff (a retirement, an offboarding, an
   `ants auth revoke NAME`): every key of the name is in the list.
3. Stop the services and restore the snapshot's stores, credentials and executables together. Before starting
   anything that pushes the account or posts revocations (`ants signer`, whose pending retirements, moves and
   offboardings post the rewound revocations, `ants daemon` and the other services), record the keys listed in step 2
   again where the account keys are, with `ants auth revoke --key K --no-push` (repeatable), which writes them into
   `server.conf` or `revoked.json` without reaching the hub. On a self-hosted colony, copy `server.conf` to the hub
   ([revocation](transport.md#revocation)); on a shared cluster, copy the `leaf-server.conf` it writes again (or that
   `ants auth leaf MACHINE` writes) to each leaf node's machine ([leaf nodes on a shared
   cluster](auth.md#leaf-nodes-on-a-shared-cluster)). Start the hub and the leaf nodes, run `ants auth push`, which
   pushes the account, records the keys in `ants_devices` and tells a shared cluster's host. A revocation by key
   restores none of what revoking a name removed, which the restore brought back: an ant's identity in
   `ants_identities` and its durable consumers, a human's `ants_humans` entry, assistant grant and pre-allow rules, and
   the approvals the name had given. So revoke each name noted in step 2 again with `ants auth revoke NAME`, without
   `--no-push` ([issuing and revoking](auth.md#issuing-and-revoking-credentials)); a retired ant that the restored
   config file lists again is unlisted with `ants retire NAME`. On a shared cluster, these revocations by name write
   `leaf-server.conf` again, and may revoke an earlier key step 2 left out: copy it to each leaf node's machine again
   and reload the leaf node. Then start the previous release's signer and services.
   On a shared cluster with no `revocation_url`, the colony tells the host nothing: the bus refuses only the keys the
   host revoked in the account JWT itself.

### Worktrees on disk

An ant's thread worktrees, with their build outputs, are what fills a machine's disk fastest. The daemon's sweep removes them once nothing would be lost, keeps each ant's under `worktree_cap` (default `100GB`) and holds the machine's disk above the floor of `[worktree_sweep]` (15% free by default, or a size with `disk_floor`), deleting the idle `target/` of worktrees with nothing live before it removes any worktree ([config.md](config/worktrees.md#when-a-worktree-goes)); what it must keep, it reports in `ants doctor`, which reads the sweep's `<home>/worktrees.json`, lists each home's `worktrees` directory once and asks the disk for its free space, walking no worktree and running no git:

| Check | Reports |
| --- | --- |
| `ant NAME worktrees` | The disk the ant's worktrees take against its `worktree_cap`, and when the sweep last ran. Warns for each worktree kept because removing it would lose work, naming the thread, its task (or `no task`), what would be lost (uncommitted or untracked files, commits on no remote or in no merged pull request), the disk it takes and the path to inspect; and when worktrees that are live or hold unsaved work alone take more than the cap. |
| `retired ant NAME worktrees` | The same, for a home under `homes` (default `~/.ants/agents`) that no `[[ant]]` lives in, which a retirement left holding worktrees with unsaved work. Preserve unsaved work, then run `git worktree remove <path>` manually. |
| `worktree disk floor` | The free space of the file system holding the worktrees against the floor in effect (`[worktree_sweep]`: 15% by default, or a size), naming it and warning below it, with what the ants' worktrees take there. |

`scripts/check.sh` refuses to start a build on a disk below a floor of its own (`ANTS_CHECK_DISK_FLOOR_PERCENT`, default 15, and `ANTS_CHECK_DISK_FLOOR_GB`, default 50, whichever asks more), listing with their sizes idle `target/` directories of `~/.ants/agents/*/worktrees/*`, this checkout and verified Copilot session checkouts, with nothing written in the last hour, as candidates to delete by hand; it deletes nothing and does not inspect processes or Cargo locks. `--no-disk-guard` skips the guard.

For an active ant, the next sweep removes a warned worktree once eligible and all work has been pushed, merged or discarded. For a retired ant, preserve unsaved work and remove the worktree manually. A thread whose worktree was removed and has a message later gets one again on its earlier branch ([config.md](config/worktrees.md#when-a-worktree-goes)).

To measure 1,000 new worktree sessions across 200 ants with the default upstream fetch, run
`ANTS_REQUIRE_TOOLS=1 ANTS_TEST_LIFECYCLE_BURST_REMOTE=1 cargo test --locked --release -p ants-node --test e2e -- lifecycle_burst --nocapture`.
It creates a local bare remote for the ants' separate Git repositories and reports delivery p50, p99 and maximum; the
two-second p99 target is in [docs/spec/operations.md](spec/operations.md#reliability). Omit
`ANTS_TEST_LIFECYCLE_BURST_REMOTE` to measure without a remote.

### Revocations on a shared cluster

A colony on a NATS cluster whose operator someone else holds ([auth.md](auth.md#shared-cluster)) revokes credentials with its own keys: `ants auth revoke` and `ants retire` record them in `revoked.json` and `ants_devices` at once, and `ants auth push` records the ones still missing, which stops anthub, admin orders, assistant orders, sealing and renewals for those keys even while the host is out of reach. The host's own connections and permissions follow only when the host applies the revocations to the colony's account JWT: with a `revocation_url` in `<auth_dir>/host.toml` (or `ANTS_REVOCATION_URL`, `--revocation-url`) the commands post them to the host, signed with the colony's account keys; without one they print that bus permissions stay open until the host updates the account JWT or credentials expire, and the operator of the colony gives the host the revoked keys from `ants auth revoked`. After a failed post (the host out of reach, `503`), run `ants auth push --nats URL` again: it records what is missing and posts the whole snapshot anew. `ants signer` does the same for the retirements and moves it signs, with `push_error` set only when a configured endpoint failed.

### Leaf node of a colony on a shared cluster

A colony on a shared cluster ([auth.md](auth.md#leaf-nodes-on-a-shared-cluster)) has no system account uplink on its leaf node, so no push reaches it: a revocation reaches the leaf node's local clients only through its `leaf-server.conf`. `ants auth revoke` writes `leaf-server.conf` again with the revocations in force (as does `ants auth leaf MACHINE`, which issues the uplink credentials again for the same members); after a revocation, copy `leaf-server.conf` to the leaf node's machine, and reload the leaf node (`launchctl kill SIGHUP gui/$(id -u)/ants.nats`, `systemctl --user reload ants-nats`, or `kill -HUP` to the nats-server an `ants daemon` runs): `nats-server` 2.15.3 closes the revoked client's connection and refuses its credentials, and the other local connections stay up. `ants doctor` reports `leaf system uplink: shared-cluster leaf (no hub system account uplink)` and checks the rest of the leaf node as usual.

### Operator service of a shared host

A host sharing one hub among colonies builds `ants` with `--features host` and runs `ants host operator --config operator.toml` as a user of its own (a dedicated system user, its state directory and socket directory `0700` and `0750`), alone with `operator-signing.nk`, `system.nk` and `operator.db` ([auth.md](auth.md#the-hosts-operator)). The hub's configuration includes the `hub-base.conf` that `ants host operator init-offline` wrote, with the root key kept elsewhere. `operator.db` holds each colony's spec, tier and revocations: back it up with the other state of the host, as without it the service no longer knows which accounts it holds (the hub's resolver directory still has their JWTs). The service logs to stderr (`ANTS_LOG`), answers a push failure with `502` so the caller repeats, and keeps no connection to the hub open between requests.

For callers on separate hosts, add [operator mTLS settings](auth.md#the-hosts-operator) alongside the Unix socket. Bind only to loopback or a private VLAN address. Permit inbound TCP only from the caller hosts. Use a dedicated client CA with separate URI SANs for accounts and signer. Configure callers to verify the operator server certificate and hostname. Keep the CA signing key offline. Limit the server key to the operator user (mode `0600`). Restart the operator after changing the server chain, key, trust bundle or URI assignments. To withdraw access, remove the URI assignment and restart. Issuing another certificate for the same URI leaves the original valid until expiry or removal of trust.

### Hosted colony signer

Use the [signer configuration](auth.md#hosted-colony-signer) and a state directory with mode `0700`. Run these
commands as the signer's dedicated Unix user.

```sh
ants host signer --config signer.toml init
ants host signer --config signer.toml
```

Back up the SQLite database using a consistent SQLite backup or a stopped service. Keep the wrapping key backup
separate from the database backup. Keep every wrapping key still needed by a retained database backup.

To rotate the wrapping key online, generate the next file and request rotation on the running signer's local Unix
socket. For key ID 2, `init` creates `signer.kek.2` with mode `0400`.

```sh
ants host signer --config signer.toml init --id 2
ants host signer --config signer.toml rotate-kek --id 2
```

Rotation rewraps the stored data keys in one transaction. Keep the staged file in place through the rotation and
afterward. Restart reads the active ID from SQLite and loads the corresponding file. If the rotation response is
lost, repeat `rotate-kek` with the same ID. After success, back up the new database state and key before retiring the
old online key.

Run the 200-colony load benchmark with the bundled `nats-server` on PATH. The test reports the signer's RSS before
and after connecting all colonies, plus SQLite and signing latency under 16 concurrent requests.

```sh
ANTS_REQUIRE_TOOLS=1 cargo test -p ants-server --features host --lib hosted_signer_200_colony_rss_and_latency -- --ignored --nocapture
```

### Managed nats-server

With a [`[nats_server]`](config.md#managed-nats-server) table in its config file, `ants daemon` (serving the whole file, not `--ant`) runs the machine's `nats-server` itself instead of the `ants.nats` / `ants-nats` service. Exactly one owner runs a configuration: `ants-node setup` / `ants-server setup` honor an existing table with or without `--managed-nats`; the flag also writes it to a new config file. `scripts/install-units.sh --managed-nats` installs the daemon unit alone, and both setup and the script refuse while an `ants.nats` / `ants-nats` unit is installed for the named configuration, printing the commands that remove it (`launchctl bootout gui/$(id -u)/ants.nats && rm …`, `systemctl --user disable --now ants-nats.service && rm …`). Supported on macOS and Linux (WSL included); on Windows `ants daemon` refuses to start with the table (`[nats_server] is supported on macOS and Linux only`).

- **Start:** the daemon takes the lock file `<config>.lock` beside the configuration's real path (such as `~/.config/ants/leaf.conf.lock`), held while it runs and recording `daemon=<pid>` and `server=<pid>`. A server pid recorded there by a daemon killed with `SIGKILL`, still alive with the configuration on its command line, gets `SIGTERM`, then `SIGKILL` after 10 s, with a warning; no other process is touched. The daemon then runs `<command> -c <config>` without a shell, standard input closed, in a process group of its own (Ctrl-C at a terminal reaches the daemon alone), and on Linux with `PR_SET_PDEATHSIG` (`SIGTERM` to the server when the daemon dies). It is ready once a connection to the address its ants connect to (the config file's top-level `nats`, else `--nats`) receives the server's `INFO` line, checked every 200 ms up to `ready_timeout`; only then do the ants connect. Ctrl-C or `SIGTERM` meanwhile stops the server and the daemon exits `0`.
- **Start errors:** `ants daemon` exits non-zero, having stopped any server it started and released the lock (a service manager starts it again), on `another ants daemon (pid N) runs the nats-server of FILE` (no server started), `a server already listens on ADDR` (no server started: stop the other server or remove `[nats_server]`), `a managed nats-server needs the daemon to connect to it locally`, ``nats-server not found beside the ants executable, in ~/.ants/bin or on PATH: `ants setup` downloads it, or set [nats_server] command to its path`` (`COMMAND not found: install nats-server, …` for another `command`), `… exited before accepting connections (exit status …)` (an invalid configuration or an occupied port, as its log says) and `… did not accept connections on ADDR within 30s ([nats_server] ready_timeout)`. A daemon never replaces or stops a server it does not own, and rejected credentials or TLS errors of its ants fail them as without `[nats_server]`, starting no server.
- **Restarts:** an exit the daemon did not ask for is logged (`nats-server exited`) and the server started again after 1 s, 2 s, 4 s … up to 30 s, readiness checked anew; the count starts over once a start has run 60 s. At the next exit after 5 restarts in a row, the daemon logs `giving up on nats-server`, stops serving at once and exits with an error, for its service manager to start it again. A restart requested through `ants leaf config` counts as one.
- **Stop:** on `SIGTERM`, Ctrl-C or a binary upgrade the daemon first drains its ants (prompts in flight finish), then sends the server `SIGTERM`, `SIGKILL` after 30 s, reaps it and releases the lock; an upgrade exits `75` only after that. A reload leaving no ants, as after the machine's last ant is retired, stops neither: the daemon logs `no ants left to serve` and goes on serving the server and the machine's admin orders (an add order is taken), and it starts from a file serving no ants as well. The JetStream store stays in the configuration's `store_dir`. The systemd unit sets `KillMode=mixed`, so `systemctl --user stop ants-daemon` signals the daemon alone and `SIGKILL`s whatever is left at `TimeoutStopSec` (120 s) or once the daemon exits; launchd signals the daemon alone. On macOS a daemon killed with `SIGKILL` leaves the server running until the next daemon start stops it.
- **Reloads:** `ants leaf config`, `ants add`, `ants renew`, `ants retire`, `request_ant` and admin orders find the server through the lock: while a daemon holds the lock of that `leaf.conf` and its server runs, a reload is `kill -HUP <pid>` and a restart `kill -TERM <pid>` (the daemon starts it again after its backoff); otherwise they use the `ants.nats` / `ants-nats` service as before.
- **Logs:** the server's output goes to the daemon's log (`~/Library/Logs/ants/daemon.log`, `journalctl --user -u ants-daemon`) unless its configuration sets `log_file`; the daemon logs `nats-server started`, `ready`, `exited`, `restarting nats-server`, `stopping nats-server` and `stopped`.
- **Changes:** the daemon reads `[nats_server]` at start; a changed table logs `the [nats_server] table changed; it takes effect on a restart`.
- **Checks:** `ants doctor` reports the configuration `[nats_server]` names as run by `ants daemon`: `ok` while the daemon service runs, `fail` with the start command when it is stopped, `warn` with `scripts/install-units.sh --managed-nats --config FILE` when no daemon service is installed, and `fail` naming two owners when an `ants.nats` / `ants-nats` unit runs it too. A leaf node or server that does not answer gets the daemon's start command as its fix, or, with the daemon running, its log.

### WebSocket listeners for pages

A page connects to a WebSocket listener of its server, and a browser lets every page open in it try: the listener's `allowed_origins` decides which pages are taken.

- **Hub:** name the web client's origin, as the reverse proxy serves it, in the `websocket` block of the hub's configuration, with `compression: true`, never `same_origin` ([transport.md](transport.md#hub)), and restart `nats-server`: it reloads no change of that block.
- **Single machine or leaf node:** ants adds no WebSocket listener to a single machine's `nats-server` (`ants setup`) or a leaf node's (`ants leaf config`). For local development of the web client, write the `websocket` block by hand ([transport.md](transport.md#pages-on-a-single-machine-or-a-leaf-node)).
- **Checks:** `ants doctor` reports `web listener` for each of `leaf.conf`, `nats.conf` (without a `leaf.conf`) and the configuration `[nats_server]` names that has a `websocket` block, and for the one `--nats-conf FILE` names, a hub's kept elsewhere (`/etc`, a container), failing when that file is unreadable and passing when it has no block: `ok` naming the origins taken, `warn` for a block naming none on a server with authentication (an operator, accounts or an `authorization`, also in an included file), as a hub's is to name the web client's origin, and `fail` for a block naming none on a server without; both name the `allowed_origins` line to add.

### The web client's page

ants serves no page of the web client: ants-web is released and hosted on its own (see the repo ants-web), and ants never fetches, pins, embeds or serves it. The hosted page connects to a [WebSocket listener](#websocket-listeners-for-pages) of the hub, which names the page's origin in `allowed_origins`; `ants doctor` checks that it names one.

## Monitoring

`ants daemon`, `ants webhook serve`, `ants bridge serve`, `ants bridge connect`, `ants dead watch`, and `ants keeper`
serve HTTP health and Prometheus metrics on `--metrics ADDR` (off by default). The daemon also accepts `ANTS_METRICS`
or a top-level `metrics` config key, and the webhook server accepts a `metrics` key in its config. Addresses are read
at startup. Use separate loopback ports for processes on the same host; the listeners have no authentication.

- `GET /healthz` returns `200 ok` for a healthy process and `503` with a reason otherwise.
  - The daemon must serve at least one ant and have connected at least one ant to NATS since startup. Each ant counts toward connection health after the first connection. A normal [config reload](config.md#precedence-and-reload) keeps the process healthy. Check colony presence and `ants_held` for individual inbox availability during the drain.
  - A failed inbox waiting to retry or a reload past the five-minute grace period returns `503` until reconnection. The response names the affected ants with `inbox unserved`, `reload grace expired` or `not connected to NATS`. Startup and shutdown can also report `no ant connected to NATS yet` or `no ant served`.
  - The webhook needs all webhook and human connections up, the bridge must be running, dead watch needs a NATS connection, and the keeper needs a live reaction watch with NATS connected.
- `GET /metrics`: Prometheus text format (`text/plain; version=0.0.4`).

For example, start the daemon with `ants daemon --metrics 127.0.0.1:9464` and add `--metrics 127.0.0.1:9466` to
`ants keeper`. Scrape `/metrics` on each port. Use one keeper scrape target per bus for reply feedback: two keepers
observing the same reaction both count it.

| Metric | Type | Labels | Description |
|---|---|---|---|
| `ants_nats_connected` | gauge | `ant` / `user` | NATS connection state (`1` up, `0` down) |
| `ants_harnesses` | gauge | `ant` | Live harness processes |
| `ants_memory_low` | gauge | `ant` | `1` while memory is low and the ant caps concurrent harnesses ([config.md](config/harnesses.md#memory-pressure)), else `0` |
| `ants_memory_available_bytes` | gauge | — | System memory available at the last pool check (absent until read) |
| `ants_messages_in_hand`, `ants_prompts_in_flight` | gauge | `ant` | Messages held by daemon; active harness prompts |
| `ants_prompts_total`, `ants_retries_total`, `ants_dead_letters_total` | counter | `ant` | Prompts started, redelivery retries, dead letters (max-deliveries backstop included in the process running it; `ants dead watch` exports these alone) |
| `ants_prompt_outcomes_total` | counter | `ant`, `outcome` | Ended prompt attempts: `succeeded` (normal harness end, even without a posted reply), `failed` (including refusals and start failures), `cancelled` (by a human), `capped` (a daemon or provider limit cut the prompt short), `interrupted` (steering, restart, or a harness cancellation) |
| `ants_prompt_duration_seconds`, `ants_prompt_first_output_seconds` | histogram | `ant` | Time from getting a harness slot (including a cold start) to attempt end and to first nonempty reply text, respectively |
| `ants_spend_tokens_total`, `ants_spend_cost_total` | counter | `ant` | Reported tokens and cost ([config.md](config/limits.md#spend-report)) |
| `ants_daemon_cpu_seconds_total`, `ants_daemon_rss_bytes` | counter, gauge | — | Daemon user plus system CPU time and current resident memory on Linux, macOS and Windows |
| `ants_harness_cpu_seconds_total`, `ants_harness_rss_bytes` | counter, gauge | `ant` | Observed CPU time and current sum of resident memory for the ant's direct harness processes on those platforms; excludes descendant processes |
| `ants_held` | gauge | `ant`, `hold` | `1` while a hold keeps the ant back, else `0`, one sample per hold: `draining` (config reload), `paused`, `signed_out` (the harness needs a sign-in), `limited` (rate-limited, out of quota or out of files), `failing`, `fallback` (a fallback harness answers), as `ants colony` shows them, and `capped` (its daily or pool spend cap found reached today, UTC, holding every thread; back to `0` at 00:00 UTC). Thread caps hold one thread and show in no sample |
| `ants_tool_requests_waiting` | gauge | `ant` | Tool requests waiting for a decision (`ants tools list`) |
| `ants_questions_waiting` | gauge | `ant` | Questions the `human()` steps of the ant's trail runs asked, waiting for an answer. A question of `ask_human` waits on nothing: its answer comes as a message |
| `ants_trail_runs` | gauge | `ant`, `state` | Trail runs the ant conducts, by `state`: `running`, `waiting` (only on humans) or `stopped` |
| `ants_trail_runs_ended_total` | counter | `ant`, `state` | Trail runs ended `done` or `failed` since the daemon started |
| `ants_trail_ratings_total` | counter | `ant`, `outcome` | Trail rating writes accepted from a conductor: `worked`, `partly`, `failed`; a replacement is a new write |
| `ants_provider_wakes_total` | counter | `ant` | Messages provider wake requests sent the ant ([wake requests](architecture/providers.md#wake-requests)) |
| `ants_schedule_firings_total` | counter | `schedule`, `outcome` | Firings of the `[[schedule]]` entries `ants daemon` serves: `sent` (the hub took it), `skipped` (missed by more than its grace, or not taken in time). A firing another daemon sent first counts in neither |
| `ants_jetstream_bytes`, `ants_jetstream_limit_bytes` | gauge | `domain`, `store` | Account JetStream storage used and limit ([architecture.md](architecture/storage.md#jetstream-storage)) |
| `ants_webhook_requests_in_flight` | gauge | — | Active HTTP webhook requests |
| `ants_webhook_events_total` | counter | `webhook`, `outcome` | `delivered`, `duplicate`, `refused` (4xx), `failed` (503, request timeout included) |
| `ants_bridge_sessions`, `ants_bridge_sessions_total` | gauge, counter | — | Open and cumulative bridge sessions |
| `ants_bridge_failures_total` | counter | — | Upstream/session failures |
| `ants_bridge_bytes_total` | counter | `direction` (`up`, `down`) | Bridge bytes transferred |
| `ants_human_reply_reactions_total` | counter | `ant`, `reaction` | Keeper only: registered humans adding `thumbsup` or `thumbs-up` (`thumbs-up`), or `thumbsdown` or `thumbs-down` (`thumbs-down`), to stored ant replies in inboxes or channels |

Prompt success rate is the rate of `outcome="succeeded"` divided by the rate of all ended attempts, not the share of
messages delivered or tasks judged correct. For p95 duration by ant, use
`histogram_quantile(0.95, sum by (ant, le) (rate(ants_prompt_duration_seconds_bucket[5m])))`. First reply text is the
observable proxy for time to first token: thoughts, tool calls, retry notices and empty text do not count, and an
attempt with no reply text has no first-output sample. A harness that returns the whole answer at once has no
earlier observation.

Harness CPU totals retain time already measured after a process exits, but may miss work between its last sample
and exit. RSS (the working set on Windows) includes shared pages and is not the daemon's private footprint.
Reply feedback counts live additions, not active votes: existing reactions are not replayed, and removals do not
decrement the counter. Only the ant and the feedback category are exported, not the reviewer, message or thread.
Reply reactions and trail ratings are separate feedback signals, not an automated output-quality score.

### Account caps

A colony on a [shared cluster](auth.md#shared-cluster) works within the limits its NATS host signs into the colony's store account. Every credential may read the account's JetStream info (`$JS.API.INFO`), which tells usage and limits of storage, streams and consumers; connection and subscription caps need the `$SYS` account and stay invisible. `ants doctor` reads the info once and reports, from the `[storage]` `warn_percent` (default `80`):

- `storage`: file and memory usage against the account's `max_storage` and `max_memory`, falling back to `[storage]` `max_file_store` and `max_memory_store`. With no operator and system account keys in the auth directory, a warning's fix is removing old data (`ants dead list`) or asking the host to raise the account's cap, not editing the hub's `nats-server` configuration.
- `account streams` and `account consumers`: `N of M streams (P%)`, a warning from `warn_percent` on, against the account's `max_streams` and `max_consumers`; `N streams, no account limit` when the host sets none. Once the cap is reached, no stream, bucket or consumer can be created.
- `account limits`: only when the account has `max_bytes_required: true`, a warning, as ants creates streams and buckets without `max_bytes`; the host sets `max_bytes_required: false` ([auth.md](auth.md#shared-cluster)'s `recommended_limits`).

- `account revocations` (any auth directory holding `account.nk` and `store.nk`): one check each for the bus account and the store account, counting the revocations of credentials not yet expired (`ants auth revoke` and `ants auth push` drop the expired ones). Each revocation adds about 93 bytes to the account JWT, which NATS takes in an update up to 1 MiB: `ok` below 6400 (80% of the cap of 8000), `warn` from 6400, `fail` from 8000, when a push of the account JWT and a host's revocation request are refused. Credentials that never expire (`ants auth user`, `host`, `leaf`) keep their revocations until cleared: issue the live ones again and rotate to a new colony account.

The daemon's own storage warning to the default human covers the file and memory stores only. `hub resolver` and `store account` skip in a shared colony's auth directory (`account.nk` and `store.nk` without `operator.nk` and `system.nk`): the host manages them.

## Footprint

`scripts/footprint.sh` starts `ants-node daemon` serving one ant and fails when its idle private memory is at or above `--max-mb` (default `10` MB; CI runs it on Linux and macOS). The measurement includes sense: after `ants-server init`, the daemon serves a config file whose one ant has sense as its provider (the default), with the machine's host connection up, and the idle samples start once the `ant_added` event has opened the ant's sense data (its event log in `ANTS_SENSE` and its cache in `.sense/cache.db`) and recorded its card, with no harness session and no trigger due. `--ants PATH` selects the node binary; `ants-server` must be beside it, unless `ANTS_SERVER_BIN` names another service binary. `--bare` measures that ant served alone instead (`ants-node daemon --ant`), its provider `"none"`: no host connection, no sense data, and no service binary required, as sense would link with the host credentials for an ant using it. Private memory is the memory the daemon alone holds: `RssAnon` of `/proc/PID/status` on Linux (heap, stacks, relocated data), the physical footprint reported by `footprint` on macOS. Resident memory (`ps -o rss=`, and `RssFile` on Linux) is reported too but not gated: most of it is clean, file-backed code pages of the `ants-node` binary, shared with every other `ants-node` process and reclaimable by the kernel, so it tracks binary size more than the daemon's own use (Linux maps code in 64 KB fault-around blocks around each touched page). `--harness NAME` sets the ant's harness (default `copilot`); `--ask TEXT` measures `ants-node daemon` again with an active session, plus the resident memory of its harness processes; `--metrics ADDR` scrapes `/healthz` and `/metrics` before each idle sample.

| `ants daemon` (`ants` 0.1.0 release) | Linux x86_64 | macOS arm64 |
|---|---|---|
| Idle (serving 1 ant), private | 1.5 MB | 4.1 MB |
| Idle (serving 1 ant), resident | 25 MB | 14.9 MB |
| Active MCP session, private | — | 5.2 MB |
| Active MCP session, resident | — | 19.2 MB |

With `ants` 0.2.0 on macOS arm64, the idle daemon with the ant's sense data open holds 4.8 MB of private memory (18.8 MB resident), against 4.3 MB (15.8 MB resident) with `--bare`.

External ACP harness child processes run outside the daemon's own memory budget. Below `[memory_pressure]` `min_available` (default `1GB`), each ant stops idle harnesses immediately and runs at most `[memory_pressure]` `max_harnesses` (default `1`) until available memory recovers ([config.md](config/harnesses.md#memory-pressure)).

## Check slots on a shared machine

`scripts/check.sh` builds only while holding one of the machine's check slots, so that several checkouts on one host
(the worktrees of several ants, a reserved run) do not all build at once. Before its first build, it waits for one of
`ANTS_CHECK_SLOTS` slots (default `3`; `0` skips the wait). Runs are served first-come, first-served, and a waiting run
prints the slots' holders: their PID, `held M min` since each took its slot and what they run. It also prints its own
`waiting M min` since it queued. `--status` shows those same ages for every holder and waiter; taking a slot starts a
fresh holder age, not the age of time already spent in the queue.

Before the checks, `scripts/check.sh` refuses to build below `ANTS_CHECK_DISK_FLOOR_PERCENT` (default `15`) or
`ANTS_CHECK_DISK_FLOOR_GB` (default `50`), whichever asks more. It only lists idle `target/` directories; it deletes
nothing. If `df` fails or reports no usable size, the guard says it is skipped. `scripts/test-check-disk.sh` tests
these cases without building.

For a checkout outside an ant's worktrees, `scripts/check.sh` routes Cargo to
`$ANTS_HOME/scratch-targets/<basename>-<short path hash>` (default `~/.ants/scratch-targets`) before the disk guard.
It makes a `.ants-checkout` marker in that child naming the checkout, so the daemon can reclaim idle outputs without
deleting source. The route is stable for the checkout and distinct for different paths with the same basename; an ant's
worktree keeps its own `target/`. An explicit `CARGO_TARGET_DIR` takes precedence and is not relocated.
`ANTS_SCRATCH_TARGETS` overrides the scratch root for the shell, but its targets are not swept; use the default root
when automatic cleanup is wanted. The macOS `scripts/ants-build` launcher forwards `ANTS_HOME` and
`ANTS_SCRATCH_TARGETS` to detached checks. The guard also lists cold scratch targets and legacy `/private/tmp/*/target`
directories carrying Cargo's tag, read-only when they cannot be relocated; it never deletes them or inspects processes
or Cargo locks. The sweep only reclaims the default scratch root when its filesystem is below the worktree floor, before
worktree targets: oldest newest-write first, stopping when the floor recovers; recent writes, held Cargo locks, running
checkout or target processes, symlinks, invalid markers and unreadable children keep their targets. The scratch root
itself and checkout source stay; `ants doctor` reports scratch paths reclaimed in the last 7 days. A checkout confirmed
gone skips only its process check; a replacement file or symlink or another lookup error keeps the target. Interrupted
deletion keeps the marker until outputs and Cargo's tag are gone; a later sweep can finish when only that marker remains,
even when the checkout is gone. With `--footprint`,
the check uses the release binary from the effective Cargo target, including a `CARGO_BUILD_TARGET` triple when set.

The daemon also reclaims idle Cargo outputs in Git checkouts at `~/.copilot/session-state/<session>/files/<checkout>/target`
when the machine opts in with `[worktree_sweep] copilot_sessions = true` (off by default) and that filesystem is below
the worktree sweep's floor. It checks for processes of the daemon's user working anywhere in the session and live
PIDs in Copilot's `inuse.<pid>.*` entries, recent writes and held Cargo locks; it preserves session history, other
files and checkout source. Dead PIDs are stale, but unjudgeable entries keep that session's targets. The process check
is available on macOS and Linux; elsewhere these external targets are left alone. The shell guard only
lists verified Copilot Git checkout targets (real paths, a Cargo tag, ignored and untracked); it deletes nothing and
does not inspect processes or Cargo locks.
Sessions under another `COPILOT_HOME` are not covered. Add the setting only after installing a daemon that supports it;
remove it before rolling back to an older daemon, which refuses unknown config keys.

```sh
scripts/check-slot.sh --status                 # the slots' holders and the queue, dead ones marked (dead)
scripts/check-slot.sh cargo test -p ants-sense  # any command, run holding a slot; exits with its status
ANTS_CHECK_SLOTS=0 scripts/check.sh            # no wait
```

A slot is a file under `ANTS_CHECK_SLOT_DIR` (default `/tmp/ants-check-slots`) naming its process; every run using the
same directory shares the slots. It is released when its run exits, on a signal too (its own entry is removed without
the lock, and a second signal cuts the release short), and a waiting run reclaims the slot of a process that died
without releasing it (`SIGKILL`), telling a dead holder by its PID and start time as `ps` reads them in UTC. Where `ps`
cannot run (a sandbox refusing it), the gate stops with an error rather than reclaim slots it cannot check;
`ANTS_CHECK_SLOTS=0` runs without it. A command run holding a slot (`ANTS_CHECK_SLOT_HELD` set), such as
`scripts/check-slot.sh scripts/check.sh`, takes no second one. Waiters check the slots every `ANTS_CHECK_SLOT_POLL`
seconds (default `2`), and every fifth poll look for dead processes' slots and queue entries, which the next waiter
reclaims and `--status` marks `(dead)` without counting them. A waiter reads the queue and the slots without the lock,
and takes the lock only to reclaim what it found dead or, at the head of the queue, to take a slot that looks free, so
a long queue does not keep the lock busy and starve its head. A slot that disappears during a sweep or a wait to
reclaim it is not retried. The gate runs a command in its own process group, with SIGINT left at its default so that
checks can interrupt their children; a signal ending the gate stops that group.

The slot directory's internal lock (`lock`, a file naming its holder's PID and start time, the holder's owner file
hard-linked into place whole, so it never exists without its owner) is held for milliseconds at a time, and a waiter
never gives up on it: it keeps trying until it has the lock or a signal ends it. A lock whose holder died is broken by
one waiter at a time: the waiter that links its own owner file to `lock.break.PID.START`, named for the dead holder,
re-reads the lock and removes it only if it still names that holder, which cannot change meanwhile, so a lock taken
since is never touched. An owner file naming a PID with another start time is a dead process's, never this run's. The
lock directory of an older gate (`lock/`, holding the file `owner`) is waited out while its owner lives, broken the same
way once it is dead, and removed with `rmdir` once left without an owner file for about 4 seconds. Owner files
(`lock-owner.PID`) and `lock.break.*` claims left by dead processes are removed by the next waiter. A waiter on a live
holder that keeps the lock for 10 seconds (stopped, or its `ps` hanging) says once which PID holds it.
`scripts/test-check-slot.sh` tests the gate in a throwaway directory, and with `ANTS_STRESS` set, many processes
contending for its lock. Its signal tests coordinate each lock stall by PID, rather than relying on a delay; if the
gate exits before the requested stall, they report its status, launch diagnostics and disk capacity separately from
the gate's log. The mutual-exclusion case waits for at least 10 completed lock cycles and a broken lock after its
kills, rather than assuming a fixed delay gives the lockers enough time.

### Running a gated check in the background

A run waiting for a slot can wait as long as the queue ahead of it takes to build, which on a busy host is tens of
minutes. An agent's turn waiting on it in the foreground shows no progress, so it is escalated and then cut. Run the
check as a job that outlives the turn and writes its exit status to a file. A `command` wait sees only the session's
own background commands, not that job, so the turn also leaves a background poll for the file running,
`until [ -f "$dir/exit" ]; do sleep 60; done`, and parks the task with `task_wait` (`kind: "command"`) on that poll.
Size the deadline to what `scripts/check-slot.sh --status` shows: about the build time of each run ahead in the queue,
divided among the slots, plus the check's own. An eviction killing the poll ends the wait early, leaving the job
running: the woken ant finds no exit file yet, starts the poll again and parks again.

A background command of the turn is not enough on macOS: when the harness's pool evicts the turn, its detached
children die with it. A one-shot `launchd` job survives. This one checks the commit out into a directory of its own,
since a job whose working directory is the thread's worktree is stopped with the turn's processes and a worktree can
be swept and recreated mid-check. Its plist sets `KeepAlive` to false, so that launchd never starts the check again
after it exits or is killed, and passes the caller's full `PATH` (launchd's bare one lacks `gh` and `nats-server`).
The job writes the exit file whole, so that a wait for it never reads it empty, then unloads itself:

```sh
label=ants.check.$(basename "$PWD").$(git rev-parse --short HEAD) dir=/tmp/$label
git worktree add --detach "$dir/src" HEAD
cat >"$dir/job.sh" <<EOF
cd "$dir/src" && scripts/check-slot.sh scripts/check.sh
echo \$? >"$dir/exit.tmp" && mv "$dir/exit.tmp" "$dir/exit"
launchctl bootout "gui/$(id -u)/$label"
EOF
cat >"$dir/job.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$label</string>
  <key>ProgramArguments</key><array><string>/bin/bash</string><string>$dir/job.sh</string></array>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>$PATH</string></dict>
  <key>StandardInPath</key><string>/dev/null</string>
  <key>StandardOutPath</key><string>$dir/check.log</string>
  <key>StandardErrorPath</key><string>$dir/check.log</string>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><false/>
</dict></plist>
EOF
launchctl bootstrap "gui/$(id -u)" "$dir/job.plist"
```

`launchctl print "gui/$(id -u)/$label"` shows whether it still runs and `tail "$dir/check.log"` how far it got.
`$dir/exit` holds the check's exit status once it ends; then
`git worktree remove --force "$dir/src" && rm -rf "$dir"` removes the checkout, its build and the job's files. A job
killed before its end leaves no exit file and stays loaded: `launchctl bootout "gui/$(id -u)/$label"` unloads it. The
checkout builds from scratch in its own `target/`. On Linux, `systemd-run --user --unit "$label" …` serves the same
purpose.

The tracked `scripts/ants-build COMMAND [ARG ...]` runs a command in the current checkout as a one-shot macOS job
without a separate checkout; it prints `~/Library/Logs/ants/builds/job-*/`, where `output.log` is live and `exit` is
written atomically once the command ends. Install it as `~/.local/bin/ants-build` with
`install -m 755 scripts/ants-build ~/.local/bin/ants-build` to use it outside the checkout. Its plist sets the soft
open-file limit to 10240 (launchd otherwise supplies 256); `scripts/check.sh` also raises a low soft limit to 10240
when the hard limit allows, or to the hard limit if lower, without lowering an existing limit. This leaves the default
number of test threads unchanged: each concurrent Tokio runtime and Git subprocess takes descriptors, and 256 can fail
with `EMFILE`.
