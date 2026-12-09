# CI runner runbook

## Runner placement

| Label | Placement | Guest user | Work |
| --- | --- | --- | --- |
| `anthub-linux-amd64` | Dedicated Debian 13 amd64 Incus VM | `anthub-ci` | anthub pull checks; no secrets |
| `anthub-linux-amd64` | Dedicated Debian 13 amd64 Incus VM | `anthub-ci` | anthub pull checks; no secrets |
| `anthub-main-amd64` | Separate VM, only if anthub adds a secret-bearing `main` check | `anthub-main` | Trusted `main` checks; never server deployment |
| `project-ci-arm64` | Two dedicated Linux/arm64 guests with the Playwright image for project repo | `project-ci` | One browser shard per guest; no secrets |
| `project-deploy-arm64` | Separate Linux/arm64 guest for project repo deploys | `project-deploy` | Trusted `main` deploys; no browser jobs |

The project example rows are capacity plans, not registrations. Run pull jobs in dedicated VMs, not on the server
host itself, in its server container, or directly on a shared ant host. Keep guest homes, temp directories,
credentials, and writable caches separate. Do not mount host files, expose host Docker sockets, forward SSH
agents, or give service users sudo. Treat a pull guest as disposable: a check can read or change files
accessible to the runner UID, including its anthub runner credentials.

Runner identities in `anthub.toml` are trusted to report results. Labels route work; they are not repo access
controls. Any repo on the forge can ask for a label. Do not start a secret-bearing runner unless every repo
that can submit a `main` job on the server is in the same trust boundary as the secret. Otherwise use a
separate trust boundary or wait for server-enforced repo scoping. A dedicated guest or an obscure label alone
does not provide that scoping.

Keep the host inventory, network rules, and deployed build details in the private operations runbook.

### Project example cutover plan

- Run one `project-ci-arm64` shard at a time on each of two separate physical hosts with spare CPU, not
  alongside interactive browser checks. Match the project's Node and Playwright pins at cutover. Bake browsers and libraries into each guest image and
  rebuild both when Playwright changes; fail on a mismatch rather than installing system packages from a pull
  job. Set `PLAYWRIGHT_BROWSERS_PATH=/ms-playwright` in the check command or its wrapper: the runner does not
  inherit arbitrary service environment variables into jobs.
- Keep `project-deploy-arm64` on a separate main-only guest with the same Node pin, Git, and HTTPS access to the
  package registries and Cloudflare. No browsers or pull jobs. Check npm access to npmjs and the project repo
  package registry from both runner types before cutover. Any private registry access needs a separate
  trust decision; the pull guests must not get deploy secrets.

## Add an anthub pull runner

1. Ask Quang to provision a fresh Debian 13 amd64 Incus VM on an approved host with the `anthub-ci` profile and
   `anthub-ci` network ACL. The ACL permits DNS on `the guest bridge`, HTTPS to the forge proxy, and public internet
   access; it rejects other traffic to the LAN, host and other guests. Verify both allowed and denied paths
   from the guest before running checks. Public egress is needed for the Rust toolchain, crate sources, the
   pinned `ants-proto` Git dependency, and the
   [RustSec advisory database](https://github.com/RustSec/advisory-db).
2. Create the non-login user and group `anthub-ci` with a private home at `/var/lib/anthub-ci`. Install
   `sh`, Git, OpenSSH client (`ssh-keygen`), CA certificates and `build-essential` in the guest. Install Rustup,
   `cargo-deny`, and the
   toolchain and components from [`rust-toolchain.toml`](../../rust-toolchain.toml) under that home or from a
   system tool directory on the service's `PATH`. No sibling `ants` checkout is needed for the repo check.
   Install the Linux/amd64 binary from the exact deployed server image at `/usr/local/bin/anthub`, owned by
   root. Record the image commit and binary SHA-256; the package version alone does not identify the protocol.
3. Ask the colony signer for a dedicated non-human identity (`ants auth user RUNNER`, without
   `--store-key`). Stage the credential on the guest as `/etc/anthub-runner/runner.creds`, owned by
   `root:anthub-ci` with mode `0440`, in a directory owned by `root:anthub-ci` with mode `0750`. Never use
   an ant's existing credentials. Ask Quang to add the new identity to the server's `runners` list and apply
   the server configuration.
4. On a systemd guest, install `/etc/systemd/system/anthub-runner.service`:

   ```ini
   [Unit]
   Description=anthub pull runner
   Wants=network-online.target
   After=network-online.target

   [Service]
   User=anthub-ci
   Group=anthub-ci
   StateDirectory=anthub-ci
   StateDirectoryMode=0700
   WorkingDirectory=/var/lib/anthub-ci
   Environment=HOME=/var/lib/anthub-ci
   Environment=TMPDIR=/var/lib/anthub-ci/tmp
   Environment=PATH=/var/lib/anthub-ci/.cargo/bin:/usr/local/bin:/usr/bin:/bin
   Environment=RUST_LOG=info
   ExecStart=/usr/local/bin/anthub runner -R anthub --url https://anthub.example.net --creds /etc/anthub-runner/runner.creds --label anthub-linux-amd64
   UMask=0077
   NoNewPrivileges=true
   PrivateTmp=true
   ProtectSystem=strict
   ProtectHome=true
   KillMode=control-group
   Restart=on-failure
   RestartSec=10s

   [Install]
   WantedBy=multi-user.target
   ```

   Before starting, create the private directory with
   `sudo install -d -m 0700 -o anthub-ci -g anthub-ci /var/lib/anthub-ci/tmp`. `TMPDIR` puts runner
   checkouts and their build output on the guest disk. On the 4 GiB Debian 13 guests, `/tmp` is a
   roughly 1.9 GiB tmpfs; a debug test link filled it after the resize even though small smoke jobs passed.
   Start with `sudo systemctl daemon-reload` and `sudo systemctl enable --now anthub-runner`. Restart
   `anthub-runner` after changing the unit on an existing guest. Use `sudo journalctl -u anthub-runner -f`
   for runner errors.
5. Use a reviewed pull request on `anthub` with the repo's `.anthub/ci.toml`. Confirm `check` progresses
   from queued to running to success in `anthub -R anthub pr show N`, and
   `anthub -R anthub ci log N --check check` shows the check output. With a new tree or an explicit
   `anthub -R anthub ci rerun N --check check`, match the repo, check, and trial merge commit in the guest
   journal and `anthub --json -R anthub pr show N`. The pull head itself is not what the runner checks out.
   A successful `runner --once` with no job only proves the poll returned; it does not verify checkout or
   job execution.

## Add a main runner and stage secrets

Set up a main runner only for a check that needs a secret and within an approved trust boundary. A runner
with `--secrets` takes only `main` jobs. Use a separate guest, service user, and credential identity. In
`ExecStart`, set only the approved main label (for example, `anthub-main-amd64`), with no pull labels, and
add `--secrets /etc/anthub-runner/runner.env`. Stage the file from the secret store, owned by the main
runner user with mode `0600`, in a directory not writable by the runner. Do not source the file or use
`EnvironmentFile=`. Write literal `NAME=value` lines, without `export` or shell quoting. For example, for a
non-production smoke run:

```dotenv
ANTHUB_CI_CANARY=non-production-placeholder
```

List only the needed names in the repo's check, with `when = "main"`. That limits injection, not which files
the job's UID can read. There is no production secret for anthub's pull checks. For a future project repo
deployment, scope the Cloudflare token to the demo deployment and stage only `CLOUDFLARE_API_TOKEN` and
`CLOUDFLARE_ACCOUNT_ID` on the `project-deploy-arm64` guest. Treat guest snapshots with a secrets file as secret
storage. Never put values in the repo, PRs, commands, or logs.

Restart after updating the file; it is read at startup. Verify with a reviewed, non-production `main` check
that checks for a canary variable without printing it, then inspect `anthub ci log --main --check NAME`.
Confirm normal pull checks still use the separate pull runner. Exact-value log redaction is a backstop, not
permission to print secrets. Remove the canary after verification.

## Upgrade, stop, or replace a runner

- **Upgrade:** Replace the binary in both `runner-a` and `runner-b` with the build from the exact
  target server image. Coordinate the server and guest rollout with Quang, including the
  [one-time schema upgrade](schema-baseline.md) when moving from `c2cb765`.
  Prefer an idle window with an empty queue. Stop the service, replace the binary with the verified
  root-owned build, and start it after the matching server is running. For a previously checked tree,
  run `anthub ci rerun N --check check` before the pull smoke check so a cached result does not mask a
  broken runner. Verify a job on each guest. Coordinate rollback with Quang so the server and both runner
  binaries stay matched.
- **Stop:** Run `sudo systemctl stop anthub-runner`, or `sudo systemctl disable --now anthub-runner` to
  keep it stopped after reboot. A stop is not a drain: systemd stops the whole service cgroup, and the
  server requeues a lost claim after about two minutes, while retries remain. Check the pull status and
  companion runner before leaving jobs queued without a worker.
- **Retire or respond to compromise:** Stop or isolate the guest. Ask Quang to remove its identity from
  `runners` and the signer to revoke its credentials; confirm anthub's revocation file is up to date.
  Rotate any downstream secret accessible to the guest and investigate untrusted results before relying
  on them. Remove credentials and secrets from retired guest storage according to the secret store policy,
  and rebuild from a clean image rather than reusing a compromised guest.

For checks stuck in `queued`, compare case-sensitive labels, confirm matching server/runner protocols,
and look for authorization (`runners`) or connection errors in the journal. For a failed checkout, check
the guest's Git version, server reachability and credentials. For a check that starts but fails, use the
job log; missing Rust components, dependency egress, or `cargo-deny` are guest setup failures.
If a link fails with `No space left on device`, check the service's `TMPDIR` and use
`df -h /tmp /var/lib/anthub-ci/tmp` to verify that the checkout uses the disk and has room.

On either 4 GiB guest without swap, 8 parallel `rustc` jobs may exhaust memory. If the CI log shows a
compiler or linker killed by `SIGKILL` (for example, `ld terminated with signal 9`), check the guest
kernel journal (`sudo journalctl -k`) for an OOM kill. Report confirmed OOM failures with the pull
number, check and runner name.
