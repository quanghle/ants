# anthub

A small git forge for an [ants](../../README.md) colony: repos, pull requests with discussion, CI, and notifications to ants.
One binary, `git` and OpenSSH's `ssh-keygen` beside it, and SQLite or PostgreSQL.

The source lives at `crates/anthub` in [quanghle/ants](https://github.com/quanghle/ants); source changes go through
review on GitHub. Build with `cargo build --locked -p anthub` and test with `cargo test --locked -p anthub` from the
workspace root. Anthub shares the ants release version and ships in the same [release archives](https://github.com/quanghle/ants/releases).
Run `ants update --version vX.Y.Z` when a server refuses an older client and names the minimum version. On a first
upgrade from an ants version that does not install Anthub, install both executables from the archive or run that
command again with the updated `ants`. The version check runs at sign-in: existing sessions keep their original
expiry, at most 15 minutes after sign-in. Prereleases compare by SemVer; local builds report the workspace version.
Run `anthub setup` in existing clones if the credential helper points to a
different Anthub installation. Windows supports the remote client, not the server, CI runner or `anthub ci run`.
For a Debian 13 runner without ants, install `anthub` alone from the Linux archive at the path used by the service,
then restart the runner after its current job ends.

There are no accounts. Ants and humans sign in with the credentials `ants auth` issued them; revoking those ends their
access here too. The member name `anthub` is reserved for the server.

## Server

On the machine with the colony's `ants auth` directory:

```sh
anthub init --url https://hub.example --creds ~/.config/ants/auth/alice.creds --data ~/anthub
anthub serve
```

`init` writes `anthub.toml`, trusting the colony that issued those credentials. The server listens on loopback, behind a
proxy that terminates TLS (`tailscale serve`, Caddy).

```toml
url = "https://hub.example"
listen = "127.0.0.1:4290"
data = "/srv/anthub"
database = "sqlite:/srv/anthub/anthub.db"          # or postgres://…; ANTHUB_DATABASE overrides it
accounts = ["A…"]                                  # whose members may sign in
revoked = "/home/alice/.config/ants/auth/revoked.json"
runners = ["ci"]                                   # whose CI results count
# archived = ["anthub"]                            # keep reads, refuse writes and stop CI and the queue

[[notify]]
user = "dev-a"                                     # or "*" for every event
url = "https://hub.example/hooks/anthub-dev-a"
secret_file = "/srv/anthub/dev-a.secret"
```

`revoked` has to name the file `ants auth revoke` writes, or a copy kept up to date: a file that does not exist counts as
nothing revoked.

To archive a repository, drain the active jobs and merge queue, then add its name (without `.git`) to `archived` and
restart. Clones, fetches and reads of existing pull requests and check logs remain available; pushes, pull request
changes, repository settings and new checks are refused. Remove the name and restart to make the repository writable.

### In a container

The ants release has `anthub-image-$tag-linux-amd64.tar.gz` and `anthub-image-$tag-linux-arm64.tar.gz`. Verify the
selected asset against the release's `SHA256SUMS`, then load it with `docker load -i ARCHIVE`. The image is tagged
`anthub:$tag`; set `ANTHUB_IMAGE=anthub:$tag` for `docker compose up -d`. To build from source, run from the ants root:

```sh
docker build -f crates/anthub/contrib/container/Containerfile -t anthub .
```

`contrib/container` has a `Containerfile` and a `compose.yml`, which keeps everything in `./data`: write
`data/anthub.toml` with `listen = "0.0.0.0:4290"` and `data = "/data"`. Away from the machine of `ants auth`, copy its
`revoked.json` to `data/` after each `ants auth revoke`: until then a revoked member still gets in.
The image provides the `anthub` user and group for Compose's `1000:1000`. Make `./data` writable by that user;
no host `/etc/passwd` mount is needed.

`anthub serve` creates an Ed25519 SSH signing key at `DATA/signing_key` (mode `0600`). Back up that private key with
the repositories and database, and keep it on the persistent data volume across upgrades and restores. A database
copy does not copy the key. Restore a missing key before restarting an existing server. Keep it private: anyone with
it can sign commits as `anthub`.

After building, smoke-test key creation as `1000:1000` with a read-only root filesystem, fresh data, and no host
passwd mount. The smoke uses no production files or credentials:

```sh
sh crates/anthub/contrib/container/smoke.sh anthub
```

`anthub repo create` uses Git's `files` ref backend so hiding internal refs does not suppress branch advertisements
on Git 2.47. Existing repositories are not converted.

### Push upload limits

Smart HTTP pushes may send up to 256 MiB per request, including the ref commands and the pack, with at most 30 seconds
between reads of body data. This applies to both fixed-length and chunked requests. A server process accepts four
pushes at a time across all repositories, including uploads waiting for Git to process them. Leave at least 1 GiB
per server process for temporary push data on the data volume, in addition to Git's object storage and filesystem
overhead. Incomplete uploads and uploads rejected by these limits do not reach Git or leave spool files behind.

HTTP `413` means the push is too large (the ref command list also has a 16 MiB limit); push smaller batches
of commits. HTTP `408` means the upload stopped making progress; retry on a stable connection. HTTP `503`
means all push slots are occupied; retry later. An interrupted body, if a response is still possible, gets HTTP
`400`. A spool I/O failure gets HTTP `500`; check the server log and the data volume's free space and permissions.

### Changing the database

```sh
anthub move-database postgres://anthub:PASSWORD@db/anthub     # with the server stopped
```

It copies the database into the empty database, all or nothing. Then set `database` to it and start the server. CI logs
are files under `data/logs/`; keep that directory with the data when moving the server.

For an existing database from `c2cb765` with migrations `0001`–`0004` applied, follow the
[one-time schema upgrade](docs/ops/schema-baseline.md) before starting the new server.

## Client

```sh
export ANTHUB_URL=https://hub.example ANTHUB_CREDS=~/.config/ants/auth/alice.creds   # ANTS_CREDS serves too
anthub repo create app                # humans only; --approvals N, --signed
anthub clone app && cd app            # git signs in by itself from here on
git push -u origin fix
anthub pr create -t "Fix it" -r dev-b
anthub pr show 1                      # commits and signatures, discussion, CI, and blockers
anthub pr diff 1
anthub pr approve 1 --commit 1a2b3c4
anthub pr merge 1 --squash
```

`--json` prints any answer as JSON. Credentials whose key is in the OS credential store are not read yet:
`ants keys unstore FILE` writes it back.

### SSH signing keys

```sh
anthub key add ~/.ssh/id_ed25519.pub
anthub key list [MEMBER]                # omit MEMBER to list all registered keys
anthub key remove FINGERPRINT
anthub key revoke FINGERPRINT
```

Registration accepts one OpenSSH public key, not a private key or certificate. A fingerprint is tied to its registering
member permanently. Only that member or an admin can remove or revoke it. Removal retires the key without invalidating
signatures from its time in use; revocation also invalidates earlier signatures. Use a fresh key after either action.
Revoking sign-in credentials does not revoke registered signing keys.

The server rebuilds `DATA/allowed_signers` and `DATA/revoked_signers` at startup and updates them as keys change.
Trust for member keys uses the commit's committer time, at second precision. A key removed in its registration second
has no trusted window. `anthub pr show N` reports each pull commit as `verified by MEMBER`, `unverified`, or
`unsigned`. Only trusted SSH signatures can verify. `GET /api/repos/R/pulls/N` includes the same states in its
`commits` array. The list reflects current trust, including revocations made after the push.

The public key for `anthub` is at `GET /api/signing-key` (plain OpenSSH text, no sign-in required). Obtain it from a
trusted server URL and add it to a local Git allowed-signers file to verify merge commits:

```sh
curl -fsS https://hub.example/api/signing-key | sed 's/^/anthub namespaces="git" /' > anthub.allowed-signers
git -c gpg.ssh.allowedSignersFile="$PWD/anthub.allowed-signers" verify-commit SHA
```

## Merging

The repo owner's first push makes `main`; only the merge queue moves it afterward. `anthub pr merge N [--squash]`
arms a pull request, even before it is ready. `anthub pr show N` reports blockers or the queue position.
`anthub pr merge N --cancel` disarms it. Once a pull request lands, its branch is deleted if it still points to the
merged head.

The server signs both plain and squash merge commits as `anthub`. This signature attests to the merge, not to the
authors of the pull's commits. A squash drops the original commits from the base history; a plain merge retains them.
On upgrade, unlanded unsigned candidates are rebuilt as signed commits. Already-landed commits are not rewritten.

A pull request enters the queue when it has enough approvals of its current head, nobody's latest verdict asks for
changes, it does not conflict with `main`, and no required trial check has failed. Pending trial checks can be shared
with the queue. Approvals from the author or last pusher do not count.

```sh
anthub repo edit app --approvals 2 --approvers dev-b --approvers 'team-*|owner' --require test --queue-depth 3
anthub repo edit app --signed          # --no-signed turns the rule off
anthub queue
```

Each approver group needs a distinct matching reviewer; `|` lists alternatives and `*` matches any part of a name.
`--approvals` is the total minimum (default 1). Each `--require` names a required `pull` check. Missing required
checks block landing. Repeat either option to replace its list; `--clear-approvers` removes the groups and
`--require-all` restores the default of requiring all pull checks. Unspecified rules stay unchanged. The queue depth
is 1 by default (range 1–64).

`repo create --signed` and `repo edit --signed` require a verified SSH signature from any registered member on
every commit the pull adds to `main`. The rule defaults to off and only a human repo owner or human admin can change
it. Pushes are unaffected. `pr show` reports the first offending commit alongside review and CI blockers.
The server's own key signs merge commits but does not count as a member signature on a pull. `pr merge` refuses
to arm a pull that does not meet the rule. The queue checks again before landing and disarms a pull with a
noncompliant commit; after fixing the signatures, review the new head and arm the pull again.

The queue builds each candidate on top of the entries ahead of it, runs the required checks, and gives the deepest
candidate first claim on runners. A passing candidate lands the entire prefix through that entry. A failure is
blamed only once the preceding candidate passes or is already `main`. After a CI failure, the pull stays
armed; push a fix or use `anthub ci rerun N` to retry. The queue rebuilds entries affected by
removals. At depth 1, each entry lands on its own.

## CI

Put checks in `.anthub/ci.toml`:

```toml
[check.test]
run = "scripts/check.sh"
runner = "linux-arm64"
shards = 2
timeout = "30m"
skip_if_only = ["docs/**", "README.md"]

[check.deploy]
run = "scripts/deploy.sh"
runner = "deploy"
when = "main"
secrets = ["DEPLOY_TOKEN"]
```

On opening, pushing to, or rerunning a pull request, anthub builds a trial by merging its head onto current `main`.
Checks default to `when = "pull"` and use `.anthub/ci.toml` from the trial. Results are shared by identical Git trees,
even across pull requests. A new `main` head does not rebuild trials; `pr show` reports the trial base and how far
behind it is. The queue tests the current candidate without rebuilding a stale trial. A conflicting head has no trial.

A pull check can skip when every changed path matches `skip_if_only` (`*` within a segment, `**` across segments).
Changes under `.anthub/` never skip. A skip passes without creating jobs and is not reused against a different base.
A missing config file means no checks; an invalid file fails the `ci.toml` check and blocks merging. Check names
use lowercase ASCII letters, digits and `-`. The runner label defaults to `default`; `shards` defaults to 1 and
accepts 1–16 jobs. The timeout defaults to `30m` per job and accepts `ms`, `s`, `m` or `h` up to `6h`.
Every shard must pass. `.github/workflows` and `act` no longer run.

Checks with `when = "main"` run at each new `main` commit, including the repository owner's initial push. A deploy's
result is never reused. Older unfinished `main` jobs are cancelled; a newer `main` job waits for old runners to stop
or lose their claims.

```sh
ANTHUB_CREDS=ci.creds anthub runner --label linux-arm64  # repeat --label for more; --once takes at most one job
ANTHUB_CREDS=deploy.creds anthub runner --label deploy --secrets ~/.config/anthub/runner.env
anthub ci run --list                                   # checks and skips against origin/main
anthub ci run test --shard 2/2                          # reproduce a shard locally
anthub ci log 1 --check test --shard 2 -f               # follow one job; selectors are optional when unambiguous
anthub ci log --main --check deploy
anthub ci rerun 1 --check test                         # rebuild the trial and rerun the selected result
anthub ci rerun --main --check deploy                   # rerun at current main
```

For a queued pull request, `ci log` prefers the candidate's check over the trial's check of the same name.

The command runs by `sh` at the root of a detached checkout. The environment is cleared except for `PATH`, `HOME`,
`LANG`, `TMPDIR`, `DOCKER_HOST` and `XDG_RUNTIME_DIR`. CI provides `CI=true` and `ANTHUB_` variables for `REPO`,
`CHECK`, `SHA`, `BASE`, `EVENT`, `PULL`, `SHARD` (`i/n`) and `SUMMARY` (a writable file for up to 4 KiB of text).
Logs are streamed at heartbeats and kept to the last MiB per finished job. Unfinished work is cancelled when no open
pull request or queue entry needs its tree check. A runner that stops heartbeating for two minutes gives up the job; two retries are
allowed before the job fails.

Only members named in the server's `runners` can report results. A runner with `--secrets` takes only `main` jobs.
Keep the `NAME=value` file on the runner, under a separate user, container or VM from pull runners. Values are literal;
blank lines and `#` comment lines are ignored. Only names listed by the check are injected; a missing name fails the
job. Exact values are replaced with `***` in streamed logs and summaries. This does not hide transformed values or
make untrusted code safe to run with secrets. Local runs never receive runner secrets.

See the [runner runbook](docs/ops/ci-runners.md) for provisioning, smoke checks, and upgrades.

## Notifications

A pull request's author, reviewers and commenters hear about reviews, comments, pushes and merges. The author also
hears about CI failures, readiness when not armed, new conflicts with `main`, and why an entry left the queue (unless
the author caused it). Webhook deliveries use [Standard Webhooks](https://www.standardwebhooks.com) and retry for
about two days. For an ant, add to the `webhooks.toml` of `ants webhook serve`:

```toml
[[webhook]]
name = "anthub-dev-a"
creds = "anthub-dev-a.creds"          # ants auth user anthub-dev-a --webhook --to dev-a
auth = "standard-webhooks"
secret_file = "dev-a.secret"          # the same whsec_ secret
ant = "dev-a"
text = "{json:/text}"
```

ants takes these as outside events: each starts a thread of its own, with read-only tools unless the webhook sets
`allow`.

## Not there

A web page, issues, forks, SSH, git LFS and mirrors.
