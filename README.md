# anthub

A small git forge for an [ants](../ants) colony: repos, pull requests with discussion, CI, and notifications to ants.
One binary, `git` beside it, and SQLite or PostgreSQL.

There are no accounts. Ants and humans sign in with the credentials `ants auth` issued them; revoking those ends their
access here too.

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

[[notify]]
user = "dev-a"                                     # or "*" for every event
url = "https://hub.example/hooks/anthub-dev-a"
secret_file = "/srv/anthub/dev-a.secret"
```

`revoked` has to name the file `ants auth revoke` writes, or a copy kept up to date: a file that does not exist counts as
nothing revoked.

### In a container

`contrib/container` has a `Containerfile` and a `compose.yml`, which keeps everything in `./data`: write
`data/anthub.toml` with `listen = "0.0.0.0:4290"` and `data = "/data"`. Away from the machine of `ants auth`, copy its
`revoked.json` to `data/` after each `ants auth revoke`: until then a revoked member still gets in.

### Changing the database

```sh
anthub move-database postgres://anthub:PASSWORD@db/anthub     # with the server stopped
```

It copies the database into the empty database, all or nothing. Then set `database` to it and start the server. CI logs
are files under `data/logs/`; keep that directory with the data when moving the server.

## Client

```sh
export ANTHUB_URL=https://hub.example ANTHUB_CREDS=~/.config/ants/auth/alice.creds   # ANTS_CREDS serves too
anthub repo create app                # humans only; --approvals N
anthub clone app && cd app            # git signs in by itself from here on
git push -u origin fix
anthub pr create -t "Fix it" -r dev-b
anthub pr show 1                      # discussion, CI, and what keeps it from merging
anthub pr diff 1
anthub pr approve 1 --commit 1a2b3c4
anthub pr merge 1 --squash
```

`--json` prints any answer as JSON. Credentials whose key is in the OS credential store are not read yet:
`ants keys unstore FILE` writes it back.

## Merging

The first push makes `main`; from then on it changes only by merging. A pull request merges when

- it has the repo's number of approvals (default 1), each of the commit it is at, from neither its author nor whoever
  last pushed to it;
- no reviewer's last verdict asks for changes;
- its CI run, if it has one, succeeded;
- it does not conflict with `main`.

## CI

Put checks in `.anthub/ci.toml`:

```toml
[check.test]
run = "scripts/check.sh"
runner = "linux-arm64"
shards = 2
timeout = "30m"
```

Each pull-request head uses the file at that commit. A missing file means no checks; an invalid file fails the
`ci.toml` check and blocks merging. Check names use lowercase ASCII letters, digits and `-`. The runner label defaults
to `default`; `shards` defaults to 1 and accepts 1–16 jobs. The timeout is per job, defaults to `30m`, and accepts a
positive value with `ms`, `s`, `m` or `h` up to `6h`. Every shard must pass. `.github/workflows` and `act` no longer
run; upgrading discards the old workflow jobs and their database logs.

```sh
ANTHUB_CREDS=ci.creds anthub runner --label linux-arm64  # repeat --label for more; --once takes at most one job
anthub ci run --list                                   # checks of the local working tree
anthub ci run test --shard 2/2                          # reproduce a shard locally
anthub ci log 1 --check test --shard 2 -f               # follow one job; selectors are optional when unambiguous
anthub ci rerun 1                                       # rerun finished checks of the current pull head
```

The command runs by `sh` at the root of a detached checkout. The environment is cleared except for `PATH`, `HOME`,
`LANG`, `TMPDIR`, `DOCKER_HOST` and `XDG_RUNTIME_DIR`. CI provides `CI=true` and `ANTHUB_` variables for `REPO`,
`CHECK`, `SHA`, `BASE`, `EVENT`, `PULL`, `SHARD` (`i/n`) and `SUMMARY` (a writable file for up to 4 KiB of text).
Logs are streamed at heartbeats and kept to the last MiB per finished job. A push to a new head or a closed pull
request cancels unfinished checks. A runner that stops heartbeating for two minutes gives up the job; two retries
are allowed before the job fails.

Only members named in the server's `runners` can report results. Code that reads runner credentials can report its own
success: run runners as dedicated users, in containers or in VMs. Local runs use the working tree with no injected
secrets. Server runs of `when = "main"`, secrets, and `skip_if_only` filtering are not active yet.

## Notifications

A pull request's author, reviewers and commenters hear of reviews, comments, pushes, CI results and its end, each through
their `[[notify]]` webhook ([Standard Webhooks](https://www.standardwebhooks.com)), tried again for about two days. For
an ant, add to the `webhooks.toml` of `ants webhook serve`:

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

A web page, issues, forks, SSH, git LFS, mirrors and a merge queue.
