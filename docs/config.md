# Configuration

`~/.ants/config.toml` (`--config` / `ANTS_CONFIG`) configures multi-ant daemons, CLI defaults, custom harnesses, worker templates and schedules. Every ant needs a harness. A top-level `harness` (such as `harness = "claude"` alone) serves the built-in `system-messenger` unless disabled, and `system-sage` while an ant names it ([The sage](config/sage.md#the-sage)). On authenticated servers, each built-in runs only where its credentials are present ([Built-in ants on a server with authentication](config/built-in-ants.md#built-in-ants-on-a-server-with-authentication)). A file fails to load if any of its ants, including built-ins served on the machine, needs a harness and has none. Every ant needs a default human too: its `human`, else the top-level `human`, with no default, as no name is a human by itself; a daemon refuses to start an ant naming none. `ants setup` writes the top-level `harness` and `human` of a new file ([Choosing a harness in `ants setup`](config/harnesses.md#choosing-a-harness-in-ants-setup)); `ants doctor` tells how to fix an existing file.

```toml
harness = "copilot"                        # for every ant and built-in messenger and sage naming none; no default
messenger = true                           # default: serve system-messenger when credentials allow
sage = "system-sage"                       # default reviewer; an ant's name or "none" (see The sage)
nats = "wss://hub.example/nats"            # default NATS URL for ants and schedules without `nats`
js_domain = "hub"                          # default hub JetStream domain; also per ant and schedule
human = "alice"                            # default human: ownerless escalations and notices, the CLI without credentials; required (here or per ant); also per ant
turn_budget = 100                          # default; turns a thread gets from a human's message; also per ant and template
max_held = 2                               # optional; tasks an ant holds, on any wait, at which it starts no new one; also per ant and template (see Starting tasks)
metrics = "127.0.0.1:9464"                 # serve /healthz and /metrics (default: off)
timezone = "America/New_York"              # IANA time zone of schedule cron and sense's clock times (default UTC)
redact = true                              # redact secrets from daemon publications (default true)
machine = "dev-vm1"                        # machine named in colony entries, notices and admin orders (default: host name)
auto_update = "check"                      # "off" (default), "check" or "install" newer GitHub releases (docs/operations.md)
auth_dir = "~/.config/ants/colonies/work"  # where host and built-in credentials are looked for (default ~/.config/ants/auth); see Several colonies on one machine
homes = "~/.ants/colonies/work/agents"     # directory of the homes of ants naming none (default ~/.ants/agents)
leaf_config = "~/.config/ants/colonies/work/leaf.conf"  # leaf node the daemon inspects (default: [nats_server] config, else ~/.config/ants/leaf.conf with the default auth_dir, else leaf.conf in auth_dir)
provider = "sense"                         # default provider of every ant: "sense" (default), "none" or a [providers] name (see Providers)

[cli]                                      # CLI defaults when no flag or env var is set
colony = "work"                            # default colony of [colonies.NAME] below, which gives the connection in place of the keys here (`ants colony use`)
creds = "~/.config/ants/auth/alice.creds"  # human credentials (ant credentials are not used here)
nats = "nats://127.0.0.1:4222"             # default: top-level nats
server = "https://hub.example/ants"        # HTTP service for CLI-only login and renewal; not a NATS URL
js_domain = "hub"                          # default: top-level js_domain
forge = "https://anthub.example"           # the colony's forge, whose pull requests and merge queue `/pr` and `/queue` show in ants chat (default none; config/forge.md)
human = "alice"                            # whom the CLI acts as without credentials (ANTS_HUMAN first; default: top-level human)
auto_archive = "14d"                       # hide threads idle this long from thread lists, channel reads and chat (default "0": never; docs/cli.md)
summary_ant = "system-messenger"           # default ant asked for TL;DRs and digests (see Catch-up summaries)
summaries = "on-demand"                    # default; "ahead" also allows asking for TL;DRs ahead of time (needs the next key)
summary_daily_tokens = 50000               # most tokens summaries asked ahead of time spend per human and UTC day (default 0)
inline_images = true                       # draw image attachments in ants chat's thread view (default false; docs/cli.md)
theme = "auto"                             # avatar palette: "dark", "light" or "auto" (default: ask the terminal, else COLORFGBG, else dark)
animate = true                             # avatar heads and spinners in ants chat move (default true; false keeps heads still and spinners at a frame a second)
mouse = true                               # mouse wheel and clicks in ants chat (default true; false leaves native terminal selection)
notify = "bell"                            # new home items while chat is unfocused: "bell" (default), "terminal" or "off"

[colonies.work]                            # a colony this person belongs to, for the CLI only (see Colonies of the CLI)
nats = "wss://hub.work.example/nats"       # the NATS hub, or omit for an HTTP-only colony with server
server = "https://hub.work.example/ants"   # HTTP service; at least one of nats and server is required
creds = "~/.config/ants/colonies/work/alice.creds"  # required: the person's credentials in the colony
js_domain = "hub"                          # the colony's JetStream domain, if its hub runs one
forge = "https://anthub.work.example"      # the colony's forge, if it runs one (config/forge.md)
auth_dir = "~/.config/ants/colonies/work"  # default --dir of ants auth, signer, doctor, ... (default ~/.config/ants/auth)
config = "~/.ants/colonies/work/config.toml"  # the daemon config of the colony on this machine: default --config of ants doctor and signer

[storage]                                  # JetStream capacity warnings (see docs/architecture.md, JetStream storage)
warn_percent = 80                          # warn past this share of a store's limit (default 80; 0 disables)
max_file_store = "100GB"                   # hub max_file_store (default: unknown); bytes or 1024-based K/M/G/T[B]
max_memory_store = "1GB"                   # hub max_memory_store (default: unknown)

[memory_pressure]                          # stop idle harnesses early when memory runs low (see Memory pressure)
min_available = "1GB"                      # default; bytes, 1024-based K/M/G/T[B] or a share like "10%"; "0" disables
max_harnesses = 1                          # default; per-ant harness cap while memory is low (at least 1)

[trails]                                   # trail runs the daemon's ants conduct (see Trails)
workers = 4                                # default; trail workers computing at once across the process (1 to 16)

[waits]                                    # default deadlines of the waits ants declare on their tasks (see Waits)
task = "3d"                                # default; a wait on another task closing
pull_request = "3d"                        # default; a wait on a pull request
ci_run = "2h"                              # default; a wait on a CI run
person = "1d"                              # default; a wait on a reply or on missing input

[clocks]                                   # how long a board's task waits in a state before it stalls (see Clocks)
assigned = "2h"                            # default; ready and assigned to an ant, no attempt started
urgent = "30m"                             # default; the same at priority 0 or 1
unassigned = "1h"                          # default; ready in a team's pool

[worktree_sweep]                           # the floor of the worktrees' disk (see config/worktrees.md, When a worktree goes)
disk_floor_percent = 15                    # default; share of the file system kept free (0 to 99)
disk_floor = "50GB"                        # default: none; bytes kept free too, whichever floor asks more
target_idle = "1h"                         # default; how long a worktree's target/ is unwritten before it may go for room
copilot_sessions = false                    # default; true opts this machine in to reclaiming Copilot session checkout targets

[host]                                     # the machine's host connection (docs/auth.md, Machine host credentials)
creds = "~/.config/ants/auth/host.creds"   # default: that file, else host-<machine>.creds beside it, if either exists
machine = "dev-vm1"                        # default: the credentials' name, else the top-level machine, else the host name

[server]                                   # ants-server serve (docs/auth.md, Issuing and revoking credentials)
listen = "127.0.0.1:8425"                   # default; plain HTTP is allowed only on loopback
tls_cert = "/etc/ants/server.crt"           # optional pair: enables TLS and HTTP/2 ALPN (h2, then http/1.1)
tls_key = "/etc/ants/server.key"
allowed_origins = ["https://web.example"]  # exact page origins; none allowed by default, never "*"
colony = "A..."                            # required: the bus account's public key; [server.colonies] for a hosted listener
creds = "~/.config/ants/auth/server.creds" # optional: watches bus revocations when paired with nats; its JWT issuer must equal colony
nats = "wss://hub.example/nats"             # default: top-level nats when creds is set; no watcher without either
js_domain = "hub"                          # default: top-level js_domain
state_dir = "~/.ants/server"               # default; per-colony durable revocations, restore epochs and cursor keys
replay_window = "24h"                      # default; cursor replay limit (s, m, h, d); older cursors get a fresh snapshot
metrics = "127.0.0.1:9464"                 # optional; /healthz and /metrics, including SSE opens, active, replays and shedding

[admin]                                    # admin orders to this machine's ants (docs/auth.md, Admin orders)
remote = false                             # refuse every order and humans' memories reads (default true: take the orders an admin signed)

[nats_server]                              # ants daemon starts and supervises the local nats-server (see Managed nats-server)
config = "~/.config/ants/leaf.conf"        # its configuration, run as nats-server -c FILE; required
command = "nats-server"                    # default, found beside ants, in ~/.ants/bin or on PATH; a path, or a bare name looked up on PATH
ready_timeout = "30s"                      # default; how long each start may take to accept connections

[providers.memo]                           # an external provider, which provider settings name (see Providers)
command = "memo-provider"                  # a path, or a bare name looked up on PATH; required
args = ["--stdio"]
env = { MEMO_DB = "/srv/memo.db" }         # added to the daemon's environment
protocol = "provider"                      # default: speaks the provider protocol; "mcp": an MCP server, its tools alone

[[ant]]
name = "dev-a"
workdir = "~/src/repo-a"                   # must exist
creds = "~/.config/ants/auth/dev-a.creds"
harness = "claude"                         # overrides top-level harness
tools = "ask"                              # optional; "auto-approve" (default) or "ask", see Asking ants about tools
provider = "memo"                          # overrides top-level provider
model = "claude-sonnet-4-5"                # optional exact ACP model ID
reasoning_effort = "high"                  # optional effort ID offered by the model
# fusion_tier = "high"                     # copilot-sdk only, for auto/fusion; templated workers need exact template approval
context = "1m"                             # optional key from the harness context table
history_budget = 131072                    # optional bytes of thread history seeding a rebuilt session
fallback = ["copilot", ":claude-opus-4-1"] # optional for sign-out, quota exhaustion, unavailable model or startup breaker
home = "~/.ants/agents/dev-a"              # default: ~/.ants/agents/<name>
whoami = "Maintain Rust backend services." # published in colony and prepended to prompts
memory = "Use notes MCP for durable memory."
tasks = "Use bd for task tracking."
env = { BD_DB = "/srv/ants/dev-a/bd.db" }  # literal env overrides for harness and subprocesses
allow = ["read", "search", "execute:cargo test*"]
allow_tools = false                        # true equals allow = ["*"]
approval_timeout = "5m"                    # default
capabilities = ["rust", "backend"]         # routing tags published in colony
max_harnesses = 4                          # default
worktrees = true                           # git worktree per thread; default: on for a git workdir
                                           # not ignored by git, with max_harnesses > 1 (see Worktrees);
                                           # false shares the workdir
worktree_base = "upstream"                 # default; "head" starts its branch from HEAD, with no fetch
worktree_cap = "100GB"                     # default; disk its worktrees may take: bytes or a 1024-based K/M/G/T[B] size, above 0
publish = "off"                            # default; "draft-pr" pushes a branch with new commits, opens a draft PR
idle_timeout = "10m"                       # default; a harness whose turn left work running in the
                                           # background is kept while it runs, up to prompt_timeout
prompt_timeout = "30m"                     # default; "0" disables
stall_report = "10m"                       # default; no progress this long is reported (chain or human); "0" disables
stall_cancel = "20m"                       # default; no progress this long cancels the prompt; "0" disables
max_tool_calls = 300                       # default; 0 disables
max_thread_cost = 5.0                      # optional; also max_thread_tokens
max_daily_cost = 50.0                      # optional; also max_daily_tokens
spend_warn_percent = 80                    # default; warn once past this % (< 100); 0 disables
escalate_to = ["lead", "dev-b"]            # optional escalation chain; first ant leads; a team stands for its lead
sage = "lead"                              # optional; overrides top-level sage (see The sage)
turn_budget = 20                           # optional; overrides the top-level turn_budget (default 100)
max_escalation_hops = 3                    # default
escalate_after = "30m"                     # default; "0" waits indefinitely; also how long the human's assistant has before passing on
escalation_reminder = "4h"                 # default; first human reminder delay, then 1d and 3d later (3 at most); "0" disables
stand_in = "bob"                           # optional human relayed this ant's requests and escalations while their human is away
paused = true                              # optional; takes no new prompt, messages wait queued (see Pausing an ant)
dispatch = true                            # default; false starts none of its tasks by itself (see Starting tasks)
trails = "required"                        # default; "optional" exempts its task attempts from the trail rule
max_building = 1                           # default; tasks built at once (see Starting tasks)
max_parked_on_review = 3                   # default; parked on review at which no new task starts
max_held = 2                               # optional; overrides the template's and the top-level max_held: tasks held, on any wait, at which no new task starts

[[ant_template]]
name = "worker"
managers = ["lead"]
max_ants = 3
workdirs = ["~/src/repo-a"]
models = { "claude-sonnet-4-5" = "high" }

[[ant]]                                    # templated ant: remaining settings come from [[ant_template]]
name = "lead-docs"
template = "worker"
added_by = "lead"
creds = "~/.config/ants/auth/lead-docs.creds"
model = "claude-sonnet-4-5"

[[schedule]]
name = "nightly"
creds = "~/.config/ants/auth/nightly.creds"
cron = "0 3 * * 1-5"
ant = "dev-a"
text = "Triage the failing nightly tests."
allow = ["read:*", "execute:cargo test*"]

[[schedule]]
name = "weekly-review"
creds = "~/.config/ants/auth/weekly-review.creds"
cron = "@weekly"
ant = "lead"
trail = "review"                           # start saved trail review on lead, in place of text
args = { repo = "app" }
limits = { steps = 100, wall = "2d" }      # what each run may spend; the rest default

[[schedule]]
name = "hourly-triage"
creds = "~/.config/ants/auth/hourly-triage.creds"
every = "1h"
ant = "lead"
goal = "Triage the new issues"             # a run its navigator starts where the trail map suggests
limits = { explore = 1, autopilot = true }
```

`machine` (1–64 characters, no control characters) labels where the file's ants run, such as a VM or container whose host name is generated: `ants colony`, `ants dash`, `list_ants` and the sign-in, quota and failing-harness notices show it in place of the host name. A daemon serving a single ant from CLI flags alone uses the host name. When it is also a machine name (1–64 letters, digits, `-` and `_`, starting with a letter or digit) it names the machine for its [host credentials](auth.md#machine-host-credentials), its record in `ants_machines`, its admin orders (`--on MACHINE`) and the signer's record, where neither the `[host]` table's `machine` nor the host credentials name one; otherwise those use the host name's first label, and `ants doctor` warns.

`~` expands to the home directory; other relative paths resolve against the config file's directory (`env` values stay literal). Unknown keys, duplicate ant/template/schedule names, a schedule named after an ant, or an ant naming itself as its sage or a sage naming one ([The sage](config/sage.md#the-sage)) fail config loading. Unreachable NATS or JetStream endpoints retry with exponential backoff (`1s` to `30s`); credential or permission errors fail that ant immediately while remaining ants keep running, exiting non-zero only if none start.

## Colonies of the CLI

A person in several colonies keeps one `[colonies.NAME]` table for each, and the CLI acts in one at a time. `ants colony add`, `use` and `remove` and `ants login --colony` edit the tables in place, comments kept ([docs/cli.md](cli.md#several-colonies)).

- `NAME`: lowercase letters, digits, `-` and `_`, at most 63 bytes; local to this file, never in a JWT.
- Keys: `creds` and at least one of `nats` or `server` are required; `js_domain`, `forge` ([The colony's forge in `ants chat`](config/forge.md)), `auth_dir` and `config` are optional. `server` is an HTTP(S) service URL without a query or fragment; it is separate from `nats`. Relative paths resolve against the config file's directory, `~` to the home directory. Any other key fails loading, as in `[cli]`.
- `[cli]` `colony = "NAME"` makes a colony the default; `--colony NAME` or `ANTS_COLONY` selects one for a command. A name the file does not define fails the command, listing those it does. A selected colony gives `nats`, `creds`, `js_domain` and `forge` where no flag or environment variable does, in place of `[cli]`'s and the top level's. Without `[colonies]`, nothing changes.
- `auth_dir` and `config` are the defaults of `--dir` and `--config` for the commands that take them, of `ants auth` and `ants doctor` among them. Neither is read by the daemon, which ignores the `[colonies]` tables and refuses `--colony`: a machine serving a colony runs its daemon on that colony's file (`ants daemon --config FILE`), whose own top-level `auth_dir`, `homes` and `leaf_config` name that colony's files ([Several colonies on one machine](#several-colonies-on-one-machine)); set `auth_dir` to the same directory in both.

## Several colonies on one machine

Colonies never share a daemon: each colony served on a machine has a config file of its own (`~/.ants/colonies/NAME/config.toml` is the convention, which `[colonies.NAME]` `config` of `~/.ants/config.toml` names for the CLI) and an `ants daemon --config FILE` of its own, on that colony's NATS server. Three top-level keys keep the daemons' files apart; a file of the machine's one colony sets none, and nothing changes for it:

| Key | Default | Names |
|---|---|---|
| `auth_dir` | `~/.config/ants/auth` | The directory the daemon looks for credentials in: the host credentials (`host.creds`, else `host-<machine>.creds`) where `[host]` names none, and those of the built-in ants (`system-messenger.creds`, `system-sage.creds`). These files are watched for a reload too. |
| `homes` | `~/.ants/agents` | The directory holding the home (`sense.db`, `worktrees/`, `mcp.sock`) of every ant naming no `home`, the built-in ants' included: `homes/<ant>`. Two colonies with an ant of one name (`dev-a`, `system-messenger`, `system-sage`) thus share no file or socket. |
| `leaf_config` | the `[nats_server]` `config` if the table is set, else `~/.config/ants/leaf.conf` while `auth_dir` is the default one, else `leaf.conf` in `auth_dir` | The leaf node's configuration the daemon inspects, and whose uplink it renews when an admin order adds an ant; `ants doctor --config FILE` checks the same one. A daemon serving only some of the ants (`--ant`) does not run the `[nats_server]`, so that server's configuration is not taken. The file need not exist: a colony with no leaf node there has none to renew. A colony with an `auth_dir` of its own never reaches the machine's `~/.config/ants/leaf.conf`. |

`ants add --config FILE` follows the file's colony: the ant's credentials, and the host credentials an `--enroll` asks for, go to its `auth_dir`, its home under `homes`, and the enrollment renews the uplink of its `leaf_config`, never the machine's own.

Relative paths resolve against the file's directory, `~` to the home directory. A daemon reads `auth_dir` and `homes` at start; a reload that changes either fails, keeping the ants as they are (restart the daemon to apply it).

**One colony per daemon.** At start and at every reload the daemon reads the user JWT of every credentials file it is configured with, those of its `[[ant]]` tables (the built-in ants' included) and `[[schedule]]` tables, `[host]` (or the host credentials found in `auth_dir`) and `--creds`, and refuses the file when

- two of them are signed by different bus accounts: the error names each account and the entries holding its credentials, and tells to run a separate `ants daemon --config FILE` for each colony;
- some ants or schedules it serves hold credentials and others none, which a server taking credentials and one taking none do not serve together;
- a credentials file cannot be read or parsed, as one half written while it is edited or renewed is: the guard never skips it. At start the daemon exits; at a reload it logs `reload failed; serving the ants as before` with the reason and goes on with the previous configuration, loading the file once it is whole (a SIGHUP, or the next edit).

A daemon serving ants by flags alone (`--ant`) applies the same check to the ant's credentials and the host credentials of `~/.ants/config.toml`.

Services per colony: [docs/operations.md](operations.md#several-colonies-on-one-machine).

## Precedence and reload

- `ants daemon`: serves all ants in `~/.ants/config.toml` (plus `system-messenger` when enabled and `system-sage` while an ant names it), and runs its schedules, refusing to start where that leaves no ant to serve.
- `ants daemon --ant dev-a` (`ANTS_ANT=dev-a`) without `--config`: configures `dev-a` from CLI flags, loading only `[harnesses.NAME]` from `~/.ants/config.toml` (if present) and `~/.ants/harnesses.d/`. `--provider sense` (the default) or `--provider none` sets its [provider](#providers); with `--config`, the file's `provider` stands and `--provider` is refused.
- `ants daemon --config FILE --ant dev-a`: serves only `dev-a` from `FILE`, with CLI ant flags overriding `FILE`; templated ants refuse ant flags. `--ant system-messenger` and `--ant system-sage` select the built-ins from the file, each failing where the file leaves it to another machine unless `--creds` gives its credentials. No schedules run when `--ant` is set.
- With `--ant` the daemon makes no host connection: no machine record, admin orders or shared settings written. For an ant using sense it opens a link of sense's own with the machine's host credentials, from `FILE`'s `[host]` table, else from `~/.ants/config.toml`'s for an ant from CLI flags, carrying the ant's sense log alone ([Providers](#providers)).
- Per-ant, per-schedule and top-level `nats`, `js_domain` and `creds` in the file override `--nats`, `--js-domain` and `--creds`, which fill in omitted values. `--creds` (`ANTS_CREDS`) are one ant's credentials: those of the ant `--ant` names, else of the file's one `[[ant]]`, never a built-in ant's unless named, nor a schedule's; given them, the server takes credentials, so the built-in ants without their own are left to another machine. Without `--ant`, a file listing several `[[ant]]` entries or none refuses them, and the daemon does not start.
- An ant whose serving fails, as when the `ANTS` stream holds as many consumers as it may (the log names the stream and its limit; `ants doctor` counts the consumers), the server stumbles or the process runs out of file descriptors, is served again after a wait of 1 s, doubling up to 60 s while it keeps failing, with no reload; meanwhile its colony entry says it is not served, why and when it is tried again (`unserved` in `ants colony` and the holds of `ants ant show`; not for a built-in ant, left to another daemon serving it); only an error of its configuration (its `allow` rules) stops it until a reload lists it again.

`ants daemon` reloads on `SIGHUP`, at once after an admin's `set`, `pause` or `resume` order edited `config.toml` ([auth.md](auth.md#admin-orders)) or the shared settings of one of its ants changed ([Shared settings](config/shared-settings.md#shared-settings)), or automatically when `config.toml`, `harnesses.d/*.toml`, the built-in ants' credentials (`~/.config/ants/auth/system-messenger.creds` and `system-sage.creds`, in the file's `auth_dir` where it sets one, [Built-in ants on a server with authentication](config/built-in-ants.md#built-in-ants-on-a-server-with-authentication)) or, where the `[host]` table names no `creds`, the host credentials files looked for in order ([auth.md](auth.md#machine-host-credentials): `~/.config/ants/auth/host.creds`, then `host-<machine>.creds` there for the `[host]` table's `machine`, else for the top-level `machine` and the host name's first label), whether or not any exists, come, go or change on disk (polled every 3 s by mtime, size and inode; applied once unchanged across two checks, ~6 s after write):

- Added ants (and ants still listed that stopped on an error of their configuration) start; removed ants drain prompts in flight and return waiting messages for redelivery; ants whose resolved settings changed (including via top-level defaults, `[harnesses.NAME]`, or `[[ant_template]]`) drain and restart; unchanged ants continue uninterrupted (pool membership changes alone do not restart members, nor does `paused` alone: see [Pausing an ant](config/pausing.md#pausing-an-ant)).
- During a reload drain the ant stops taking new work. The colony lists the ant as unserved and the per-ant metric `ants_held{hold="draining"}` rises to 1. The daemon can still pass [process health checks](operations.md#monitoring) during the grace period. Use `ants queue ANT` to inspect active prompts or `ants ant restart ANT --now` to cancel them. For a changed entry, the daemon allows five minutes for prompts to finish. At expiry the daemon stops unfinished prompts, interrupts local MCP calls and closes the old harnesses before starting the replacement. Unacknowledged messages return for redelivery. Check for external effects before repeating a tool call. Further edits replace pending settings without extending the deadline. Removal cancels the deadline and allows prompts to finish. Relisting during removal starts a new five-minute grace period.
- After a valid reload of the whole file leaves no ants to serve, the daemon exits successfully once the last ant drains. On an authenticated server, removing `system-messenger.creds` from a messenger-only daemon triggers this shutdown. A daemon managing the machine's nats-server ([Managed nats-server](#managed-nats-server)) goes on instead, logging `no ants left to serve`: it keeps the server running and takes the machine's admin orders, such as an add order, until stopped, and it starts from a file serving no ants too. A daemon whose last ant moved to another machine ([auth.md](auth.md#moving-an-ant-between-machines)) goes on too, until stopped, so that the move ends and an ant may move there. An explicit `--ant` that the reloaded file cannot serve still fails the reload.
- Added schedules start; removed schedules stop immediately; changed or stopped schedules restart.
- The machine's record of its ants in `ants_machines` follows the ants listed; a changed `[host]` or `[admin]` table, top-level `machine` or host credentials file reconnects the host. With `[admin] remote = false`, the host refuses every admin order to the machine's ants, recording `this machine's config sets [admin] remote = false` as its outcome, and its daemon refuses a human's [memories read](auth.md#a-humans-memories-read); otherwise an admin's `set` order (`ants ant set`) edits the ant's `[[ant]]` table, or the `[harnesses]` table, in place, comments kept, refused naming the field when the field no longer holds the value the order expects, or with the loader's error when the file would not load, and changing nothing then. Only a daemon serving the whole file (no `--ant`) runs the host, with the top-level `nats` and `js_domain`, else `--nats` and `--js-domain`.
- Providers follow the ants: one no ant names any more stops, one whose `[providers.NAME]` table changed restarts, and the ants it serves restart with it.
- Invalid reloads log an error and keep running the previous config, a credentials file half written or signed by another bus account ([Several colonies on one machine](#several-colonies-on-one-machine)) among them. `metrics`, `auto_update`, `auth_dir`, `homes` and `[nats_server]` require a process restart (a changed `[nats_server]` table logs a warning; a changed `auth_dir` or `homes` fails the reload).

## Managed nats-server

With a `[nats_server]` table, `ants daemon` serving the whole file starts one local `nats-server -c <config>` before connecting its ants, restarts it when it exits, and stops it once its ants are drained on a stop or an upgrade ([operations.md](operations.md#managed-nats-server)); a reload or a retirement leaving no ants keeps it running. Without the table, the daemon connects to a separately run server (the `ants.nats` / `ants-nats` service, or a hub) as before. `ants daemon --ant NAME` and every other command start no server.

| Key | Default | Meaning |
|---|---|---|
| `config` | required | The server's existing configuration (`leaf.conf` of `ants leaf config`, or `nats.conf` of `ants setup`), resolved like the file's other paths. Its own `store_dir` holds the JetStream data, kept across restarts. |
| `command` | `nats-server` | The executable: a path, resolved like the file's other paths, or a bare name looked up on the daemon's `PATH` (the `PATH` its service unit sets). The default is looked up first beside the `ants` executable (its real path), then in `~/.ants/bin`, then on `PATH` ([operations.md](operations.md#bundled-nats-server)). |
| `ready_timeout` | `30s` | How long each start may take until the server accepts connections; above `0`. |

- The daemon checks readiness at the URL its ants connect to: the file's top-level `nats`, else its `--nats` URL (`ANTS_NATS_URL`, default `nats://127.0.0.1:4222`); that must be a `nats://` or `tls://` URL (or one without a scheme) on `localhost`, `127.0.0.0/8` or `::1`; any other fails `ants daemon` at start. The server must listen there and send its `INFO` line first: a listener with TLS `handshake_first` never reports ready.
- An unknown key, an empty `config` or `command`, or a `ready_timeout` of `0` fails config loading.
- macOS and Linux (WSL included) only: on Windows `ants daemon` refuses to start with a `[nats_server]` table.
- Run the server under exactly one owner: either the daemon with `[nats_server]` (`ants-node setup` / `ants-server setup` honor an existing table with or without `--managed-nats`; `scripts/install-units.sh --managed-nats` installs the daemon service alone) or the `ants.nats` / `ants-nats` service, never both.

## Providers

An ant's provider holds its identity, memories and work ([architecture.md](architecture/providers.md#providers)). The `provider` setting, top-level for every ant (the built-in messenger and templated ants included) or per `[[ant]]`, picks it:

- `"sense"` (the default): ants' built-in provider, including private memories, personal tasks and commitments, and daemon-scheduled reminders ([work and reminders](sense.md#work-and-reminders)). Command conditions use the ant's `workdir`, `env` and `allow` rules; no approval request is raised for a disallowed condition. Sense writes the ant's log with the machine's host credentials ([auth.md](auth.md#machine-host-credentials)), over the host connection or, under `ants daemon --ant`, a link of its own. On a server with authentication a machine without them keeps none of its ants' sense data: `ants doctor` fails its `sense data` check naming the fixes, the daemon warns once per ant as it starts, and the ant's colony entry says why (`sense_unkept`), the ant still served without memories, tasks or brief. Issue them (`ants auth host MACHINE`), or set `provider = "none"` (`--provider none` for an ant described by flags) for an ant meant to go without.
- `"none"`: no provider. The ant gets no provider tools and no brief; its harness's own tools serve memory and tasks, installed and configured through the harness, as its `memory` and `tasks` instructions say.
- The name of a `[providers.NAME]` table: an external provider. With `protocol = "provider"` (the default) its command speaks the provider protocol; with `protocol = "mcp"` it is an MCP `2026-07-28` server over stdio, whose tools serve as a provider of tools alone, without brief, events, memories or export.

```toml
provider = "memo"                          # every ant of the file

[providers.memo]
command = "~/bin/memo-provider"

[providers.github]
command = "github-mcp-server"
args = ["stdio"]
env = { GITHUB_PERSONAL_ACCESS_TOKEN = "ghp_..." }
protocol = "mcp"

[[ant]]
name = "dev-a"
workdir = "~/src/repo-a"
provider = "github"                        # GitHub's tools, served as github_<tool>

[[ant]]
name = "dev-b"
workdir = "~/src/repo-b"
provider = "none"                          # the harness's own tools alone
memory = "Use the notes MCP server for durable memory."
```

A provider name is 1-32 characters of `a-z`, `0-9` and `-`, starting with a letter; `sense`, `none` and `ants` (the name the [dispatcher](architecture/tasks.md#dispatcher)'s wakes carry) are reserved, and so is the first word of an ants tool (`send`, `read`, `notes`, …), as ants serves each provider tool as `<provider>_<tool>`. The command, when a path, resolves like other paths; `env` values stay literal. Naming an undefined provider fails config loading.

A daemon process starts each external provider an ant names once, for all the ants naming it, in the daemon's directory, and logs its standard error. When it exits, or fails to start or initialize, the daemon starts it again after 1 s, doubling the wait up to 60 s; a run that lasted a minute resets the wait to 1 s. Its tools are offered only while it is up; a call meanwhile fails with an `[ants]` line saying why, such as `memo is down: exited with exit status: 1; restarting in 4 s`. MCP server tool names are lowercased, other characters than `a-z`, `0-9` and `_` becoming `_`; a tool whose name still does not fit is skipped.

The `provider` setting and `[providers]` are this machine's: not shared settings, and not copied by `ants ant clone`.

## Topics

Each topic has a file of its own; a change documents itself in the file of its topic.

- [Shared settings](config/shared-settings.md)
- [Built-in ants on a server with authentication](config/built-in-ants.md)
- [The sage](config/sage.md)
- [Pausing an ant](config/pausing.md)
- [Starting tasks](config/tasks.md)
- [Worktrees](config/worktrees.md)
- [Ant templates](config/templates.md)
- [Manager ants](config/manager-ants.md)
- [Cloning an ant](config/cloning.md)
- [Moving an ant to another machine](config/moving.md)
- [Human registration](config/humans.md)
- [Harnesses](config/harnesses.md)
  - [Trail-gated attempts, including native Codex on Unix](config/harnesses.md#trail-gated-attempts)
- [Avatars](config/avatars.md)
- [Exporting and importing an ant](config/export-import.md)
- [Catch-up summaries](config/summaries.md)
- [The colony's forge in `ants chat`](config/forge.md)
- [Prompt limits and spending caps](config/limits.md)
- [Tool permissions](config/permissions.md)
- [Schedules](config/schedules.md)
- [Trails](config/trails.md)
